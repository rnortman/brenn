//! Statement-layer suite: every declaration form, what the model makes of it,
//! and the refusals the grammar owns.

use brenn_dsl::model::{
    AgentClass, Binding, ChanRef, ChannelDef, File, IntOrWord, Item, McpServerStmt, PortDir, Value,
    WebhookDef, agent_block, webhook_block,
};
use brenn_dsl::parse_str;

mod support;

use support::corpus_file;

fn statements() -> File {
    corpus_file("statements.brenn")
}

/// Every top-level form in the corpus reaches the model as its own variant.
#[test]
fn the_statement_corpus_covers_every_top_level_form() {
    let file = statements();
    let mut seen = Vec::new();
    for item in &file.items {
        seen.push(match item.value() {
            Item::ConstDef(_) => "const",
            Item::UuidPins(_) => "uuid_pins",
            Item::Component(_) => "component",
            Item::Agent(_) => "agent",
            Item::Assembly(_) => "assembly",
            Item::Channel(_) => "channel",
            Item::Link(_) => "link",
            Item::Surface(_) => "surface",
            Item::SurfaceExt(_) => "extend surface",
            Item::Inst(_) => "new",
            Item::Remote(_) => "remote",
            Item::Webhook(_) => "webhook",
            Item::Repo(_) => "repo",
            Item::MqttClient(_) => "mqtt_client",
            Item::McpServer(_) => "mcp_server",
            Item::Mount(_) => "mount",
            Item::Acl(_) => "acl",
            Item::Grant(_) => "grant",
            Item::Principal(_) => "principal",
            Item::Section(_) => "section",
        });
    }
    for form in [
        "uuid_pins",
        "component",
        "agent",
        "assembly",
        "channel",
        "link",
        "new",
        "extend surface",
        "remote",
        "webhook",
        "repo",
        "mqtt_client",
        "mcp_server",
        "acl",
        "grant",
        "principal",
    ] {
        assert!(seen.contains(&form), "the corpus is missing a {form}");
    }
}

/// `extend` and `surface` are two keywords, each taking `:` in the grammar
/// rather than the `,` that spells optional whitespace. Written with `,` the
/// rule would admit `extendsurface`, which is the kind of slack that becomes an
/// ambiguity once another `extend` form exists.
#[test]
fn extend_and_surface_do_not_run_together() {
    parse_str(
        "extend surface \"alice-desk\" {\n    new p1: Panel {}\n}\n",
        "t.brenn",
    )
    .expect("a parse");
    parse_str(
        "extendsurface \"alice-desk\" {\n    new p1: Panel {}\n}\n",
        "t.brenn",
    )
    .expect_err("two keywords, not one word");
}

/// The two channel roles are two alternatives, and `prefix` is recorded.
#[test]
fn a_channel_declares_or_tunes() {
    let file = statements();
    let channels: Vec<_> = file.channels().collect();
    assert_eq!(channels.len(), 2);

    let ChannelDef::Decl(declared) = &channels[0] else {
        panic!("the first channel names a handle");
    };
    assert_eq!(declared.handle.value(), "utterance");
    assert!(!declared.addr.is_prefix);
    let tuning = &declared.body.as_ref().expect("a body").attrs;
    assert!(tuning.description.is_some());
    assert!(matches!(
        tuning.push_depth.as_ref().expect("a push depth").value,
        IntOrWord::Int(_)
    ));
    assert!(tuning.retain_depth.is_some());
    assert!(tuning.noise.is_none());

    let ChannelDef::Tuning(tuned) = &channels[1] else {
        panic!("the second channel has no handle");
    };
    assert!(tuned.addr.is_prefix, "`prefix` was written");
}

#[test]
fn uuid_pins_reach_the_model_in_source_order() {
    let file = statements();
    let pins = file.uuid_pins().next().expect("the corpus pins two uuids");
    assert_eq!(pins.pins.len(), 2);
    assert_eq!(pins.pins[0].addr.parts.len(), 1);
}

/// A port's direction is the alternative, and its doctype rides along inert.
#[test]
fn a_port_declaration_carries_a_direction_and_an_optional_doctype() {
    let file = statements();
    let class = file
        .components()
        .find(|class| class.name.value() == "EchoStub")
        .expect("EchoStub is declared");

    let directions: Vec<_> = class
        .ports
        .iter()
        .map(|port| (port.name.value().as_str(), port.dir.value()))
        .collect();
    assert_eq!(
        directions,
        vec![
            ("inbound", &PortDir::Into),
            ("outbound", &PortDir::Outof),
            ("ask", &PortDir::Call),
            ("acks", &PortDir::Both),
        ]
    );
    assert!(class.ports[0].doctype.is_some(), "the doctype is parsed");
    assert!(class.ports[1].doctype.is_none());
}

/// A port's parameters are its names in the order written, between the port's
/// name and its doctype; a port without them carries none.
#[test]
fn a_port_declaration_carries_its_parameters() {
    let file = statements();
    let class = file
        .components()
        .find(|class| class.name.value() == "Reading")
        .expect("Reading is declared");
    let params: Vec<(&str, Vec<&str>)> = class
        .ports
        .iter()
        .map(|port| {
            (
                port.name.value().as_str(),
                port.params
                    .iter()
                    .flat_map(|params| params.names.iter().map(|name| name.value().as_str()))
                    .collect(),
            )
        })
        .collect();
    assert_eq!(
        params,
        vec![
            ("reading", vec!["site", "sensor"]),
            ("state", vec!["device"])
        ]
    );
    assert!(class.ports[0].doctype.is_some(), "the doctype follows them");
    assert!(class.ports[1].doctype.is_none());

    let echo = file
        .components()
        .find(|class| class.name.value() == "EchoStub")
        .expect("EchoStub is declared");
    assert!(echo.ports.iter().all(|port| port.params.is_none()));
}

/// A port's transport clause is the word after `on`, as written, between its
/// parameters and its doctype; a port without one carries none.
#[test]
fn a_port_declaration_carries_its_transport() {
    let file = statements();
    let class = file
        .components()
        .find(|class| class.name.value() == "Alarm")
        .expect("Alarm is declared");
    let transports: Vec<(&str, Option<&str>)> = class
        .ports
        .iter()
        .map(|port| {
            (
                port.name.value().as_str(),
                port.transport.as_ref().map(|word| word.value().as_str()),
            )
        })
        .collect();
    assert_eq!(
        transports,
        vec![
            ("alarm", Some("mqtt")),
            ("level", Some("mqtt")),
            ("plain", None)
        ]
    );
    assert!(class.ports[0].params.is_some(), "the parameters precede it");
    assert!(class.ports[0].doctype.is_some(), "the doctype follows it");
    assert!(class.ports[1].optional);
}

/// A class body's statements and its attrs are separate fields; nothing a
/// statement carries shows up in the attr map.
#[test]
fn an_agent_body_separates_its_statements_from_its_attrs() {
    let file = statements();
    let agent = file.agents().next().expect("the corpus declares an agent");

    assert_eq!(agent.name.value(), "PersonalAssistant");
    let params = agent.params.as_ref().expect("four parameters");
    assert_eq!(params.params.len(), 4);
    assert_eq!(params.params[0].ty.value(), "String");
    assert!(params.params[0].default.is_none());
    assert!(
        params.params[3].default.is_some(),
        "the last parameter has a default"
    );

    assert_eq!(agent.mounts.len(), 3);
    assert_eq!(agent.subs.len(), 2);
    assert_eq!(agent.acls.len(), 1);
    assert_eq!(agent.blocks.len(), 1, "start_hooks is a generic section");
    assert_eq!(
        agent
            .attrs
            .grants
            .as_ref()
            .expect("granted capabilities")
            .value
            .words
            .len(),
        2
    );
    assert!(agent.attrs.name.is_some());
}

/// The bare form references, the braced form defines.
#[test]
fn an_mcp_server_statement_is_a_reference_or_an_inline_definition() {
    let file = statements();
    let agent = file.agents().next().expect("the corpus declares an agent");

    let McpServerStmt::Ref(referenced) = &agent.mcps[0] else {
        panic!("the bare form is a reference");
    };
    assert_eq!(referenced.value(), "graf");
    let McpServerStmt::Inline(defined) = &agent.mcps[1] else {
        panic!("the braced form is a definition");
    };
    assert_eq!(defined.name.value(), "pfin");
    assert!(defined.body.attrs.args.is_some());
    assert!(defined.body.attrs.env.is_none());
}

/// A mount is a reference with an optional per-use tail, never a definition.
#[test]
fn a_mount_carries_an_optional_tail() {
    let file = statements();
    let agent = file.agents().next().expect("the corpus declares an agent");

    assert_eq!(agent.mounts[0].repo.head.value(), "ws");
    let tail = &agent.mounts[0].tail.as_ref().expect("a tail").attrs;
    assert!(tail.working_dir.is_some());
    assert!(tail.access.is_none());
    assert!(agent.mounts[1].tail.is_none());
    assert!(agent.mounts[1].semi, "the bare form ends in `;`");
}

/// A statement tail is a vocabulary, so a misspelled key is refused where it
/// was written and a token is the bare word the entity bodies use.
#[test]
fn a_statement_tail_is_a_closed_vocabulary() {
    let mount = |tail: &str| {
        format!("agent Assistant() {{\n    mount ws {{ {tail} }}\n}}\nnew alice: Assistant();\n")
    };
    let file = parse_str(&mount("access = read-only;"), "t.brenn").expect("a parse");
    let agent = file.agents().next().expect("an agent class");
    let tail = &agent.mounts[0].tail.as_ref().expect("a tail").attrs;
    assert_eq!(
        tail.access
            .as_ref()
            .expect("an access token")
            .value
            .as_str(),
        "read-only"
    );

    let error = parse_str(&mount("workdir = true;"), "t.brenn").expect_err("`workdir` is no key");
    assert!(error.message.contains("workdir"), "{}", error.message);
    assert_eq!(error.line_col(), Some((2, 16)));

    let error =
        parse_str(&mount("access = \"read-only\";"), "t.brenn").expect_err("a token is a word");
    assert!(
        error.message.contains("expected a bare word"),
        "{}",
        error.message
    );
}

/// A `subscribe` tail's depths take the same two spellings a channel body's do:
/// a count, or the bare word `unbounded`.
#[test]
fn a_subscribe_tail_takes_a_count_or_the_unbounded_word() {
    let subscribe = |tail: &str| {
        format!(
            "agent Assistant() {{\n    subscribe cmd {{ {tail} }}\n}}\nnew alice: Assistant();\n"
        )
    };
    let file =
        parse_str(&subscribe("push_depth = 4; noise = metered;"), "t.brenn").expect("a parse");
    let agent = file.agents().next().expect("an agent class");
    let tail = &agent.subs[0].tail.as_ref().expect("a tail").attrs;
    let push_depth = &tail.push_depth.as_ref().expect("a depth").value;
    let IntOrWord::Int(count) = push_depth else {
        panic!("the written count is an integer: {push_depth:?}");
    };
    assert_eq!(*count.value(), 4);
    assert_eq!(
        tail.noise.as_ref().expect("a noise token").value.as_str(),
        "metered"
    );

    let file = parse_str(&subscribe("retain_depth = unbounded;"), "t.brenn").expect("a parse");
    let agent = file.agents().next().expect("an agent class");
    let tail = &agent.subs[0].tail.as_ref().expect("a tail").attrs;
    let retain_depth = &tail.retain_depth.as_ref().expect("a depth").value;
    assert!(
        retain_depth.is_unbounded(),
        "the written token is the unbounded word: {retain_depth:?}"
    );

    let error = parse_str(&subscribe("retain_depth = \"unbounded\";"), "t.brenn")
        .expect_err("the quoted form is no longer a spelling of the token");
    assert!(
        error
            .message
            .contains("expected a count, the word `unbounded`"),
        "{}",
        error.message
    );

    let error = parse_str(&subscribe("sink = archive;"), "t.brenn").expect_err("`sink` is no key");
    assert!(error.message.contains("sink"), "{}", error.message);
}

/// A binding tail is a vocabulary too, one per direction: a window on the way
/// in, a rate on the way out. Fusing the two would admit `urgency` on an `in`
/// binding at deserialize and leave it refused nowhere afterwards.
#[test]
fn a_binding_tail_is_typed_by_its_direction() {
    let bind = |statements: &str| {
        format!(
            concat!(
                "component Panel {{\n",
                "    abi = processor; requires = [];\n",
                "    in messages;\n",
                "    out outbound;\n",
                "    io tick;\n",
                "}}\n",
                "surface alice_desk {{\n",
                "    grants = [subscribe];\n",
                "    new p1: Panel {{\n{}    }}\n",
                "}}\n",
            ),
            statements
        )
    };

    // Every token bare, in all three directions.
    let document = bind(concat!(
        "        in messages <- messages { noise = metered; retain_depth = unbounded; }\n",
        "        out outbound -> \"local:panel/out\" { urgency = high; publish_capacity = 2.0; }\n",
        "        io tick { noise = alarm; urgency = low; push_depth = 1; }\n",
    ));
    let file = parse_str(&document, "t.brenn").expect("a parse");
    let surface = file.surfaces().next().expect("the document declares one");
    let bindings = &surface.insts[0]
        .body
        .as_ref()
        .expect("a body")
        .value()
        .bindings;

    let Binding::Into(inbound) = &bindings[0] else {
        panic!("the first binding points in");
    };
    let tail = &inbound.tail.as_ref().expect("a tail").attrs;
    assert_eq!(
        tail.noise.as_ref().expect("a noise token").value.as_str(),
        "metered"
    );
    assert!(
        tail.retain_depth
            .as_ref()
            .expect("a depth")
            .value
            .is_unbounded()
    );

    let Binding::Outof(outbound) = &bindings[1] else {
        panic!("the second binding points out");
    };
    let tail = &outbound.tail.as_ref().expect("a tail").attrs;
    assert_eq!(
        tail.urgency
            .as_ref()
            .expect("an urgency token")
            .value
            .as_str(),
        "high"
    );

    let Binding::Both(free) = &bindings[2] else {
        panic!("the third binding is an io port");
    };
    let tail = &free.tail.as_ref().expect("a tail").attrs;
    assert_eq!(
        tail.noise.as_ref().expect("a noise token").value.as_str(),
        "alarm"
    );
    assert_eq!(
        tail.urgency
            .as_ref()
            .expect("an urgency token")
            .value
            .as_str(),
        "low"
    );

    // A key of the other direction is not a key of this one.
    let error = parse_str(
        &bind("        in messages <- messages { urgency = high; }\n"),
        "t.brenn",
    )
    .expect_err("`urgency` is an output knob");
    assert!(error.message.contains("urgency"), "{}", error.message);

    // A key of neither direction.
    let error = parse_str(&bind("        io tick { sink = archive; }\n"), "t.brenn")
        .expect_err("`sink` is a channel's key, not a port's");
    assert!(error.message.contains("sink"), "{}", error.message);

    // The quoted spelling of a token is no longer one.
    let error = parse_str(&bind("        io tick { noise = \"alarm\"; }\n"), "t.brenn")
        .expect_err("a token is a bare word");
    assert!(
        error.message.contains("expected a bare word"),
        "{}",
        error.message
    );

    // A depth takes a count or the bare word, never the quoted word.
    let error = parse_str(
        &bind("        io tick { push_depth = \"unbounded\"; }\n"),
        "t.brenn",
    )
    .expect_err("a depth is a count or a bare word");
    assert!(
        error
            .message
            .contains("expected a count, the word `unbounded`"),
        "{}",
        error.message
    );
}

/// A subscription takes a handle or a literal address, and `f"…"` is the
/// address form even though `f` is a legal identifier.
#[test]
fn a_subscription_takes_a_handle_or_an_address() {
    let file = statements();
    let agent = file.agents().next().expect("the corpus declares an agent");

    assert!(matches!(agent.subs[0].chan, ChanRef::Handle(_)));
    assert!(
        matches!(agent.subs[1].chan, ChanRef::Addr(_)),
        "an f-string address is not the identifier `f`"
    );
}

/// An assembly's body is the top-level vocabulary again, nested.
#[test]
fn an_assembly_stamps_the_top_level_vocabulary() {
    let file = statements();
    let assembly = file
        .assemblies()
        .next()
        .expect("the corpus declares an assembly");

    assert_eq!(assembly.params.params.len(), 2);
    let surface = assembly
        .surfaces()
        .next()
        .expect("the assembly stamps a surface");
    assert_eq!(surface.insts.len(), 2);
    assert_eq!(surface.acls.len(), 1);
}

/// A surface and a top-level `new` in one assembly body. The grammar admits the
/// mix, and placement is the `new`'s position and nothing else, so an assembly
/// that stamps a page and a backend instance behind it is one declaration.
#[test]
fn an_assembly_stamps_a_surface_and_a_top_level_instance_in_one_body() {
    let file = statements();
    let assembly = file
        .assemblies()
        .next()
        .expect("the corpus declares an assembly");

    assert_eq!(assembly.surfaces().count(), 1);
    let instances: Vec<&str> = assembly
        .instantiations()
        .map(|inst| inst.handle.value().as_str())
        .collect();
    assert_eq!(
        instances,
        ["counter"],
        "the surface's own instances are the surface's, not the body's"
    );
}

/// An assembly body takes the four forms it stamps with, and nothing else: an
/// `acl` there has no enclosing principal, and a definition there would scope
/// definitions somewhere nothing else does. Both are syntax errors, not items
/// that parse and are then read by nobody.
#[test]
fn an_assembly_body_refuses_what_it_has_no_semantics_for() {
    for (body, why) in [
        (
            "    acl subscribe [prefix \"brenn:alice.\"];\n",
            "an acl in an assembly body has no principal",
        ),
        (
            "    repo notes {\n        remote = \"git@example.com:alice/notes.git\";\n    }\n",
            "an assembly body defines no entities of its own",
        ),
        ("    const ratio = 1.5;\n", "constants are file-scoped"),
    ] {
        let source = format!("assembly Deskbar(slug: String) {{\n{body}}}\n");
        let error = parse_str(&source, "t.brenn").expect_err(why);
        // The offending item's own position and the text of it, so the fixture
        // cannot start passing because of an unrelated typo somewhere else.
        assert!(
            error.message.contains("line 2 col 5"),
            "{why}: {}",
            error.message
        );
        assert!(
            error
                .message
                .contains(body.trim_start().split(' ').next().expect("a keyword")),
            "{why}: {}",
            error.message
        );
    }
}

/// A component class states its artifact shape: `abi` is required, so a class
/// without one is refused at the class rather than at each instantiation.
#[test]
fn a_component_class_body_is_a_closed_vocabulary() {
    let file = parse_str(
        "component Protobar {\n    abi = processor; requires = [];\n    in messages;\n}\n",
        "t.brenn",
    )
    .expect("a parse");
    let class = file.components().next().expect("a component class");
    assert_eq!(class.attrs.abi.value.as_str(), "processor");

    let error = parse_str(
        "component Sink {\n    abi = processor; requires = [];\n    slug = \"s\";\n}\n",
        "t.brenn",
    )
    .expect_err("`slug` is an instance's key, not a class's");
    assert!(error.message.contains("slug"), "{}", error.message);

    let error = parse_str("component Protobar {\n    in messages;\n}\n", "t.brenn")
        .expect_err("`abi` is required");
    assert!(error.message.contains("abi"), "{}", error.message);

    let error = parse_str(
        "component Protobar {\n    abi = processor; requires = [];\n    kind = panel;\n}\n",
        "t.brenn",
    )
    .expect_err("`kind` is not a class key");
    assert!(error.message.contains("kind"), "{}", error.message);
    assert_eq!(error.line_col(), Some((3, 5)));
}

/// A wire spelling is statable wherever an identity is parameterized: the
/// handle cannot vary per instantiation and the slug has to be able to.
#[test]
fn an_identity_bearing_body_takes_a_slug() {
    let file = statements();
    let assembly = file
        .assemblies()
        .next()
        .expect("the corpus declares an assembly");
    let surface = assembly
        .surfaces()
        .next()
        .expect("the assembly stamps a surface");
    let slug = surface.attrs.slug.as_ref().expect("the surface states one");
    assert!(matches!(slug.value.value(), Value::Fstr(_)));

    let agent = file.agents().next().expect("the corpus declares an agent");
    let slug = agent.attrs.slug.as_ref().expect("the agent states one");
    assert!(matches!(slug.value.value(), Value::Ref(_)));
}

/// Direction is the variant; the free io form connects nothing.
#[test]
fn bindings_carry_their_direction_as_the_variant() {
    let file = statements();
    let assembly = file
        .assemblies()
        .next()
        .expect("the corpus declares an assembly");
    let surface = assembly
        .surfaces()
        .next()
        .expect("the assembly stamps a surface");

    let body = surface.insts[0].body.as_ref().expect("a body");
    let Binding::Into(inbound) = &body.bindings[0] else {
        panic!("the first binding points in");
    };
    assert_eq!(inbound.port.value(), "messages");
    assert!(inbound.tail.is_none());

    let Binding::Both(free) = &body.bindings[1] else {
        panic!("the second binding is an io port");
    };
    assert!(free.target.is_none(), "a free io port connects nothing");
    let tail = &free.tail.as_ref().expect("a tail").attrs;
    assert!(matches!(
        tail.push_depth.as_ref().expect("a push depth").value,
        IntOrWord::Int(_)
    ));
    assert!(matches!(
        tail.retain_depth.as_ref().expect("a retain depth").value,
        IntOrWord::Int(_)
    ));
    assert!(tail.noise.is_none(), "the corpus states no noise policy");

    let echo = surface.insts[1].body.as_ref().expect("a body");
    assert!(matches!(&echo.bindings[0], Binding::Both(io) if io.target.is_some()));
    assert!(matches!(&echo.bindings[1], Binding::Outof(_)));
}

/// Arguments and a body are alternatives in practice: one names a
/// parameterized class, the other configures an instance.
#[test]
fn an_instantiation_takes_arguments_or_a_body() {
    let file = statements();
    let instances: Vec<_> = file.instantiations().collect();
    assert_eq!(instances.len(), 6);

    let parameterized = &instances[0];
    assert_eq!(parameterized.handle.value(), "alice_pa");
    assert_eq!(parameterized.cls.head.value(), "PersonalAssistant");
    assert_eq!(
        parameterized.args.as_ref().expect("arguments").args.len(),
        3
    );
    assert!(parameterized.body.is_none());
    assert!(parameterized.semi);

    let configured = &instances[2];
    assert!(configured.args.is_none());
    let body = configured.body.as_ref().expect("a body");
    assert_eq!(body.bindings.len(), 2);
    assert!(
        body.attrs.get("slug").is_some(),
        "an instance body's attrs stay a map until the class is known"
    );
    assert!(!configured.semi, "a block-ended statement takes no `;`");

    // A stamp under a principal with no ceiling of its own: the clause reads,
    // and the absent body is still absent.
    let exactly = &instances[4];
    assert_eq!(exactly.handle.value(), "alice_bench");
    assert_eq!(
        exactly.under.as_ref().expect("a clause").head.value(),
        "ui_readonly"
    );
    assert!(exactly.body.is_none());

    // A stamp under a principal that narrows it: the clause and the ceiling
    // together, which is what the two positions have to admit at once.
    let narrowed = &instances[5];
    assert_eq!(
        narrowed.under.as_ref().expect("a clause").head.value(),
        "ui"
    );
    let ceiling = narrowed.body.as_ref().expect("a ceiling");
    assert!(ceiling.value().attrs.get("grants").is_some());
    assert_eq!(ceiling.value().acls.len(), 1);
    assert!(ceiling.value().bindings.is_empty());
}

/// Port names are the component's own, so a port named after a binding keyword
/// has to read: `in in <- …`. Nothing in the grammar reserves the direction
/// words, and a wire-facing port name is not the DSL's to rename.
#[test]
fn a_port_may_be_named_after_its_direction_keyword() {
    let file = statements();
    let class = file
        .components()
        .find(|class| class.name.value() == "Reserved")
        .expect("the corpus declares the class");
    let names: Vec<&str> = class
        .ports
        .iter()
        .map(|port| port.name.value().as_str())
        .collect();
    assert_eq!(names, ["in", "out", "optional"]);
    assert_eq!(class.ports[0].dir.value(), &PortDir::Into);
    assert_eq!(class.ports[1].dir.value(), &PortDir::Outof);
    // The declaration keyword is no more reserved than the binding ones: the
    // third port is named `optional` and is itself optional.
    assert!(!class.ports[1].optional);
    assert!(class.ports[2].optional);
    assert_eq!(class.ports[2].dir.value(), &PortDir::Both);

    let instance = file
        .instantiations()
        .find(|inst| inst.handle.value() == "reserved_demo")
        .expect("the corpus instantiates it");
    let body = instance.body.as_ref().expect("a body");
    let Binding::Into(inbound) = &body.bindings[0] else {
        panic!("the first binding faces in");
    };
    assert_eq!(inbound.port.value(), "in");
    let Binding::Outof(outbound) = &body.bindings[1] else {
        panic!("the second binding faces out");
    };
    assert_eq!(outbound.port.value(), "out");
}

/// The plane is a word of the statement, the matchers are its scope.
#[test]
fn acl_and_grant_statements_name_a_plane_and_a_scope() {
    let file = statements();
    let acl = file.acls().next().expect("a top-level acl");
    assert_eq!(acl.plane.value(), "subscribe");
    assert_eq!(acl.matchers.items.len(), 1);
    assert_eq!(acl.matchers.items[0].kind.value(), "prefix");

    let grant = file.grants().next().expect("a top-level grant");
    assert_eq!(grant.principal.head.value(), "alice_pa");
    assert_eq!(grant.plane.value(), "publish");
    assert_eq!(grant.m.kind.value(), "exact");
}

/// A webhook's sub-blocks ride the generic section rule: three of them, held
/// un-walked until their kindword is read.
#[test]
fn a_webhook_holds_its_sub_blocks_as_sections() {
    let file = statements();
    let webhook = file
        .webhooks()
        .next()
        .expect("the corpus declares a webhook");
    assert_eq!(webhook.blocks.len(), 3);
    assert!(webhook.attrs.mount.is_some());
    assert!(webhook.attrs.description.is_some());
    assert!(webhook.attrs.urgency.is_none());
}

/// Class names refuse consecutive uppercase at the definition site: the
/// terminal matches only the prefix, and the declaration fails on the residue.
///
/// At top level the failure lands in the generic `section` fallback rather than
/// in a syntax error — `component HTTPProxy { … }` is a section whose kindword
/// is `component`, which the resolver refuses. Where no fallback exists, as in a
/// parameter type, the refusal is the parse error itself.
#[test]
fn a_class_name_refuses_consecutive_uppercase() {
    let refused = parse_str("component HTTPProxy {\n}\n", "t.brenn")
        .expect("the section fallback catches it");
    assert!(
        matches!(refused.items[0].value(), Item::Section(_)),
        "the declaration did not match; spell it HttpProxy"
    );

    for accepted in [
        "component HttpProxy {\n    abi = processor; requires = [];\n}\n",
        "component A {\n    abi = processor; requires = [];\n}\n",
        "component HttpA {\n    abi = processor; requires = [];\n}\n",
    ] {
        let file = parse_str(accepted, "t.brenn").expect("a parse");
        assert!(
            matches!(file.items[0].value(), Item::Component(_)),
            "{accepted:?} is a component declaration"
        );
    }

    parse_str("assembly Deskbar(slug: HTTPProxy) {\n}\n", "t.brenn")
        .expect_err("a parameter type has no fallback to fall into");
    parse_str("assembly Deskbar(slug: String) {\n}\n", "t.brenn").expect("the CamelCase spelling");
}

/// A path's segments admit no whitespace. That is the rule's own shape, and it
/// is what lets a statement require whitespace after a path.
#[test]
fn a_path_takes_no_whitespace_around_its_separators() {
    parse_str("const a = alice.desk;\n", "t.brenn").expect("a dotted path");
    parse_str("const a = alice . desk;\n", "t.brenn").expect_err("no spaces inside a path");
}

/// The value vocabulary is one rule, so a matcher in an `acl` list and a
/// matcher in a value position are the same shape.
#[test]
fn an_acl_matcher_may_carry_an_attribute_tail() {
    let file = parse_str(
        "acl subscribe [prefix \"brenn:alice.\" { push_depth = 4 }];\n",
        "t.brenn",
    )
    .expect("a matcher with a tail");
    let Item::Acl(acl) = file.items[0].value() else {
        panic!("an acl statement");
    };
    let tail = acl.matchers.items[0].tail.as_ref().expect("a tail");
    assert!(matches!(
        tail.entries.get("push_depth").map(|value| value.value()),
        Some(Value::Int(_))
    ));
}

/// A duplicate key in an entity body is a positioned error, not a syntax error,
/// and it cites the entry that already claimed the key.
#[test]
fn a_duplicate_key_in_an_entity_body_is_refused() {
    let error = parse_str(
        "component Alice {\n  abi = processor; requires = [];\n  abi = processor; requires = [];\n}\n",
        "t.brenn",
    )
    .expect_err("the second `abi` has no home");
    assert!(
        error.message.contains("duplicate"),
        "the refusal names what it is: {error}"
    );
    assert_eq!(error.line_col(), Some((3, 3)));

    let [(note, first)] = &error.related[..] else {
        panic!("one related location: the first `abi`");
    };
    assert!(note.contains("previously defined"), "{note}");
    let position = first.line_col_inner().expect("the first entry is located");
    assert_eq!((position.line + 1, position.col + 1), (2, 3));
}

/// Round trip: the canonical form of the corpus deserializes to the same model
/// the source did. Spans differ and do not take part in equality.
///
/// A declaration holding a `Raw` subtree cannot be compared whole — a held CST
/// node compares by its entire subtree, comments and layout included, and those
/// are exactly what formatting moves. Rather than drop those declarations, which
/// would aim the test away from the two richest forms in the language, each is
/// compared field by field: everything but the held nodes directly, and the held
/// nodes through the span-free typed form their kindword selects.
#[test]
fn formatting_preserves_the_statement_model() {
    fn without_held_nodes(file: &File) -> Vec<&Item> {
        file.items
            .iter()
            .map(|item| item.value())
            .filter(|item| !matches!(item, Item::Section(_) | Item::Agent(_) | Item::Webhook(_)))
            .collect()
    }

    fn agents_match(source: &AgentClass, canonical: &AgentClass) {
        assert_eq!(source.doc, canonical.doc);
        assert_eq!(source.name, canonical.name);
        assert_eq!(source.params, canonical.params);
        assert_eq!(source.attrs, canonical.attrs);
        assert_eq!(source.mounts, canonical.mounts);
        assert_eq!(source.mcps, canonical.mcps);
        assert_eq!(source.subs, canonical.subs);
        assert_eq!(source.acls, canonical.acls);
        assert_eq!(source.blocks.len(), canonical.blocks.len());
        for (source, canonical) in source.blocks.iter().zip(&canonical.blocks) {
            assert_eq!(
                agent_block(source).expect("a legal kindword"),
                agent_block(canonical).expect("a legal kindword"),
            );
        }
    }

    fn webhooks_match(source: &WebhookDef, canonical: &WebhookDef) {
        assert_eq!(source.doc, canonical.doc);
        assert_eq!(source.name, canonical.name);
        assert_eq!(source.attrs, canonical.attrs);
        assert_eq!(source.blocks.len(), canonical.blocks.len());
        for (source, canonical) in source.blocks.iter().zip(&canonical.blocks) {
            assert_eq!(
                webhook_block(source).expect("a legal kindword"),
                webhook_block(canonical).expect("a legal kindword"),
            );
        }
    }

    let source = statements();
    let canonical = corpus_file("statements.canonical.brenn");
    assert_eq!(source.items.len(), canonical.items.len());
    assert_eq!(without_held_nodes(&source), without_held_nodes(&canonical));

    assert_eq!(source.agents().count(), canonical.agents().count());
    for (source, canonical) in source.agents().zip(canonical.agents()) {
        agents_match(source, canonical);
    }
    assert_eq!(source.webhooks().count(), canonical.webhooks().count());
    for (source, canonical) in source.webhooks().zip(canonical.webhooks()) {
        webhooks_match(source, canonical);
    }
}

/// A `///` comment spanning several lines is one comment wherever it is
/// written. Every declaration inside an assembly or a surface body is indented,
/// so this is the only form a packaged module's author can write a paragraph in.
#[test]
fn a_multi_line_doc_comment_on_an_indented_declaration_is_one_comment() {
    let file = statements();
    let assembly = file.assemblies().next().expect("the corpus assembly");

    // A blank line between the doc comment and its declaration does not detach
    // it: the break rule swallows the gap, so the comment is still the one that
    // precedes the channel.
    let messages = assembly.channels().next().expect("the first channel");
    let ChannelDef::Decl(messages) = messages else {
        panic!("the corpus declares it with a handle");
    };
    let doc = messages
        .doc
        .as_ref()
        .expect("a doc comment across a blank line still attaches");
    let lines: Vec<&str> = doc
        .lines
        .iter()
        .map(|l| l.content.value().as_str())
        .collect();
    assert_eq!(
        lines,
        vec![
            " A doc comment separated from the declaration it attaches to by a blank",
            " line. The gap goes the way the gaps between doc lines go.",
        ],
    );

    let acks = assembly.channels().nth(1).expect("the second channel");
    let ChannelDef::Decl(acks) = acks else {
        panic!("the corpus declares it with a handle");
    };
    let doc = acks.doc.as_ref().expect("a doc comment");
    let lines: Vec<&str> = doc
        .lines
        .iter()
        .map(|l| l.content.value().as_str())
        .collect();
    assert_eq!(
        lines,
        vec![
            " A multi-line doc comment on an indented declaration: every line after",
            " the first carries the body's indentation, and the lines stay one comment.",
            "",
            " A paragraph break inside one is an empty `///` line.",
        ],
        "the indentation before each `///` is not text, and the lines are one comment",
    );

    // A blank line between two `///` lines does not end the comment and is not
    // a line of it.
    let counter = assembly
        .instantiations()
        .last()
        .expect("the assembly's top-level instantiation");
    let doc = counter.doc.as_ref().expect("a doc comment");
    let lines: Vec<&str> = doc
        .lines
        .iter()
        .map(|l| l.content.value().as_str())
        .collect();
    assert_eq!(
        lines,
        vec![
            " A doc comment written with a blank line between two of its lines.",
            " The blank line is not text and does not survive formatting.",
        ],
    );
}

/// What sits between two `///` lines is whitespace and nothing else: a `//`
/// comment inside a doc comment has no meaning to give it and no place to
/// render, so it ends the doc and the `///` after it is a syntax error.
#[test]
fn a_line_comment_between_two_doc_lines_is_refused() {
    let error = parse_str(
        "assembly A(slug: String) {\n\
         \x20 /// first line\n\
         \x20 // a note\n\
         \x20 /// second line\n\
         \x20 link relay;\n\
         }\n",
        "t.brenn",
    )
    .expect_err("a `//` line does not join a doc comment");
    let rendered = error.to_string();
    // Both halves, because either alone would pass on the wrong failure: the
    // position says the parse stopped at the `///` after the note rather than
    // anywhere else, and the named rule says the note was still being read as a
    // line comment when it did — which is what "the `//` ended the doc" means.
    assert!(
        rendered.contains("line 4"),
        "the refusal points at the `///` that follows the note: {rendered}",
    );
    assert!(
        rendered.contains("line_comment"),
        "the note is still an unterminated line comment there: {rendered}",
    );
}
