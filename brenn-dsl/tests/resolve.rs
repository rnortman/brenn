//! The index and constant passes, through the I/O-free core.
//!
//! `resolve_files` takes modules already parsed, so a whole tree is spelled
//! inline here and only the tree-on-disk cases go through `compile`.

mod support;

use brenn_dsl::model::IntOrWord;
use brenn_dsl::resolved::{
    ChanId, MatcherKind, RCall, RChanRef, RMatcherVal, RMcp, RTail, RValue, ResolvedConfig,
};
use fltk_cst_core::Span;
use fltk_serde_core::Spanned;
use support::{
    PACKAGED, at, compile, compile_tree, durable, messages, mounts_refusals, packaged, refusal,
    refusal_tree, refusals, refusals_tree, resolve_errors, resolved, resolved_mounts,
    resolved_tree,
};

// ── constants ────────────────────────────────────────────────────────────────

#[test]
fn every_legal_escape_decodes() {
    compile("const text = \"a\\\\b\\\"c\\nd\\te\\rf\\0g\";\n").expect("the whole escape set");
}

#[test]
fn an_unknown_escape_names_the_set() {
    assert_eq!(
        refusal("const text = \"a\\qb\";\n"),
        "unknown escape `\\q`; known: \\\\ \\\" \\n \\t \\r \\0"
    );
}

#[test]
fn a_raw_string_has_no_escapes_to_decode() {
    compile("const text = \"\"\"a\\qb\"\"\";\n").expect("raw content is the value");
}

#[test]
fn a_constant_is_a_literal() {
    assert_eq!(
        refusal("const skin = \"bench\";\nconst other = skin;\n"),
        "a constant is a literal; a reference is not one"
    );
    assert_eq!(
        refusal("const host = f\"{skin}.example.com\";\n"),
        "a constant is a literal; an f-string is not one"
    );
}

#[test]
fn the_leaves_only_rule_reaches_all_the_way_down() {
    assert_eq!(
        refusal("const nested = [1, { inner = [2, skin] }];\n"),
        "a constant is a literal; a reference is not one",
        "a reference three levels down is still a reference"
    );
}

#[test]
fn a_parameter_default_is_a_literal_too() {
    assert_eq!(
        refusal("const skin = \"bench\";\nagent Pa(look: String = skin) {\n}\n"),
        "a parameter default is a literal; a reference is not one"
    );
}

// ── the file's own scope ─────────────────────────────────────────────────────

#[test]
fn a_name_declared_twice_cites_both_declarations() {
    let source = concat!(
        "const skin = \"bench\";\n",
        "surface skin {\n",
        "    grants = [subscribe];\n",
        "    new shell: Shell { chrome = true; grants = []; }\n",
        "}\n",
        "component Shell { abi = processor; requires = []; }\n",
    );
    let errors = compile(source).expect_err("two declarations, one name");
    assert_eq!(errors[0].message, "`skin` is declared twice in this file");
    assert_eq!(errors[0].related.len(), 1);
    assert_eq!(errors[0].line_col(), Some((2, 9)));
    assert_eq!(
        errors[0].related[0].1.line_col_inner().map(|p| p.line + 1),
        Some(1)
    );
}

#[test]
fn a_channel_tuning_block_declares_no_name() {
    compile("channel at prefix \"mqtt:broker:alice/\" {\n    push_depth = 4;\n}\n\nchannel at prefix \"mqtt:broker:bob/\" {\n    push_depth = 4;\n}\n")
        .expect("two tunings are not two declarations of one name");
}

// ── imports ──────────────────────────────────────────────────────────────────

#[test]
fn a_named_import_brings_one_name_in() {
    compile_tree(&[
        (
            "",
            "use shared::Deskbar;\n\nnew alice_desk: Deskbar(slug = \"alice-desk\");\n",
        ),
        ("shared", "assembly Deskbar(slug: String) {\n}\n"),
    ])
    .expect("the import");
}

#[test]
fn a_glob_import_brings_every_local_name_in() {
    compile_tree(&[
        ("", "use shared::*;\n"),
        (
            "shared",
            "const skin = \"bench\";\n\nassembly Deskbar(slug: String) {\n}\n",
        ),
    ])
    .expect("both names");
}

#[test]
fn an_import_of_a_name_a_module_does_not_declare_says_so() {
    let errors = compile_tree(&[
        ("", "use shared::Deskbar;\n"),
        ("shared", "const skin = \"bench\";\n"),
    ])
    .expect_err("no such item");
    assert_eq!(errors[0].message, "module `shared` declares no `Deskbar`");
}

#[test]
fn an_import_colliding_with_a_local_name_cites_the_declaration() {
    let errors = compile_tree(&[
        ("", "use shared::skin;\n\nconst skin = \"slab\";\n"),
        ("shared", "const skin = \"bench\";\n"),
    ])
    .expect_err("nothing shadows");
    assert_eq!(
        errors[0].message,
        "importing `skin` collides with a declaration in this file"
    );
    assert_eq!(errors[0].related.len(), 1);
}

#[test]
fn a_glob_does_not_re_export_what_it_imported() {
    let errors = compile_tree(&[
        ("", "use middle::skin;\n"),
        ("middle", "use leaf::*;\n"),
        ("leaf", "const skin = \"bench\";\n"),
    ])
    .expect_err("an import is not a declaration");
    assert_eq!(errors[0].message, "module `middle` declares no `skin`");
}

#[test]
fn a_use_names_an_item() {
    assert_eq!(
        refusal("use shared;\n"),
        "a `use` names an item: `use module::Item;`, or `use module::*;` for all of them"
    );
}

#[test]
fn a_module_path_is_written_with_colons() {
    assert_eq!(
        refusal("use shared.Deskbar;\n"),
        "a module path is written with `::`, not `.`"
    );
}

// ── class parameters ─────────────────────────────────────────────────────────

#[test]
fn a_parameter_declared_twice_cites_the_first() {
    let errors = compile("assembly Deskbar(slug: String, slug: String) {\n}\n")
        .expect_err("one name, two parameters");
    assert_eq!(errors[0].message, "parameter `slug` is declared twice");
    assert_eq!(errors[0].related.len(), 1);
}

#[test]
fn a_parameter_colliding_with_a_top_level_name_is_refused_at_the_parameter() {
    let errors = compile("const skin = \"bench\";\n\nassembly Deskbar(skin: String) {\n}\n")
        .expect_err("nothing shadows");
    assert_eq!(
        errors[0].message,
        "parameter `skin` collides with a constant of the same name; nothing shadows here"
    );
    assert_eq!(
        errors[0].line_col(),
        Some((3, 18)),
        "the definition site, so adding a declaration cannot silently change a body"
    );
}

#[test]
fn a_parameter_type_the_language_does_not_have_names_the_ones_it_does() {
    assert_eq!(
        refusal("assembly Deskbar(driver: Widget) {\n}\n"),
        "`Widget` is not a parameter type; expected one of String, Int, Bool, Table, Channel, \
         Agent, Repo, Principal"
    );
}

#[test]
fn every_parameter_type_the_language_has_is_accepted() {
    compile(
        "assembly Deskbar(a: String, b: Int, c: Bool, d: Table, e: Channel, f: Agent, \
         g: Repo, h: Principal) {\n}\n",
    )
    .expect("the whole set");
}

// ── accumulation ─────────────────────────────────────────────────────────────

#[test]
fn independent_errors_are_all_reported() {
    let messages = refusals(
        "const skin = \"bench\";\nconst skin = \"slab\";\n\nassembly Deskbar(driver: Widget) {\n}\n",
    );
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert!(messages.iter().any(|m| m.contains("declared twice")));
    assert!(messages.iter().any(|m| m.contains("not a parameter type")));
}

// ── entities ─────────────────────────────────────────────────────────────────

#[test]
fn a_channel_carries_its_address_and_its_tuning() {
    let config = resolved(concat!(
        "const desk = \"alice-desk\";\n",
        "channel messages_p1 at f\"brenn:{desk}.in.p1.messages\" {\n",
        "    description = \"Panel one.\";\n",
        "}\n",
    ));
    assert_eq!(config.channels.len(), 1);
    let channel = &config.channels[0];
    assert_eq!(channel.handle.dotted(), "messages_p1");
    assert_eq!(channel.address.value(), "brenn:alice-desk.in.p1.messages");
    let description = channel.attrs.description.as_ref().expect("the description");
    assert_eq!(
        description.value.value(),
        &RValue::Str("Panel one.".to_string())
    );
}

#[test]
fn a_channel_with_no_body_carries_no_tuning() {
    let config = resolved("channel acks at \"ephemeral:alice-desk.acks\";\n");
    assert_eq!(config.channels.len(), 1);
    assert!(config.channels[0].attrs.push_depth.is_none());
}

#[test]
fn a_tuning_block_is_not_a_channel() {
    let config = resolved(concat!(
        "channel at prefix \"mqtt:broker:alice/\" {\n",
        "    push_depth = 4;\n",
        "}\n",
    ));
    assert!(config.channels.is_empty(), "a tuning declares no handle");
    assert_eq!(config.tunings.len(), 1);
    assert!(config.tunings[0].is_prefix);
}

#[test]
fn an_address_with_no_scheme_names_the_schemes() {
    assert_eq!(
        refusal("channel messages at \"alice-desk.messages\";\n"),
        "address `alice-desk.messages` names no scheme; expected one of \
         brenn:, ephemeral:, local:, webhook:, mqtt:"
    );
}

#[test]
fn the_runtime_internal_push_scheme_is_not_spellable() {
    // `pwa_push:` is a scheme the runtime knows and the language does not: an
    // address leading with it takes the same path as any unrecognized prefix,
    // and the schemes it is offered are the spellable ones.
    assert_eq!(
        refusal("channel alerts at \"pwa_push:alerts\";\n"),
        "address `pwa_push:alerts` names no scheme; expected one of \
         brenn:, ephemeral:, local:, webhook:, mqtt:"
    );
}

#[test]
fn the_push_scheme_is_not_spellable_in_a_pin_either() {
    // Every statement form that carries a literal address asks the same
    // question, and the `unreachable!` arms downstream rest on all of them
    // asking it: a pin key naming `pwa_push:` is refused here, not derived.
    assert_eq!(
        refusal(
            "uuid_pins {\n    \"pwa_push:alerts\" = \
             \"11111111-2222-5333-8444-555555555555\";\n}\n"
        ),
        "address `pwa_push:alerts` names no scheme; expected one of \
         brenn:, ephemeral:, local:, webhook:, mqtt:"
    );
}

#[test]
fn the_push_scheme_is_not_spellable_as_a_binding_target_either() {
    assert_eq!(
        refusal(concat!(
            packaged!(),
            "component Sink {\n    abi = processor; requires = [];\n    out events;\n}\n",
            packaged!(),
            "new alice_sink: Sink {\n",
            "    out events -> \"pwa_push:alerts\";\n",
            "}\n",
        )),
        "address `pwa_push:alerts` names no scheme; expected one of \
         brenn:, ephemeral:, local:, webhook:, mqtt:"
    );
}

#[test]
fn an_empty_address_is_still_positioned() {
    let source = "const skin = \"bench\";\nchannel messages at \"\";\n";
    let errors = compile(source).expect_err("an empty address names no scheme");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].line_col(), Some((2, 21)));
}

#[test]
fn a_scheme_and_nothing_else_is_not_an_address() {
    assert_eq!(
        refusal("channel messages at \"brenn:\";\n"),
        "`brenn:` is a scheme and nothing else; an address names something under it"
    );
}

#[test]
fn an_exact_matcher_resolves_to_the_channel_it_names() {
    let config = resolved(concat!(
        "channel utterance at \"brenn:alice-pod.out.utterance\";\n",
        "remote bob_pod {\n",
        "    token_file = \"/home/alice/.secrets/bob-pod.token\";\n",
        "    grants = [subscribe];\n",
        "    acl subscribe [exact utterance];\n",
        "}\n",
    ));
    let acl = &config.remotes[0].acls[0];
    assert_eq!(acl.plane.value(), "subscribe");
    assert_eq!(acl.matchers[0].val.value(), &RMatcherVal::Chan(ChanId(0)));
}

#[test]
fn a_matcher_naming_something_that_is_not_a_channel_says_what_it_named() {
    assert_eq!(
        refusal(concat!(
            "repo notes { remote = \"git@example.com:alice/notes.git\"; }\n",
            "remote bob_pod {\n",
            "    token_file = \"/t\";\n",
            "    grants = [subscribe];\n",
            "    acl subscribe [exact notes];\n",
            "}\n",
        )),
        "`notes` names a repo, not a channel"
    );
}

#[test]
fn a_top_level_acl_is_refused_with_the_form_that_works() {
    assert_eq!(
        refusal("acl subscribe [prefix \"brenn:alice-desk.\"];\n"),
        "an acl statement needs an enclosing entity body (surface, agent, remote, \
         or a new instance); at top level, grant authority to a named running \
         entity with `grant`"
    );
}

#[test]
fn a_grant_carries_the_principal_it_names() {
    let config = resolved(concat!(
        "remote bob_pod {\n",
        "    token_file = \"/t\";\n",
        "    grants = [subscribe];\n",
        "}\n",
        "grant bob_pod subscribe prefix \"brenn:alice-desk.\";\n",
    ));
    let grant = &config.grants[0];
    assert_eq!(grant.target.dotted(), "bob_pod");
    assert_eq!(grant.plane.value(), "subscribe");
    assert_eq!(grant.m.kind.value(), &MatcherKind::Prefix);
}

#[test]
fn a_remote_slug_defaults_to_its_handle() {
    let config = resolved(concat!(
        "remote bob_pod {\n",
        "    token_file = \"/t\";\n",
        "    grants = [subscribe];\n",
        "}\n",
    ));
    assert_eq!(config.remotes[0].slug.value(), "bob_pod");
}

#[test]
fn a_webhook_takes_the_slug_it_states() {
    let config = resolved(concat!(
        "webhook push_alice {\n",
        "    slug = \"push-alice\";\n",
        "    mount = \"/webhooks/push-alice\";\n",
        "    signature { scheme = bearer-token; header = \"authorization\"; }\n",
        "}\n",
    ));
    let webhook = &config.webhooks[0];
    assert_eq!(webhook.handle.dotted(), "push_alice");
    assert_eq!(webhook.slug.value(), "push-alice");
}

#[test]
fn a_sections_own_vocabulary_still_refuses_an_unknown_key() {
    assert!(
        refusal(concat!(
            "alerting {\n",
            "    max_alerts = 10;\n",
            "    window_secs = 600;\n",
            "    ntfy { host = \"ntfy.example.com\"; }\n",
            "}\n",
        ))
        .contains("host"),
    );
}

#[test]
fn a_webhook_block_the_body_does_not_admit_is_refused() {
    assert!(
        refusal(concat!(
            "webhook push_alice {\n",
            "    replay { store_path = \"/home/alice/state/replay.db\"; }\n",
            "}\n",
        ))
        .starts_with("`replay` is not a block a webhook body admits"),
    );
}

#[test]
fn the_named_definitions_resolve_their_bodies() {
    let config = resolved(concat!(
        "const kb = \"/home/alice/kb\";\n",
        "repo notes { remote = \"git@example.com:alice/notes.git\"; }\n",
        "mqtt_client broker { url = \"mqtts://broker.example.com:8883\"; }\n",
        "mcp_server tools { command = \"tools\"; env = { TOOLS_ROOT = kb }; }\n",
    ));
    assert_eq!(config.repos[0].handle.dotted(), "notes");
    assert_eq!(config.mqtt_clients[0].handle.dotted(), "broker");
    let env = &config.mcp_servers[0].attrs.env.as_ref().expect("env").value;
    assert_eq!(
        env.value(),
        &RValue::Table(vec![(
            "TOOLS_ROOT".to_string(),
            Spanned::new(RValue::Str("/home/alice/kb".to_string()), Span::unknown()),
        )])
    );
}

#[test]
fn a_uuid_pin_carries_the_address_it_pins() {
    let config = resolved(concat!(
        "uuid_pins {\n",
        "    \"brenn:alice-desk.in.p1.messages\" = \"0191f0c4-1b2a-7c3d-8e4f-5a6b7c8d9e0f\";\n",
        "}\n",
    ));
    assert_eq!(
        config.uuid_pins[0].address.value(),
        "brenn:alice-desk.in.p1.messages"
    );
}

#[test]
fn an_unknown_section_key_is_refused_at_the_key() {
    assert!(
        refusal(concat!(
            "server {\n",
            "    public_url = \"https://brenn.example.com\";\n",
            "    bind = \"127.0.0.1:3000\";\n",
            "}\n",
        ))
        .contains("bind"),
    );
}

// ── qualified references ─────────────────────────────────────────────────────

#[test]
fn a_qualified_reference_reads_another_modules_declaration() {
    let config = resolved_tree(&[
        ("", "channel status at f\"brenn:{shared::skin}.status\";\n"),
        ("shared", "const skin = \"bench\";\n"),
    ]);
    assert_eq!(config.channels[0].address.value(), "brenn:bench.status");
}

#[test]
fn a_qualified_reference_to_a_name_a_module_lacks_says_which_module() {
    assert_eq!(
        refusal_tree(&[
            ("", "channel status at f\"brenn:{shared::skin}.status\";\n"),
            ("shared", "const host = \"example.com\";\n"),
        ]),
        "`skin` is not declared in module `shared`"
    );
}

#[test]
fn a_qualified_reference_through_a_module_that_is_not_there_says_so() {
    assert_eq!(
        refusal_tree(&[("", "channel status at f\"brenn:{wiring::skin}.status\";\n")]),
        "no module `wiring`"
    );
}

#[test]
fn a_module_segment_cannot_follow_an_instance_segment() {
    assert_eq!(
        refusal_tree(&[
            (
                "",
                "channel status at f\"brenn:{shared::defaults.inner::skin}.status\";\n"
            ),
            ("shared", "const defaults = { inner = 1 };\n"),
        ]),
        "a `::` module segment cannot follow a `.` segment"
    );
}

// ── channels: ids, and what a lookup can fail on ─────────────────────────────

#[test]
fn a_channels_id_is_its_position_among_the_channels() {
    let config = resolved(concat!(
        "channel first at \"brenn:alice-desk.first\";\n",
        "channel second at \"brenn:alice-desk.second\";\n",
        "remote bob_pod {\n",
        "    token_file = \"/t\";\n",
        "    grants = [subscribe];\n",
        "    acl subscribe [exact second];\n",
        "}\n",
    ));
    assert_eq!(config.channels.len(), 2);
    assert_eq!(config.channels[1].handle.dotted(), "second");
    let matcher = &config.remotes[0].acls[0].matchers[0];
    assert_eq!(matcher.val.value(), &RMatcherVal::Chan(ChanId(1)));
}

#[test]
fn a_matcher_naming_nothing_declared_says_the_name_is_not_declared() {
    assert_eq!(
        refusal(concat!(
            "remote bob_pod {\n",
            "    token_file = \"/t\";\n",
            "    grants = [subscribe];\n",
            "    acl subscribe [exact utterance];\n",
            "}\n",
        )),
        "`utterance` is not declared in this file"
    );
}

#[test]
fn a_matcher_naming_a_channel_whose_address_was_refused_says_both() {
    let messages = refusals(concat!(
        "channel utterance at \"alice-pod.out.utterance\";\n",
        "remote bob_pod {\n",
        "    token_file = \"/t\";\n",
        "    grants = [subscribe];\n",
        "    acl subscribe [exact utterance];\n",
        "}\n",
    ));
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert!(messages[0].starts_with("address `alice-pod.out.utterance`"));
    assert_eq!(
        messages[1],
        "channel `utterance` did not resolve to an address"
    );
}

#[test]
fn a_channel_body_that_is_refused_keeps_the_ids_of_the_channels_after_it() {
    let messages = refusals(concat!(
        "channel first at \"brenn:alice-desk.first\" {\n",
        "    description = nope;\n",
        "}\n",
        "channel second at \"brenn:alice-desk.second\";\n",
    ));
    assert_eq!(
        messages,
        ["`nope` is not declared in this file"],
        "the body's own error is the whole report; the id invariant holds"
    );
}

// ── identity, and the sections dispatch ──────────────────────────────────────

#[test]
fn a_slug_that_is_not_a_string_falls_back_to_the_handle() {
    assert_eq!(
        refusals(concat!(
            "webhook push_alice {\n",
            "    slug = 5;\n",
            "    mount = \"/webhooks/push-alice\";\n",
            "}\n",
        )),
        ["a slug is a string; this is an integer"]
    );
}

#[test]
fn an_observability_sub_block_is_checked_against_its_own_vocabulary() {
    assert!(
        refusal(concat!(
            "observability {\n",
            "    usage { session_gap_minutes = 30; nope = 1; }\n",
            "}\n",
        ))
        .contains("nope"),
    );
}

/// The grammar admits a section inside any section, and only `alerting` and
/// `observability` have a vocabulary for what they hold. Every other section
/// holds nothing, and that is checked here rather than at boot.
#[test]
fn a_sub_block_of_a_section_that_holds_none_is_refused() {
    assert_eq!(
        refusal(concat!(
            "container alice {\n",
            "    image = \"example.com/alice:latest\";\n",
            "    home_dir = \"/home/alice\";\n",
            "    anything { whatever = 1; }\n",
            "}\n",
        )),
        "the `container` block holds no sub-blocks, so `anything` has no meaning here"
    );
}

/// A kindword the parent's sub-block vocabulary knows, under a parent that has
/// none: `usage` is `observability`'s, and a `server` holds nothing at all.
#[test]
fn a_known_sub_block_kindword_under_the_wrong_parent_is_refused() {
    assert_eq!(
        refusal(concat!(
            "server {\n",
            "    public_url = \"https://brenn.example.com\";\n",
            "    usage { session_gap_minutes = 30; }\n",
            "}\n",
        )),
        "the `server` block holds no sub-blocks, so `usage` has no meaning here"
    );
}

/// Nesting one level deeper than the vocabulary goes: `ntfy` is a sub-block,
/// and a sub-block of it is refused at the same check.
#[test]
fn a_section_nested_inside_a_sub_block_is_refused() {
    assert_eq!(
        refusal(concat!(
            "alerting {\n",
            "    max_alerts = 5;\n",
            "    window_secs = 60;\n",
            "    ntfy {\n",
            "        url = \"https://ntfy.example.com/alice\";\n",
            "        mail { to = \"alice@example.com\"; }\n",
            "    }\n",
            "}\n",
        )),
        "the `ntfy` block holds no sub-blocks, so `mail` has no meaning here"
    );
}

// ── section multiplicity ─────────────────────────────────────────────────────
//
// At most one unnamed section per kindword, at most one named section per
// (kindword, name), counted over the written document.

/// The refusal cites both sites, because which of the two is the mistake is the
/// reader's to decide.
#[test]
fn a_second_section_of_one_kindword_is_refused_at_both() {
    let errors = compile(concat!(
        "server { public_url = \"https://brenn.example.com\"; }\n",
        "server { public_url = \"https://brenn.example.org\"; }\n",
    ))
    .expect_err("two `server` sections");
    assert_eq!(errors.len(), 1, "{:?}", errors);
    assert_eq!(
        errors[0].message,
        "a document states `server` once, and this is the second"
    );
    assert_eq!(errors[0].related.len(), 1, "{}", errors[0].render());
    assert_eq!(errors[0].related[0].0, "first stated here");
    // Which site is which is the whole value of this diagnostic: the editor
    // opens on the second occurrence, and the first is what "first stated here"
    // points at. Swapping the two would read as an instruction to delete the
    // line to keep.
    assert_eq!(errors[0].line_col(), Some((2, 1)));
    assert_eq!(
        errors[0].related[0].1.line_col_inner().map(|p| p.line + 1),
        Some(1)
    );
}

/// The walk is flat across every file of a document, so two files stating one
/// section state it twice.
#[test]
fn a_section_duplicated_across_an_import_is_refused() {
    assert_eq!(
        refusal_tree(&[
            (
                "",
                "use wiring::*;\nserver { public_url = \"https://brenn.example.com\"; }\n"
            ),
            (
                "wiring",
                "server { public_url = \"https://brenn.example.org\"; }\n"
            ),
        ]),
        "a document states `server` once, and this is the second"
    );
}

/// A named section is one per name: two containers with different names are not
/// a duplicate, and two of one name are.
#[test]
fn a_named_section_is_one_per_name() {
    resolved(concat!(
        "container alice { image = \"example.com/cc:latest\"; home_dir = \"/home/alice\"; }\n",
        "container bob { image = \"example.com/cc:latest\"; home_dir = \"/home/bob\"; }\n",
    ));
    assert_eq!(
        refusal(concat!(
            "container alice { image = \"example.com/cc:latest\"; home_dir = \"/home/one\"; }\n",
            "container alice { image = \"example.com/cc:latest\"; home_dir = \"/home/two\"; }\n",
        )),
        "a document states `container alice` once, and this is the second"
    );
}

/// Sub-blocks are counted the same way, scoped to the parent that holds them.
#[test]
fn a_second_sub_block_of_one_kindword_is_refused() {
    assert_eq!(
        refusal(concat!(
            "alerting {\n",
            "    max_alerts = 5;\n",
            "    window_secs = 60;\n",
            "    ntfy { url = \"https://ntfy.example.com/alice-one\"; }\n",
            "    ntfy { url = \"https://ntfy.example.com/alice-two\"; }\n",
            "}\n",
        )),
        "a `alerting` section states `ntfy` once, and this is the second"
    );
}

/// The other parent that nests: both arms of the nesting list are exercised, so
/// dropping either from it fails a test rather than silently losing check-time
/// duplicate detection for that parent's sub-blocks.
#[test]
fn a_second_sub_block_under_the_other_nesting_parent_is_refused() {
    assert_eq!(
        refusal(concat!(
            "observability {\n",
            "    usage { session_gap_minutes = 30; }\n",
            "    usage { session_gap_minutes = 60; }\n",
            "}\n",
        )),
        "a `observability` section states `usage` once, and this is the second"
    );
}

/// An `api_key_provider` nests too: an account name is one per provider,
/// whatever user each block names, and two providers may each hold one.
#[test]
fn a_second_account_of_one_name_in_a_key_provider_is_refused() {
    let provider = |name: &str, accounts: &[(&str, &str)]| {
        let body: String = accounts
            .iter()
            .map(|(account, user)| {
                format!(
                    "    account {account} {{ user = \"{user}\"; key_file = \"/etc/brenn/{account}\"; }}\n"
                )
            })
            .collect();
        format!(
            "api_key_provider {name} {{\n    header = \"Authorization\";\n    \
             api_hosts = [\"https://api.example.com\"];\n{body}}}\n"
        )
    };
    resolved(&format!(
        "{}{}",
        provider("mail", &[("work", "alice")]),
        provider("files", &[("work", "alice")]),
    ));
    assert_eq!(
        refusal(&provider("mail", &[("work", "alice"), ("work", "bob")])),
        "a `api_key_provider` section states `account work` once, and this is the second"
    );
}

/// A kindword the context admits none of is not counted: saying `bogus` appears
/// twice would claim one `bogus` would have been fine, and would swallow the
/// dispatch's refusal for the second one.
#[test]
fn a_repeated_kindword_the_context_admits_none_of_is_refused_only_as_unknown() {
    let messages = refusals("bogus { }\nbogus { }\n");
    assert_eq!(messages.len(), 2, "{messages:?}");
    for message in &messages {
        assert!(
            message.starts_with("`bogus` is not a block a document admits"),
            "{messages:?}"
        );
    }
}

/// Counted where a section is encountered, not where one survives: the first
/// occupies its slot even though its own body was refused, so the operator gets
/// both verdicts in one compile instead of one per run.
#[test]
fn a_refused_section_still_occupies_its_slot() {
    let messages = refusals(concat!(
        "server { nope = 1; }\n",
        "server { public_url = \"https://brenn.example.com\"; }\n",
    ));
    assert_eq!(messages.len(), 2, "{messages:?}");
    // Both verdicts, in whichever order the passes run: which pass reports
    // first is not part of the rule.
    assert!(
        messages
            .iter()
            .any(|m| m == "a document states `server` once, and this is the second"),
        "{messages:?}"
    );
    assert!(messages.iter().any(|m| m.contains("nope")), "{messages:?}");
}

/// A parent that nests nothing says so and says nothing else: counting how
/// often a sub-block appears there would tell the operator that one of them
/// would have been fine.
#[test]
fn a_repeated_sub_block_under_a_parent_that_nests_nothing_is_refused_only_for_nesting() {
    let messages = refusals(concat!(
        "server {\n",
        "    public_url = \"https://brenn.example.com\";\n",
        "    ntfy { url = \"https://ntfy.example.com/alice-one\"; }\n",
        "    ntfy { url = \"https://ntfy.example.com/alice-two\"; }\n",
        "}\n",
    ));
    assert_eq!(
        messages,
        vec![
            "the `server` block holds no sub-blocks, so `ntfy` has no meaning here".to_string(),
            "the `server` block holds no sub-blocks, so `ntfy` has no meaning here".to_string(),
        ]
    );
}

/// A webhook's blocks are a section list too, counted the same way: which
/// scheme guards an endpoint must not be chosen by declaration order.
#[test]
fn a_second_webhook_block_of_one_kindword_is_refused() {
    assert_eq!(
        refusal(concat!(
            "webhook alice_inbox {\n",
            "    mount = \"/webhooks/alice-inbox\";\n",
            "    signature { scheme = bearer-token; header = \"authorization\"; }\n",
            "    signature { scheme = hmac-stripe; header = \"stripe-signature\"; }\n",
            "}\n",
        )),
        "webhook `alice_inbox` states `signature` once, and this is the second"
    );
}

/// A credential block is named, so it is one per id: two ids are two
/// credentials, and one id twice is refused.
#[test]
fn a_webhook_credential_block_is_one_per_id() {
    resolved(concat!(
        "webhook alice_inbox {\n",
        "    mount = \"/webhooks/alice-inbox\";\n",
        "    signature { scheme = bearer-token; header = \"authorization\"; }\n",
        "    token phone { secret_file = \"/home/alice/.secrets/phone.token\"; }\n",
        "    token desk { secret_file = \"/home/alice/.secrets/desk.token\"; }\n",
        "}\n",
    ));
    assert_eq!(
        refusal(concat!(
            "webhook alice_inbox {\n",
            "    mount = \"/webhooks/alice-inbox\";\n",
            "    signature { scheme = bearer-token; header = \"authorization\"; }\n",
            "    token phone { secret_file = \"/home/alice/.secrets/one.token\"; }\n",
            "    token phone { secret_file = \"/home/alice/.secrets/two.token\"; }\n",
            "}\n",
        )),
        "webhook `alice_inbox` states `token phone` once, and this is the second"
    );
}

/// An agent's hook blocks likewise: two `start_hooks` are two answers to one
/// question.
#[test]
fn a_second_hook_block_of_one_kindword_is_refused() {
    assert_eq!(
        refusal(concat!(
            "agent Assistant() {\n",
            "    start_hooks { host = [\"git fetch\"]; }\n",
            "    start_hooks { container = [\"pf rebuild\"]; }\n",
            "}\n",
            "new alice: Assistant();\n",
        )),
        "an agent states `start_hooks` once, and this is the second"
    );
}

#[test]
fn a_context_handoff_block_reaches_the_agent() {
    let config = resolved(concat!(
        "agent Assistant() {\n",
        "    context_handoff { target_tokens = 5000; }\n",
        "}\n",
        "new alice: Assistant();\n",
    ));
    let block = config.agents[0].context_handoff.as_ref().expect("a block");
    assert_eq!(block.kindword.value(), "context_handoff");
    let target = block.attrs.target_tokens.as_ref().expect("a target");
    assert_eq!(target.value.value(), &RValue::Int(5000));
    assert!(block.attrs.file.is_none());
}

#[test]
fn a_second_context_handoff_block_is_refused() {
    assert_eq!(
        refusal(concat!(
            "agent Assistant() {\n",
            "    context_handoff { file = \"a.facts\"; }\n",
            "    context_handoff { file = \"b.facts\"; }\n",
            "}\n",
            "new alice: Assistant();\n",
        )),
        "an agent states `context_handoff` once, and this is the second"
    );
}

/// The value a resolved block — a section or a webhook sub-block, which are one
/// type — carries under `key`.
fn attr<'s>(block: &'s brenn_dsl::resolved::RSection, key: &str) -> &'s RValue {
    block
        .attrs
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.value())
        .unwrap_or_else(|| panic!("the block carries `{key}`"))
}

#[test]
fn a_section_reaches_the_resolved_model_with_its_values_resolved() {
    let config = resolved(concat!(
        "const host = \"brenn.example.com\";\n",
        "server {\n",
        "    public_url = f\"https://{host}\";\n",
        "    trusted_proxy_hops = 1;\n",
        "}\n",
    ));
    let section = &config.sections[0];
    assert_eq!(section.kindword.value(), "server");
    assert_eq!(section.name, None);
    assert_eq!(
        attr(section, "public_url"),
        &RValue::Str("https://brenn.example.com".to_string())
    );
    assert_eq!(attr(section, "trusted_proxy_hops"), &RValue::Int(1));
}

#[test]
fn a_sections_token_context_crosses_as_the_word_it_was_written_as() {
    let config = resolved(concat!(
        "logging {\n",
        "    console_level = debug;\n",
        "    file_level = info;\n",
        "}\n",
    ));
    // `debug` is a word, not a reference: nothing declares it and resolving it
    // would refuse the document.
    let section = &config.sections[0];
    assert_eq!(attr(section, "console_level"), &RValue::Str("debug".into()));
    assert_eq!(attr(section, "file_level"), &RValue::Str("info".into()));
}

#[test]
fn a_named_section_carries_its_name() {
    let config = resolved(concat!(
        "container alice {\n",
        "    image = \"example.com/alice:latest\";\n",
        "    home_dir = \"/home/alice\";\n",
        "}\n",
    ));
    let section = &config.sections[0];
    assert_eq!(section.kindword.value(), "container");
    assert_eq!(
        section.name.as_ref().map(Spanned::value),
        Some(&"alice".to_string())
    );
}

#[test]
fn a_dispatched_sub_block_is_carried_under_its_parent() {
    let config = resolved(concat!(
        "alerting {\n",
        "    max_alerts = 10;\n",
        "    window_secs = 600;\n",
        "    ntfy { url = \"https://ntfy.example.com/alice-alerts\"; }\n",
        "}\n",
    ));
    let section = &config.sections[0];
    assert_eq!(attr(section, "max_alerts"), &RValue::Int(10));
    let sub = &section.subs[0];
    assert_eq!(sub.kindword.value(), "ntfy");
    assert_eq!(
        attr(sub, "url"),
        &RValue::Str("https://ntfy.example.com/alice-alerts".into())
    );
}

#[test]
fn every_unresolvable_value_in_a_typed_section_is_reported() {
    let errors = refusals(concat!(
        "server {\n",
        "    public_url = nowhere;\n",
        "    pid_file = elsewhere;\n",
        "}\n",
    ));
    // Both, in one report. The order is the vocabulary's, not the source's,
    // because that is the order the fields are carried in.
    assert_eq!(errors.len(), 2);
    assert!(
        errors.iter().any(|error| error.contains("nowhere")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|error| error.contains("elsewhere")),
        "{errors:?}"
    );
}

#[test]
fn a_refused_section_value_does_not_silence_its_sub_blocks() {
    let errors = refusals(concat!(
        "alerting {\n",
        "    max_alerts = nowhere;\n",
        "    window_secs = 600;\n",
        "    ntfy { url = elsewhere; }\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 2);
    assert!(
        errors.iter().any(|error| error.contains("nowhere")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|error| error.contains("elsewhere")),
        "{errors:?}"
    );
}

#[test]
fn a_webhook_carries_its_typed_sub_blocks() {
    let config = resolved(concat!(
        "const secrets = \"/home/alice/secrets\";\n",
        "webhook push_alice {\n",
        "    slug = \"push-alice\";\n",
        "    mount = \"/webhooks/push-alice\";\n",
        "    signature { scheme = bearer-token; header = \"authorization\"; }\n",
        "    token primary { secret_file = f\"{secrets}/push.token\"; }\n",
        "}\n",
    ));
    let blocks = &config.webhooks[0].blocks;
    assert_eq!(blocks[0].kindword.value(), "signature");
    // The scheme is a token context and stayed the word that was written.
    assert_eq!(
        attr(&blocks[0], "scheme"),
        &RValue::Str("bearer-token".into())
    );
    assert_eq!(
        attr(&blocks[0], "header"),
        &RValue::Str("authorization".into())
    );
    assert_eq!(blocks[1].kindword.value(), "token");
    assert_eq!(
        blocks[1].name.as_ref().map(Spanned::value),
        Some(&"primary".to_string())
    );
    assert_eq!(
        attr(&blocks[1], "secret_file"),
        &RValue::Str("/home/alice/secrets/push.token".into())
    );
}

#[test]
fn a_section_nested_in_a_webhook_sub_block_is_refused() {
    assert_eq!(
        refusal(concat!(
            "webhook push_alice {\n",
            "    slug = \"push-alice\";\n",
            "    mount = \"/webhooks/push-alice\";\n",
            "    signature { scheme = bearer-token; nested { header = \"x\"; } }\n",
            "}\n",
        )),
        "the `signature` block holds no sub-blocks, so `nested` has no meaning here"
    );
}

#[test]
fn a_section_nested_in_an_agent_hook_block_is_refused() {
    assert_eq!(
        refusal(concat!(
            "agent Assistant(slug: String) {\n",
            "    slug = slug;\n",
            "    start_hooks {\n",
            "        container = [\"tool rebuild\"];\n",
            "        nested { host = [\"x\"]; }\n",
            "    }\n",
            "}\n",
            "new alice_pa: Assistant(slug = \"alice-pa\");\n",
        )),
        "the `start_hooks` block holds no sub-blocks, so `nested` has no meaning here"
    );
}

#[test]
fn an_undeclared_name_in_a_section_value_is_still_refused() {
    assert!(
        refusal(concat!("server {\n", "    public_url = nowhere;\n", "}\n",)).contains("nowhere"),
    );
}

#[test]
fn a_constant_holding_a_matcher_over_an_f_string_is_not_a_leaf() {
    assert_eq!(
        refusal("const m = prefix f\"brenn:alice-desk.\";\n"),
        "a constant is a literal; an f-string is not one"
    );
}

// ── surfaces, instances and their classes ────────────────────────────────────

/// A component class, a surface, and one instance of the class in it.
fn surface_doc(class_body: &str, inst_body: &str) -> String {
    format!(
        concat!(
            "channel messages at \"brenn:alice-desk.in.messages\";\n",
            "component Panel {{\n{}}}\n",
            "surface alice_desk {{\n",
            "    grants = [subscribe];\n",
            "    new p1: Panel {{\n{}    }}\n",
            "    new shell: Shell {{ chrome = true; grants = []; }}\n",
            "}}\n",
            "component Shell {{ abi = processor; requires = []; }}\n",
        ),
        class_body, inst_body
    )
}

#[test]
fn a_surface_carries_its_components_and_their_bindings() {
    let config = resolved(&surface_doc(
        "    abi = processor; requires = [];\n    in messages;\n",
        "        chrome = \"bare\";\n        in messages <- messages { push_depth = 4; }\n",
    ));
    let surface = &config.surfaces[0];
    assert_eq!(surface.slug.value(), "alice_desk");
    let component = &surface.components[0];
    assert_eq!(component.instance.value(), "p1");
    assert_eq!(component.class.name.value(), "Panel");
    assert_eq!(component.attrs[0].0, "chrome");
    let binding = &component.bindings[0];
    assert_eq!(binding.chan, Some(RChanRef::Decl(ChanId(0))));
    let RTail::In(tail) = &binding.tail else {
        panic!("the binding points in");
    };
    assert!(matches!(
        tail.push_depth.as_ref().expect("a push depth").value,
        IntOrWord::Int(_)
    ));
}

/// A component instance's `parked_batch_depth` is a depth, so it is projected
/// out of the body rather than resolved among its values: a bare `unbounded`
/// there is the word, not a name the scope has to hold. A name that is *not*
/// that word is resolved, by the depth resolver rather than the value walk.
#[test]
fn a_components_parked_depth_is_projected() {
    let config = resolved(&surface_doc(
        "    abi = processor; requires = [];\n    in messages;\n",
        "        parked_batch_depth = unbounded;\n        in messages <- messages;\n",
    ));
    let component = &config.surfaces[0].components[0];
    let depth = component
        .parked_batch_depth
        .as_ref()
        .expect("a parked depth");
    assert!(
        depth.is_unbounded(),
        "the written token is the unbounded word: {depth:?}"
    );
    assert!(
        component.attrs.is_empty(),
        "the projected key does not also ride among the values"
    );

    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    optional in messages;\n",
            "        parked_batch_depth = \"unbounded\";\n",
        )),
        "expected a count, the word `unbounded`, or a name that resolves to a count, found a \
         string"
    );
}

#[test]
fn an_unknown_instance_key_names_the_legal_set() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    optional in messages;\n",
            "        component_path = \"/lib/panel.wasm\";\n",
        )),
        "`component_path` is not a key of a component instance; expected one of \
         grants, chrome, send_burst, send_refill_secs, parked_batch_depth, config"
    );
}

#[test]
fn a_component_states_its_own_authority() {
    let config = resolved(&surface_doc(
        "    abi = processor; requires = [];\n    optional in messages;\n",
        "        acl subscribe [prefix \"brenn:alice-desk.\"];\n",
    ));
    let instance = &config.surfaces[0].components[0];
    assert_eq!(instance.acls.len(), 1);
    assert_eq!(instance.acls[0].plane.value(), "subscribe");
}

#[test]
fn a_port_a_class_does_not_declare_names_the_ones_it_does() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    optional in messages;\n    optional io tick;\n",
            "        in mesages <- messages;\n",
        )),
        "`Panel` declares no port `mesages`; it declares `in messages`, `io tick`"
    );
}

/// A sync port is bound to nothing and required of nobody: declaring it is the
/// whole of its wiring, and an instance that names no binding for it is
/// complete.
#[test]
fn a_sync_port_needs_no_binding_and_carries_none() {
    let config = resolved(&surface_doc(
        "    abi = processor; requires = [];\n    in messages;\n    sync press;\n",
        "        in messages <- messages;\n",
    ));
    let component = &config.surfaces[0].components[0];
    assert_eq!(component.bindings.len(), 1);
    let declared: Vec<(&str, &str)> = component
        .class
        .ports
        .iter()
        .map(|port| (port.dir.as_str(), port.name.value().as_str()))
        .collect();
    assert_eq!(declared, [("in", "messages"), ("sync", "press")]);
}

/// The direction check answers it: a sync port faces no channel, so binding one
/// is the same mistake as binding an `io` port as `in`.
#[test]
fn a_sync_port_cannot_be_bound_to_a_channel() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    sync press;\n",
            "        in press <- messages;\n",
        )),
        "port `press` is a `sync` port, bound as `in`"
    );
}

/// A doctype is the document contract a *binding* must agree with. A sync port
/// has no binding, so the annotation would constrain nothing.
#[test]
fn a_sync_port_carries_no_doctype() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    sync press: \"brenn.press@1\";\n",
            "",
        )),
        "sync port `press` carries a doctype; a sync port binds to no channel, so there is no \
         document contract to agree with"
    );
}

/// `optional` is the author permitting an instance to leave a port unwired.
/// Neither of the two unbound classes has anything for the word to permit: an
/// instance never wires a sync port, and a call port left unwired is legal on
/// its own.
#[test]
fn an_unbound_port_cannot_be_optional() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    optional sync press;\n",
            "",
        )),
        "sync port `press` cannot be `optional`: leaving it unwired is already legal, and \
         nothing else `optional` would say applies to it"
    );
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    optional call lookup;\n",
            "",
        )),
        "call port `lookup` cannot be `optional`: leaving it unwired is already legal, and \
         nothing else `optional` would say applies to it"
    );
}

/// A port's parameters are what a publish on it supplies, so a port the
/// component does not publish on takes none.
#[test]
fn only_a_port_published_on_declares_parameters() {
    for (dir, port) in [("in", "messages"), ("sync", "press"), ("call", "lookup")] {
        assert_eq!(
            refusal(&format!(
                "component Lone {{ abi = processor; requires = [ports]; {dir} {port}(site); }}\n"
            )),
            format!(
                "port `{port}` is `{dir}` and declares parameters; only an `out` or `io` port \
                 takes them, because they are what a publish on the port supplies"
            ),
            "{dir}"
        );
    }
}

#[test]
fn a_port_parameter_declared_twice_cites_the_first() {
    let errors = compile(
        "component Lone { abi = processor; requires = [ports]; out state(device, device); }\n",
    )
    .expect_err("one name, two parameters");
    assert_eq!(
        errors[0].message,
        "parameter `device` of port `state` is declared twice"
    );
    assert_eq!(errors.len(), 1, "{errors:?}");
}

#[test]
fn a_port_declares_at_most_eight_parameters() {
    let eight = "component Lone { abi = processor; requires = [ports]; \
                 io state(a, b, c, d, e, f, g, h); }\n";
    compile(eight).expect("eight parameters are legal");
    assert_eq!(
        refusal(
            "component Lone { abi = processor; requires = [ports]; \
             out state(a, b, c, d, e, f, g, h, i); }\n"
        ),
        "port `state` declares 9 parameters; a port declares at most 8"
    );
}

/// A surface places a class that declares port parameters, as the top level
/// does.
#[test]
fn a_surface_places_a_class_with_port_parameters() {
    let config = resolved(&surface_doc(
        "    abi = processor; requires = [ports];\n    optional out reading(site);\n",
        "",
    ));
    let class = &config.surfaces[0].components[0].class;
    assert_eq!(
        class.port_parameters(),
        [(
            "reading".to_string(),
            ["site".to_string()].into_iter().collect()
        )]
        .into_iter()
        .collect()
    );
}

/// Only a port a component publishes on through a binding is typed, so the
/// transport clause is refused on every other direction.
#[test]
fn only_an_out_port_declares_a_transport() {
    for (dir, port) in [
        ("in", "messages"),
        ("io", "state"),
        ("sync", "press"),
        ("call", "lookup"),
    ] {
        assert_eq!(
            refusal(&format!(
                "component Lone {{ abi = processor; requires = [ports]; {dir} {port} on mqtt; }}\n"
            )),
            format!(
                "port `{port}` is `{dir}` and declares a transport; only an `out` port is typed, \
                 because the clause is what its binding is to and what its publisher may state"
            ),
            "{dir}"
        );
    }
}

#[test]
fn mqtt_is_the_one_transport_a_port_is_typed_to() {
    for word in ["brenn", "ephemeral", "local", "webhook"] {
        assert_eq!(
            refusal(&format!(
                "component Lone {{ abi = processor; requires = [ports]; out state on {word}; }}\n"
            )),
            format!("`{word}` is not a transport a port is typed to; expected `mqtt`"),
        );
    }
}

/// The typed set is the class's fact: every `out` port declared `on mqtt`,
/// parameterized or not, optional or not, and nothing else.
#[test]
fn a_class_carries_its_typed_ports() {
    let config = resolved(&format!(
        "{PACKAGED}component Lone {{ abi = processor; requires = [ports]; \
         optional out state(device) on mqtt: \"acme.state@1\"; optional out alarm on mqtt; \
         optional out plain; optional in commands; }}\n{PACKAGED}\
         new lone: Lone {{ grants = [ports]; }}\n"
    ));
    let class = &config.consumers[0].class;
    assert_eq!(
        class.mqtt_typed_ports(),
        ["alarm", "state"].map(String::from).into()
    );
    let state = class
        .ports
        .iter()
        .find(|port| port.name.value() == "state")
        .expect("state is declared");
    assert_eq!(
        state.params.len(),
        1,
        "the clause sits after the parameters"
    );
    assert!(state.doctype.is_some(), "and before the doctype");
}

/// A surface places a class that declares a typed port, as the top level does.
#[test]
fn a_surface_places_a_class_with_a_typed_port() {
    let config = resolved(&surface_doc(
        "    abi = processor; requires = [ports];\n    optional out reading on mqtt;\n",
        "",
    ));
    let class = &config.surfaces[0].components[0].class;
    assert_eq!(class.mqtt_typed_ports(), ["reading".to_string()].into());
}

/// One name, one port, whatever the two classes are: a sync port sharing a name
/// with a bound input would put two windows with one name in an activation, and
/// the duplicate-declaration rule is what refuses it.
#[test]
fn a_sync_port_may_not_share_a_name_with_an_input_port() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    in messages;\n    sync messages;\n",
            "        in messages <- messages;\n",
        )),
        "port `messages` is declared twice"
    );
}

// ── contributions: `extend surface` and the merge ────────────────────────────

/// A class, a surface holding one instance, and whatever else the case writes.
///
/// The surface's slug is stated rather than left to the handle, because a
/// contribution names a surface by slug and a handle that happens to spell one
/// would hide which of the two the merge read.
fn contribution_doc(rest: &str) -> String {
    format!(
        concat!(
            "channel messages at \"brenn:alice-desk.in.messages\";\n",
            "component Panel {{\n",
            "    abi = processor; requires = [];\n",
            "    optional in messages;\n",
            "}}\n",
            "surface desk {{\n",
            "    slug = \"alice-desk\";\n",
            "    grants = [subscribe];\n",
            "    new p1: Panel {{\n        chrome = true;\n",
            "        in messages <- messages;\n",
            "    }}\n",
            "}}\n",
            "{}",
        ),
        rest
    )
}

#[test]
fn a_contribution_lands_on_the_surface_its_slug_names() {
    let config = resolved(&contribution_doc(
        "extend surface \"alice-desk\" {\n    new p2: Panel {}\n}\n",
    ));
    let [surface] = &config.surfaces[..] else {
        panic!("one surface, however many blocks wrote it");
    };
    let names: Vec<&str> = surface
        .components
        .iter()
        .map(|component| component.instance.value().as_str())
        .collect();
    assert_eq!(
        names,
        ["p1", "p2"],
        "the body's instances, then the block's"
    );
    // The blocks themselves are emission-time state and never reach the
    // resolved model; what the merge leaves behind is the record below.
    let [contribution] = &config.contributions[..] else {
        panic!("one contribution recorded");
    };
    assert_eq!(contribution.slug.value(), "alice-desk");
    assert_eq!(
        contribution.stamp, None,
        "written at the deployment's top level"
    );
}

/// The slug is any string-typed value, and a block inside an assembly reaches
/// the surface that assembly stamped through the parameter both of them read.
#[test]
fn a_contribution_in_an_assembly_names_its_surface_by_the_slug_it_resolved() {
    let config = resolved(concat!(
        "component Panel {\n",
        "    abi = processor; requires = [];\n",
        "    optional in messages;\n",
        "}\n",
        "assembly Bar(slug: String) {\n",
        "    surface page {\n",
        "        slug = f\"{slug}\";\n",
        "        grants = [subscribe];\n",
        "        new p1: Panel { chrome = true; }\n",
        "    }\n",
        "\n",
        "    extend surface f\"{slug}\" {\n",
        "        new p2: Panel {}\n",
        "    }\n",
        "}\n",
        "new desk: Bar(slug = \"alice-desk\");\n",
    ));
    let [surface] = &config.surfaces[..] else {
        panic!("one surface");
    };
    assert_eq!(surface.components.len(), 2);
    let [contribution] = &config.contributions[..] else {
        panic!("one contribution recorded");
    };
    assert_eq!(contribution.slug.value(), "alice-desk");
    assert_eq!(
        contribution.stamp, surface.stamp,
        "both blocks came out of the one stamp"
    );
    assert_eq!(
        surface.components[1].stamp, surface.stamp,
        "a contributed component carries the stamp of the block that placed it"
    );
}

#[test]
fn a_contribution_lands_on_no_surface_the_document_declares() {
    assert_eq!(
        refusal(&contribution_doc(
            "extend surface \"alice-bench\" {\n    new p2: Panel {}\n}\n",
        )),
        "no surface has slug `alice-bench`; a contribution lands on a surface the \
         deployment declares"
    );
}

/// An instance name is the runtime identity of one component on one page, so
/// two blocks writing it is an address collision, refused with both sites.
#[test]
fn two_blocks_may_not_place_one_instance_name() {
    let errors = resolve_errors(&contribution_doc(
        "extend surface \"alice-desk\" {\n    new p1: Panel {}\n}\n",
    ));
    let [error] = &errors[..] else {
        panic!("{:?}", messages(&errors));
    };
    assert_eq!(
        error.message,
        "surface `alice-desk` already has a component `p1`, placed here"
    );
    let [(related, _)] = &error.related[..] else {
        panic!("the site that holds the name");
    };
    assert_eq!(related, "first placed here");
}

/// A surface whose own body was refused is withheld, not absent. Reading its
/// absence as "no such surface" would tell the block's author their slug is
/// wrong about a surface that was written.
#[test]
fn a_withheld_surface_leaves_the_contribution_alone() {
    let errors = refusals(concat!(
        "component Panel {\n",
        "    abi = processor; requires = [];\n",
        "    optional in messages;\n",
        "}\n",
        "component Shell { abi = processor; requires = []; }\n",
        "surface desk {\n",
        "    slug = \"alice-desk\";\n",
        "    grants = [subscribe];\n",
        "    skin = nothing;\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
        "extend surface \"alice-desk\" {\n",
        "    new p2: Panel {}\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains("nothing"),
        "the operator's one diagnostic, about their own text: {errors:?}"
    );
}

/// A withheld surface whose *slug* is what was refused could be the one the
/// block names, so every unknown slug goes unremarked.
#[test]
fn a_surface_with_an_unknowable_slug_silences_every_contribution() {
    let errors = refusals(concat!(
        "component Panel {\n",
        "    abi = processor; requires = [];\n",
        "    optional in messages;\n",
        "}\n",
        "component Shell { abi = processor; requires = []; }\n",
        "surface desk {\n",
        "    slug = nothing;\n",
        "    grants = [subscribe];\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
        "extend surface \"alice-bench\" {\n",
        "    new p2: Panel {}\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        !errors[0].contains("no surface has slug"),
        "the operator's refusal about their own slug, and no word to the block: {errors:?}"
    );
    assert!(errors[0].contains("nothing"), "{errors:?}");
}

/// The same, one level up: an instantiation that never expanded stamped no
/// surface, and what it would have stamped is unknowable.
#[test]
fn a_refused_stamp_silences_every_contribution() {
    let errors = refusals(concat!(
        "component Panel {\n",
        "    abi = processor; requires = [];\n",
        "    optional in messages;\n",
        "}\n",
        "assembly Bar(slug: String) {\n",
        "    surface page {\n",
        "        slug = f\"{slug}\";\n",
        "        grants = [subscribe];\n",
        "        new p1: Panel { chrome = true; }\n",
        "    }\n",
        "}\n",
        "new desk: Bar(slug = nothing);\n",
        "extend surface \"alice-desk\" {\n",
        "    new p2: Panel {}\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        !errors[0].contains("no surface has slug"),
        "the refusal is at the root's stamp, not at the block: {errors:?}"
    );
    assert!(errors[0].contains("nothing"), "{errors:?}");
}

/// Two surfaces on one slug is a typo the identity pass already refuses. The
/// merge is not to add a second diagnostic about it, and not to panic on the
/// duplicate key either: it lands the block on the first-declared surface and
/// the compile fails on the identity refusal alone.
#[test]
fn two_surfaces_on_one_slug_take_the_contribution_without_a_second_word() {
    let errors = refusals(concat!(
        "component Panel {\n",
        "    abi = processor; requires = [];\n",
        "    optional in messages;\n",
        "}\n",
        "component Shell { abi = processor; requires = []; }\n",
        "surface desk {\n",
        "    slug = \"alice-desk\";\n",
        "    grants = [subscribe];\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
        "surface bench {\n",
        "    slug = \"alice-desk\";\n",
        "    grants = [subscribe];\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
        "extend surface \"alice-desk\" {\n",
        "    new p2: Panel {}\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains("two surfaces resolve to the identity `alice-desk`"),
        "the identity refusal, which is the one the typo earns: {errors:?}"
    );
    assert!(!errors[0].contains("no surface has slug"), "{errors:?}");
}

/// A block places at least one component. One that places nothing still names
/// a slug, so it would confer placement on its stamp and hold a `surfaces`
/// ceiling entry alive against the dead-config rule while capping nothing —
/// dead text wearing a live shape, refused on the terms an empty `grants` line
/// is.
#[test]
fn a_contribution_that_places_nothing_is_refused() {
    let errors = refusals(&contribution_doc("extend surface \"alice-desk\" {\n}\n"));
    assert_eq!(
        errors,
        [
            "this block places nothing on surface `alice-desk`; an `extend surface` block \
             places at least one component"
        ]
    );
}

/// A component that did not resolve withholds the whole block, exactly as one
/// withholds the whole surface it was written in: the author gets the
/// component's refusal and nothing lands half-placed.
#[test]
fn a_refused_component_withholds_the_whole_block() {
    let errors = refusals(&contribution_doc(concat!(
        "extend surface \"alice-desk\" {\n",
        "    new p2: Panel { in messages <- nothing; }\n",
        "    new p3: Panel {}\n",
        "}\n",
    )));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains("nothing"),
        "the component's own refusal: {errors:?}"
    );
    assert!(
        !errors[0].contains("no surface has slug") && !errors[0].contains("no chrome"),
        "and no second sentence about the block or the surface: {errors:?}"
    );
}

/// The chrome is counted over the merged surface, not over any one block: a
/// surface nobody gave a shell to is refused at its own declaration, which is
/// the compile-time half of the rule the plan stage asserts.
#[test]
fn a_surface_no_block_gave_a_chrome_is_refused() {
    let errors = refusals(concat!(
        "component Panel {\n    abi = processor; requires = [];\n}\n",
        "surface desk {\n",
        "    slug = \"alice-desk\";\n",
        "    grants = [subscribe];\n",
        "    new p1: Panel { grants = []; }\n",
        "}\n",
    ));
    assert_eq!(
        errors,
        [
            "surface `alice-desk` has no chrome; every surface holds exactly one, and it \
             is the surface's shell"
        ]
    );
}

/// And two shells are refused wherever the second was written: a body chrome
/// and a contribution's are two chromes on one surface, which is the case the
/// count exists for.
#[test]
fn a_body_chrome_and_a_contributed_one_are_two_chromes() {
    let errors = refusals(&contribution_doc(concat!(
        "extend surface \"alice-desk\" {\n",
        "    new p2: Panel { chrome = true; }\n",
        "}\n",
    )));
    assert_eq!(
        errors,
        ["surface `alice-desk` holds a second chrome; every surface holds exactly one"]
    );
}

/// A contribution may be the surface's only chrome: the merged count is one, so
/// nothing is refused. What a mount may not do is a rule about authority, and
/// it is written where the mount rules are.
#[test]
fn a_contributed_chrome_may_be_the_surfaces_only_one() {
    let config = resolved(concat!(
        "component Panel {\n    abi = processor; requires = [];\n}\n",
        "surface desk {\n",
        "    slug = \"alice-desk\";\n",
        "    grants = [subscribe];\n",
        "    new p1: Panel { grants = []; }\n",
        "}\n",
        "extend surface \"alice-desk\" {\n",
        "    new shell: Panel { chrome = true; grants = []; }\n",
        "}\n",
    ));
    let [surface] = &config.surfaces[..] else {
        panic!("one surface");
    };
    assert_eq!(surface.components.len(), 2);
}

/// A block that did not resolve whole is not a block that placed nothing: it
/// may be the one that wrote the shell. Counting chromes over a merged surface
/// reads absence, so a withheld contribution silences the zero-chrome arm for
/// the surface it named — otherwise every typo inside a chrome's body would
/// come with a second refusal saying the surface has no chrome.
#[test]
fn a_withheld_contribution_does_not_make_its_surface_chromeless() {
    let errors = refusals(concat!(
        "component Panel {\n",
        "    abi = processor; requires = [];\n",
        "    optional in messages;\n",
        "}\n",
        "surface desk {\n",
        "    slug = \"alice-desk\";\n",
        "    grants = [subscribe];\n",
        "    new p1: Panel { grants = []; }\n",
        "}\n",
        "extend surface \"alice-desk\" {\n",
        "    new shell: Panel { chrome = true; grants = []; in messages <- nothing; }\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        !errors[0].contains("no chrome"),
        "the author's own refusal, and no second sentence about the shell: {errors:?}"
    );
}

/// And a block whose head is what was refused names no surface this pass can
/// spell, so it silences the count everywhere: the shell it carried may have
/// been any surface's.
#[test]
fn a_contribution_with_an_unknowable_slug_silences_the_chrome_count() {
    let errors = refusals(concat!(
        "component Panel {\n    abi = processor; requires = [];\n}\n",
        "surface desk {\n",
        "    slug = \"alice-desk\";\n",
        "    grants = [subscribe];\n",
        "    new p1: Panel { grants = []; }\n",
        "}\n",
        "extend surface nothing {\n",
        "    new shell: Panel { chrome = true; grants = []; }\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        !errors[0].contains("has no chrome"),
        "the head's own refusal, and no second sentence about the shell: {errors:?}"
    );
    assert!(errors[0].contains("nothing"), "{errors:?}");
}

#[test]
fn a_packaged_module_places_nothing_on_a_surface() {
    assert_eq!(
        refusal(&format!(
            concat!(
                "{}\n",
                "component Panel {{\n",
                "    abi = processor; requires = [];\n",
                "    optional in messages;\n",
                "}}\n",
                "extend surface \"alice-desk\" {{\n",
                "    new p2: Panel {{}}\n",
                "}}\n",
                "{}\n",
            ),
            PACKAGED, PACKAGED
        )),
        "a packaged module declares vocabulary and places nothing; `extend surface` \
         is an instantiation"
    );
}

// ── call ports and the wiring ────────────────────────────────────────────────

/// A surface holding a callee and a caller, with the caller's body written in.
///
/// `Geocoder` declares the `sync` port a call is answered by and an optional
/// `in` port, which is what a call aimed at the wrong class of port names.
fn call_doc(caller_body: &str) -> String {
    format!(
        concat!(
            "component Geocoder {{\n",
            "    abi = processor; requires = [];\n",
            "    sync resolve;\n",
            "    optional in feed;\n",
            "}}\n",
            "component Menu {{\n",
            "    abi = processor; requires = [];\n",
            "    call lookup;\n",
            "}}\n",
            "surface kiosk {{\n",
            "    grants = [subscribe];\n",
            "    new geo: Geocoder {{ chrome = true; }}\n",
            "    new menu: Menu {{\n{}    }}\n",
            "}}\n",
        ),
        caller_body
    )
}

/// A document of `count` instances of one class that both calls and answers,
/// with the call bindings written in.
fn chain_doc(count: usize, calls: &[(usize, usize)]) -> String {
    let mut doc = String::from(concat!(
        "component Node {\n",
        "    abi = processor; requires = [];\n",
        "    sync answer;\n",
        "    call a;\n",
        "    call b;\n",
        "}\n",
        "surface kiosk {\n",
        "    grants = [subscribe];\n",
    ));
    for node in 0..count {
        doc.push_str(&format!("    new n{node}: Node {{\n"));
        if node == 0 {
            doc.push_str("        chrome = true;\n");
        }
        let mut port = ["a", "b"].into_iter();
        for (from, to) in calls.iter().filter(|(from, _)| *from == node) {
            let _ = from;
            doc.push_str(&format!(
                "        call {} -> n{to}.answer;\n",
                port.next().expect("at most two calls per node")
            ));
        }
        doc.push_str("    }\n");
    }
    doc.push_str("}\n");
    doc
}

/// The resolved shape: the caller carries the binding, the callee carries
/// nothing, and the target is the name a host looks the peer up by.
#[test]
fn a_call_binding_names_a_peer_and_the_sync_port_that_answers() {
    let config = resolved(&call_doc("        call lookup -> geo.resolve;\n"));
    let surface = &config.surfaces[0];
    let [geo, menu] = &surface.components[..] else {
        panic!("two instances");
    };
    assert!(geo.calls.is_empty(), "the callee holds no binding");
    let [call] = &menu.calls[..] else {
        panic!("one call binding");
    };
    assert_eq!(call.port.value(), "lookup");
    assert_eq!(call.target.value(), "geo");
    assert_eq!(call.target_port.value(), "resolve");
    assert!(menu.bindings.is_empty(), "a call binds no channel");
}

/// A call port left unbound is legal: the import answers `unwired`, which is a
/// state the component is written for.
#[test]
fn a_call_port_needs_no_binding() {
    let config = resolved(&call_doc(""));
    assert!(config.surfaces[0].components[1].calls.is_empty());
}

#[test]
fn a_call_to_an_instance_the_placement_does_not_hold_is_refused() {
    assert_eq!(
        refusal(&call_doc("        call lookup -> atlas.resolve;\n")),
        "`atlas` names no instance of this surface; a call reaches a peer placed beside the \
         caller, and a call that would cross the wire is refused — publish and subscribe instead"
    );
}

#[test]
fn a_call_to_a_port_the_peer_does_not_declare_is_refused() {
    assert_eq!(
        refusal(&call_doc("        call lookup -> geo.locate;\n")),
        "`Geocoder` declares no port `locate`; it declares `sync resolve`, `in feed`"
    );
}

/// A call is answered by a `sync` port and by nothing else: aimed at an `in`
/// port it would deliver a message the peer reads from a window it never
/// declared, with nobody to answer.
#[test]
fn a_call_aimed_at_a_port_that_is_not_sync_is_refused() {
    assert_eq!(
        refusal(&call_doc("        call lookup -> geo.feed;\n")),
        "port `feed` of `Geocoder` is declared `in`, and a call is answered by a `sync` port"
    );
}

#[test]
fn a_call_port_is_bound_once() {
    assert_eq!(
        refusal(&call_doc(
            "        call lookup -> geo.resolve;\n        call lookup -> geo.resolve;\n",
        )),
        "this instance binds port `lookup` twice; a port is wired once"
    );
}

/// The tail the grammar admits for symmetry with the other three binding forms
/// carries nothing: a call has no window to size, no rate to bound and no
/// document contract to agree with.
#[test]
fn a_call_binding_carries_no_tail_attributes() {
    assert_eq!(
        refusal(&call_doc(
            "        call lookup -> geo.resolve { push_depth = 4; }\n"
        )),
        "call port `lookup` carries a tail; a call is tuned by nothing — its request and its \
         reply are bounded by the deployment's body cap and its budget is the caller's own"
    );
    // An empty tail says nothing and is admitted, as it is on every other form.
    let config = resolved(&call_doc("        call lookup -> geo.resolve { }\n"));
    assert_eq!(config.surfaces[0].components[1].calls.len(), 1);
}

#[test]
fn a_call_target_names_an_instance_and_a_port() {
    assert_eq!(
        refusal(&call_doc("        call lookup -> geo;\n")),
        "`geo` does not name a peer's port; a call target is `<instance>.<port>`"
    );
    assert_eq!(
        refusal(&call_doc("        call lookup -> kiosk.geo.resolve;\n")),
        "`kiosk.geo.resolve` does not name a peer's port; a call target is `<instance>.<port>`"
    );
    assert_eq!(
        refusal(&call_doc("        call lookup -> geo::resolve;\n")),
        "a call target names a peer of this deployment, not a module; write `<instance>.<port>`"
    );
}

/// A `call` port is bound by a `call` binding and by no other: the direction
/// check that refuses an `io` port bound as `in` refuses this too.
#[test]
fn a_call_port_bound_as_an_input_is_refused() {
    assert_eq!(
        refusal(&format!(
            "channel feed at \"brenn:kiosk.feed\";\n{}",
            call_doc("        in lookup <- feed;\n")
        )),
        "port `lookup` is a `call` port, bound as `in`"
    );
}

/// A caller waits for its callee, so a cycle of calls is a deadlock. Refused
/// once, at the binding that closes it, with the whole cycle named.
#[test]
fn a_two_node_call_cycle_is_refused() {
    assert_eq!(
        refusal(&chain_doc(2, &[(0, 1), (1, 0)])),
        "this call closes a cycle: n0 → n1 → n0. A caller waits for its callee, so a cycle of \
         calls is a deadlock; break it with a publish"
    );
}

#[test]
fn a_three_node_call_cycle_is_refused() {
    assert_eq!(
        refusal(&chain_doc(3, &[(0, 1), (1, 2), (2, 0)])),
        "this call closes a cycle: n0 → n1 → n2 → n0. A caller waits for its callee, so a cycle \
         of calls is a deadlock; break it with a publish"
    );
}

#[test]
fn an_instance_calling_itself_is_refused() {
    assert_eq!(
        refusal(&chain_doc(1, &[(0, 0)])),
        "this call closes a cycle: n0 → n0. A caller waits for its callee, so a cycle of calls \
         is a deadlock; break it with a publish"
    );
}

/// A diamond is not a cycle: `n3` is reached twice and finished once, which the
/// three-colour walk tells apart from a node still on the path.
#[test]
fn a_diamond_of_calls_is_admitted() {
    let config = resolved(&chain_doc(4, &[(0, 1), (0, 2), (1, 3), (2, 3)]));
    let calls: usize = config.surfaces[0]
        .components
        .iter()
        .map(|inst| inst.calls.len())
        .sum();
    assert_eq!(calls, 4);
}

/// Two top-level consumers call each other by the handles the document wrote,
/// and what the resolved binding carries is the slug — the name the backend
/// host looks a consumer up by.
#[test]
fn a_top_level_call_resolves_to_the_peer_slug() {
    let config = resolved(&format!(
        concat!(
            "{fence}",
            "component Geocoder {{\n    abi = processor; requires = [];\n    sync resolve;\n}}\n",
            "component Menu {{\n    abi = processor; requires = [];\n    call lookup;\n}}\n",
            "{fence}",
            "new geo: Geocoder {{\n    slug = \"geocoder\";\n    grants = [];\n}}\n",
            "new menu: Menu {{\n",
            "    slug = \"menu\";\n    grants = [];\n",
            "    call lookup -> geo.resolve;\n",
            "}}\n",
        ),
        fence = PACKAGED
    ));
    let menu = config
        .consumers
        .iter()
        .find(|consumer| consumer.slug.value() == "menu")
        .expect("the caller");
    let [call] = &menu.calls[..] else {
        panic!("one call binding");
    };
    assert_eq!(call.target.value(), "geocoder");
    assert_eq!(call.target_port.value(), "resolve");
}

/// A document whose consumers are stamped by an assembly, with the assembly's
/// body and the top level's own text written in.
///
/// The shape production configurations are written in: everything that is
/// placed is placed by an assembly, and the top level is instantiations.
fn stamped_call_doc(body: &str, top: &str) -> String {
    format!(
        concat!(
            "{fence}",
            "component Geocoder {{\n    abi = processor; requires = [];\n    sync resolve;\n}}\n",
            "component Menu {{\n    abi = processor; requires = [];\n    call lookup;\n}}\n",
            "assembly Deskbar(tag: String) {{\n{body}}}\n",
            "{fence}",
            "new geo: Geocoder {{\n    slug = \"geocoder\";\n    grants = [];\n}}\n",
            "new desk: Deskbar(tag = \"desk\");\n",
            "{top}",
        ),
        fence = PACKAGED,
        body = body,
        top = top
    )
}

/// The call binding one consumer of a resolved document holds.
fn one_call<'a>(config: &'a ResolvedConfig, slug: &str) -> &'a RCall {
    let consumer = config
        .consumers
        .iter()
        .find(|consumer| consumer.slug.value() == slug)
        .unwrap_or_else(|| panic!("no consumer `{slug}`"));
    let [call] = &consumer.calls[..] else {
        panic!("`{slug}` holds one call binding");
    };
    call
}

/// A consumer an assembly stamped calls one the document wrote beside the
/// assembly. The placement rule is the placement's — both are top-level backend
/// consumers — so the body a caller is written in narrows nothing.
#[test]
fn a_stamped_consumer_calls_a_peer_at_the_top_level() {
    let config = resolved(&stamped_call_doc(
        concat!(
            "    new menu: Menu {\n        slug = f\"{tag}-menu\";\n        grants = [];\n",
            "        call lookup -> geo.resolve;\n    }\n",
        ),
        "",
    ));
    assert_eq!(one_call(&config, "desk-menu").target.value(), "geocoder");
}

/// The same name written in a body that stamped one of its own names that body's
/// instance, the way a channel reference does: the inner scope first.
#[test]
fn a_stamped_consumer_calls_its_own_bodys_peer_first() {
    let config = resolved(&stamped_call_doc(
        concat!(
            "    new geo: Geocoder {\n        slug = f\"{tag}-geo\";\n        grants = [];\n    }\n",
            "    new menu: Menu {\n        slug = f\"{tag}-menu\";\n        grants = [];\n",
            "        call lookup -> geo.resolve;\n    }\n",
        ),
        "",
    ));
    assert_eq!(one_call(&config, "desk-menu").target.value(), "desk-geo");
}

/// And the other way round: a consumer at the top level names one an assembly
/// stamped by the handle it was stamped under.
#[test]
fn a_top_level_consumer_calls_a_stamped_peer_by_its_handle() {
    let config = resolved(&stamped_call_doc(
        "    new geo: Geocoder {\n        slug = f\"{tag}-geo\";\n        grants = [];\n    }\n",
        concat!(
            "new hub: Menu {\n    slug = \"hub\";\n    grants = [];\n",
            "    call lookup -> desk.geo.resolve;\n}\n",
        ),
    ));
    assert_eq!(one_call(&config, "hub").target.value(), "desk-geo");
}

/// A target no handle space holds is refused by the name the document wrote,
/// not by the handle one of the two spaces would have stamped it under.
#[test]
fn a_stamped_call_to_nothing_is_refused_by_what_was_written() {
    assert_eq!(
        refusal(&stamped_call_doc(
            concat!(
                "    new menu: Menu {\n        slug = f\"{tag}-menu\";\n        grants = [];\n",
                "        call lookup -> atlas.resolve;\n    }\n",
            ),
            "",
        )),
        "`atlas` names no instance of this document's top level; a call reaches a peer placed \
         beside the caller, and a call that would cross the wire is refused — publish and \
         subscribe instead"
    );
}

/// A surface instance and a backend consumer are never peers: a call between
/// them would be an RPC over the wire, which the bus already does with a reply
/// channel and which this facility deliberately is not.
#[test]
fn a_call_across_the_two_placements_is_refused() {
    let refusal = refusal(&format!(
        concat!(
            "{fence}",
            "component Geocoder {{\n    abi = processor; requires = [];\n    sync resolve;\n}}\n",
            "component Menu {{\n    abi = processor; requires = [];\n    call lookup;\n}}\n",
            "{fence}",
            "new geo: Geocoder {{\n    slug = \"geocoder\";\n    grants = [];\n}}\n",
            "surface kiosk {{\n",
            "    grants = [subscribe];\n",
            "    new menu: Menu {{\n        chrome = true;\n        call lookup -> geo.resolve;\n    }}\n",
            "}}\n",
        ),
        fence = PACKAGED
    ));
    assert!(
        refusal.starts_with("`geo` names no instance of this surface;"),
        "{refusal}"
    );
}

#[test]
fn a_port_bound_the_wrong_way_says_which_way_it_faces() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    io messages;\n",
            "        in messages <- messages;\n",
        )),
        "port `messages` is an `io` port, bound as `in`"
    );
}

#[test]
fn a_free_io_binding_needs_a_declared_io_port() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    in messages;\n",
            "        io messages { push_depth = 1; }\n",
        )),
        "port `messages` is an `in` port, bound as `io`"
    );
}

#[test]
fn a_class_declares_each_port_once() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    optional in messages;\n    optional out messages;\n",
            "",
        )),
        "port `messages` is declared twice"
    );
}

// ── the class's own contract: which ports an instance must connect ───────────

#[test]
fn an_instance_leaving_a_required_port_unconnected_is_refused() {
    let source = surface_doc(
        "    abi = processor; requires = [];\n    in messages;\n",
        "",
    );
    let errors = resolve_errors(&source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "this instance leaves port `messages` of `Panel` unconnected; bind it, or the \
         class declares it `optional`"
    );
    // The refusal sits at the `new`; the contract it broke is the related site.
    assert_eq!(errors[0].line_col(), at(&source, "p1"));
    assert_eq!(errors[0].related[0].0, "the port is declared here");
    assert_eq!(
        errors[0].related[0].1.line_col_inner().map(|p| p.line + 1),
        at(&source, "in messages;").map(|(line, _)| line)
    );
}

/// A misspelled binding satisfies nothing: it names no declared port, so the
/// port it was meant for is still unconnected and both refusals stand. Nothing
/// normalizes a name into the port it resembles.
#[test]
fn a_misspelled_binding_leaves_the_required_port_unconnected() {
    let source = surface_doc(
        "    abi = processor; requires = [];\n    in messages;\n",
        "        in mesages <- messages;\n",
    );
    let errors = resolve_errors(&source);
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`Panel` declares no port `mesages`; it declares `in messages`"
    );
    assert_eq!(
        errors[1].message,
        "this instance leaves port `messages` of `Panel` unconnected; bind it, or the \
         class declares it `optional`"
    );
}

#[test]
fn an_optional_port_may_be_left_unconnected() {
    let config = resolved(&surface_doc(
        "    abi = processor; requires = [];\n    optional in messages;\n    in theme;\n",
        "        in theme <- messages;\n",
    ));
    let component = &config.surfaces[0].components[0];
    assert_eq!(component.bindings.len(), 1);
    assert!(component.class.ports[0].optional);
    assert!(!component.class.ports[1].optional);
}

/// A free `io` tuning block claims its port: the port is connected to its own
/// page-local ring, which is a wiring decision and not an omission.
#[test]
fn a_free_io_tuning_counts_as_connecting_the_port() {
    let config = resolved(&surface_doc(
        "    abi = processor; requires = [];\n    io tick;\n",
        "        io tick { push_depth = 1; }\n",
    ));
    assert_eq!(config.surfaces[0].components[0].bindings.len(), 1);
}

/// Every required port is named, so a class with several unwired ports reports
/// each: the deployer sees the whole list rather than fixing them one per run.
#[test]
fn a_bodyless_instance_is_refused_once_per_required_port() {
    let errors = refusals(&surface_doc(
        "    abi = processor; requires = [];\n    in messages;\n    out acks;\n    optional io tick;\n",
        "",
    ));
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(errors[0].contains("`messages`"), "{errors:?}");
    assert!(errors[1].contains("`acks`"), "{errors:?}");
}

/// The check reads the ports a body *named*, not the bindings that survived: a
/// binding dropped for an unreadable channel still claims its port, and saying
/// the port is unconnected too would be a second complaint about one mistake.
#[test]
fn a_binding_that_did_not_resolve_still_claims_its_port() {
    let errors = refusals(&surface_doc(
        "    abi = processor; requires = [];\n    in messages;\n",
        "        in messages <- \"alice.cmd\";\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("names no scheme"), "{errors:?}");
}

/// One port, one wire: two statements naming it are two channels a port cannot
/// be joined to at once, and the refusal names both sites rather than leaving
/// the contradiction to a boot panic.
#[test]
fn a_port_bound_twice_is_refused_with_both_sites() {
    let source = surface_doc(
        "    abi = processor; requires = [];\n    in messages;\n",
        "        in messages <- messages;\n        in messages <- messages;\n",
    );
    let errors = resolve_errors(&source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "this instance binds port `messages` twice; a port is wired once"
    );
    assert_eq!(errors[0].related[0].0, "first bound here");
    // The repeat still claims the port: the instance is not told the port it
    // bound twice is unconnected.
    assert!(
        errors[0].related[0].1.line_col_inner().is_some(),
        "{errors:?}"
    );
}

/// The rule is the port's, not the target's: binding one port to a link and to
/// a channel is the same contradiction, and it is refused at compile time
/// rather than at the boot assert behind it.
#[test]
fn a_port_bound_to_both_a_link_and_a_channel_is_refused() {
    let errors = refusals(concat!(
        "channel feed at \"brenn:alice.in.feed\";\n",
        packaged!(),
        "component Sink {\n",
        "    abi = processor; requires = [ports];\n",
        "    io events;\n",
        "}\n",
        packaged!(),
        "link relay;\n",
        "new alice_sink: Sink {\n",
        "    slug = \"alice-sink\";\n",
        "    io events <-> relay { push_depth = 2; retain_depth = 2; }\n",
        "    io events <-> feed;\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0],
        "this instance binds port `events` twice; a port is wired once"
    );
}

/// The two directions of one port are not two bindings that happen to agree.
/// Writing them apart — an `in` and an `out` on one name, even at one channel —
/// is the same port bound twice, and is refused here rather than reaching boot
/// as a subscription and an output that boot would have to tell apart from a
/// deliberate bidirectional pair.
#[test]
fn splitting_an_io_port_into_an_in_and_an_out_is_refused() {
    let errors = refusals(concat!(
        "channel feed at \"brenn:alice.in.feed\" { push_depth = 2; retain_depth = 2; }\n",
        packaged!(),
        "component Sink {\n",
        "    abi = processor; requires = [ports];\n",
        "    io events;\n",
        "}\n",
        packaged!(),
        "new alice_sink: Sink {\n",
        "    slug = \"alice-sink\";\n",
        "    in events <- feed;\n",
        "    out events -> feed;\n",
        "}\n",
    ));
    assert_eq!(
        errors,
        vec![
            "this instance binds port `events` twice; a port is wired once".to_string(),
            "port `events` is an `io` port, bound as `in`".to_string(),
        ],
        "{errors:?}"
    );
}

/// The contract is the class's, so it binds a consumer exactly as it binds a
/// surface-placed instance.
#[test]
fn a_consumer_leaving_a_required_port_unconnected_is_refused() {
    let errors = refusals(concat!(
        packaged!(),
        "component Sink {\n",
        "    abi = processor; requires = [];\n",
        "    out events;\n",
        "    optional in commands;\n",
        "}\n",
        packaged!(),
        "new alice_sink: Sink {\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0],
        "this instance leaves port `events` of `Sink` unconnected; bind it, or the \
         class declares it `optional`"
    );
}

#[test]
fn an_abi_is_one_of_the_shapes_the_runtime_loads() {
    assert_eq!(
        refusal(&surface_doc("    abi = wasm;\n", "")),
        "`wasm` is not an abi; expected one of processor"
    );
}

// ── what a class declares it needs ───────────────────────────────────────────
//
// Class-side, so an uninstantiated spec is checked too: a spec is a contract
// whether or not this deployment uses it. What an *instance* grants against
// these lists is the authority suite's.

/// The spec side of deny-by-default: a class that says nothing about what it
/// needs is refused where it is declared.
#[test]
fn a_class_states_what_it_requires() {
    assert_eq!(
        refusal("component Panel {\n    abi = processor;\n}\n"),
        "component `Panel` states no `requires`: what a component needs is \
         deny-by-default, so a class needing nothing is written `requires = [];` \
         rather than left out"
    );
}

/// One vocabulary for the spec and the grant, so a word neither side spells is
/// answered with the list both of them are written from.
#[test]
fn a_need_names_a_capability() {
    assert_eq!(
        refusal("component Panel {\n    abi = processor; requires = [frobnicate];\n}\n"),
        "`frobnicate` is not a capability a component holds; a spec's `requires` names \
         the same words a `grants` list does: `ports`, `store`, `log`, `alert`, \
         `config`, `mqtt`, `tools`, `calls`, `provides`, `blobs`, `mqtt-port`, `takeover`, \
         `dom` or `page-dom`"
    );
    assert!(
        refusal(
            "component Panel {\n    abi = processor; requires = []; optional = [subscribe];\n}\n"
        )
        .starts_with("`subscribe` is not a capability a component holds"),
        "a transport plane is not a capability on either list"
    );
}

/// The page-wide capability is the one word whose whole purpose is leaving the
/// instance's own subtree, and it does that by mutating what it finds — through
/// the scoped word. Holding it alone is a class that can arrange the page and
/// change nothing on it, and that cannot be mounted at all.
#[test]
fn page_dom_authority_needs_the_scoped_capability_under_it() {
    assert_eq!(
        refusal("component Chrome {\n    abi = processor; requires = [ports, page-dom];\n}\n"),
        "`page-dom` without `dom`: the page-wide capability arranges other instances' elements \
         and mutates them through the scoped one, and only the scoped one makes an instance \
         mountable, so a class naming this names both"
    );
    assert!(
        compile("component Chrome {\n    abi = processor; requires = [ports, dom, page-dom];\n}\n")
            .is_ok(),
        "the pair together is the combination chrome holds"
    );
}

#[test]
fn a_need_is_listed_once() {
    let source = "component Panel {\n    abi = processor; requires = [ports, ports];\n}\n";
    let errors = resolve_errors(source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`ports` is listed twice in `requires`; one statement of a need states it"
    );
    assert_eq!(errors[0].related[0].0, "it is listed here");
}

/// The two lists are answers to different questions, so one word cannot be both
/// answers at once.
#[test]
fn a_word_is_required_or_optional_and_not_both() {
    let source = "component Panel {\n    abi = processor; requires = [takeover]; optional = [takeover];\n}\n";
    let errors = resolve_errors(source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`takeover` is both required and optional; it is one or the other"
    );
    assert_eq!(errors[0].related[0].0, "listed optional here");
}

/// A class admits both hosts, so no class-side host question applies to it: an
/// instance's own words are host-checked where they are written.
#[test]
fn a_class_may_need_a_backend_only_capability() {
    let config = resolved("component Sink {\n    abi = processor; requires = [store, mqtt];\n}\n");
    assert!(
        config.consumers.is_empty(),
        "declaring is not instantiating"
    );
}

/// A processor reaches a capability through a WIT import the host links only
/// where the instance holds the word, and an artifact cannot import
/// conditionally — so an optional grant is a promise the runtime cannot keep in
/// either direction, and the word is refused where it is written.
#[test]
fn a_processor_class_has_no_optional_interface_grants() {
    let errors = refusals(
        "component Sink {\n    abi = processor; requires = [ports]; optional = [store, log];\n}\n",
    );
    assert_eq!(errors.len(), 2, "{errors:?}");
    for (error, word) in errors.iter().zip(["store", "log"]) {
        assert_eq!(
            error,
            &format!(
                "`{word}` cannot be optional on a processor class: a processor reaches a \
                 capability through a WIT import the host links only where the instance grants \
                 it, and an artifact cannot import conditionally, so the word is either in \
                 `requires` or not in the spec"
            )
        );
    }
}

/// A word that names no interface has nothing to link conditionally, so the
/// refusal does not reach it: `takeover` is consent to a binding the page gates,
/// and a surface where nothing requests the overlay hands its chrome no takeover
/// plane to bind.
#[test]
fn a_processor_class_may_make_an_interfaceless_word_optional() {
    let config = resolved(
        "component Shell {\n    abi = processor; requires = [ports]; optional = [takeover];\n}\n",
    );
    assert!(
        config.consumers.is_empty(),
        "declaring is not instantiating"
    );
}

// ── the tool-result inbox port ───────────────────────────────────────────────

/// The substrate delivers on the inbox; a class that points the name the other
/// way is describing a port that cannot exist.
#[test]
fn the_tool_result_inbox_faces_in() {
    for (dir, word) in [("out", "out"), ("io", "io")] {
        let source = format!(
            "component Sync {{\n    abi = processor; requires = [ports, tools];\n    {dir} tool-results;\n}}\n"
        );
        let errors = resolve_errors(&source);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(
            errors[0].message,
            format!(
                "`tool-results` is the async tool-result inbox, an `in` port the substrate \
                 delivers on; it is not an `{word}` port"
            )
        );
        assert_eq!(errors[0].line_col(), at(&source, "tool-results"));
    }
}

/// `optional` says an instance may leave the port unwired. No instance wires
/// this one either way, so the word answers a question nobody asks.
#[test]
fn the_tool_result_inbox_is_not_optional() {
    let source = concat!(
        "component Sync {\n    abi = processor; requires = [ports, tools];\n",
        "    optional in tool-results;\n}\n"
    );
    let errors = resolve_errors(source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`tool-results` cannot be `optional`: its presence is decided by the class's `tools` \
         requirement, not by an instance, which never binds it"
    );
    assert_eq!(errors[0].line_col(), at(source, "tool-results"));
}

/// The fold-in is keyed on a tool grant, so without the `tools` word the port
/// is one nothing ever publishes to.
#[test]
fn the_tool_result_inbox_needs_the_tools_word() {
    let source =
        "component Sync {\n    abi = processor; requires = [ports];\n    in tool-results;\n}\n";
    let errors = resolve_errors(source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`Sync` declares `tool-results` but does not require `tools`; the substrate wires \
         that port from a component's tool grants, so nothing would ever deliver on it"
    );
    assert_eq!(errors[0].line_col(), at(source, "tool-results"));
    assert_eq!(errors[0].related[0].0, "the class is declared here");
}

/// The other direction of the same coupling, and the one that was a runtime
/// failure: the host folds the port in regardless, and a guest handed an
/// activation on a port its spec never declared fails the delivery.
#[test]
fn the_tools_word_needs_the_tool_result_inbox() {
    let source =
        "component Sync {\n    abi = processor; requires = [ports, tools];\n    in events;\n}\n";
    let errors = resolve_errors(source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`Sync` requires `tools` but declares no `in tool-results;`; the substrate delivers \
         async tool results as activations on that port, and a component that does not declare \
         it fails the first result it is handed"
    );
    assert_eq!(errors[0].related[0].0, "the class is declared here");
    assert_eq!(
        errors[0].line_col(),
        at(source, "tools"),
        "the caret sits on the word that decides the port, not on the class",
    );
}

/// The shape every tool-using class has, and the only one.
#[test]
fn a_tools_class_declaring_the_inbox_compiles() {
    let config = resolved(concat!(
        "component Sync {\n    abi = processor; requires = [ports, tools];\n",
        "    in events;\n    in tool-results;\n    out outcomes;\n}\n"
    ));
    assert!(
        config.consumers.is_empty(),
        "declaring is not instantiating"
    );
}

/// The words the class stated reach the instance, which is what the fit check
/// has to compare against: dropping a host-questionable word here would leave
/// an over-grant with nothing to contradict it.
#[test]
fn a_backend_only_requirement_reaches_the_instance_that_carries_it() {
    let config = resolved(concat!(
        packaged!(),
        "component Sink {\n    abi = processor; requires = [store, mqtt];\n}\n",
        packaged!(),
        "new alice_sink: Sink {\n",
        "    grants = [store, mqtt];\n",
        "}\n",
    ));
    let consumer = &config.consumers[0];
    assert_eq!(
        consumer
            .class
            .requires
            .iter()
            .map(|word| word.value().word())
            .collect::<Vec<_>>(),
        vec!["store", "mqtt"]
    );
    assert!(
        consumer.class.optional.is_empty(),
        "a processor class has no optional grants"
    );
    assert_eq!(
        consumer
            .grants
            .as_ref()
            .expect("the instance states its grants")
            .words
            .iter()
            .map(|word| word.name.value().as_str())
            .collect::<Vec<_>>(),
        vec!["store", "mqtt"]
    );
}

/// Every refusal the pair holds is reported in one run: an author fixing one
/// word does not discover the next on the following build.
#[test]
fn every_bad_word_in_a_spec_is_reported_at_once() {
    let errors = refusals(
        "component Panel {\n    abi = processor; requires = [frobnicate]; optional = [store, gibber];\n}\n",
    );
    assert_eq!(errors.len(), 3, "{errors:?}");
    assert!(
        errors[0].contains("`store` cannot be optional"),
        "{errors:?}"
    );
    assert!(errors[1].starts_with("`frobnicate` is not"), "{errors:?}");
    assert!(errors[2].starts_with("`gibber` is not"), "{errors:?}");
}

/// A class the spec check refused is a class instances say nothing new about:
/// the same answer the abi word gets, one indirection closer to where it was
/// written.
#[test]
fn an_instance_of_a_spec_refused_class_reports_nothing_further() {
    let errors = refusals(concat!(
        "component Panel {\n    abi = processor;\n    in messages;\n}\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    new p1: Panel { chrome = true; }\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("states no `requires`"), "{errors:?}");
}

#[test]
fn a_component_instantiation_takes_no_arguments() {
    let source = concat!(
        "component Panel {\n    abi = processor; requires = [];\n}\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    new p1: Panel(skin = \"bench\") { chrome = true; }\n",
        "}\n",
    );
    assert_eq!(
        refusal(source),
        "a component instantiation takes a body, not arguments; a component class \
         has no parameters, so per-instance values are written in its body"
    );
}

#[test]
fn an_instance_name_is_what_the_runtime_calls_the_component() {
    assert_eq!(
        refusal(
            &surface_doc("    abi = processor; requires = [];\n", "")
                .replace("new p1:", "new panel_one:")
        ),
        "`panel_one` is not a legal component instance name (lowercase, digits and \
         single `-`, starting with a letter or digit)"
    );
}

#[test]
fn one_surface_has_one_component_of_each_name() {
    let source = concat!(
        "component Panel {\n    abi = processor; requires = [];\n}\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    new p1: Panel { chrome = true; }\n",
        "    new p1: Panel {}\n",
        "}\n",
    );
    assert_eq!(refusal(source), "this surface already has a component `p1`");
}

#[test]
fn a_surface_contains_components_and_not_agents() {
    let source = concat!(
        "agent Assistant(slug: String) {\n    slug = slug;\n}\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    new p1: Assistant(slug = \"alice-pa\") { chrome = true; }\n",
        "}\n",
    );
    assert_eq!(
        refusal(source),
        "a surface contains components; `Assistant` is an agent class"
    );
}

#[test]
fn a_surface_contains_components_and_not_assemblies() {
    let source = concat!(
        "assembly Desk(slug: String) {\n",
        "    channel messages at f\"brenn:{slug}.in.messages\";\n",
        "}\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    new p1: Desk(slug = \"alice-desk\") { chrome = true; }\n",
        "}\n",
    );
    assert_eq!(
        refusal(source),
        "a surface contains components; `Desk` is an assembly"
    );
}

// ── consumers ────────────────────────────────────────────────────────────────

#[test]
fn a_top_level_instance_is_a_consumer() {
    let config = resolved(concat!(
        "channel out_chan at \"brenn:alice.out.events\";\n",
        packaged!(),
        "component Sink {\n",
        "    abi = processor; requires = [];\n",
        "    out events;\n",
        "}\n",
        packaged!(),
        "new alice_sink: Sink {\n",
        "    slug = \"alice-sink\";\n",
        "    grants = [ports];\n",
        "    acl publish [prefix \"brenn:alice.out.\"];\n",
        "    out events -> out_chan;\n",
        "}\n",
    ));
    let consumer = &config.consumers[0];
    assert_eq!(consumer.handle.dotted(), "alice_sink");
    assert_eq!(consumer.slug.value(), "alice-sink");
    assert_eq!(consumer.acls[0].plane.value(), "publish");
    assert_eq!(consumer.bindings[0].chan, Some(RChanRef::Decl(ChanId(0))));
    assert!(
        consumer
            .attrs
            .iter()
            .all(|(key, _)| key != "component_path")
    );
    assert_eq!(consumer.class.package.as_deref(), Some("fixtures"));
}

#[test]
fn a_consumer_stating_where_its_artifact_lives_names_the_legal_set() {
    assert_eq!(
        refusal(concat!(
            packaged!(),
            "component Sink {\n    abi = processor; requires = [];\n}\n",
            packaged!(),
            "new alice_sink: Sink {\n",
            "    component_path = \"/lib/brenn_sink.wasm\";\n",
            "}\n",
        )),
        "`component_path` is not a key of a consumer; expected one of \
         slug, grants, fuel, store_path, store_size_limit, activation_burst, \
         activation_min_period_ms, config"
    );
}

#[test]
fn a_literal_address_binds_where_no_channel_is_declared() {
    let config = resolved(concat!(
        packaged!(),
        "component Sink {\n",
        "    abi = processor; requires = [];\n",
        "    out events;\n",
        "}\n",
        packaged!(),
        "new alice_sink: Sink {\n",
        "    out events -> \"local:brenn/takeover\";\n",
        "}\n",
    ));
    match &config.consumers[0].bindings[0].chan {
        Some(RChanRef::Addr(address)) => assert_eq!(address.value(), "local:brenn/takeover"),
        other => panic!("expected a literal address, found {other:?}"),
    }
}

// ── identity ─────────────────────────────────────────────────────────────────

/// A family whose identity is only ever its handle is told to rename it.
///
/// A repo has no `slug` attr, so advising one would send the operator to a key
/// the vocabulary refuses.
#[test]
fn an_illegal_default_slug_says_what_to_write_instead() {
    assert_eq!(
        refusal("repo alice_notes {\n    remote = \"https://example.com/notes.git\";\n}\n"),
        "`alice_notes` is not a legal repo identity (lowercase, digits, `-`); \
         rename the repo `alice-notes`"
    );
}

#[test]
fn every_repo_is_a_repo_and_not_all_of_them() {
    assert!(
        refusals("repo all {\n    remote = \"https://example.com/notes.git\";\n}\n")
            .contains(&"`all` is how the runtime says every repo, so it is not a repo name".into())
    );
}

#[test]
fn two_surfaces_may_not_resolve_to_one_identity() {
    let source = concat!(
        "component Shell { abi = processor; requires = []; }\n",
        "surface alice_desk {\n    grants = [subscribe];\nnew shell: Shell { chrome = true; grants = []; } }\n",
        "surface alice_wall {\n    grants = [subscribe];\n    slug = \"alice_desk\";\nnew shell: Shell { chrome = true; grants = []; } }\n",
    );
    assert_eq!(
        refusal(source),
        "two surfaces resolve to the identity `alice_desk`"
    );
}

// ── statement tails ──────────────────────────────────────────────────────────

/// A tail value that resolves to nothing withholds its statement: a mount
/// tuned by a name that stands for nothing is not a mount, and half of one is
/// worse than none.
#[test]
fn a_mount_whose_tail_value_is_unresolvable_is_withheld() {
    let errors = refusals(concat!(
        "repo notes {\n    remote = \"https://example.com/notes.git\";\n}\n",
        "agent Assistant() {\n    mount notes { working_dir = nowhere; }\n}\n",
        "new alice: Assistant();\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

/// A mount naming neither a repo that exists nor a value that resolves reports
/// both in one compile, the way its sibling statement forms do.
#[test]
fn a_mount_reports_its_repo_and_its_tail_together() {
    let errors = refusals(concat!(
        "agent Assistant() {\n    mount elsewhere { working_dir = nowhere; }\n}\n",
        "new alice: Assistant();\n",
    ));
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(
        errors.iter().any(|error| error.contains("nowhere")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|error| error.contains("elsewhere")),
        "{errors:?}"
    );
}

/// The binding twin: an unresolvable tail value withholds the binding, and the
/// instance with it, rather than leaving a port tuned differently than the
/// document says.
#[test]
fn a_binding_whose_tail_value_is_unresolvable_is_withheld() {
    let errors = refusals(concat!(
        "channel messages at \"brenn:alice-desk.in.messages\";\n",
        packaged!(),
        "component Panel {\n",
        "    abi = processor; requires = [];\n",
        "    in messages;\n",
        "}\n",
        packaged!(),
        "new p1: Panel {\n",
        "    grants = [];\n",
        "    in messages <- messages { amplification = nowhere; }\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

// ── agent instantiation ──────────────────────────────────────────────────────

/// An agent class exercising every statement an agent body has, and the
/// declarations its instantiations name.
const AGENT_DOC: &str = concat!(
    "channel alice_cmd at \"brenn:alice.cmd\" { push_depth = 8; }\n",
    "repo notes {\n    remote = \"https://example.com/notes.git\";\n}\n",
    "mcp_server tools {\n    command = \"tools\";\n}\n",
    "agent Assistant(slug: String, cmd: Channel, ws: Repo, model: String = \"sonnet\") {\n",
    "    slug = slug;\n",
    "    name = f\"assistant for {slug}\";\n",
    "    model = model;\n",
    "    mount ws { working_dir = true; }\n",
    "    mcp_server tools;\n",
    "    mcp_server local {\n        command = \"local-tool\";\n    }\n",
    "    subscribe cmd { push_depth = 100; }\n",
    "    start_hooks {\n        container = [\"tool rebuild\"];\n    }\n",
    "    acl subscribe [prefix \"brenn:alice.\"];\n",
    "}\n",
);

/// One instantiation of [`AGENT_DOC`]'s class, with the arguments spelled by
/// the caller.
fn agent_doc(args: &str) -> String {
    format!("{AGENT_DOC}new alice_pa: Assistant({args});\n")
}

#[test]
fn an_agent_instantiation_expands_its_class() {
    let config = resolved(&agent_doc(
        "slug = \"alice-pa\", cmd = alice_cmd, ws = notes",
    ));
    let agent = &config.agents[0];
    assert_eq!(agent.handle.dotted(), "alice_pa");
    assert_eq!(agent.slug.value(), "alice-pa");
    assert_eq!(agent.class.value(), "Assistant");
    let name = agent.attrs.name.as_ref().expect("a name");
    assert_eq!(
        name.value.value(),
        &RValue::Str("assistant for alice-pa".into())
    );
    // The default, where the instantiation stated nothing.
    let model = agent.attrs.model.as_ref().expect("a model");
    assert_eq!(model.value.value(), &RValue::Str("sonnet".into()));
    assert_eq!(agent.mounts[0].repo.dotted(), "notes");
    assert!(agent.mounts[0].tail.working_dir.is_some());
    assert_eq!(agent.subs[0].chan, RChanRef::Decl(ChanId(0)));
    assert_eq!(agent.acls[0].plane.value(), "subscribe");
    assert_eq!(agent.hooks[0].kindword.value(), "start_hooks");
    assert!(agent.hooks[0].host.is_none());
    assert_eq!(agent.mcps.len(), 2);
}

#[test]
fn two_instantiations_of_one_class_are_two_agents() {
    let source = format!(
        "{}new alice_pa: Assistant(slug = \"alice-pa\", cmd = alice_cmd, ws = notes);\n\
         new bob_pa: Assistant(slug = \"bob-pa\", cmd = alice_cmd, ws = notes);\n",
        AGENT_DOC
    );
    let config = resolved(&source);
    assert_eq!(config.agents.len(), 2);
    assert_eq!(config.agents[1].slug.value(), "bob-pa");
}

#[test]
fn an_agent_handle_is_its_slug_where_it_states_none() {
    let source = concat!(
        "agent Assistant() {\n    name = \"Assistant\";\n}\n",
        "new alice_pa: Assistant();\n",
    );
    assert_eq!(
        refusal(source),
        "`alice_pa` is not a legal agent identity (lowercase, digits, `-`); \
         state one: `slug = \"alice-pa\";`"
    );
}

#[test]
fn an_agent_instantiation_takes_arguments_and_not_a_body() {
    let source = format!(
        "{}new alice_pa: Assistant(slug = \"alice-pa\", cmd = alice_cmd, ws = notes) \
         {{ model = \"opus\"; }}\n",
        AGENT_DOC
    );
    assert_eq!(
        refusal(&source),
        "an agent instantiation takes arguments, not a body; per-instance values \
         are class parameters"
    );
}

#[test]
fn an_argument_names_a_parameter_the_class_has() {
    assert_eq!(
        refusal(&agent_doc(
            "slug = \"alice-pa\", cmd = alice_cmd, ws = notes, skin = \"bench\""
        )),
        "`Assistant` has no parameter `skin`; it takes `slug: String`, `cmd: Channel`, \
         `ws: Repo`, `model: String`"
    );
}

/// An instantiation that never reached the model is still a declaration.
///
/// A grant naming it must not report the handle as nothing: the one mistake is
/// the argument, and the grants that mention the agent are collateral.
#[test]
fn an_agent_dropped_before_emission_is_still_a_principal() {
    let doc = format!(
        concat!(
            "{}",
            "grant alice_pa subscribe exact \"local:alice.cmd\";\n",
            "grant alice_pa publish exact \"local:alice.cmd\";\n",
        ),
        agent_doc("slug = \"alice-pa\", cmd = alice_cmd, ws = notes, skin = \"bench\"")
    );
    assert_eq!(
        refusal(&doc),
        "`Assistant` has no parameter `skin`; it takes `slug: String`, `cmd: Channel`, \
         `ws: Repo`, `model: String`"
    );
}

/// The same for a consumer whose class did not resolve.
#[test]
fn a_consumer_whose_class_is_unknown_is_still_a_principal() {
    assert_eq!(
        refusals(concat!(
            "new alice_box: Missing { };\n",
            "grant alice_box subscribe exact \"local:alice.cmd\";\n",
        )),
        vec!["`Missing` is not declared in this file".to_string()]
    );
}

/// And for a consumer whose class resolves but may not be placed here.
///
/// The class is a symbol, so the withhold that keeps the grant honest is the
/// one made before the placement rules are read, not the one after.
#[test]
fn a_consumer_refused_its_placement_is_still_a_principal() {
    assert_eq!(
        refusal(concat!(
            "component Panel { abi = processor; requires = []; }\n",
            "new alice_box: Panel { };\n",
            "grant alice_box subscribe exact \"local:alice.cmd\";\n",
        )),
        "a top-level instance is loaded from an installed component package, and the class \
         `Panel` is declared in the configuration tree, not in a packaged module — declare it \
         in a module imported as `use @<name>::*;`"
    );
}

/// An assembly handle is not an entity, so a grant may not name it.
///
/// Both directions of the one deliberate hole in the withholding invariant:
/// the handle stays a non-principal whether the instantiation expanded or not.
const POD: &str = concat!(
    "assembly Pod(slug: String) {\n",
    "    channel messages at f\"brenn:{slug}.messages\";\n",
    "}\n",
);

#[test]
fn a_grant_may_not_name_an_assembly_handle() {
    let source = format!(
        "{POD}new alice: Pod(slug = \"alice\");\ngrant alice subscribe exact \"local:alice.cmd\";\n"
    );
    assert_eq!(
        refusal(&source),
        "`alice` is not a running entity; a grant names a surface, an agent, \
         a remote or a consumer"
    );
}

#[test]
fn an_assembly_that_did_not_expand_keeps_its_handle_a_non_principal() {
    let source = format!(
        "{POD}new alice: Pod(name = \"alice\");\ngrant alice subscribe exact \"local:alice.cmd\";\n"
    );
    assert_eq!(
        refusals(&source),
        vec![
            "`Pod` has no parameter `name`; it takes `slug: String`".to_string(),
            "`Pod` takes `slug`, and this instantiation states no value for it".to_string(),
            "`alice` is not a running entity; a grant names a surface, an agent, \
             a remote or a consumer"
                .to_string(),
        ]
    );
}

/// What a refused instantiation would have stamped is declared all the same.
///
/// The entities never reach the model, so absence there says nothing about
/// whether the operator wrote them; reporting their grants would fan one bad
/// argument out into one lie per grant.
#[test]
fn a_grant_on_a_stamped_entity_survives_a_refused_instantiation() {
    let source = concat!(
        "agent Assistant(slug: String) {\n",
        "    slug = slug;\n",
        "    model = \"sonnet\";\n",
        "}\n",
        "assembly Pod(slug: String) {\n",
        "    new pa: Assistant(slug = slug);\n",
        "}\n",
        "new alice: Pod(name = \"alice\");\n",
        "grant alice.pa subscribe exact \"local:alice.cmd\";\n",
    );
    assert_eq!(
        refusals(source),
        vec![
            "`Pod` has no parameter `name`; it takes `slug: String`".to_string(),
            "`Pod` takes `slug`, and this instantiation states no value for it".to_string(),
        ]
    );
}

/// A knot of instantiations that wait on each other stamps nothing, and the
/// entities it would have stamped stay declared.
///
/// The deadlock is the only thing wrong here; a grant naming an entity inside
/// the knot must not add a second, false diagnostic.
#[test]
fn a_grant_on_a_stamped_entity_survives_a_mutual_wait_knot() {
    let source = concat!(
        "agent Assistant(slug: String) {\n",
        "    slug = slug;\n",
        "    model = \"sonnet\";\n",
        "}\n",
        "assembly Pod(slug: String, feed: Channel) {\n",
        "    channel messages at f\"brenn:{slug}.messages\";\n",
        "    new pa: Assistant(slug = slug);\n",
        "}\n",
        "new alice: Pod(slug = \"alice\", feed = bob.messages);\n",
        "new bob: Pod(slug = \"bob\", feed = alice.messages);\n",
        "grant alice.pa subscribe exact \"local:alice.cmd\";\n",
    );
    assert_eq!(
        refusals(source),
        vec![
            "these instantiations wait on each other, so none of them can expand: \
             `alice`, `bob`"
                .to_string()
        ]
    );
}

/// A withheld repo is declared, and a grant still may not name one.
///
/// The two mistakes are independent, so the first compile states both rather
/// than making the operator fix the body to discover the grant.
#[test]
fn a_grant_naming_a_withheld_repo_still_says_a_repo_is_no_principal() {
    assert_eq!(
        refusals(concat!(
            "repo notes {\n    remote = nowhere;\n}\n",
            "grant notes publish exact \"local:alice.cmd\";\n",
        )),
        vec![
            "`nowhere` is not declared in this file".to_string(),
            "`notes` is not a running entity; a grant names a surface, an agent, \
             a remote or a consumer"
                .to_string(),
        ]
    );
}

#[test]
fn an_argument_is_written_once() {
    assert_eq!(
        refusal(&agent_doc(
            "slug = \"alice-pa\", slug = \"bob-pa\", cmd = alice_cmd, ws = notes"
        )),
        "argument `slug` is written twice"
    );
}

#[test]
fn a_parameter_with_no_default_is_stated() {
    assert_eq!(
        refusal(&agent_doc("slug = \"alice-pa\", cmd = alice_cmd")),
        "`Assistant` takes `ws`, and this instantiation states no value for it"
    );
}

#[test]
fn an_argument_has_the_type_its_parameter_declared() {
    assert_eq!(
        refusal(&agent_doc("slug = 7, cmd = alice_cmd, ws = notes")),
        "parameter `slug` is a `String`; this is an integer"
    );
}

#[test]
fn an_entity_parameter_is_named_and_not_written() {
    assert_eq!(
        refusal(&agent_doc(
            "slug = \"alice-pa\", cmd = \"brenn:alice.cmd\", ws = notes"
        )),
        "parameter `cmd` is a `Channel`; name one, rather than writing a string"
    );
}

#[test]
fn a_channel_parameter_names_a_channel() {
    assert_eq!(
        refusal(&agent_doc("slug = \"alice-pa\", cmd = notes, ws = notes")),
        "`notes` names a repo, not a channel"
    );
}

#[test]
fn a_repo_parameter_names_a_repo() {
    assert_eq!(
        refusal(&agent_doc(
            "slug = \"alice-pa\", cmd = alice_cmd, ws = alice_cmd"
        )),
        "parameter `ws` is a `Repo`; `alice_cmd` is a channel"
    );
}

#[test]
fn an_entity_parameter_has_no_default() {
    let source = "agent Assistant(ws: Repo = \"notes\") {\n    name = \"Assistant\";\n}\n";
    assert_eq!(
        refusal(source),
        "a `Repo` parameter names an entity, and a default is a literal; \
         every instantiation states this one"
    );
}

#[test]
fn a_mount_names_a_repo() {
    let source = concat!(
        "channel alice_cmd at \"brenn:alice.cmd\";\n",
        "agent Assistant() {\n    name = \"Assistant\";\n    mount alice_cmd;\n}\n",
        "new alice-pa: Assistant();\n",
    );
    assert_eq!(
        refusal(source),
        "a mount names a repo; `alice_cmd` is a channel"
    );
}

#[test]
fn an_mcp_reference_names_an_mcp_server() {
    let source = concat!(
        "repo notes {\n    remote = \"https://example.com/notes.git\";\n}\n",
        "agent Assistant() {\n    name = \"Assistant\";\n    mcp_server notes;\n}\n",
        "new alice-pa: Assistant();\n",
    );
    assert_eq!(
        refusal(source),
        "`notes` names a repo, not an mcp server; write a body to define one here"
    );
}

#[test]
fn an_inline_mcp_definition_shadows_nothing() {
    let source = concat!(
        "mcp_server tools {\n    command = \"tools\";\n}\n",
        "agent Assistant() {\n",
        "    name = \"Assistant\";\n",
        "    mcp_server tools {\n        command = \"other\";\n    }\n",
        "}\n",
        "new alice-pa: Assistant();\n",
    );
    assert_eq!(
        refusal(source),
        "`tools` is already an mcp server; nothing shadows here"
    );
}

#[test]
fn a_class_body_resolves_in_the_file_that_declared_it() {
    let config = resolved_tree(&[
        (
            "",
            concat!(
                "use pods::Assistant;\n",
                "new alice-pa: Assistant(slug = \"alice-pa\");\n",
            ),
        ),
        (
            "pods",
            concat!(
                "const flavor = \"sandbox\";\n",
                "agent Assistant(slug: String) {\n",
                "    slug = slug;\n",
                "    name = f\"{flavor} assistant\";\n",
                "}\n",
            ),
        ),
    ]);
    let name = config.agents[0].attrs.name.as_ref().expect("a name");
    assert_eq!(name.value.value(), &RValue::Str("sandbox assistant".into()));
}

#[test]
fn an_instantiation_does_not_repeat_a_refused_parameter_type() {
    // The definition site refuses the type; binding an argument against a type
    // the language does not have would only say it again, and wrongly.
    let messages = refusals(
        "\
agent Pa(mode: Surface) {
    slug = \"alice\";
}

new alice: Pa(mode = \"panel\");
",
    );
    assert_eq!(
        messages,
        [
            "`Surface` is not a parameter type; expected one of String, Int, Bool, Table, \
             Channel, Agent, Repo, Principal"
                .to_string()
        ]
    );
}

#[test]
fn a_surface_slug_the_wire_cannot_carry_is_refused() {
    assert_eq!(
        refusal(concat!(
            "component Shell { abi = processor; requires = []; }\n",
            "surface alice_desk {\n",
            "    grants = [subscribe];\n",
            "    slug = \"alice/desk\";\n",
            "    new shell: Shell { chrome = true; grants = []; } }\n",
        )),
        "`alice/desk` is not a legal surface identity (letters, digits, `.`, `_`, \
         `~`, `-`); state one: `slug = \"alice-desk\";`"
    );
}

#[test]
fn a_slug_of_nothing_legal_is_told_to_write_a_name() {
    assert_eq!(
        refusal(concat!(
            "component Shell { abi = processor; requires = []; }\n",
            "surface alice_desk {\n",
            "    grants = [subscribe];\n",
            "    slug = \"///\";\n",
            "    new shell: Shell { chrome = true; grants = []; } }\n",
        )),
        "`///` is not a legal surface identity (letters, digits, `.`, `_`, `~`, \
         `-`); state one: `slug = \"a-name\";`"
    );
}

#[test]
fn a_component_instance_name_carries_no_double_hyphen() {
    assert_eq!(
        refusal(
            &surface_doc("    abi = processor; requires = [];\n", "")
                .replace("new p1:", "new panel--one:")
        ),
        "`panel--one` is not a legal component instance name (lowercase, digits and \
         single `-`, starting with a letter or digit)"
    );
}

#[test]
fn a_grant_names_a_plane_the_language_has() {
    assert_eq!(
        refusal(concat!(
            "remote bob_pod {\n",
            "    token_file = \"/t\";\n",
            "    grants = [subscribe];\n",
            "}\n",
            "grant bob_pod pubish prefix \"brenn:alice-desk.\";\n",
        )),
        "`pubish` is not a plane; a grant names `subscribe` or `publish`"
    );
}

#[test]
fn a_grant_names_something_authority_can_be_held_by() {
    assert_eq!(
        refusal(concat!(
            "channel alice_cmd at \"brenn:alice.cmd\";\n",
            "grant alice_cmd subscribe prefix \"brenn:alice-desk.\";\n",
        )),
        "`alice_cmd` is not a running entity; a grant names a surface, an agent, \
         a remote or a consumer"
    );
}

// ── addresses read as a whole document ───────────────────────────────────────

#[test]
fn two_channels_may_not_declare_one_address() {
    let errors = compile(concat!(
        "channel alice_in at \"brenn:alice-desk.in.messages\";\n",
        "channel alice_also at \"brenn:alice-desk.in.messages\";\n",
    ))
    .expect_err("one address, two identities");
    assert_eq!(errors.len(), 1);
    assert_eq!(
        errors[0].message,
        "two channels declare the address `brenn:alice-desk.in.messages`"
    );
    assert_eq!(errors[0].related.len(), 1);
    assert_eq!(errors[0].related[0].0, "`alice_in` declares it here");
}

#[test]
fn a_misspelled_matcher_kind_is_refused_at_the_matcher() {
    let errors = compile(concat!(
        "channel alice_in at \"brenn:alice-desk.in.messages\";\n",
        "surface panel {\n    grants = [];\n",
        "    acl subscribe [exakt \"brenn:alice-desk.in.messages\"];\n",
        "    new shell: Shell { chrome = true; grants = []; }\n}\n",
        "component Shell { abi = processor; requires = []; }\n",
    ))
    .expect_err("`exakt` spells neither kind");
    assert_eq!(errors.len(), 1);
    assert_eq!(
        errors[0].message,
        "`exakt` is not a matcher kind; matchers are `exact`, `prefix`, `topic_filter`, \
         `endpoint`, `client`"
    );
    // The kind word, not the address it precedes: the typo is in the keyword.
    assert_eq!(errors[0].line_col(), Some((4, 20)));
}

#[test]
fn a_misspelled_matcher_kind_in_a_grant_is_refused_too() {
    assert_eq!(
        refusal(concat!(
            "component Shell { abi = processor; requires = []; }\n",
            "surface panel {\n    grants = [];\nnew shell: Shell { chrome = true; grants = []; } }\n",
            "grant panel subscribe exakt \"brenn:alice-desk.in.messages\";\n",
        )),
        "`exakt` is not a matcher kind; matchers are `exact`, `prefix`, `topic_filter`, \
         `endpoint`, `client`"
    );
}

/// A tuning is not an identity, so the address-uniqueness check does not see
/// one. Whether the address it names may be tuned at all is derivation's, and a
/// declarable address like this one is refused there.
#[test]
fn a_tuning_is_not_a_declaration_and_collides_with_nothing() {
    let config = resolved(concat!(
        "channel alice_in at \"brenn:alice-desk.in.messages\";\n",
        "channel at \"brenn:alice-desk.in.messages\" {\n    push_depth = 8;\n}\n",
        "channel at prefix \"brenn:alice-desk.\" {\n    push_depth = 8;\n}\n",
    ));
    assert_eq!(config.channels.len(), 1);
    assert_eq!(config.tunings.len(), 2);
    let prefixes: Vec<bool> = config
        .tunings
        .iter()
        .map(|tuning| tuning.is_prefix)
        .collect();
    assert_eq!(prefixes, vec![false, true]);
}

/// A declaration names one channel, so the family word has nothing to mean
/// there and is refused rather than dropped. The refused channel still takes
/// its id slot (the prepass minted the id); the second declaration here checks
/// that: dropping the entry would leave `bob`'s id pointing one place short,
/// and the position assert in `emit_channel` would fire.
///
/// The surface binds the refused handle, so the one-diagnostic assertion is
/// about the consequences too: the entry stays reachable under its family
/// address, and nothing downstream says a second thing about it.
#[test]
fn a_prefix_on_a_declaration_is_refused() {
    let source = concat!(
        "channel alice at prefix \"brenn:alice.\" {\n    push_depth = 4;\n}\n",
        "channel bob at \"brenn:bob.in.messages\";\n",
        "component Panel {\n    abi = processor; requires = [];\n    in messages;\n}\n",
        "surface alice_desk {\n    grants = [subscribe];\n",
        "    new p1: Panel {\n        chrome = true;\n        in messages <- alice;\n    }\n}\n",
    );
    let diagnostics = resolve_errors(source);
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        diagnostics[0].message,
        "`prefix` names the family a handle-less tuning block tunes; a declaration \
         names exactly one channel, written `channel alice at \
         \"brenn:alice.in.messages\"`"
    );
    // The flag is a bare `bool` in the AST; the address is the nearest anchor.
    assert_eq!(diagnostics[0].line_col(), at(source, "\"brenn:alice."));
}

/// The word is refused off the AST flag, so an address the prepass could not
/// resolve does not hide it: one compile reports both, rather than the author
/// fixing the address and meeting the `prefix` refusal on the next run.
#[test]
fn a_prefix_refusal_survives_an_address_that_does_not_resolve() {
    assert_eq!(
        refusals("channel alice at prefix \"alice.\" {\n    push_depth = 4;\n}\n"),
        vec![
            "address `alice.` names no scheme; expected one of \
             brenn:, ephemeral:, local:, webhook:, mqtt:"
                .to_string(),
            "`prefix` names the family a handle-less tuning block tunes; a declaration \
             names exactly one channel, written `channel alice at \
             \"brenn:alice.in.messages\"`"
                .to_string(),
        ]
    );
}

#[test]
fn a_stamped_prefix_refusal_survives_an_address_that_does_not_resolve() {
    assert_eq!(
        refusals(concat!(
            "assembly Pod(slug: String) {\n",
            "    channel messages at prefix f\"{slug}.\";\n",
            "}\n",
            "new alice: Pod(slug = \"alice\");\n",
        )),
        vec![
            "address `alice.` names no scheme; expected one of \
             brenn:, ephemeral:, local:, webhook:, mqtt:"
                .to_string(),
            "`prefix` names the family a handle-less tuning block tunes; a declaration \
             names exactly one channel, written `channel alice at \
             \"brenn:alice.in.messages\"`"
                .to_string(),
        ]
    );
}

#[test]
fn every_repeat_of_an_address_is_reported_against_the_first_holder() {
    let errors = compile(concat!(
        "channel alice_in at \"brenn:alice-desk.in.messages\";\n",
        "channel alice_also at \"brenn:alice-desk.in.messages\";\n",
        "channel alice_third at \"brenn:alice-desk.in.messages\";\n",
    ))
    .expect_err("one address, three identities");
    assert_eq!(errors.len(), 2);
    for error in &errors {
        assert_eq!(error.related[0].0, "`alice_in` declares it here");
    }
}

#[test]
fn every_repeat_of_an_identity_is_reported_against_the_first_holder() {
    let errors = compile(concat!(
        "surface one {\n    grants = [];\n    slug = \"panel\";\n    \
         new shell: Shell { chrome = true; grants = []; }\n}\n",
        "surface two {\n    grants = [];\n    slug = \"panel\";\n    \
         new shell: Shell { chrome = true; grants = []; }\n}\n",
        "surface three {\n    grants = [];\n    slug = \"panel\";\n    \
         new shell: Shell { chrome = true; grants = []; }\n}\n",
        "component Shell { abi = processor; requires = []; }\n",
    ))
    .expect_err("one slug, three surfaces");
    assert_eq!(errors.len(), 2);
    for error in &errors {
        assert_eq!(error.related[0].0, "the other one is here");
        // The first surface holds the identity; both repeats cite it.
        assert_eq!(
            error.related[0].1.line_col_inner().map(|p| p.line + 1),
            Some(3)
        );
    }
}

#[test]
fn a_binding_names_a_declared_channel_rather_than_its_address() {
    assert_eq!(
        refusal(&surface_doc(
            "    abi = processor; requires = [];\n    in messages;\n",
            "        in messages <- \"brenn:alice-desk.in.messages\";\n",
        )),
        "`brenn:alice-desk.in.messages` is the address channel `messages` declares; \
         name the channel, not its address"
    );
}

#[test]
fn a_subscription_names_a_declared_channel_rather_than_its_address() {
    assert_eq!(
        refusal(concat!(
            "channel alice_cmd at \"brenn:alice.cmd\";\n",
            "agent Assistant() {\n",
            "    slug = \"alice-pa\";\n",
            "    model = \"sonnet\";\n",
            "    subscribe \"brenn:alice.cmd\";\n",
            "}\n",
            "new alice_pa: Assistant();\n",
        )),
        "`brenn:alice.cmd` is the address channel `alice_cmd` declares; \
         name the channel, not its address"
    );
}

#[test]
fn an_exact_matcher_names_a_declared_channel_rather_than_its_address() {
    assert_eq!(
        refusal(concat!(
            "channel alice_cmd at \"brenn:alice.cmd\";\n",
            "remote bob_pod {\n",
            "    token_file = \"/t\";\n",
            "    grants = [subscribe];\n",
            "    acl subscribe [exact \"brenn:alice.cmd\"];\n",
            "}\n",
        )),
        "`brenn:alice.cmd` is the address channel `alice_cmd` declares; \
         name the channel, not its address"
    );
}

#[test]
fn a_prefix_matcher_over_a_declared_address_is_a_family_and_stands() {
    resolved(concat!(
        "channel alice_cmd at \"brenn:alice.cmd\";\n",
        "remote bob_pod {\n",
        "    token_file = \"/t\";\n",
        "    grants = [subscribe];\n",
        "    acl subscribe [prefix \"brenn:alice.cmd\"];\n",
        "}\n",
    ));
}

#[test]
fn every_carrier_of_a_literal_address_is_held_to_the_one_spelling_rule() {
    let messages = refusals(concat!(
        "channel alice_cmd at \"brenn:alice.cmd\";\n",
        packaged!(),
        "component Sink {\n",
        "    abi = processor; requires = [];\n",
        "    out events;\n",
        "}\n",
        packaged!(),
        "component Shell { abi = processor; requires = []; }\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    acl subscribe [exact \"brenn:alice.cmd\"];\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
        "new alice_sink: Sink {\n",
        "    grants = [ports];\n",
        "    acl publish [exact \"brenn:alice.cmd\"];\n",
        "    out events -> \"brenn:alice.cmd\";\n",
        "}\n",
        "grant alice_desk subscribe exact \"brenn:alice.cmd\";\n",
    ));
    let expected = "`brenn:alice.cmd` is the address channel `alice_cmd` declares; \
                    name the channel, not its address";
    // Four carriers: a surface acl, a consumer acl, a consumer binding, a grant.
    assert_eq!(messages, vec![expected; 4]);
}

/// A matcher is writable in any value position, and the one-spelling rule
/// deliberately does not reach there: an attribute value names no channel.
#[test]
fn a_matcher_in_an_attribute_value_is_outside_the_one_spelling_rule() {
    resolved(concat!(
        "channel alice_cmd at \"brenn:alice.cmd\";\n",
        "component Shell { abi = processor; requires = []; }\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    skin = exact \"brenn:alice.cmd\";\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
    ));
}

#[test]
fn a_literal_address_no_channel_declares_is_how_a_local_plane_is_named() {
    let config = resolved(concat!(
        packaged!(),
        "component Sink {\n    abi = processor; requires = [];\n    out events;\n}\n",
        packaged!(),
        "new alice_sink: Sink {\n",
        "    out events -> \"local:brenn/takeover\";\n",
        "}\n",
    ));
    match &config.consumers[0].bindings[0].chan {
        Some(RChanRef::Addr(address)) => assert_eq!(address.value(), "local:brenn/takeover"),
        other => panic!("expected a literal address, found {other:?}"),
    }
}

// ── entity bodies report every refusal they hold ─────────────────────────────

#[test]
fn every_bad_value_in_a_surface_body_reaches_one_report() {
    let errors = refusals(concat!(
        "component Shell { abi = processor; requires = []; }\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    skin = nowhere;\n",
        "    allowed_users = elsewhere;\n",
        "    acl subscribe [exact missing];\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
    ));
    assert_eq!(errors.len(), 3, "{errors:?}");
    for name in ["nowhere", "elsewhere", "missing"] {
        assert!(
            errors.iter().any(|error| error.contains(name)),
            "{name}: {errors:?}"
        );
    }
}

#[test]
fn a_surface_whose_body_was_refused_is_not_in_the_model() {
    // The refusal is what fails the compile; the point here is that the
    // half-resolved surface never reaches a later pass. Two surfaces sharing
    // one identity is a refusal of its own, and it is absent.
    let errors = refusals(concat!(
        "component Shell { abi = processor; requires = []; }\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    slug = \"panel\";\n",
        "    skin = nowhere;\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
        "surface alice_wall {\n",
        "    grants = [subscribe];\n",
        "    slug = \"panel\";\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_bad_attr_elsewhere_does_not_hide_an_illegal_slug() {
    let errors = refusals(concat!(
        "component Shell { abi = processor; requires = []; }\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    slug = \"alice/desk\";\n",
        "    skin = nowhere;\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
    ));
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(
        errors.iter().any(|error| error.contains("nowhere")),
        "{errors:?}"
    );
    assert!(
        errors
            .iter()
            .any(|error| error.contains("is not a legal surface identity")),
        "{errors:?}"
    );
}

#[test]
fn a_refused_slug_value_is_not_checked_as_an_identity() {
    // The slug's own value was refused, so there is no text to check the
    // charset of: one diagnostic, not a second about a substituted value.
    let errors = refusals(concat!(
        "component Shell { abi = processor; requires = []; }\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    slug = nowhere;\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_consumer_whose_body_was_refused_is_not_in_the_model() {
    // The same rule every other entity follows: a substituted value never
    // reaches a later pass, so the two consumers sharing one identity is not
    // reported and the one real mistake is.
    let errors = refusals(concat!(
        packaged!(),
        "component Sink {\n",
        "    abi = processor; requires = [];\n",
        "}\n",
        packaged!(),
        "new alice_sink: Sink {\n",
        "    slug = \"sink\";\n",
        "    store_path = nowhere;\n",
        "}\n",
        "new bob_sink: Sink {\n",
        "    slug = \"sink\";\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_consumer_with_a_refused_slug_value_does_not_fall_back_to_its_handle() {
    // A dropped `slug` key would name the consumer after its handle, and that
    // is a different identity — here one another consumer already holds. The
    // refusal is the only diagnostic; no invented collision.
    let errors = refusals(concat!(
        packaged!(),
        "component Sink {\n",
        "    abi = processor; requires = [];\n",
        "}\n",
        packaged!(),
        "new alice_sink: Sink {\n",
        "    slug = nowhere;\n",
        "}\n",
        "new bob_sink: Sink {\n",
        "    slug = \"alice_sink\";\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_refused_component_body_withholds_its_surface() {
    // A component's body is part of the surface's: a substituted value in one
    // leaves the surface half-resolved, so the identity collision it would
    // have raised is not reported.
    let errors = refusals(concat!(
        "component Panel {\n    abi = processor; requires = [];\n}\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    slug = \"panel\";\n",
        "    new panel: Panel {\n",
        "        chrome = nowhere;\n",
        "    }\n",
        "}\n",
        "surface alice_wall {\n",
        "    grants = [subscribe];\n",
        "    slug = \"panel\";\n",
        "    new shell: Shell { chrome = true; grants = []; }\n",
        "}\n",
        "component Shell { abi = processor; requires = []; }\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_channel_with_a_refused_body_keeps_its_position() {
    // A channel is emitted whatever its body did: the id was minted with the
    // address, so dropping it would leave every later id pointing one place
    // short. Both bad values are reported and the attrs are discarded.
    let errors = refusals(concat!(
        "channel first at \"brenn:alice-desk.in.p1\" {\n",
        "    description = nowhere;\n",
        "    send_rate = elsewhere;\n",
        "}\n",
        "channel second at \"brenn:alice-desk.out.p1\";\n",
        "component Shell { abi = processor; requires = []; }\n",
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    acl subscribe [exact second];\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
    ));
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(
        errors.iter().any(|error| error.contains("nowhere")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|error| error.contains("elsewhere")),
        "{errors:?}"
    );
}

#[test]
fn every_bad_value_in_an_agent_body_reaches_one_report() {
    let errors = refusals(concat!(
        "agent Assistant() {\n",
        "    slug = \"alice-pa\";\n",
        "    model = nowhere;\n",
        "    working_dir = elsewhere;\n",
        "}\n",
        "new alice_pa: Assistant();\n",
    ));
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(
        errors.iter().any(|error| error.contains("nowhere")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|error| error.contains("elsewhere")),
        "{errors:?}"
    );
}

#[test]
fn every_bad_value_in_a_named_definition_reaches_one_report() {
    let errors = refusals(concat!(
        "repo notes {\n",
        "    remote = nowhere;\n",
        "    auto_pull = elsewhere;\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 2, "{errors:?}");
    // Both messages are the two refused values: the handle is legal, so
    // neither of them is an identity error.
    for name in ["nowhere", "elsewhere"] {
        assert!(
            errors.iter().any(|error| error.contains(name)),
            "{name}: {errors:?}"
        );
    }
}

#[test]
fn a_webhook_block_reports_its_bad_value_and_its_nested_block_at_once() {
    let errors = refusals(concat!(
        "webhook push_alice {\n",
        "    slug = \"push-alice\";\n",
        "    mount = \"/webhooks/push-alice\";\n",
        "    signature { scheme = bearer-token; header = nowhere; nested { header = \"x\"; } }\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(
        errors.iter().any(|error| error.contains("nowhere")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|error| {
            error == "the `signature` block holds no sub-blocks, so `nested` has no meaning here"
        }),
        "{errors:?}"
    );
}

#[test]
fn a_withheld_named_definition_still_has_its_handle_checked() {
    // A repo's identity is its handle, so the spelling question stands
    // whatever the body did — and the pass that would have asked it is one the
    // withheld repo never reaches.
    let errors = refusals("repo alice_notes {\n    remote = nowhere;\n}\n");
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(
        errors.iter().any(|error| error.contains("nowhere")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|error| error
            == "`alice_notes` is not a legal repo identity (lowercase, digits, `-`); \
                rename the repo `alice-notes`"),
        "{errors:?}"
    );
}

#[test]
fn a_withheld_mcp_server_has_no_identity_to_check() {
    // An mcp server has no wire identity, so its handle is not an identity to
    // spell-check: the refused value is the only diagnostic.
    let errors = refusals("mcp_server alice_tools {\n    command = nowhere;\n}\n");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

/// The `command` of the top-level server an agent's first mcp entry names.
fn referenced_command(config: &ResolvedConfig, agent: &str) -> String {
    let agent = config
        .agents
        .iter()
        .find(|candidate| candidate.handle.dotted() == agent)
        .expect("the agent was emitted");
    let RMcp::Ref { id, .. } = &agent.mcps[0] else {
        panic!("a reference, not an inline definition: {:?}", agent.mcps[0]);
    };
    match config.mcp_servers[id.0].attrs.command.value.value() {
        RValue::Str(command) => command.clone(),
        other => panic!("a string command: {other:?}"),
    }
}

#[test]
fn an_mcp_reference_binds_the_server_its_own_file_declares() {
    // Both files spell their server `foo`; each agent gets its own file's.
    let config = resolved_tree(&[
        (
            "",
            concat!(
                "use b::Other;\n",
                "mcp_server foo {\n    command = \"main-tools\";\n}\n",
                "agent Mine() {\n    name = \"Mine\";\n    mcp_server foo;\n}\n",
                "new alice-pa: Mine();\n",
                "new bob-pa: Other();\n",
            ),
        ),
        (
            "b",
            concat!(
                "mcp_server foo {\n    command = \"b-tools\";\n}\n",
                "agent Other() {\n    name = \"Other\";\n    mcp_server foo;\n}\n",
            ),
        ),
    ]);
    assert_eq!(config.mcp_servers.len(), 2);
    assert_eq!(referenced_command(&config, "alice-pa"), "main-tools");
    assert_eq!(referenced_command(&config, "bob-pa"), "b-tools");
}

#[test]
fn an_mcp_reference_reaches_a_server_declared_in_a_later_file() {
    // The root is emitted first, so the server it imports is not yet pushed
    // when the root's own items come up.
    let config = resolved_tree(&[
        (
            "",
            concat!(
                "use b::foo;\n",
                "agent Mine() {\n    name = \"Mine\";\n    mcp_server foo;\n}\n",
                "new alice-pa: Mine();\n",
            ),
        ),
        ("b", "mcp_server foo {\n    command = \"b-tools\";\n}\n"),
    ]);
    assert_eq!(referenced_command(&config, "alice-pa"), "b-tools");
}

#[test]
fn a_stamped_agent_binds_the_server_its_class_file_declares() {
    // The assembly is instantiated from the root, which declares a `foo` of
    // its own; the stamped agent's class is `b`'s, and so is its server.
    let config = resolved_tree(&[
        (
            "",
            concat!(
                "use b::Pod;\n",
                "mcp_server foo {\n    command = \"main-tools\";\n}\n",
                "new alice: Pod(slug = \"alice\");\n",
            ),
        ),
        (
            "b",
            concat!(
                "mcp_server foo {\n    command = \"b-tools\";\n}\n",
                "agent Other(slug: String) {\n    slug = slug;\n    mcp_server foo;\n}\n",
                "assembly Pod(slug: String) {\n    new pa: Other(slug = f\"{slug}-pa\");\n}\n",
            ),
        ),
    ]);
    assert_eq!(referenced_command(&config, "alice.pa"), "b-tools");
}

/// A matcher in a top-level server's body resolves under the document's
/// channels, a stamped one included; whether a matcher is a legal mcp value is
/// lowering's question, not the resolver's.
#[test]
fn a_top_level_server_body_resolves_channel_matchers() {
    let config = resolved(&format!(
        "{POD}{}new alice: Pod(slug = \"alice\");\n\
         mcp_server tools {{\n    command = \"tools\";\n    \
         env = {{ declared = exact notes, stamped = exact alice.messages }};\n}}\n",
        durable("notes", "brenn:bob.notes"),
    ));
    assert_eq!(config.mcp_servers.len(), 1);
}

#[test]
fn a_remote_whose_body_was_refused_is_not_in_the_model() {
    // Two files each declaring `bob_pod` resolve to one identity; the refused
    // one is withheld, so the collision is not reported and the one real
    // mistake is.
    let errors = refusals_tree(&[
        (
            "",
            concat!(
                "remote bob_pod {\n",
                "    token_file = nowhere;\n",
                "    grants = [subscribe];\n",
                "}\n",
            ),
        ),
        (
            "other",
            concat!(
                "remote bob_pod {\n",
                "    token_file = \"/t\";\n",
                "    grants = [subscribe];\n",
                "}\n",
            ),
        ),
    ]);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_refused_agent_slug_value_is_not_checked_as_an_identity() {
    // An agent spells identities in kebab and agent handles are snake case, so
    // a fallback to the handle here would tell the operator to state a slug
    // they did state. The refusal is the only diagnostic.
    let errors = refusals(concat!(
        "agent Assistant() {\n",
        "    slug = nowhere;\n",
        "}\n",
        "new alice_pa: Assistant();\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_refused_hook_block_withholds_its_agent() {
    // A hook block is part of the agent's body: an agent missing one is
    // half-resolved, so it is withheld and the identity it shares with the
    // second agent is not reported as a collision.
    let errors = refusals(concat!(
        "agent Assistant() {\n",
        "    slug = \"alice-pa\";\n",
        "    start_hooks {\n        host = nowhere;\n    }\n",
        "}\n",
        "agent Other() {\n",
        "    slug = \"alice-pa\";\n",
        "}\n",
        "new alice_pa: Assistant();\n",
        "new bob_pa: Other();\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_refused_inline_mcp_body_withholds_its_agent() {
    let errors = refusals(concat!(
        "agent Assistant() {\n",
        "    slug = \"alice-pa\";\n",
        "    mcp_server local {\n        command = nowhere;\n    }\n",
        "}\n",
        "agent Other() {\n",
        "    slug = \"alice-pa\";\n",
        "}\n",
        "new alice_pa: Assistant();\n",
        "new bob_pa: Other();\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_surface_missing_a_whole_component_is_withheld_too() {
    // A component whose class did not resolve leaves a larger hole than a
    // refused value in one does; the surface is withheld the same way, so the
    // identity it shares with the second surface is not reported.
    let errors = refusals(concat!(
        "surface alice_desk {\n",
        "    grants = [subscribe];\n",
        "    slug = \"panel\";\n",
        "    new panel: Nowhere { chrome = true; }\n",
        "}\n",
        "component Shell { abi = processor; requires = []; }\n",
        "surface alice_wall {\n",
        "    grants = [subscribe];\n",
        "    slug = \"panel\";\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("Nowhere"), "{errors:?}");
}

#[test]
fn a_grant_to_a_withheld_entity_is_not_a_missing_principal() {
    // The consumer was declared and is withheld for a mistake of its own;
    // reporting its grants as naming nothing would fan one bad value out into
    // one false diagnostic per grant.
    let errors = refusals(concat!(
        packaged!(),
        "component Sink {\n",
        "    abi = processor; requires = [];\n",
        "}\n",
        packaged!(),
        "new alice_sink: Sink {\n",
        "    store_path = nowhere;\n",
        "}\n",
        "grant alice_sink subscribe prefix \"brenn:alice-desk.\";\n",
    ));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

#[test]
fn a_tuning_with_a_refused_body_reports_every_bad_value() {
    // A tuning is not in the id space, so a refused body drops it outright —
    // the counterpart of the declaration exception, and both bad values are
    // still reported.
    let errors = refusals(concat!(
        "channel at prefix \"brenn:alice-desk.\" {\n",
        "    description = nowhere;\n",
        "    send_rate = elsewhere;\n",
        "}\n",
    ));
    assert_eq!(errors.len(), 2, "{errors:?}");
    for name in ["nowhere", "elsewhere"] {
        assert!(
            errors.iter().any(|error| error.contains(name)),
            "{name}: {errors:?}"
        );
    }
}

#[test]
fn a_refused_value_in_an_assembly_body_is_reported_once_per_instantiation() {
    // Expansion clones the assembly's items, spans and all, so each stamped
    // entity carries the span the body was written with. Each instantiation
    // resolves under its own body verdict: two of them report two refusals,
    // and neither surface reaches the model.
    let errors = refusals(concat!(
        "component Shell { abi = processor; requires = []; }\nassembly Pod(look: String) {\n",
        "    surface panel {\n",
        "        grants = [subscribe];\n",
        "        skin = look;\n",
        "        allowed_users = nowhere;\n",
        "    new shell: Shell { chrome = true; grants = []; } }\n",
        "}\n",
        "new alice_pod: Pod(look = \"bench\");\n",
        "new bob_pod: Pod(look = \"bench\");\n",
    ));
    assert_eq!(errors.len(), 2, "{errors:?}");
    for error in &errors {
        assert!(error.contains("nowhere"), "{errors:?}");
    }
}

// ── the open-bodied `integration` section ────────────────────────────────────
//
// The one section with no key vocabulary: any key is legal and every value is
// carried, because what the keys mean belongs to the integration's own reader
// in the binary.

#[test]
fn an_integration_section_carries_every_key_it_was_written_with() {
    let config = resolved(concat!(
        "const root = \"/home/alice/kb\";\n",
        "integration graf {\n",
        "    command = \"graf\";\n",
        "    timeout_secs = 30;\n",
        "    strict = true;\n",
        "    env = { GRAF_ROOT = root };\n",
        "}\n",
    ));
    let section = &config.sections[0];
    assert_eq!(section.kindword.value(), "integration");
    assert_eq!(
        section.name.as_ref().map(Spanned::value),
        Some(&"graf".to_string())
    );
    assert_eq!(attr(section, "command"), &RValue::Str("graf".into()));
    assert_eq!(attr(section, "timeout_secs"), &RValue::Int(30));
    assert_eq!(attr(section, "strict"), &RValue::Bool(true));
    // A reference inside the body resolves like a reference anywhere: an open
    // body is open about its keys, not about its values.
    let RValue::Table(entries) = attr(section, "env") else {
        panic!("`env` is a table");
    };
    assert_eq!(entries[0].0, "GRAF_ROOT");
    assert_eq!(entries[0].1.value(), &RValue::Str("/home/alice/kb".into()));
}

#[test]
fn an_unresolvable_value_in_an_integration_section_is_reported() {
    let errors = refusals("integration graf { command = nowhere; }\n");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("nowhere"), "{errors:?}");
}

/// A deeper tree is written as an inline-table value, so the section itself
/// nests nothing and a block written inside it has no vocabulary and no reader.
#[test]
fn an_integration_section_holds_no_sub_blocks() {
    assert_eq!(
        refusal("integration graf {\n    limits { timeout_secs = 30; }\n}\n"),
        "the `integration` block holds no sub-blocks, so `limits` has no meaning here"
    );
}

#[test]
fn two_integration_sections_with_one_name_are_refused() {
    assert_eq!(
        refusal(concat!(
            "integration graf { command = \"graf\"; }\n",
            "integration graf { command = \"graf2\"; }\n",
        )),
        "a document states `integration graf` once, and this is the second"
    );
}

#[test]
fn two_integration_sections_under_two_names_both_stand() {
    let config = resolved(concat!(
        "integration graf { command = \"graf\"; }\n",
        "integration pfin { command = \"pf\"; }\n",
    ));
    assert_eq!(config.sections.len(), 2);
    let names: Vec<&str> = config
        .sections
        .iter()
        .map(|section| {
            section
                .name
                .as_ref()
                .expect("an integration section is named")
                .value()
                .as_str()
        })
        .collect();
    assert_eq!(names, ["graf", "pfin"]);
    assert_eq!(
        attr(&config.sections[0], "command"),
        &RValue::Str("graf".into())
    );
    assert_eq!(
        attr(&config.sections[1], "command"),
        &RValue::Str("pf".into())
    );
}

// ── `attachment_target` blocks ───────────────────────────────────────────────

/// The agent's targets reach the model in declaration order, each with its
/// `handler` block held and the handler's `type` carried as the word written.
#[test]
fn an_agents_attachment_targets_reach_the_model_in_order() {
    let config = resolved(concat!(
        "agent A() {\n",
        "    attachment_target import {\n",
        "        label = \"Import\";\n",
        "        accept = [\".ofx\"];\n",
        "        handler {\n",
        "            type = command;\n",
        "            program = \"pf\";\n",
        "            args = [\"import\", \"{ofx}\"];\n",
        "            file_roles = { ofx = [\".ofx\"] };\n",
        "        }\n",
        "    }\n",
        "    attachment_target receipt {\n",
        "        name = \"receipt-scan\";\n",
        "        label = \"Scan a receipt\";\n",
        "        accept = [\".jpg\"];\n",
        "        handler { type = command; program = \"pf\"; args = [\"scan\"]; }\n",
        "    }\n",
        "}\n",
        "new alice: A();\n",
    ));
    let targets = &config.agents[0].attachment_targets;
    assert_eq!(targets.len(), 2);
    assert_eq!(
        targets[0].name.as_ref().map(Spanned::value),
        Some(&"import".to_string())
    );
    assert_eq!(attr(&targets[0], "label"), &RValue::Str("Import".into()));
    let handler = &targets[0].subs[0];
    assert_eq!(handler.kindword.value(), "handler");
    assert_eq!(attr(handler, "type"), &RValue::Str("command".into()));
    // The `name` attr, where the block states one, overrides the block's own
    // name; this layer carries both and lowering picks.
    assert_eq!(
        attr(&targets[1], "name"),
        &RValue::Str("receipt-scan".into())
    );
}

#[test]
fn an_attachment_target_without_a_handler_is_refused() {
    assert_eq!(
        refusal(concat!(
            "agent A() {\n",
            "    attachment_target import { label = \"Import\"; accept = [\".ofx\"]; }\n",
            "}\n",
            "new alice: A();\n",
        )),
        "an `attachment_target` states no `handler` block: what an upload does has no default"
    );
}

#[test]
fn two_attachment_targets_with_one_name_are_refused() {
    let errors = refusals(concat!(
        "agent A() {\n",
        "    attachment_target import {\n",
        "        label = \"Import\";\n",
        "        accept = [\".ofx\"];\n",
        "        handler { type = command; program = \"pf\"; args = [\"import\"]; }\n",
        "    }\n",
        "    attachment_target import {\n",
        "        label = \"Import again\";\n",
        "        accept = [\".csv\"];\n",
        "        handler { type = command; program = \"pf\"; args = [\"import\"]; }\n",
        "    }\n",
        "}\n",
        "new alice: A();\n",
    ));
    let expected =
        "an agent states `attachment_target import` once, and this is the second".to_string();
    assert!(errors.contains(&expected), "{errors:?}");
}

#[test]
fn a_stray_block_in_an_attachment_target_is_refused() {
    let errors = refusals(concat!(
        "agent A() {\n",
        "    attachment_target import {\n",
        "        label = \"Import\";\n",
        "        accept = [\".ofx\"];\n",
        "        retries { max = 3; }\n",
        "        handler { type = command; program = \"pf\"; args = [\"import\"]; }\n",
        "    }\n",
        "}\n",
        "new alice: A();\n",
    ));
    assert!(
        errors.iter().any(|error| error.contains("retries")),
        "{errors:?}"
    );
}

#[test]
fn a_stray_block_as_an_attachment_targets_only_block_is_refused() {
    let errors = refusals(concat!(
        "agent A() {\n",
        "    attachment_target import {\n",
        "        label = \"Import\";\n",
        "        accept = [\".ofx\"];\n",
        "        retries { max = 3; }\n",
        "    }\n",
        "}\n",
        "new alice: A();\n",
    ));
    assert!(!errors.is_empty(), "a diagnostic, not a panic");
    assert!(
        errors.iter().any(|error| error.contains("retries")),
        "{errors:?}"
    );
}

/// Two handlers is two answers to what an upload runs, and the loser would be
/// invisible.
#[test]
fn two_handler_blocks_in_one_attachment_target_are_refused() {
    let errors = refusals(concat!(
        "agent A() {\n",
        "    attachment_target import {\n",
        "        label = \"Import\";\n",
        "        accept = [\".ofx\"];\n",
        "        handler { type = command; program = \"pf\"; args = [\"import\"]; }\n",
        "        handler { type = command; program = \"pf\"; args = [\"other\"]; }\n",
        "    }\n",
        "}\n",
        "new alice: A();\n",
    ));
    let expected = "an attachment target states `handler` once, and this is the second".to_string();
    assert!(errors.contains(&expected), "{errors:?}");
}

#[test]
fn a_handler_block_holds_no_sub_blocks() {
    let errors = refusals(concat!(
        "agent A() {\n",
        "    attachment_target import {\n",
        "        label = \"Import\";\n",
        "        accept = [\".ofx\"];\n",
        "        handler {\n",
        "            type = command;\n",
        "            program = \"pf\";\n",
        "            args = [\"import\"];\n",
        "            retries { max = 3; }\n",
        "        }\n",
        "    }\n",
        "}\n",
        "new alice: A();\n",
    ));
    assert!(
        errors.iter().any(|error| error
            == "the `handler` block holds no sub-blocks, so `retries` has no meaning here"),
        "{errors:?}"
    );
}

// ── `integration_config` blocks ──────────────────────────────────────────────

/// An agent's per-integration override trees reach the model keyed by the
/// block's name, with every key the open body wrote carried and resolved.
#[test]
fn an_agents_integration_configs_reach_the_model_in_order() {
    let config = resolved(concat!(
        "const data = \"/home/alice/data\";\n",
        "agent A() {\n",
        "    integration_config ledger {\n",
        "        env = { LEDGER_DATA = f\"{data}/ledger\" };\n",
        "    }\n",
        "    integration_config calendar {\n",
        "        timeout_secs = 30;\n",
        "    }\n",
        "}\n",
        "new alice: A();\n",
    ));
    let blocks = &config.agents[0].integration_configs;
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0].kindword.value(), "integration_config");
    assert_eq!(
        blocks[0].name.as_ref().map(Spanned::value),
        Some(&"ledger".to_string())
    );
    let RValue::Table(env) = attr(&blocks[0], "env") else {
        panic!("`env` is a table");
    };
    assert_eq!(
        env.iter()
            .map(|(key, value)| (key.as_str(), value.value().clone()))
            .collect::<Vec<_>>(),
        vec![("LEDGER_DATA", RValue::Str("/home/alice/data/ledger".into()))]
    );
    assert_eq!(
        blocks[1].name.as_ref().map(Spanned::value),
        Some(&"calendar".to_string())
    );
    assert_eq!(attr(&blocks[1], "timeout_secs"), &RValue::Int(30));
}

/// One name is one map key, so a second block under it is a two-site refusal —
/// the same rule the hook blocks and the attachment targets follow.
#[test]
fn two_integration_configs_with_one_name_are_refused() {
    let errors = refusals(concat!(
        "agent A() {\n",
        "    integration_config ledger { env = { X = \"1\" }; }\n",
        "    integration_config ledger { env = { X = \"2\" }; }\n",
        "}\n",
        "new alice: A();\n",
    ));
    let expected =
        "an agent states `integration_config ledger` once, and this is the second".to_string();
    assert!(errors.contains(&expected), "{errors:?}");
}

/// An open body holds no sub-blocks: what a section inside one would mean has
/// no reader, so it is refused rather than carried.
#[test]
fn a_stray_block_in_an_integration_config_is_refused() {
    let errors = refusals(concat!(
        "agent A() {\n",
        "    integration_config ledger { retries { max = 3; } }\n",
        "}\n",
        "new alice: A();\n",
    ));
    assert!(
        errors.iter().any(|error| error.contains("retries")),
        "{errors:?}"
    );
}

/// An unresolvable value inside a target withholds the agent, like any other
/// value the body could not resolve.
#[test]
fn an_unresolvable_value_in_an_attachment_target_is_reported() {
    let errors = refusals(concat!(
        "agent A() {\n",
        "    attachment_target import {\n",
        "        label = nowhere;\n",
        "        accept = [\".ofx\"];\n",
        "        handler { type = command; program = \"pf\"; args = [\"import\"]; }\n",
        "    }\n",
        "}\n",
        "new alice: A();\n",
    ));
    assert!(
        errors.iter().any(|error| error.contains("nowhere")),
        "{errors:?}"
    );
}

// ── provided tools ───────────────────────────────────────────────────────────

/// A providing class with the statements written into it, and one instance of
/// it granted what the class requires.
fn provider_doc(statements: &str) -> String {
    format!(
        concat!(
            packaged!(),
            "component Mail {{\n    abi = processor; requires = [provides];\n",
            "    in tool-requests;\n",
            "{}",
            "}}\n",
            packaged!(),
            "new alice_mail: Mail {{\n",
            "    grants = [provides];\n",
            "}}\n",
        ),
        statements
    )
}

/// One `provide` statement with the required keys and the extras written.
fn provide(name: &str, mcp_name: &str, extra: &str) -> String {
    format!(
        "    provide {name} {{\n        mcp_name = \"{mcp_name}\";\n        \
         description = \"Search mail.\";\n        \
         input_schema = \"\"\"{{ \"type\": \"object\" }}\"\"\";\n{extra}    }}\n"
    )
}

/// A minimal statement, and the defaults the optional keys take.
#[test]
fn a_providing_class_resolves_its_statements() {
    let config = resolved(&provider_doc(concat!(
        "    provide gmail-search {\n",
        "        mcp_name = \"GmailSearch\";\n",
        "        description = \"Search the connected Gmail account.\";\n",
        "        input_schema = \"\"\"{ \"type\": \"object\", \"$schema\": \"x\", ",
        "\"properties\": { \"q\": { \"type\": \"string\" } }, \"required\": [\"q\"] }\"\"\";\n",
        "        max_concurrency = 4;\n",
        "        auto_approve = false;\n",
        "    }\n",
        "    provide gmail-read {\n",
        "        mcp_name = \"GmailRead\";\n",
        "        description = \"Read one message.\";\n",
        "        input_schema = \"\"\"{ \"type\": \"object\" }\"\"\";\n",
        "    }\n",
    )));
    let provides = &config.consumers[0].class.provides;
    assert_eq!(provides.len(), 2);
    let search = &provides[0];
    assert_eq!(search.name.value(), "gmail-search");
    assert_eq!(
        search.mcp_name.value(),
        "GmailSearch",
        "the bare suffix, as written"
    );
    assert_eq!(search.description, "Search the connected Gmail account.");
    assert_eq!(search.input_schema["required"][0], "q");
    assert_eq!(search.input_schema["properties"]["q"]["type"], "string");
    assert_eq!(search.input_schema["$schema"], "x");
    assert_eq!(search.max_concurrency, 4);
    assert!(!search.auto_approve);
    let read = &provides[1];
    assert_eq!(read.name.value(), "gmail-read");
    assert_eq!(read.max_concurrency, 1, "one at a time unless stated");
    assert!(read.auto_approve, "approved unless stated");
}

/// The word with nothing to answer for.
#[test]
fn the_provides_word_needs_a_provide_statement() {
    let source = "component Mail {\n    abi = processor; requires = [provides];\n    \
                  in tool-requests;\n}\n";
    let errors = resolve_errors(source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`Mail` requires `provides` and declares no `provide` statement: the word links the \
         interface a provider answers through, and a class with nothing to answer for reaches \
         nothing"
    );
    assert_eq!(errors[0].line_col(), at(source, "provides"));
    assert_eq!(errors[0].related[0].0, "the class is declared here");
}

/// The statement without the consent it needs.
#[test]
fn a_provide_statement_needs_the_provides_word() {
    let source = format!(
        "component Mail {{\n    abi = processor; requires = [ports];\n{}}}\n",
        provide("mail-search", "MailSearch", "")
    );
    let errors = resolve_errors(&source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`Mail` declares `provide mail-search` and does not require `provides`: the statement \
         is what the word consents to"
    );
    assert_eq!(errors[0].line_col(), at(&source, "provide mail-search"));
}

/// The request inbox follows the `tool-results` rule, in each of its halves.
#[test]
fn the_provides_word_needs_the_tool_request_inbox() {
    let source = format!(
        "component Mail {{\n    abi = processor; requires = [provides];\n{}}}\n",
        provide("mail-search", "MailSearch", "")
    );
    let errors = resolve_errors(&source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`Mail` requires `provides` but declares no `in tool-requests;`; the substrate \
         delivers calls to the tools it provides as activations on that port, and a component \
         that does not declare it fails the first request it is handed"
    );
    assert_eq!(errors[0].line_col(), at(&source, "provides"));
}

#[test]
fn the_tool_request_inbox_needs_the_provides_word() {
    let source =
        "component Mail {\n    abi = processor; requires = [ports];\n    in tool-requests;\n}\n";
    let errors = resolve_errors(source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "`Mail` declares `tool-requests` but does not require `provides`; the substrate wires \
         that port from a class's `provide` statements, so nothing would ever deliver on it"
    );
    assert_eq!(errors[0].line_col(), at(source, "tool-requests"));
}

#[test]
fn the_tool_request_inbox_faces_in_and_is_not_optional() {
    for (port, expected) in [
        (
            "out tool-requests;",
            "`tool-requests` is the tool-request inbox, an `in` port the substrate delivers \
             on; it is not an `out` port",
        ),
        (
            "optional in tool-requests;",
            "`tool-requests` cannot be `optional`: its presence is decided by the class's \
             `provides` requirement, not by an instance, which never binds it",
        ),
    ] {
        let source = format!(
            "component Mail {{\n    abi = processor; requires = [provides];\n    {port}\n{}}}\n",
            provide("mail-search", "MailSearch", "")
        );
        let errors = resolve_errors(&source);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(errors[0].message, expected);
    }
}

/// The word names an interface, so the general optional-word refusal reaches
/// it: an artifact cannot import the interface conditionally.
#[test]
fn the_provides_word_is_not_optional() {
    let errors = refusals(&format!(
        "component Mail {{\n    abi = processor; requires = [ports]; optional = [provides];\n    \
         in tool-requests;\n{}}}\n",
        provide("mail-search", "MailSearch", "")
    ));
    assert!(
        errors
            .iter()
            .any(|error| error.starts_with("`provides` cannot be optional on a processor class")),
        "{errors:?}"
    );
}

/// The substrate wires the request inbox; no instance binds it, in any direction.
#[test]
fn binding_the_tool_request_inbox_is_refused() {
    for binding in [
        "    in tool-requests <- requests;\n",
        "    out tool-requests -> requests;\n",
    ] {
        let source = provider_doc(&provide("mail-search", "MailSearch", "")).replace(
            "    grants = [provides];\n",
            &format!("    grants = [provides];\n{binding}"),
        );
        assert_eq!(
            refusal(&format!(
                "channel requests at \"brenn:requests\";\n{source}"
            )),
            "port `tool-requests` is the tool-request inbox, wired by the substrate from the \
             class's `provide` statements; nothing binds it, and its window is the statements' \
             summed `max_concurrency`",
            "{binding}"
        );
    }
}

/// The registry's naming rule: the tool name is a grant name and a channel
/// segment.
#[test]
fn a_provided_tool_name_is_kebab_case() {
    for name in ["mail_search", "Mail-search", "mail--search", "mail-9-x_y"] {
        assert_eq!(
            refusal(&provider_doc(&provide(name, "MailSearch", ""))),
            format!(
                "`{name}` is not a tool name: a tool is named in kebab case — lowercase letters \
                 and digits in hyphen-separated runs, leading with a letter"
            ),
            "{name}"
        );
    }
}

#[test]
fn an_mcp_name_is_a_bare_capitalized_suffix() {
    for mcp_name in ["mailSearch", "mcp__brenn__MailSearch", "Mail-Search", ""] {
        assert_eq!(
            refusal(&provider_doc(&provide("mail-search", mcp_name, ""))),
            format!(
                "{mcp_name:?} is not an `mcp_name`: it is the bare name an MCP client sees \
                 after the server's prefix, an uppercase ASCII letter followed by ASCII letters \
                 and digits"
            ),
            "{mcp_name}"
        );
    }
}

/// A packaged `mcp_name` is author text: the refusal quotes it escaped, so a
/// newline or terminal control code in it cannot start a forged output line.
#[test]
fn a_misshapen_mcp_name_is_quoted_with_its_control_characters_escaped() {
    let source = provider_doc(&provide("mail-search", "X\\nmain.brenn: ok\u{1b}[2K", ""));
    let message = refusal(&source);
    assert_eq!(
        message,
        "\"X\\nmain.brenn: ok\\u{1b}[2K\" is not an `mcp_name`: it is the bare name an MCP \
         client sees after the server's prefix, an uppercase ASCII letter followed by ASCII \
         letters and digits"
    );
    assert!(!message.contains(['\n', '\u{1b}']), "{message}");
}

/// A core or repo virtual tool's name is taken in every agent's tool list.
#[test]
fn an_mcp_name_may_not_take_a_core_virtual_tools_name() {
    let source = provider_doc(&provide("mail-search", "DisplayFile", ""));
    let errors = resolve_errors(&source);
    assert_eq!(
        messages(&errors),
        [
            "`DisplayFile` is the name of a core virtual tool every agent may be offered \
          (`CORE_VIRTUAL_TOOL_NAMES`); a provided tool's `mcp_name` may not take it"
        ]
    );
    assert_eq!(errors[0].line_col(), at(&source, "\"DisplayFile\""));
}

/// Each clause of the shape rule, refused at the schema's value.
#[test]
fn an_input_schema_has_the_shape_arguments_are_checked_against() {
    let cases = [
        (
            r#"{ "properties": {} }"#,
            "the root has no `\"type\": \"object\"`",
        ),
        (
            r#"{ "type": "array" }"#,
            "the root has no `\"type\": \"object\"`",
        ),
        (
            r#"{ "type": "object", "properties": [] }"#,
            "`properties` is not an object",
        ),
        (
            r#"{ "type": "object", "properties": { "q": "string" } }"#,
            "`properties.\"q\"` is not an object",
        ),
        (
            r#"{ "type": "object", "properties": { "q": {} }, "required": "q" }"#,
            "`required` is not an array of strings",
        ),
        (
            r#"{ "type": "object", "properties": { "q": {} }, "required": [1] }"#,
            "`required` holds 1, which is not a string",
        ),
        (
            r#"{ "type": "object", "required": ["q"] }"#,
            "`required` names \"q\", which is not a key of `properties`",
        ),
    ];
    for (schema, reason) in cases {
        let source = provider_doc(&provide("mail-search", "MailSearch", "").replace(
            "\"\"\"{ \"type\": \"object\" }\"\"\"",
            &format!("\"\"\"{schema}\"\"\""),
        ));
        let errors = resolve_errors(&source);
        assert_eq!(
            messages(&errors),
            [format!(
                "`input_schema` is a JSON schema of the shape a tool's arguments are checked \
                 against: {reason}"
            )],
            "{schema}"
        );
        assert_eq!(
            errors[0].line_col(),
            at(&source, &format!("\"\"\"{schema}")),
            "{schema}"
        );
    }
}

#[test]
fn an_input_schema_is_a_json_object() {
    let with_schema = |schema: &str| {
        provider_doc(&provide("mail-search", "MailSearch", "").replace(
            "\"\"\"{ \"type\": \"object\" }\"\"\"",
            &format!("\"\"\"{schema}\"\"\""),
        ))
    };
    assert_eq!(
        refusal(&with_schema("[1, 2]")),
        "`input_schema` is a JSON schema, which is a JSON object; this JSON is not one"
    );
    assert!(
        refusal(&with_schema("{ type: object }"))
            .starts_with("`input_schema` is JSON text; this does not parse: "),
    );
}

/// A count of at least one that fits a `u32`, so the class's sum cannot wrap.
#[test]
fn max_concurrency_is_a_u32_count_of_at_least_one() {
    for value in ["0", "-1", "4294967296", "9223372036854775807"] {
        assert_eq!(
            refusal(&provider_doc(&provide(
                "mail-search",
                "MailSearch",
                &format!("        max_concurrency = {value};\n")
            ))),
            format!(
                "`max_concurrency` is a count of at least one that fits a `u32`; this one is \
                 {value}"
            ),
        );
    }
    assert_eq!(
        refusal(&provider_doc(&provide(
            "mail-search",
            "MailSearch",
            "        max_concurrency = \"4\";\n"
        ))),
        "`max_concurrency` is a count; this is a string"
    );
}

/// An operand the `u32` lowering refuses never reaches the sum: the pair is
/// answered once, at the out-of-range count.
#[test]
fn an_out_of_range_count_is_refused_before_the_sum() {
    let errors = refusals(&provider_doc(&format!(
        "{}{}",
        provide(
            "mail-search",
            "MailSearch",
            "        max_concurrency = 4294967296;\n"
        ),
        provide("mail-read", "MailRead", "        max_concurrency = 2;\n"),
    )));
    assert_eq!(
        errors,
        ["`max_concurrency` is a count of at least one that fits a `u32`; this one is 4294967296"]
    );
}

/// The largest `u32` operand is a legal count, and the sum it joins is folded
/// wide enough not to wrap: the refusal names the true sum.
#[test]
fn the_sum_of_the_largest_counts_does_not_wrap() {
    let errors = refusals(&provider_doc(&format!(
        "{}{}",
        provide(
            "mail-search",
            "MailSearch",
            "        max_concurrency = 4294967295;\n"
        ),
        provide("mail-read", "MailRead", "        max_concurrency = 2;\n"),
    )));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].starts_with("`Mail` declares Σ max_concurrency = 4294967297 across"),
        "{errors:?}"
    );
}

/// The class's sum is its request inbox's depth, so it is held to the window
/// ceiling.
#[test]
fn the_summed_concurrency_is_held_to_the_ceiling() {
    let pair = |first: u32, second: u32| {
        provider_doc(&format!(
            "{}{}",
            provide(
                "mail-search",
                "MailSearch",
                &format!("        max_concurrency = {first};\n")
            ),
            provide(
                "mail-read",
                "MailRead",
                &format!("        max_concurrency = {second};\n")
            ),
        ))
    };
    let config = resolved(&pair(500, 500));
    assert_eq!(config.consumers[0].class.provides.len(), 2);
    let source = pair(501, 500);
    assert_eq!(
        refusal(&source),
        "`Mail` declares Σ max_concurrency = 1001 across its provide statements; a provider may \
         hold at most 1000 requests in flight (`PROVIDER_CONCURRENCY_CEILING`): a providing \
         instance's request inbox is a window Σ deep, and a WASM input window holds at most 1000 \
         messages (`WINDOW_DEPTH_CEILING`); what a full window weighs against the guest's 16 MiB \
         is the operator's to size, as for every input window"
    );
}

#[test]
fn a_tool_is_provided_once_by_a_class() {
    let errors = refusals(&provider_doc(&format!(
        "{}{}",
        provide("mail-search", "MailSearch", ""),
        provide("mail-search", "MailFind", ""),
    )));
    assert!(errors[0].contains("`provide mail-search`"), "{errors:?}");
    assert_eq!(errors.len(), 1, "{errors:?}");
}

#[test]
fn an_mcp_name_is_provided_once_by_a_class() {
    let source = provider_doc(&format!(
        "{}{}",
        provide("mail-search", "MailSearch", ""),
        provide("mail-find", "MailSearch", ""),
    ));
    assert_eq!(
        refusal(&source),
        "`mcp_name = \"MailSearch\"` is declared by two `provide` statements of `Mail`; an MCP \
         client names a tool by it, so it names one tool"
    );
}

/// The statement nests nothing, and its flag is a boolean.
#[test]
fn a_provide_statement_holds_no_blocks_and_a_boolean_flag() {
    assert_eq!(
        refusal(&provider_doc(&provide(
            "mail-search",
            "MailSearch",
            "        allow { user = \"*\"; }\n"
        ))),
        "the `provide` block holds no sub-blocks, so `allow` has no meaning here"
    );
    assert_eq!(
        refusal(&provider_doc(&provide(
            "mail-search",
            "MailSearch",
            "        auto_approve = \"yes\";\n"
        ))),
        "`auto_approve` is a boolean; this is a string"
    );
    assert_eq!(
        refusal(&provider_doc(&provide(
            "mail-search",
            "MailSearch",
            "        accepts_attachments = 1;\n"
        ))),
        "`accepts_attachments` is a boolean; this is an integer"
    );
}

/// `accepts_attachments` is false unless stated, and true where written.
#[test]
fn a_provided_tool_accepts_attachments_only_where_stated() {
    let config = resolved(&provider_doc(&format!(
        "{}{}",
        provide("mail-search", "MailSearch", ""),
        provide(
            "mail-attach",
            "MailAttach",
            "        accepts_attachments = true;\n"
        ),
    )));
    let provides = &config.consumers[0].class.provides;
    assert!(!provides[0].accepts_attachments, "refused unless stated");
    assert!(provides[1].accepts_attachments);
}

/// A tool that accepts attachments may not own the argument a conversation
/// names them in; one that does not accept them may.
#[test]
fn an_accepting_tool_may_not_declare_the_attachments_property() {
    let statement = |flag: &str| {
        format!(
            "    provide mail-attach {{\n        mcp_name = \"MailAttach\";\n        \
             description = \"Attach.\";\n        \
             input_schema = \"\"\"{{ \"type\": \"object\", \"properties\": \
             {{ \"attachments\": {{ \"type\": \"string\" }} }} }}\"\"\";\n        \
             accepts_attachments = {flag};\n    }}\n"
        )
    };
    let source = provider_doc(&statement("true"));
    let errors = resolve_errors(&source);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].message,
        "a tool that accepts attachments may not declare a top-level `attachments` property in \
         its `input_schema`: a conversation names the attachments it hands the tool in that \
         argument"
    );
    assert_eq!(errors[0].line_col(), at(&source, "true;"));

    let config = resolved(&provider_doc(&statement("false")));
    assert!(!config.consumers[0].class.provides[0].accepts_attachments);
}

/// The statement's key set is closed.
#[test]
fn a_provide_statement_refuses_an_unknown_key() {
    let errors = refusals(&provider_doc(&provide(
        "mail-search",
        "MailSearch",
        "        attachments = true;\n",
    )));
    assert_eq!(
        errors,
        [
            "unknown field `attachments`, expected one of `mcp_name`, `description`, \
             `input_schema`, `max_concurrency`, `auto_approve`, `accepts_attachments`"
        ]
    );
}

/// The class body admits one statement kindword.
#[test]
fn a_class_body_admits_only_provide_statements() {
    let errors = refusals(
        "component Mail {\n    abi = processor; requires = [ports];\n    tool git-repo-pull {}\n}\n",
    );
    assert!(
        errors
            .iter()
            .any(|error| error.contains("a component class body") && error.contains("provide")),
        "{errors:?}"
    );
}

// ── tool grants ──────────────────────────────────────────────────────────────

/// A top-level instance holding the `tool` statements written into it.
fn tool_doc(statements: &str) -> String {
    format!(
        concat!(
            packaged!(),
            "component Sink {{\n    abi = processor; requires = [tools];\n",
            "    in tool-results;\n}}\n",
            packaged!(),
            "new alice_sink: Sink {{\n",
            "    grants = [tools];\n",
            "{}",
            "}}\n",
        ),
        statements
    )
}

/// A top-level instance of a class shaped like every tool-using component: an
/// input, an output, and the substrate-wired inbox the class declares and the
/// document says nothing about.
fn sync_doc(bindings: &str) -> String {
    format!(
        concat!(
            "channel pushes at \"brenn:pushes\";\n",
            "channel outcomes at \"brenn:outcomes\";\n",
            packaged!(),
            "component Sync {{\n    abi = processor; requires = [ports, tools];\n",
            "    in push-events;\n    in tool-results;\n    out outcomes;\n}}\n",
            packaged!(),
            "new alice_sync: Sync {{\n",
            "    grants = [ports, tools];\n",
            "    tool git-repo-pull {{}}\n",
            "{}",
            "}}\n",
        ),
        bindings
    )
}

/// An instance binds the ports that are its to bind and leaves the inbox
/// alone; that is the whole correct document.
#[test]
fn an_instance_never_binds_the_tool_result_inbox() {
    let config = resolved(&sync_doc(concat!(
        "    in push-events <- pushes;\n",
        "    out outcomes -> outcomes;\n",
    )));
    let consumer = &config.consumers[0];
    assert_eq!(consumer.slug.value(), "alice_sync");
    assert!(
        consumer
            .bindings
            .iter()
            .all(|binding| binding.port.value() != "tool-results"),
        "the substrate wires it, so nothing in the document does"
    );
}

/// The operator's next attempt after the unconnected-port refusal, answered by
/// the language with what to do instead.
///
/// Every direction gets that answer, which is what the refusal's position ahead
/// of the class-port lookup buys: an `out` or `io` binding of the name would
/// otherwise be told the class declares no such port, which is true and useless.
#[test]
fn binding_the_tool_result_inbox_is_refused() {
    for binding in [
        "    in tool-results <- \"brenn:tool-results/alice_sync\" { push_depth = 4; }\n",
        "    out tool-results -> outcomes;\n",
        "    io tool-results <-> outcomes;\n",
    ] {
        assert_eq!(
            refusal(&sync_doc(&format!(
                "    in push-events <- pushes;\n    out outcomes -> outcomes;\n{binding}"
            ))),
            "port `tool-results` is the async tool-result inbox, wired by the substrate from \
             this instance's `tool` grants; nothing binds it. Its window is tuned with \
             `channel at \"brenn:tool-results/<slug>\" { … }`",
            "{binding}"
        );
    }
}

/// Two statements naming one tool are two answers to one question.
#[test]
fn a_tool_is_granted_once() {
    let errors = refusals(&tool_doc(concat!(
        "    tool git-repo-pull { allow { repo = \"ws\"; } }\n",
        "    tool git-repo-pull { allow { repo = \"notes\"; } }\n",
    )));
    assert!(errors[0].contains("`tool git-repo-pull`"), "{errors:?}");
}

/// The tool body has no key set: everything a grant says, it says in a block.
#[test]
fn a_key_in_a_tool_body_is_refused() {
    assert_eq!(
        refusal(&tool_doc("    tool git-repo-pull { repo = \"ws\"; }\n")),
        "`repo` is not a key of a `tool` statement: which invocations a grant admits \
         is written as `allow` blocks, and what throttles them as a `rate_limit` block"
    );
}

/// A clause requirement is an exact string or the wildcard; nothing else is a
/// resource attribute a call can carry.
#[test]
fn an_allow_requirement_is_a_string() {
    assert_eq!(
        refusal(&tool_doc(
            "    tool git-repo-pull { allow { repo = 7; } }\n"
        )),
        "an `allow` requirement is a string; this is an integer"
    );
}

/// An empty `allow` block and no `allow` block at all say the same thing, so
/// only one of them is a legal spelling of it.
#[test]
fn an_empty_allow_block_is_refused() {
    assert_eq!(
        refusal(&tool_doc("    tool git-repo-pull { allow {} }\n")),
        "an `allow` block with no requirements admits every invocation of the tool, \
         which is what a `tool` statement with no `allow` block already says; write \
         one or the other"
    );
}

/// A bucket that holds nothing throttles the grant to nothing, which is not a
/// grant anybody writes on purpose.
#[test]
fn a_rate_limit_count_is_at_least_one() {
    assert_eq!(
        refusal(&tool_doc(
            "    tool git-repo-pull { rate_limit { burst = 0; sustained_per_minute = 10; } }\n"
        )),
        "`burst` is a count of at least one; this one throttles the grant to nothing"
    );
}

/// A tool accepts at most one rate limit; a second has no defined precedence.
#[test]
fn a_tool_carries_one_rate_limit() {
    let errors = refusals(&tool_doc(concat!(
        "    tool git-repo-pull {\n",
        "      rate_limit { burst = 2; sustained_per_minute = 4; }\n",
        "      rate_limit { burst = 1; sustained_per_minute = 1; }\n",
        "    }\n",
    )));
    assert!(
        errors[0].contains("a `tool` grant carries one `rate_limit`"),
        "{errors:?}"
    );
}

/// The `rate_limit` body is a closed vocabulary, so an unknown key is named
/// against the two the bucket has.
#[test]
fn an_unknown_rate_limit_key_is_refused() {
    let errors = refusals(&tool_doc(
        "    tool git-repo-pull { rate_limit { burst = 2; sustained_per_minute = 4; ceiling = 1; } }\n",
    ));
    assert!(errors[0].contains("ceiling"), "{errors:?}");
}

/// A kindword the instance body does not admit is refused by name, with the
/// word it does admit listed — a parse error would say neither.
#[test]
fn an_unknown_kindword_in_an_instance_body_is_refused_by_name() {
    let errors = refusals(&tool_doc("    frobnicate whatever { key = \"v\"; }\n"));
    assert!(errors[0].contains("frobnicate"), "{errors:?}");
    assert!(errors[0].contains("tool"), "{errors:?}");
}

/// The surface host links no tools interface, so a component placed on a page
/// reaches no registry tool — refused at the statement and at the word.
#[test]
fn a_tool_statement_on_a_surface_placed_instance_is_refused() {
    let errors = refusals(&surface_doc(
        "    abi = processor; requires = []; optional = [];\n",
        "        grants = [];\n        tool git-repo-pull { allow { repo = \"ws\"; } }\n",
    ));
    assert!(
        errors
            .iter()
            .any(|error| error.contains("backend-only in v1")),
        "{errors:?}"
    );
}

// ── spec provenance ──────────────────────────────────────────────────────────

/// A processor class declaration, for use as a module in the provenance tests.
fn spec_module(comment: &str) -> String {
    format!("{comment}component Sink {{ abi = processor; requires = []; in messages; }}\n")
}

/// The root of a two-module tree: a channel, and an instance of the class the
/// module declares.
const SPEC_ROOT: &str = "\
use @spec::Sink;

channel messages at \"brenn:bench.status\" { push_depth = 4; retain_depth = 16; \
standing_retain_depth = 64; }

new sink: Sink { in messages <- messages; }
";

#[test]
fn a_source_hash_is_the_digest_of_the_text_it_parsed_from() {
    let source = spec_module("");
    let file = brenn_dsl::parse_str(&source, "spec.brenn").expect("the class parses");
    assert_eq!(file.source_sha256, brenn_dsl::source_sha256(&source));
    assert_eq!(file.source_sha256.len(), 64);
    assert!(file.source_sha256.chars().all(|c| c.is_ascii_hexdigit()));
}

#[test]
fn a_comment_changes_the_source_hash() {
    let plain = brenn_dsl::parse_str(&spec_module(""), "spec.brenn").expect("parses");
    let commented =
        brenn_dsl::parse_str(&spec_module("// a note\n"), "spec.brenn").expect("parses");
    assert_ne!(plain.source_sha256, commented.source_sha256);
}

#[test]
fn a_class_carries_its_declaring_files_hash() {
    let module = spec_module("");
    let config = resolved_tree(&[("", SPEC_ROOT), ("@spec", &module)]);
    assert_eq!(
        config.consumers[0].class.spec_sha256,
        brenn_dsl::source_sha256(&module)
    );
}

#[test]
fn a_source_hash_is_standard_sha256_of_the_text() {
    // Pinned against a known answer rather than against the function that
    // computes it: the build hashes the same file with `sha256sum` and the two
    // must agree, so a normalization introduced ahead of the digest here would
    // otherwise leave every in-repo assertion true and refuse every component
    // at boot.
    assert_eq!(
        brenn_dsl::source_sha256("abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn two_modules_holding_verbatim_copies_carry_one_hash() {
    // Genuinely distinct inputs: the same bytes under two different module
    // keys, which is the shape a deployment's verbatim copy takes. Hashing one
    // string twice would assert nothing — what is under test is that the hash
    // is of the text and not of the module it arrived under.
    let module = spec_module("");
    let under_spec = resolved_tree(&[("", SPEC_ROOT), ("@spec", &module)]);
    let under_vendor = resolved_tree(&[
        (
            "",
            &SPEC_ROOT.replace("use @spec::Sink;", "use @vendor::Sink;"),
        ),
        ("@vendor", &module),
    ]);
    assert_eq!(
        under_spec.consumers[0].class.spec_sha256,
        brenn_dsl::source_sha256(&module)
    );
    assert_eq!(
        under_vendor.consumers[0].class.spec_sha256,
        brenn_dsl::source_sha256(&module)
    );
}

#[test]
fn each_class_carries_its_own_modules_hash() {
    // The per-module hashes are collected into a vec the class walk indexes
    // positionally. Two modules whose texts differ is what makes a
    // misalignment visible: with one module, every index is the right one.
    let sink = spec_module("");
    let drain = "component Drain { abi = processor; requires = []; in messages; }\n";
    let root = "\
use @sink::Sink;
use @drain::Drain;

channel messages at \"brenn:bench.status\" { push_depth = 4; retain_depth = 16; \
standing_retain_depth = 64; }

new one: Sink { in messages <- messages; }
new two: Drain { in messages <- messages; }
";
    let config = resolved_tree(&[("", root), ("@sink", &sink), ("@drain", drain)]);
    for consumer in &config.consumers {
        let expected = match consumer.class.name.value().as_str() {
            "Sink" => brenn_dsl::source_sha256(&sink),
            "Drain" => brenn_dsl::source_sha256(drain),
            other => panic!("unexpected class {other}"),
        };
        assert_eq!(
            consumer.class.spec_sha256,
            expected,
            "{} carries another module's hash",
            consumer.slug.value()
        );
    }
    assert_eq!(config.consumers.len(), 2);
}

#[test]
#[should_panic(expected = "was declared in a file with no source hash")]
fn a_file_built_without_a_source_hash_is_refused_at_class_resolution() {
    // The hole `serde(skip)` opens, closed at the join: a `File` that did not
    // come from `parse_str` carries the empty hash.
    let mut module =
        brenn_dsl::parse_str(&spec_module(""), "spec.brenn").expect("the class parses");
    module.source_sha256 = String::new();
    let root = brenn_dsl::parse_str(SPEC_ROOT, "main.brenn").expect("the root parses");
    let _ = brenn_dsl::resolve_files(
        vec![(String::new(), root), ("@spec".to_string(), module)],
        "",
        brenn_dsl::DocumentRole::Deployment,
        &[],
    );
}

// ── packaged modules ─────────────────────────────────────────────────────────
//
// A module key led by `@` is one the loader read from the module root — a file
// whose author is not the deployer. What that changes is the discipline it is
// held to, and the discipline is checked in the I/O-free core, so these spell
// the keys inline the way every other tree here does.

/// A packaged module's whole legal vocabulary: classes, an assembly, constants,
/// and an import of another packaged module.
const PKG_WIRING: &str = "\
use @spec::Sink;

const wiring_skin = \"bench\";

component Local {
    abi = processor;
    requires = [];
    in messages;
}

assembly Bench(slug: String) {
    channel feed at f\"brenn:{slug}.feed\" { push_depth = 4; retain_depth = 16; \
standing_retain_depth = 64; }
    new sink: Sink { in messages <- feed; }
    new local: Local { in messages <- feed; }
}
";

/// The module `@wiring` builds on: one class, shipped by someone else.
const PKG_SPEC: &str = "component Sink { abi = processor; requires = []; in messages; }\n";

#[test]
fn a_packaged_assembly_stamps_across_two_packages() {
    let config = resolved_tree(&[
        (
            "",
            "use @wiring::Bench;\n\nnew alice: Bench(slug = \"alice\");\n",
        ),
        ("@wiring", PKG_WIRING),
        ("@spec", PKG_SPEC),
    ]);
    let stamped: Vec<&str> = config
        .consumers
        .iter()
        .map(|consumer| consumer.slug.value().as_str())
        .collect();
    assert_eq!(stamped, ["alice.sink", "alice.local"]);
}

#[test]
fn each_instance_a_packaged_assembly_stamps_carries_its_own_classs_file_hash() {
    // The binding follows the class, not the assembly that stamped it: one
    // assembly stamps two instances whose classes were declared in different
    // packages, and each instance binds to the package its class shipped in.
    let config = resolved_tree(&[
        (
            "",
            "use @wiring::Bench;\n\nnew alice: Bench(slug = \"alice\");\n",
        ),
        ("@wiring", PKG_WIRING),
        ("@spec", PKG_SPEC),
    ]);
    for consumer in &config.consumers {
        let expected = match consumer.class.name.value().as_str() {
            "Sink" => brenn_dsl::source_sha256(PKG_SPEC),
            "Local" => brenn_dsl::source_sha256(PKG_WIRING),
            other => panic!("unexpected class {other}"),
        };
        assert_eq!(
            consumer.class.spec_sha256,
            expected,
            "{} binds to another package",
            consumer.slug.value()
        );
    }
    assert_eq!(config.consumers.len(), 2);
}

#[test]
fn a_packaged_module_may_declare_no_class_at_all() {
    // A library of assemblies over another package's class is a legitimate
    // shape: the discipline bans effects, not shapes.
    let library = "\
use @spec::Sink;

assembly Pair(slug: String) {
    channel feed at f\"brenn:{slug}.feed\" { push_depth = 4; retain_depth = 16; \
standing_retain_depth = 64; }
    new sink: Sink { in messages <- feed; }
}
";
    let config = resolved_tree(&[
        (
            "",
            "use @library::Pair;\n\nnew alice: Pair(slug = \"alice\");\n",
        ),
        ("@library", library),
        ("@spec", PKG_SPEC),
    ]);
    assert_eq!(config.consumers.len(), 1);
    assert_eq!(
        config.consumers[0].class.spec_sha256,
        brenn_dsl::source_sha256(PKG_SPEC)
    );
}

#[test]
fn a_packaged_module_may_declare_more_than_one_class() {
    // Two classes in one file share that file's hash, which is right: they
    // shipped together, so they bind together.
    let pair = "\
component Sink { abi = processor; requires = []; in messages; }
component Drain { abi = processor; requires = []; in messages; }
";
    let root = "\
use @pair::*;

channel feed at \"brenn:bench.feed\" { push_depth = 4; retain_depth = 16; \
standing_retain_depth = 64; }

new one: Sink { in messages <- feed; }
new two: Drain { in messages <- feed; }
";
    let config = resolved_tree(&[("", root), ("@pair", pair)]);
    assert_eq!(config.consumers.len(), 2);
    for consumer in &config.consumers {
        assert_eq!(
            consumer.class.spec_sha256,
            brenn_dsl::source_sha256(pair),
            "{} carries another file's hash",
            consumer.slug.value()
        );
    }
}

// ── the package a class comes from ───────────────────────────────────────────

/// What a top-level instance of a class the configuration tree declares is
/// refused with.
const NOT_PACKAGED: &str = "a top-level instance is loaded from an installed component package, \
     and the class `Sink` is declared in the configuration tree, not in a packaged module — \
     declare it in a module imported as `use @<name>::*;`";

#[test]
fn a_top_level_instance_of_a_tree_declared_class_is_refused() {
    // The host resolves a component's package by the class's module name, so a
    // class the deployment tree declares names no package and nothing can be
    // loaded for it.
    assert_eq!(
        refusal(concat!(
            "component Sink { abi = processor; requires = []; in messages; }\n",
            "new sink: Sink { }\n",
        )),
        NOT_PACKAGED
    );
}

#[test]
fn a_class_a_tree_module_declares_is_no_more_packaged_than_the_root() {
    // One indirection is still the deployment's own tree: `use` of a tree
    // module is not an import of a package.
    assert_eq!(
        refusal_tree(&[
            ("", "use wiring::Sink;\n\nnew sink: Sink { }\n"),
            ("wiring", PKG_SPEC),
        ]),
        NOT_PACKAGED
    );
}

#[test]
fn a_surface_placement_of_a_tree_declared_class_is_untouched() {
    // A surface-placed component is served by kind and resolves against no
    // package, so the rule is a top-level one and says nothing here.
    let config = resolved(concat!(
        "component Panel { abi = processor; requires = []; in messages; }\n",
        "surface desk {\n    grants = [];\n    \
         new p1: Panel { chrome = true; grants = []; in messages <- \"local:desk.m\"; }\n}\n",
    ));
    assert_eq!(config.surfaces[0].components[0].class.package, None);
}

#[test]
fn a_consumers_package_is_the_module_that_declares_its_class() {
    let config = resolved_tree(&[
        (
            "",
            "use @spec::*;\n\nchannel feed at \"brenn:bench.feed\" { push_depth = 4; \
             retain_depth = 16; standing_retain_depth = 64; }\n\
             new sink: Sink { in messages <- feed; }\n",
        ),
        ("@spec", PKG_SPEC),
    ]);
    assert_eq!(
        config.consumers[0].class.package.as_deref(),
        Some("spec"),
        "the package is the module name, sigil stripped"
    );
}

#[test]
fn a_package_is_the_declaring_module_not_the_one_that_instantiates() {
    // An assembly in one package over a class another package declares: the
    // artifact ships with the class, so the package the host resolves is the
    // declaring one.
    let library = "\
use @spec::Sink;

assembly Pair(slug: String) {
    channel feed at f\"brenn:{slug}.feed\" { push_depth = 4; retain_depth = 16; \
standing_retain_depth = 64; }
    new sink: Sink { in messages <- feed; }
}
";
    let config = resolved_tree(&[
        (
            "",
            "use @library::Pair;\n\nnew alice: Pair(slug = \"alice\");\n",
        ),
        ("@library", library),
        ("@spec", PKG_SPEC),
    ]);
    assert_eq!(config.consumers[0].class.package.as_deref(), Some("spec"));
}

/// The one text every effectful declaration in a packaged module is refused
/// with. Stated once here because the point is that the discipline answers with
/// one rule rather than with a rule per item kind.
const NOT_VOCABULARY: &str = "a packaged module declares vocabulary — component classes, \
     assemblies, constants — and instantiates nothing";

/// What a document holding one packaged module carrying `item` is refused with.
fn packaged_refusals(item: &str) -> Vec<String> {
    refusals_tree(&[("", "use @widget::*;\n"), ("@widget", item)])
}

#[test]
fn a_packaged_module_instantiates_nothing() {
    // Loading a module effects its top-level statements wherever they were
    // written, so every one of these would otherwise reach a deployment whose
    // author consented to none of it.
    //
    // Every item form the discipline does not allow appears here. The pass
    // refuses through a catch-all, so a new item kind inherits refusal and
    // nothing else records which forms the refusal is *for*: an edit that moved
    // `grant` or `acl` into the allowed arm would be an author writing authority
    // about a deployer's principals, and this list is what objects.
    let effects = [
        "channel feed at \"brenn:bench.feed\" { push_depth = 4; retain_depth = 16; \
         standing_retain_depth = 64; }\n",
        "component Sink { abi = processor; requires = []; in messages; }\n\
         new sink: Sink { }\n",
        "agent Assistant() { name = \"Assistant\"; }\n",
        "component Shell { abi = processor; requires = []; }\n\
         surface alice_desk { grants = [subscribe]; \
         new shell: Shell { chrome = true; grants = []; } }\n",
        "remote pod { token_file = \"/etc/brenn/pod.token\"; grants = [publish]; }\n",
        "webhook hook { mount = \"/webhooks/hook\"; }\n",
        "repo notes { remote = \"git@example.com:alice/notes.git\"; }\n",
        "mqtt_client broker { url = \"mqtt://broker.example.com:1883\"; }\n",
        "mcp_server tools { command = \"/usr/bin/tools\"; }\n",
        "uuid_pins { alice = \"00000000-0000-4000-8000-000000000000\"; }\n",
        "server { bind = \"127.0.0.1:3000\"; }\n",
        "link relay;\n",
        "acl subscribe [prefix \"brenn:alice-desk.\"];\n",
        "grant alice_pa publish exact wasm_demo_out;\n",
    ];
    for effect in effects {
        let refusals = packaged_refusals(effect);
        assert!(
            refusals.contains(&NOT_VOCABULARY.to_string()),
            "{effect}: {refusals:?}"
        );
    }
}

#[test]
fn a_packaged_module_imports_only_packaged_modules() {
    // It can know nothing of any deployment's tree: the file is written once by
    // its author and imported into every deployment that installs it.
    assert_eq!(
        packaged_refusals("use wiring::deskbar::Deskbar;\n"),
        ["a packaged module imports only packaged modules: `use @<module>::<Item>;`"]
    );
}

#[test]
fn a_packaged_import_names_one_module_and_one_item() {
    // The module root is flat, so there is no second level for a path to name.
    assert_eq!(
        refusal_tree(&[
            ("", "use @wiring::inner::Bench;\n"),
            ("@wiring", "const wiring_skin = \"bench\";\n"),
        ]),
        "a packaged module is one level: `use @<module>::<Item>;`"
    );
    assert_eq!(
        refusal_tree(&[
            ("", "use @wiring::inner::*;\n"),
            ("@wiring", "const wiring_skin = \"bench\";\n"),
        ]),
        "a packaged module is one level: `use @<module>::<Item>;`"
    );
}

#[test]
fn a_packaged_import_names_an_item_like_any_other_import() {
    assert_eq!(
        refusal_tree(&[
            ("", "use @wiring;\n"),
            ("@wiring", "const wiring_skin = \"bench\";\n"),
        ]),
        "a `use` names an item: `use module::Item;`, or `use module::*;` for all of them"
    );
}

#[test]
fn a_glob_of_a_packaged_module_binds_its_whole_vocabulary() {
    // The assembly comes across with the class: shipping the arrangement is the
    // point of the module being more than a spec.
    let config = resolved_tree(&[
        (
            "",
            "use @wiring::*;\n\nnew alice: Bench(slug = \"alice\");\n",
        ),
        ("@wiring", PKG_WIRING),
        ("@spec", PKG_SPEC),
    ]);
    assert_eq!(config.consumers.len(), 2);
}

// ── names in depth positions ─────────────────────────────────────────────────
//
// A depth takes a count, the word `unbounded`, or a name that resolves to a
// count — a constant, a table field of one, or an `Int` parameter of the
// enclosing assembly. Resolution replaces the name with the integer, positioned
// at the name, so every later reader sees a count written where the name was.
// One resolution step reaches every depth position in the language, and each
// case below is one of those positions.

/// The count a resolved depth holds, and the source text its span covers.
fn count(depth: &IntOrWord) -> (i64, Option<&str>) {
    let IntOrWord::Int(count) = depth else {
        panic!("a resolved depth is a count: {depth:?}");
    };
    (*count.value(), count.span().text_str())
}
/// A document whose depths are named: the two forms a constant takes, in a
/// channel declaration and in a tuning block.
const NAMED_DEPTHS: &str = "\
const D = 16;
const depths = { geometry = 32, status = 240 };

channel messages at \"ephemeral:alice-desk.messages\" {
    push_depth = D;
    retain_depth = depths.geometry;
    standing_retain_depth = unbounded;
}

channel at prefix \"mqtt:broker:alice/\" {
    push_depth = depths.status;
    retain_depth = D;
}
";

#[test]
fn a_constant_and_a_table_field_stand_in_for_a_count() {
    let config = resolved(NAMED_DEPTHS);
    let attrs = &config.channels[0].attrs;
    assert_eq!(
        count(&attrs.push_depth.as_ref().expect("a push depth").value),
        (16, Some("D"))
    );
    assert_eq!(
        count(&attrs.retain_depth.as_ref().expect("a retain depth").value),
        (32, Some("depths.geometry"))
    );
    assert!(
        attrs
            .standing_retain_depth
            .as_ref()
            .expect("a standing depth")
            .value
            .is_unbounded(),
        "the word is a word before it is a name, and is never looked up"
    );

    let tuning = &config.tunings[0].attrs;
    assert_eq!(
        count(&tuning.push_depth.as_ref().expect("a push depth").value),
        (240, Some("depths.status"))
    );
    assert_eq!(
        count(&tuning.retain_depth.as_ref().expect("a retain depth").value),
        (16, Some("D"))
    );
}

/// An assembly whose channel retention is its caller's judgment: the shape
/// `SurfaceCommons` has, and the reason a depth reads a name at all.
const COMMONS: &str = "\
assembly Commons(slug: String, errors_retain: Int = 100, errors_standing: Int = 100) {
    channel surface_errors at f\"ephemeral:{slug}.surface-errors\" {
        retain_depth = errors_retain;
        standing_retain_depth = errors_standing;
    }
}

new plain: Commons(slug = \"plain\");
new tuned: Commons(slug = \"tuned\", errors_retain = 256, errors_standing = 1024);
";

#[test]
fn an_int_parameter_reaches_a_channel_body_by_default_and_by_argument() {
    let config = resolved(COMMONS);
    let depths = |index: usize| {
        let attrs = &config.channels[index].attrs;
        (
            count(&attrs.retain_depth.as_ref().expect("a retain depth").value),
            count(
                &attrs
                    .standing_retain_depth
                    .as_ref()
                    .expect("a standing depth")
                    .value,
            ),
        )
    };
    assert_eq!(
        depths(0),
        ((100, Some("errors_retain")), (100, Some("errors_standing"))),
        "the parameter's default, positioned at the name in the assembly body"
    );
    assert_eq!(
        depths(1),
        (
            (256, Some("errors_retain")),
            (1024, Some("errors_standing"))
        ),
        "the stamp's arguments, at the same position"
    );
}

/// The same parameter in every binding tail the language has, plus an agent's
/// `subscribe`: four more vocabularies, one resolution step.
const TAILS: &str = "\
// ── packaged ──
component Loop { abi = processor; requires = []; in feed; io tick; }
// ── packaged ──

assembly Wiring(slug: String, depth: Int = 8) {
    channel feed at f\"ephemeral:{slug}.feed\" { retain_depth = depth; }
    channel tick at f\"ephemeral:{slug}.tick\" { retain_depth = depth; }
    new worker: Loop {
        slug = slug;
        grants = [ephemeral_subscribe];
        in feed <- feed { push_depth = depth; retain_depth = unbounded; }
        io tick <-> tick { push_depth = depth; }
    }
}

agent Watcher(name: String, depth: Int = 8) {
    slug = name;
    model = \"sonnet\";
    subscribe wiring.feed { push_depth = depth; }
}

new wiring: Wiring(slug = \"alice\", depth = 12);
new watcher: Watcher(name = \"alice-watch\", depth = 20);
";

#[test]
fn an_int_parameter_reaches_every_binding_tail_and_a_subscribe_tail() {
    let config = resolved(TAILS);
    let bindings = &config.consumers[0].bindings;
    let RTail::In(inbound) = &bindings[0].tail else {
        panic!("the first binding points in");
    };
    assert_eq!(
        count(&inbound.push_depth.as_ref().expect("a push depth").value),
        (12, Some("depth"))
    );
    assert!(
        inbound
            .retain_depth
            .as_ref()
            .expect("a retain depth")
            .value
            .is_unbounded()
    );
    let RTail::Io(both) = &bindings[1].tail else {
        panic!("the second binding points both ways");
    };
    assert_eq!(
        count(&both.push_depth.as_ref().expect("a push depth").value),
        (12, Some("depth"))
    );

    let tail = &config.agents[0].subs[0].tail;
    assert_eq!(
        count(&tail.push_depth.as_ref().expect("a push depth").value),
        (20, Some("depth")),
        "an agent class takes its own parameters, and its tail reads one too"
    );
}

#[test]
fn a_constant_stands_in_for_a_surface_instances_parked_depth() {
    let document = format!(
        "const parked = 24;\n{}",
        surface_doc(
            "    abi = processor; requires = [];\n    optional in messages;\n",
            "        parked_batch_depth = parked;\n",
        )
    );
    let config = resolved(&document);
    let depth = config.surfaces[0].components[0]
        .parked_batch_depth
        .as_ref()
        .expect("a parked depth");
    assert_eq!(count(depth), (24, Some("parked")));
}

/// A depth whose name resolves to something that is not a count, is not
/// declared at all, or names an entity rather than a value.
#[test]
fn a_depth_name_that_is_not_a_count_is_refused_at_the_name() {
    let channel = |head: &str, depth: &str| {
        format!(
            "{head}channel messages at \"ephemeral:alice-desk.messages\" {{\n    \
             retain_depth = {depth};\n}}\n"
        )
    };

    assert_eq!(
        refusal(&channel("const skin = \"bench\";\n", "skin")),
        "`retain_depth`: `skin` names a string, and a depth is a non-negative integer \
         or the word `unbounded`"
    );
    assert_eq!(
        refusal(&channel("const depths = { geometry = 16 };\n", "depths")),
        "`retain_depth`: `depths` names a table, and a depth is a non-negative integer \
         or the word `unbounded`"
    );
    assert_eq!(
        refusal(&channel("", "infinite")),
        "`infinite` is not declared in this file"
    );
    assert_eq!(
        refusal(&channel(
            "channel feed at \"ephemeral:alice-desk.feed\";\n",
            "feed"
        )),
        "`feed` names a channel, which is not a value"
    );
}

/// A `Channel` parameter in a depth position: the value walk's own refusal,
/// which the depth resolver passes through rather than restating.
#[test]
fn a_non_value_parameter_in_a_depth_is_refused_as_one() {
    assert_eq!(
        refusal(
            "channel feed at \"ephemeral:alice-desk.feed\";\n\
             assembly Wiring(slug: String, source: Channel) {\n    \
             channel out at f\"ephemeral:{slug}.out\" { retain_depth = source; }\n}\n\
             new wiring: Wiring(slug = \"alice\", source = feed);\n"
        ),
        "parameter `source` names a channel, which is not a value"
    );
}

/// The withholding half of the depth change, in the three vocabularies that
/// are not a channel body. Each of these is a `refusal`, which asserts exactly
/// one message: a refused depth drops the tail or the projection it was written
/// in, so nothing downstream reports a second time about a subscription or a
/// binding whose depth never resolved.
#[test]
fn a_refused_depth_is_the_one_message_in_every_vocabulary() {
    // An agent's `subscribe` tail.
    assert_eq!(
        refusal(
            "const skin = \"bench\";\n\
             channel feed at \"brenn:alice-desk.feed\";\n\
             agent Watcher {\n    \
             slug = \"alice-watch\";\n    \
             model = \"sonnet\";\n    \
             grants = [subscribe];\n    \
             subscribe feed { push_depth = skin; }\n}\n\
             new watcher: Watcher;\n"
        ),
        "`push_depth`: `skin` names a string, and a depth is a non-negative integer \
         or the word `unbounded`"
    );

    // An `in` binding tail.
    assert_eq!(
        refusal(&format!(
            "const skin = \"bench\";\n{}",
            surface_doc(
                "    abi = processor; requires = [];\n    in messages;\n",
                "        in messages <- messages { push_depth = skin; }\n",
            )
        )),
        "`push_depth`: `skin` names a string, and a depth is a non-negative integer \
         or the word `unbounded`"
    );

    // A surface instance's `parked_batch_depth`.
    assert_eq!(
        refusal(&format!(
            "const skin = \"bench\";\n{}",
            surface_doc(
                "    abi = processor; requires = [];\n    optional in messages;\n",
                "        parked_batch_depth = skin;\n",
            )
        )),
        "`parked_batch_depth`: `skin` names a string, and a depth is a non-negative \
         integer or the word `unbounded`"
    );
}

/// The one spelling a depth reads as a word cannot also be a declaration: a
/// reader would have to know the resolution order to tell which one a depth
/// meant.
#[test]
fn the_unbounded_spelling_is_refused_at_a_declaration() {
    let source = "const unbounded = 4;\n";
    let errors = resolve_errors(source);
    assert_eq!(errors.len(), 1, "{:?}", messages(&errors));
    assert_eq!(
        errors[0].message,
        "`unbounded` is the word a depth spells an unbounded window with, and cannot be \
         a constant's name"
    );
    assert_eq!(errors[0].line_col(), at(source, "unbounded"));

    assert_eq!(
        refusals(
            "assembly Wiring(unbounded: Int = 4) {\n    \
             channel out at \"ephemeral:alice-desk.out\" { retain_depth = unbounded; }\n}\n\
             new wiring: Wiring();\n"
        ),
        [
            "`unbounded` is the word a depth spells an unbounded window with, and cannot be \
             a parameter's name"
        ]
    );
}

// ── the mounts document ──────────────────────────────────────────────────────
//
// A second root vocabulary, disjoint from the deployment document's. What each
// role admits is one table, and these are its two directions.

/// A mounts document resolves its declarations and nothing else: one entry per
/// `mount`, in source order, carrying the body's `path`.
#[test]
fn a_mounts_document_resolves_its_mounts() {
    let config = resolved_mounts(
        "const BUNDLES = \"/home/alice/brenn/bundles\";\n\
         mount brenn { path = \"/home/alice/brenn/release\"; }\n\
         mount demo { path = f\"{BUNDLES}/brenn-component-demo\"; }\n",
    );

    let names: Vec<String> = config
        .mounts
        .iter()
        .map(|mount| mount.handle.dotted())
        .collect();
    assert_eq!(names, ["brenn", "demo"]);

    let paths: Vec<&str> = config
        .mounts
        .iter()
        .map(|mount| match mount.attrs.path.value.value() {
            brenn_dsl::resolved::RValue::Str(text) => text.as_str(),
            other => panic!("a path is a string, got {}", other.kind()),
        })
        .collect();
    assert_eq!(
        paths,
        [
            "/home/alice/brenn/release",
            // The constant interpolated: a mounts document admits `const`
            // precisely so a deployment's bundle root is written once.
            "/home/alice/brenn/bundles/brenn-component-demo",
        ]
    );
}

/// A config-carrying mount records the principal its `under` clause names, as
/// written and with the clause's span. The name is not resolved here: a mounts
/// document declares no principal, and the deployment document the ceiling
/// governs is where it has to resolve.
#[test]
fn a_mount_records_the_ceiling_it_is_declared_under() {
    let config = resolved_mounts(
        "mount brenn { path = \"/home/alice/brenn/release\"; }\n\
         mount automations under assistant-automations { path = \"/home/alice/auto\"; }\n",
    );

    let ceilings: Vec<Option<String>> = config
        .mounts
        .iter()
        .map(|mount| mount.under.as_ref().map(|under| under.dotted()))
        .collect();
    assert_eq!(ceilings, [None, Some("assistant-automations".to_string())]);
    assert!(
        config.mounts[1].under_span.is_some(),
        "the clause carries its own position, which is what a refusal about the ceiling cites"
    );
    assert!(config.mounts[0].under_span.is_none());
}

/// `::` is a module qualification and a principal is named by its handle, so a
/// module path in an `under` clause is refused where it is written.
#[test]
fn a_mount_ceiling_is_a_handle_and_not_a_module_path() {
    assert_eq!(
        mounts_refusals("mount automations under authority::assistant { path = \"/a\"; }\n"),
        ["`authority::assistant` is a module path; a principal is named by its handle"]
    );
}

/// A mount's name is an identity, held to the kebab charset every non-addressable
/// family's is.
#[test]
fn a_mount_name_is_kebab() {
    assert_eq!(
        mounts_refusals("mount Brenn_Release { path = \"/home/alice/x\"; }\n"),
        [
            "`Brenn_Release` is not a legal mount identity (lowercase, digits, `-`); \
          rename the mount `brenn-release`"
        ]
    );
}

/// Everything a mounts document is not: the whole deployment vocabulary, and
/// every import form.
#[test]
fn a_mounts_document_admits_nothing_else() {
    assert_eq!(
        mounts_refusals(
            "channel out at \"brenn:alice-desk.out\";\n\
             mount brenn { path = \"/home/alice/brenn/release\"; }\n"
        ),
        [
            "a mounts document declares mounts and constants and nothing else; deployment \
          statements belong in the document named by `--config`"
        ]
    );

    assert_eq!(
        mounts_refusals("use @deskbar::*;\nmount brenn { path = \"/home/alice/x\"; }\n"),
        ["a mounts document imports nothing: it is read before any module root is known"]
    );

    assert_eq!(
        mounts_refusals("use wiring::deskbar;\nmount brenn { path = \"/home/alice/x\"; }\n"),
        ["a mounts document imports nothing: it is read before any module root is known"]
    );
}

/// The other direction: a `mount` in the document the operator deploys. A mount
/// path is a fact about one host, and the deployment document is the one that
/// holds none.
#[test]
fn a_deployment_document_declares_no_mount() {
    let expected = "a `mount` is declared in the mounts document named by `--mounts`, not in a \
                    deployment document: a mount path is a fact about one host and a deployment \
                    document is host-independent";

    assert_eq!(
        refusals("mount brenn { path = \"/home/alice/brenn/release\"; }\n"),
        [expected]
    );

    // A tree module of a deployment document is read under the same role, so
    // the refusal does not depend on which file the line was written in.
    assert_eq!(
        refusals_tree(&[
            ("", "use wiring::*;\n"),
            (
                "wiring",
                "mount brenn { path = \"/home/alice/brenn/release\"; }\n"
            ),
        ]),
        [expected]
    );

    // And a packaged module, whose author is not the deployer, gets the same
    // sentence rather than the generic vocabulary-only one: the fix is the
    // same file either way.
    assert_eq!(
        refusals(concat!(
            packaged!(),
            "mount brenn { path = \"/home/alice/brenn/release\"; }\n",
            packaged!(),
            "channel out at \"brenn:alice-desk.out\";\n",
        )),
        [expected]
    );
}

/// A mounts document holds one identity space, so two mounts of one name
/// collide the way two repos of one name do.
#[test]
fn two_mounts_of_one_name_collide() {
    let refusals = mounts_refusals(
        "mount brenn { path = \"/home/alice/a\"; }\n\
         mount brenn { path = \"/home/alice/b\"; }\n",
    );
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].contains("brenn"),
        "the collision names the mount: {}",
        refusals[0]
    );
}
