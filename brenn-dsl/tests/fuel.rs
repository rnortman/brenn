//! The `fuel` table: what a class needs, what a consumer grants, and what a
//! ceiling lets text the operator did not write grant itself.
//!
//! The standard figures are 50000000, 10000000, 256 and 256.

mod support;

use brenn_dsl::derived::DerivedConfig;
use brenn_dsl::diag::Diagnostic;
use brenn_dsl::resolved::RFuel;
use brenn_envelope::fuel::FuelFigures;
use support::{
    PACKAGED, at, derive_errors, derive_errors_tree, derive_refusal, derive_refusals_tree,
    derive_tree, derive_with_mount, derived, derived_tree, messages, refusal, refusals,
};

/// A class whose body states `class`, and one consumer of it whose body states
/// `instance`. Both hold the one capability `word`.
fn document(word: &str, class: &str, instance: &str) -> String {
    format!(
        "{PACKAGED}component Sink {{\n    abi = processor;\n    requires = [{word}];\n    \
         {class}\n    optional in messages;\n}}\n{PACKAGED}\
         new maps: Sink {{\n    grants = [{word}];\n    {instance}\n}}\n"
    )
}

fn granted(config: &DerivedConfig) -> FuelFigures {
    let [consumer] = config.resolved.consumers.as_slice() else {
        panic!("one consumer");
    };
    RFuel::effective(consumer.fuel.as_ref())
}

fn per_body_byte(value: u64) -> FuelFigures {
    FuelFigures {
        per_body_byte: value,
        ..FuelFigures::STANDARD
    }
}

#[test]
fn a_class_and_a_consumer_state_every_figure() {
    let table = "fuel = { minimum = 60000000, per_envelope = 11000000, per_body_byte = 640, \
                 per_attachment_byte = 300 };";
    let config = derived(&document("blobs", table, table));
    let expected = FuelFigures {
        minimum: 60_000_000,
        per_envelope: 11_000_000,
        per_body_byte: 640,
        per_attachment_byte: 300,
    };
    assert_eq!(granted(&config), expected);
    let class = &config.resolved.consumers[0].class;
    assert_eq!(RFuel::effective(class.fuel.as_ref()), expected);
}

#[test]
fn a_malformed_table_is_refused_at_the_value() {
    for (table, token, message) in [
        (
            "{ per_byte = 777 }",
            "777",
            "`per_byte` is not a fuel figure; expected one of minimum, per_envelope, \
             per_body_byte, per_attachment_byte",
        ),
        (
            "{ minimum = 0 }",
            "0 }",
            "`minimum` is a count of at least one; this one is 0",
        ),
        (
            "{ minimum = -5 }",
            "-5",
            "`minimum` is a count of at least one; this one is -5",
        ),
        (
            "{ minimum = 1.5 }",
            "1.5",
            "`minimum` is an integer; this is a float",
        ),
        (
            "{ minimum = \"lots\" }",
            "\"lots\"",
            "`minimum` is an integer; this is a string",
        ),
        (
            "777",
            "777",
            "`fuel` is a table of figures; this is an integer",
        ),
        (
            "{}",
            "{};",
            "this `fuel` states no figure; the standard is what a component gets with no `fuel` \
             line at all",
        ),
    ] {
        let line = format!("fuel = {table};");
        for source in [document("log", &line, ""), document("log", "", &line)] {
            let errors = derive_errors(&source);
            assert_eq!(messages(&errors), [message], "{source}");
            assert_eq!(errors[0].line_col(), at(&source, token), "{source}");
        }
    }
}

#[test]
fn every_refused_figure_of_a_table_is_reported() {
    let source = document("log", "", "fuel = { per_byte = 1, minimum = 0 };");
    assert_eq!(refusals(&source).len(), 2);
}

#[test]
fn a_figure_written_twice_is_refused() {
    let line = "fuel = { minimum = 60000000, minimum = 70000000 };";
    let error =
        brenn_dsl::parse_str(&document("log", line, ""), "main.brenn").expect_err("a repeated key");
    assert!(error.message.contains("duplicate"), "{}", error.message);
}

#[test]
fn a_figure_may_be_a_constant() {
    let source = document("log", "", "fuel = { per_body_byte = rate };");
    let config = derived(&format!("{source}const rate = 640;\n"));
    assert_eq!(granted(&config), per_body_byte(640));
}

#[test]
fn a_class_without_blobs_declares_no_fuel_for_attachments() {
    let source = document("log", "fuel = { per_attachment_byte = 300 };", "");
    assert_eq!(
        refusal(&source),
        "`Sink` declares `per_attachment_byte` and does not list `blobs` in `requires`: only an \
         instance granted it is given fuel for attachments"
    );
}

#[test]
fn a_consumer_without_blobs_grants_no_fuel_for_attachments() {
    let source = document("log", "", "fuel = { per_attachment_byte = 300 };");
    let errors = derive_errors(&source);
    assert_eq!(
        messages(&errors),
        [
            "consumer `maps` grants `per_attachment_byte` and not `blobs`: only an instance that \
             may read attachments is given fuel for them"
        ]
    );
    assert_eq!(errors[0].line_col(), at(&source, "300"));
}

#[test]
fn a_consumer_missing_a_required_blobs_is_told_only_of_the_word() {
    let table = "fuel = { per_attachment_byte = 300 };";
    let source =
        document("blobs", table, table).replace("    grants = [blobs];", "    grants = [];");
    let refusal = derive_refusal(&source);
    assert!(
        refusal.contains("does not grant `blobs`, which `Sink` requires"),
        "{refusal}"
    );
}

#[test]
fn a_grant_short_of_the_need_is_refused_with_the_line_to_write() {
    for (class, instance, shortfall, line) in [
        (
            "fuel = { per_body_byte = 640 };",
            "",
            "`per_body_byte` is 256 here and 640 is needed",
            "fuel = { per_body_byte = 640 };",
        ),
        (
            "fuel = { minimum = 60000000, per_body_byte = 640 };",
            "fuel = { minimum = 70000000 };",
            "`per_body_byte` is 256 here and 640 is needed",
            "fuel = { minimum = 70000000, per_body_byte = 640 };",
        ),
        (
            "fuel = { minimum = 60000000, per_body_byte = 640 };",
            "fuel = { per_envelope = 11000000, per_body_byte = 512 };",
            "`minimum` is 50000000 here and 60000000 is needed, `per_body_byte` is 512 here and \
             640 is needed",
            "fuel = { minimum = 60000000, per_envelope = 11000000, per_body_byte = 640 };",
        ),
    ] {
        let source = document("log", class, instance);
        let errors = derive_errors(&source);
        assert_eq!(
            messages(&errors),
            [format!(
                "consumer `maps` does not grant the fuel `Sink` needs: {shortfall}; write `{line}`"
            )]
        );
        assert_eq!(errors[0].line_col(), at(&source, "maps: Sink"));
        assert_eq!(errors[0].related[0].0, "needed here");
        derived(&document("log", class, line));
    }
}

#[test]
fn a_consumer_may_grant_more_than_the_class_declares() {
    for class in ["", "fuel = { per_body_byte = 300 };"] {
        let config = derived(&document("log", class, "fuel = { per_body_byte = 640 };"));
        assert_eq!(granted(&config), per_body_byte(640));
    }
}

/// A figure is "at least this", so one at or below the standard is the
/// standard, on either side.
#[test]
fn a_figure_below_the_standard_is_the_standard() {
    let low = "fuel = { minimum = 5, per_body_byte = 256 };";
    for (class, instance) in [(low, ""), ("", low), (low, "fuel = { per_envelope = 1 };")] {
        let config = derived(&document("log", class, instance));
        assert_eq!(granted(&config), FuelFigures::STANDARD);
    }
}

/// A page with one placed instance of a class that declares a need.
fn page(instance: &str) -> String {
    format!(
        "component Panel {{ abi = processor; requires = [dom]; \
         fuel = {{ per_body_byte = 640 }}; }}\n\
         surface alice_desk {{\n    grants = [];\n    \
         new panel: Panel {{ chrome = true; grants = [dom]; {instance} }}\n}}\n"
    )
}

#[test]
fn a_placed_instance_is_asked_for_no_fuel_and_states_none() {
    derived(&page(""));
    let refusal = refusal(&page("fuel = { per_body_byte = 640 };"));
    assert!(
        refusal.starts_with("`fuel` is not a key of a component instance"),
        "{refusal}"
    );
}

/// Two classes served as one kind state the same fuel or are two contracts;
/// two spellings of the standard are the same fuel.
#[test]
fn one_kind_is_one_statement_of_fuel() {
    let compile = |first: &str, second: &str| {
        let panel = |marker: &str, surface: &str, fuel: &str| {
            format!(
                "const {marker} = 1;\ncomponent Panel {{ abi = processor; requires = []; {fuel} \
                 }}\nsurface {surface} {{\n    grants = [];\n    \
                 new view: Panel {{ chrome = true; grants = []; }}\n}}\n"
            )
        };
        derive_tree(&[
            ("", "use one::marker_one;\nuse two::marker_two;\n"),
            ("one", &panel("marker_one", "first", first)),
            ("two", &panel("marker_two", "second", second)),
        ])
    };
    let raised = "fuel = { minimum = 60000000 };";
    compile(raised, raised).expect("one statement");
    compile("", "fuel = { minimum = 5 };").expect("both are the standard");
    let errors = compile(raised, "").expect_err("two contracts");
    assert_eq!(errors.len(), 1);
    assert!(errors[0].message.contains("states different facts"));
}

// ── ceilings ─────────────────────────────────────────────────────────────────

/// The packaged half of the ceiling fixtures: an assembly of two consumers,
/// whose bodies state `first` and `second`, taking one `Int` parameter.
fn pair(first: &str, second: &str) -> String {
    format!(
        "component Sink {{ abi = processor; requires = []; optional in messages; }}\n\
         assembly Pair(rate: Int = 256) {{\n\
         \x20   new one: Sink {{ grants = []; {first} }}\n\
         \x20   new two: Sink {{ grants = []; {second} }}\n\
         }}\n"
    )
}

/// One stamp of [`pair`] with the root's text around it: `before`, then the
/// stamp ending in `body`.
fn stamped(before: &str, body: &str, first: &str, second: &str) -> Vec<(&'static str, String)> {
    vec![
        (
            "",
            format!("use @pair::*;\n{before}new demo: Pair(){body}\n"),
        ),
        ("@pair", pair(first, second)),
    ]
}

fn borrow<'a>(modules: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    modules
        .iter()
        .map(|(key, text)| (*key, text.as_str()))
        .collect()
}

const RATE_640: &str = "fuel = { per_body_byte = 640 };";

/// One refusal per instance over the ceiling, and one line that answers all of
/// them.
#[test]
fn packaged_text_grants_no_fuel_the_stamp_does_not_allow() {
    let first = "fuel = { per_body_byte = 640 };";
    let second = "fuel = { minimum = 60000000, per_body_byte = 512 };";
    let line = "fuel = { minimum = 60000000, per_body_byte = 640 };";
    let modules = stamped("", ";", first, second);
    let errors = derive_errors_tree(&borrow(&modules));
    assert_eq!(
        messages(&errors),
        [
            format!(
                "stamping `Pair` from `@pair` grants `demo.one` more fuel than the ceiling on \
                 the stamp `demo` allows: `per_body_byte` is 640 here and capped at 256; write \
                 it — `{line}`"
            ),
            format!(
                "stamping `Pair` from `@pair` grants `demo.two` more fuel than the ceiling on \
                 the stamp `demo` allows: `minimum` is 60000000 here and capped at 50000000, \
                 `per_body_byte` is 512 here and capped at 256; write it — `{line}`"
            ),
        ]
    );
    assert_eq!(errors[0].related[0].0, "`demo.one` is granted it here");
    derived_tree(&borrow(&stamped(
        "",
        &format!(" {{ {line} }}"),
        first,
        second,
    )));
}

/// The cap is each instance's, not a pool they share.
#[test]
fn a_ceiling_figure_caps_each_instance() {
    let body = format!(" {{ {RATE_640} }}");
    derived_tree(&borrow(&stamped("", &body, RATE_640, RATE_640)));
}

#[test]
fn a_figure_may_be_an_assembly_parameter() {
    let module = pair("fuel = { per_body_byte = rate };", "");
    let tree = |stamp: &str| {
        let root = format!("use @pair::*;\nnew demo: Pair{stamp}\n");
        derive_tree(&[("", &root), ("@pair", &module)])
    };
    let rate = |config: &DerivedConfig| {
        RFuel::effective(config.resolved.consumers[0].fuel.as_ref()).per_body_byte
    };
    assert_eq!(rate(&tree("();").expect("the standard")), 256);
    let raised = tree("(rate = 640) { fuel = { per_body_byte = 640 }; }").expect("a raised rate");
    assert_eq!(rate(&raised), 640);
    let errors = tree("(rate = 640);").expect_err("no ceiling allows it");
    assert_eq!(errors.len(), 1, "{:?}", messages(&errors));
}

/// A rise of the standard can leave a written figure below it, so such a figure
/// is not refused.
#[test]
fn packaged_figures_below_the_standard_compile() {
    let low = "fuel = { minimum = 5 };";
    for body in [";", " { fuel = { minimum = 6 }; }"] {
        let config = derived_tree(&borrow(&stamped("", body, low, "")));
        assert_eq!(
            RFuel::effective(config.resolved.consumers[0].fuel.as_ref()),
            FuelFigures::STANDARD
        );
    }
}

#[test]
fn a_ceiling_reads_the_table_as_a_class_does() {
    let bad = "fuel = { minimum = 0 };";
    let expected = "`minimum` is a count of at least one; this one is 0";
    let stamp = stamped("", &format!(" {{ {bad} }}"), "", "");
    assert_eq!(derive_refusals_tree(&borrow(&stamp)), [expected]);
    assert_eq!(refusals(&format!("principal ui {{ {bad} }}\n")), [expected]);
}

/// Dead ceiling text is judged by which keys the instances write, so a figure
/// no instance writes is refused whatever its value.
#[test]
fn a_ceiling_figure_no_instance_writes_is_refused() {
    let body = " { fuel = { minimum = 5, per_body_byte = 640 }; }";
    let refusals = derive_refusals_tree(&borrow(&stamped("", body, RATE_640, "")));
    assert_eq!(
        refusals,
        [
            "`minimum` caps nothing — no instance stamped by `Pair` from `@pair` writes it; a \
             ceiling figure nothing reaches is dead config"
        ]
    );
    let refusals = derive_refusals_tree(&borrow(&stamped("", " { fuel = {}; }", "", "")));
    assert_eq!(
        refusals,
        [
            "no instance stamped by `Pair` from `@pair` writes `fuel`, so this `fuel` line caps \
             nothing; the stamp of an arrangement that runs on the standard writes no `fuel` line"
        ]
    );
}

#[test]
fn a_principal_caps_what_is_stamped_under_it() {
    let ui = format!("principal ui {{ {RATE_640} }}\n");
    derived_tree(&borrow(&stamped(&ui, " under ui;", RATE_640, "")));

    let short = "principal ui { fuel = { minimum = 60000000 }; }\n";
    let minimum = "fuel = { minimum = 60000000 };";
    let refusals = derive_refusals_tree(&borrow(&stamped(short, " under ui;", RATE_640, minimum)));
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].ends_with(
            "capped at 256; write `fuel = { minimum = 60000000, per_body_byte = 640 };` in `ui`"
        ),
        "{}",
        refusals[0]
    );
}

#[test]
fn a_figure_missing_from_a_chain_names_every_principal_short_of_it() {
    let chain = "principal site { grants = [log, alert]; }\n\
                 principal ui under site { grants = [log]; }\n";
    let refusals = derive_refusals_tree(&borrow(&stamped(chain, " under ui;", RATE_640, "")));
    assert!(
        refusals.iter().any(|refusal| refusal.ends_with(
            "write `fuel = { per_body_byte = 640 };` in `ui`, and raise the principals it is \
             under to at least that: `site`"
        )),
        "{refusals:?}"
    );
}

const FLOOR_AND_RATE: &str = "component Sink { abi = processor; requires = []; \
                              optional in messages; }\n\
                              assembly Floor() {\n    new one: Sink { grants = []; \
                              fuel = { minimum = 60000000 }; }\n}\n\
                              assembly Rate() {\n    new two: Sink { grants = []; \
                              fuel = { per_body_byte = 640 }; }\n}\n";

/// A `fuel` line replaces the axis, so every refusal about one principal gives
/// the one line that answers all of them.
#[test]
fn the_line_for_a_principal_covers_every_stamp_under_it() {
    let line = "fuel = { minimum = 60000000, per_body_byte = 640 };";
    let root = |ui: &str| {
        format!(
            "use @pair::*;\nprincipal ui {{ {ui} }}\nnew a: Floor() under ui;\n\
             new b: Rate() under ui;\n"
        )
    };
    let refusals = derive_refusals_tree(&[("", &root("grants = [];")), ("@pair", FLOOR_AND_RATE)]);
    let suggested = refusals
        .iter()
        .filter(|refusal| refusal.ends_with(&format!("write `{line}` in `ui`")))
        .count();
    assert_eq!(suggested, 2, "{refusals:?}");
    derived_tree(&[("", &root(line)), ("@pair", FLOOR_AND_RATE)]);
}

#[test]
fn the_line_for_a_nested_stamp_leaves_out_an_inherited_figure_nothing_in_it_writes() {
    let tree = |demo: &str, rate: &str| {
        let root = format!(
            "use @pair::*;\nassembly Outer() {{\n    new floor: Floor();\n    \
             new rate: Rate(){rate}\n}}\nnew demo: Outer() {{ {demo} }}\n"
        );
        derive_tree(&[("", &root), ("@pair", FLOOR_AND_RATE)])
    };
    let errors = tree("fuel = { minimum = 60000000 };", ";").expect_err("no line allows the rate");
    let refusals = messages(&errors);
    assert!(
        refusals.iter().any(|refusal| {
            refusal.contains("the ceiling on the stamp `demo.rate` allows")
                && refusal.contains(&format!("write `{RATE_640}` in this ceiling"))
        }),
        "{refusals:?}"
    );
    tree(
        "fuel = { minimum = 60000000, per_body_byte = 640 };",
        &format!(" {{ {RATE_640} }}"),
    )
    .expect("the suggested line, with the enclosing stamp raised");
}

/// Written there, the inherited figure would be dead config.
#[test]
fn the_line_for_a_principal_leaves_out_an_inherited_figure_nothing_under_it_writes() {
    let root = |site: &str, left: &str, right: &str| {
        format!(
            "use @pair::*;\nprincipal site {{ {site} }}\nprincipal left under site {{ {left} }}\n\
             principal right under site {{ {right} }}\nnew a: Floor() under left;\n\
             new c: Rate() under right;\n"
        )
    };
    let minimum = "fuel = { minimum = 60000000 };";
    let short = root(
        &format!("{minimum} grants = [log];"),
        "grants = [];",
        "grants = [];",
    );
    let refusals = derive_refusals_tree(&[("", &short), ("@pair", FLOOR_AND_RATE)]);
    assert!(
        refusals.iter().any(|refusal| refusal.ends_with(&format!(
            "write `{RATE_640}` in `right`, and raise the principals it is under to at least \
             that: `site`"
        ))),
        "{refusals:?}"
    );
    let raised = root(
        "fuel = { minimum = 60000000, per_body_byte = 640 };",
        minimum,
        RATE_640,
    );
    derived_tree(&[("", &raised), ("@pair", FLOOR_AND_RATE)]);
}

#[test]
fn a_principal_holds_no_more_fuel_than_the_one_it_is_under() {
    let chain = "principal site { fuel = { per_body_byte = 640 }; }\n\
                 principal ui under site { fuel = { per_body_byte = 700 }; }\n";
    let refusals = derive_refusals_tree(&borrow(&stamped(chain, " under ui;", RATE_640, "")));
    assert_eq!(
        refusals,
        [
            "`per_body_byte = 700` is more fuel than `site` holds, which `ui` is under: a \
             principal holds no more than the one it is under, and everything a chain delegates \
             is written at its root"
        ]
    );
}

/// `fuel = {};` is how a child gives up what its parent holds.
#[test]
fn an_empty_table_under_a_parent_caps_at_the_standard() {
    let ui = format!("principal ui {{ {RATE_640} }}\n");
    let modules = stamped(&ui, " under ui { fuel = {}; }", RATE_640, "");
    let refusals = derive_refusals_tree(&borrow(&modules));
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].ends_with(
            "write `fuel = { per_body_byte = 640 };` in this stamp's ceiling — `ui` holds that \
             much, and this stamp's body hands down less"
        ),
        "{}",
        refusals[0]
    );
}

#[test]
fn a_principal_figure_no_instance_writes_is_refused() {
    let ui = "principal ui { fuel = { minimum = 60000000, per_body_byte = 640 }; }\n";
    assert_eq!(
        derive_refusals_tree(&borrow(&stamped(ui, " under ui;", RATE_640, ""))),
        [
            "`minimum` caps nothing — no instance under `ui` writes it; a ceiling figure nothing \
             reaches is dead config"
        ]
    );
    let ui = "principal ui { fuel = {}; }\n";
    assert_eq!(
        derive_refusals_tree(&borrow(&stamped(ui, " under ui;", "", ""))),
        [
            "no instance under `ui` writes `fuel`, so this `fuel` line caps nothing; a principal \
             whose instances run on the standard writes no `fuel` line"
        ]
    );
}

/// A packaged arrangement stamping [`pair`] with `nested`, itself stamped with
/// `body`.
fn nested(body: &str, nested: &str) -> Result<DerivedConfig, Vec<Diagnostic>> {
    let outer = format!("use @pair::*;\nassembly Outer() {{\n    new inner: Pair(){nested}\n}}\n");
    let root = format!("use @outer::*;\nnew demo: Outer(){body}\n");
    derive_tree(&[
        ("", &root),
        ("@outer", &outer),
        ("@pair", &pair(RATE_640, "")),
    ])
}

/// The operator copies the figure a refusal gave them, so their line may equal
/// the author's.
#[test]
fn a_nested_line_equal_to_the_outer_one_compiles() {
    let line = format!(" {{ {RATE_640} }}");
    let config = nested(&line, &line).expect("equal lines");
    assert_eq!(config.resolved.stamps.len(), 2);
}

/// An author's figure may be one the standard has overtaken.
#[test]
fn a_nested_figure_below_the_standard_compiles() {
    let low = "fuel = { per_body_byte = 5 };";
    let outer =
        format!("use @pair::*;\nassembly Outer() {{\n    new inner: Pair() {{ {low} }}\n}}\n");
    derived_tree(&[
        ("", "use @outer::*;\nnew demo: Outer();\n"),
        ("@outer", &outer),
        ("@pair", &pair(low, "")),
    ]);
}

#[test]
fn a_nested_ceiling_does_not_widen_the_one_it_is_inside() {
    let wide = " { fuel = { per_body_byte = 700 }; }";
    let errors = nested(&format!(" {{ {RATE_640} }}"), wide).expect_err("a widening");
    assert_eq!(
        messages(&errors),
        [
            "`per_body_byte = 700` is more fuel than the ceiling on the stamp `demo` holds, which \
             the stamp `demo.inner` is under: a stamp's ceiling holds no more than what it is \
             under, and everything a chain delegates is written at its root"
        ]
    );
}

/// A nested ceiling may state more than its instance is granted, and has to fit
/// under the line the operator is told to write.
#[test]
fn the_line_for_a_ceiling_covers_the_ceilings_nested_in_it() {
    let line = "fuel = { per_body_byte = 700 };";
    let inner = format!(" {{ {line} }}");
    let suggests = |errors: Vec<Diagnostic>, end: &str| {
        let refusals = messages(&errors);
        assert!(
            refusals.iter().any(|refusal| refusal.ends_with(end)),
            "{refusals:?}"
        );
    };
    suggests(
        nested(";", &inner).expect_err("no ceiling allows it"),
        &format!("write it — `{line}`"),
    );
    nested(&inner, &inner).expect("the suggested line");

    let outer = format!("use @pair::*;\nassembly Outer() {{\n    new inner: Pair(){inner}\n}}\n");
    let under = |ui: &str| {
        let root =
            format!("use @outer::*;\nprincipal ui {{ {ui} }}\nnew demo: Outer() under ui;\n");
        derive_tree(&[
            ("", &root),
            ("@outer", &outer),
            ("@pair", &pair(RATE_640, "")),
        ])
    };
    suggests(
        under(RATE_640.replace("640", "300").as_str()).expect_err("the principal holds less"),
        &format!("write `{line}` in `ui`"),
    );
    under(line).expect("the suggested line");
}

#[test]
fn a_nested_ceiling_short_of_its_instance_is_the_authors() {
    let errors =
        nested(&format!(" {{ {RATE_640} }}"), " { fuel = {}; }").expect_err("capped at nothing");
    assert_eq!(errors.len(), 1, "{:?}", messages(&errors));
    let message = &errors[0].message;
    assert!(
        message.contains("the ceiling on the stamp `demo.inner` allows")
            && message.contains("write `fuel = { per_body_byte = 640 };` in this ceiling")
            && message.contains("that line is the author's"),
        "{message}"
    );
}

#[test]
fn a_handed_principal_holds_no_more_fuel_than_the_enclosing_ceiling() {
    let outer = "use @pair::*;\nassembly Outer(who: Principal) {\n    \
                 new inner: Pair() under who;\n}\n";
    let root =
        format!("use @outer::*;\nprincipal ui {{ {RATE_640} }}\nnew demo: Outer(who = ui);\n");
    let refusals = derive_refusals_tree(&[
        ("", &root),
        ("@outer", outer),
        ("@pair", &pair(RATE_640, "")),
    ]);
    assert!(
        refusals.iter().any(|refusal| refusal.starts_with(
            "`ui` holds the fuel `per_body_byte = 640`, which the ceiling on the stamp `demo` \
             does not"
        )),
        "{refusals:?}"
    );
}

/// A mount whose fragment writes one consumer stating `instance`, under a
/// principal `automator` that `principals` declares.
fn mounted(principals: &str, instance: &str) -> Result<DerivedConfig, Vec<Diagnostic>> {
    let fragment = format!("use @pair::*;\nnew worker: Sink {{ grants = []; {instance} }}\n");
    derive_with_mount(
        &[("", principals), ("@pair", &pair("", ""))],
        "automations",
        "automator",
        &[("", &fragment)],
    )
}

#[test]
fn a_mounted_fragment_grants_no_fuel_its_principal_does_not_hold() {
    mounted(&format!("principal automator {{ {RATE_640} }}\n"), RATE_640)
        .expect("the operator allows it");
    let errors = mounted("principal automator { grants = [log]; }\n", RATE_640)
        .expect_err("no line allows it");
    assert!(
        messages(&errors).iter().any(|message| {
            message.starts_with(
                "stamping the config of mount `automations` grants `automations.worker` more fuel",
            ) && message.ends_with("write `fuel = { per_body_byte = 640 };` in `automator`")
        }),
        "{:?}",
        messages(&errors)
    );
}

#[test]
fn an_empty_table_on_a_mounts_principal_takes_the_parents_fuel_away() {
    let chain = |fuel: &str| {
        format!("principal site {{ {RATE_640} }}\nprincipal automator under site {{ {fuel} }}\n")
    };
    mounted(&chain(RATE_640), RATE_640).expect("a line equal to the parent's");
    let errors = mounted(&chain("fuel = {};"), RATE_640).expect_err("capped");
    assert_eq!(errors.len(), 1, "{:?}", messages(&errors));
    assert!(errors[0].message.contains("capped at 256"));
}

/// The line suggested for a mount's principal keeps what the principal
/// inherits, since the dead-config rule does not judge it.
#[test]
fn the_line_for_a_mounts_principal_keeps_every_inherited_figure() {
    let chain = "principal site { fuel = { minimum = 60000000 }; grants = [log, alert]; }\n\
                 principal automator under site { grants = [log]; }\n";
    let errors = mounted(chain, RATE_640).expect_err("no line allows the rate");
    assert!(
        messages(&errors).iter().any(|message| message.ends_with(
            "write `fuel = { minimum = 60000000, per_body_byte = 640 };` in `automator`, and \
             raise the principals it is under to at least that: `site`"
        )),
        "{:?}",
        messages(&errors)
    );
}

/// A mount's ceiling caps text that is not written yet.
#[test]
fn a_mounts_ceiling_is_not_dead_config() {
    let raised = " { fuel = { minimum = 60000000 }; }";
    for ceiling in [raised, " { fuel = {}; }"] {
        let root = format!("principal automator{ceiling}\n");
        derive_with_mount(&[("", &root)], "automations", "automator", &[("", "")])
            .unwrap_or_else(|errors| panic!("{:?}", messages(&errors)));
    }
}
