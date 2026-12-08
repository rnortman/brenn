//! Reading a component's glue and stylesheets as text, for the parity tests.

use std::collections::BTreeSet;
use std::path::Path;

/// brenn's skin sheets, as workspace paths in a brenn test's data tree.
///
/// The same list as the `//surface/skins:stylesheets` filegroup, which a parity
/// test takes as data to read these; a skin added there is added here, or no
/// parity test checks it.
pub const SKIN_SHEETS: [&str; 2] = [
    "surface/skins/bench/bench.css",
    "surface/skins/foundry/foundry.css",
];

/// The sheet at `path` in the test's own data tree, comments removed, beside
/// the path it was read from.
///
/// # Panics
///
/// If `path` cannot be read: the test's target does not carry it as data.
pub fn read_sheet(path: &'static str) -> (&'static str, String) {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|err| panic!("{path} is not in this test's data: {err}"));
    (path, strip_css_comments(&text))
}

/// `css` with every `/* … */` comment removed.
///
/// A parity search over the raw file passes on a marker named only in a
/// comment, so every search runs over this instead. The scan looks for the two
/// delimiters and nothing else: brenn's sheets hold no string or `url()`
/// containing `/*`, which a CSS-aware stripper would have to treat as text.
///
/// # Panics
///
/// If a comment opens and never closes: the browser drops the rest of such a
/// sheet, so the file under test is already broken.
pub fn strip_css_comments(css: &str) -> String {
    let mut out = String::with_capacity(css.len());
    let mut rest = css;
    while let Some(open) = rest.find("/*") {
        out.push_str(&rest[..open]);
        let after = &rest[open + 2..];
        let close = after
            .find("*/")
            .unwrap_or_else(|| panic!("a stylesheet comment opens and never closes"));
        rest = &after[close + 2..];
    }
    out.push_str(rest);
    out
}

/// The value of a `const <name>: &str = "…";` in `source`.
///
/// A component's glue is `cfg(target_arch = "wasm32")` and absent from the
/// host build that runs the parity tests, so its constants are unreachable as
/// items and are read out of its text instead.
///
/// # Panics
///
/// If `source` declares no such constant, or its literal does not close.
pub fn glue_marker(source: &str, name: &str) -> String {
    let declaration = format!("const {name}: &str = \"");
    let from = source
        .find(&declaration)
        .unwrap_or_else(|| panic!("the glue declares no `{declaration}…`"))
        + declaration.len();
    let rest = &source[from..];
    let end = rest
        .find('"')
        .unwrap_or_else(|| panic!("`{name}`'s declaration does not close"));
    rest[..end].to_string()
}

/// One style rule of a sheet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StyleRule {
    /// Each selector of the rule's list, its whitespace collapsed.
    pub selectors: Vec<String>,
    /// The text between the rule's braces.
    pub body: String,
    /// The preludes of the at-rule blocks the rule sits in, outermost first:
    /// empty for a rule at the top of the sheet.
    pub conditions: Vec<String>,
}

/// Every style rule of `css`, in source order, the rules inside at-rule
/// blocks included.
///
/// `css` is a sheet with its comments removed. A prelude beginning `@` opens a
/// block whose rules are read under it; a statement at-rule ending in `;`
/// before a block is dropped. A selector list is cut at its top-level commas
/// only, so `:is(a, b)` stays one selector.
///
/// # Panics
///
/// If a block never closes, or a style rule holds a nested block: nested
/// rules are refused rather than read as declarations.
pub fn style_rules(css: &str) -> Vec<StyleRule> {
    let mut found = Vec::new();
    rules_under(css, &[], &mut found);
    found
}

fn rules_under(css: &str, conditions: &[String], found: &mut Vec<StyleRule>) {
    let mut rest = css;
    while let Some(open) = rest.find('{') {
        let prelude = rest[..open].rsplit(';').next().unwrap_or_default().trim();
        let mut depth = 0usize;
        let mut close = None;
        for (at, ch) in rest[open..].char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(open + at);
                        break;
                    }
                }
                _ => {}
            }
        }
        let close = close.unwrap_or_else(|| panic!("a block after `{prelude}` never closes"));
        let body = &rest[open + 1..close];
        if prelude.starts_with('@') {
            let mut inner = conditions.to_vec();
            inner.push(collapse(prelude));
            rules_under(body, &inner, found);
        } else {
            assert!(
                !body.contains('{'),
                "nested rules are not read: `{prelude}`"
            );
            found.push(StyleRule {
                selectors: split_top_level(prelude, ',')
                    .into_iter()
                    .map(collapse)
                    .collect(),
                body: body.to_string(),
                conditions: conditions.to_vec(),
            });
        }
        rest = &rest[close + 1..];
    }
}

/// Every declaration of a rule body as `(property, value)`, the value's
/// whitespace collapsed. A semicolon inside parentheses does not end one.
pub fn declarations(body: &str) -> Vec<(String, String)> {
    split_top_level(body, ';')
        .into_iter()
        .filter_map(|declaration| {
            let (property, value) = declaration.split_once(':')?;
            Some((property.trim().to_string(), collapse(value)))
        })
        .collect()
}

/// The one rule of `css` whose whole selector list is `selector`. `path` names
/// the sheet in the panic.
///
/// # Panics
///
/// If `css` holds no such rule, or more than one.
pub fn sole_rule(path: &str, css: &str, selector: &str) -> StyleRule {
    let mut found = style_rules(css)
        .into_iter()
        .filter(|rule| rule.selectors == [selector])
        .collect::<Vec<_>>();
    assert_eq!(
        found.len(),
        1,
        "{path} holds {} rules for `{selector}`, not one",
        found.len()
    );
    found.remove(0)
}

/// Asserts the file at `staged` opens with the bytes of the file at `kit`: a
/// shell's staged kind sheet built with `shell_kit_stylesheet` against the
/// shell kit's `furniture.css`.
///
/// # Panics
///
/// If either file cannot be read, or `staged` does not open with `kit`.
pub fn assert_sheet_opens_with(staged: &str, kit: &str) {
    let read = |path: &str| {
        std::fs::read(path).unwrap_or_else(|err| panic!("{path} is not in this test's data: {err}"))
    };
    assert!(
        read(staged).starts_with(&read(kit)),
        "{staged} does not open with {kit}; the shell's kind sheet is not built \
         with `shell_kit_stylesheet`, and the page loses the banner's, the \
         toasts' and an overlay holder's placement"
    );
}

/// Asserts the sheet at `own` holds no rule whose whole selector list is one
/// of the sheet at `kit`'s: a shell's own sheet copying none of the shell kit's
/// furniture rules, which would drift from the kit's and win over them by
/// source order. Both sheets are read with their comments removed.
///
/// A copy is a rule with exactly a kit rule's selector list. A rule that
/// reaches the same element by a longer selector is not one: that is how a
/// shell overrides a kit rule.
///
/// # Panics
///
/// If either file cannot be read, `kit` holds no rule, or `own` copies one.
pub fn assert_copies_no_rule_of(own: &str, kit: &str) {
    let rules = |path: &str| {
        let text = std::fs::read_to_string(path)
            .unwrap_or_else(|err| panic!("{path} is not in this test's data: {err}"));
        style_rules(&strip_css_comments(&text))
    };
    let kit_selectors: Vec<Vec<String>> =
        rules(kit).into_iter().map(|rule| rule.selectors).collect();
    assert!(!kit_selectors.is_empty(), "{kit} holds no rule");
    for rule in rules(own) {
        assert!(
            !kit_selectors.contains(&rule.selectors),
            "{own} has a rule for `{}`, which is the kit's in {kit}",
            rule.selectors.join(", ")
        );
    }
}

/// The core token vocabulary in the file at `path`
/// (`//surface/skins:core-tokens.txt`): every line's first word that begins
/// `--`, leading whitespace ignored, the rule `surface_skin`'s stage reads it
/// by. The file's other lines are comments.
///
/// # Panics
///
/// If `path` cannot be read: the test's target does not carry it as data.
pub fn core_tokens(path: impl AsRef<Path>) -> BTreeSet<String> {
    let path = path.as_ref();
    std::fs::read_to_string(path)
        .unwrap_or_else(|err| panic!("reading the core tokens at {}: {err}", path.display()))
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|word| word.starts_with("--"))
        .map(str::to_owned)
        .collect()
}

/// Every token `css` reads, by name, once per `var(--…)` in source order.
/// Comments are read as text: strip them first if a name in prose must not
/// count.
pub fn tokens_read(css: &str) -> Vec<String> {
    css.match_indices("var(--")
        .map(|(at, _)| {
            css[at + "var(".len()..]
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
                .collect()
        })
        .collect()
}

/// The properties that can carry a colour, by name: `color`, and the
/// shorthands and image properties whose value may hold one. Any property
/// ending `-color` carries one too (`border-left-color`, `scrollbar-color`,
/// `accent-color`), and is matched by that suffix rather than listed. A
/// longhand such as `border-radius` or `background-size` is not here: it
/// carries no colour.
const COLOUR_BEARING: [&str; 26] = [
    "color",
    "background",
    "background-image",
    "border",
    "border-top",
    "border-right",
    "border-bottom",
    "border-left",
    "border-block",
    "border-block-start",
    "border-block-end",
    "border-inline",
    "border-inline-start",
    "border-inline-end",
    "border-image",
    "border-image-source",
    "outline",
    "box-shadow",
    "text-shadow",
    "column-rule",
    "text-decoration",
    "text-emphasis",
    "list-style",
    "list-style-image",
    "fill",
    "stroke",
];

/// Text that spells a colour other than through a token. Matched anywhere in
/// a value, so a value merely containing one of these words is refused too.
const LITERAL_COLOURS: [&str; 7] = ["#", "rgb", "hsl", "white", "black", "red", "green"];

/// Assert that `value`, declared for `property` in a sheet that takes its
/// colours from a skin's tokens, spells no literal colour and, where the
/// property carries a colour, names a token. `none` and `transparent` draw
/// nothing a theme could flip, so they stand in for one. `context` opens each
/// failure message.
///
/// A skin's own token declarations are its literal colours and are not
/// checked with this.
///
/// # Panics
///
/// If the value spells a literal colour, or a colour-bearing property names
/// no token.
pub fn assert_colour_is_a_token(context: &str, property: &str, value: &str) {
    for literal in LITERAL_COLOURS {
        assert!(
            !value.contains(literal),
            "{context} {property} carries a literal colour: {value}",
        );
    }
    if COLOUR_BEARING.contains(&property) || property.ends_with("-color") {
        assert!(
            value.contains("var(--")
                || value == "none"
                || value.split_whitespace().any(|word| word == "transparent"),
            "{context} {property} names no token: {value}",
        );
    }
}

/// `text` cut at each `separator` outside parentheses and brackets.
fn split_top_level(text: &str, separator: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (at, ch) in text.char_indices() {
        match ch {
            '(' | '[' => depth += 1,
            ')' | ']' => depth = depth.saturating_sub(1),
            _ if ch == separator && depth == 0 => {
                parts.push(&text[start..at]);
                start = at + ch.len_utf8();
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    parts
}

fn collapse(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn style_rules_reads_each_rule_with_the_at_rules_it_sits_in() {
        let css = "@layer a, b;\n\
                   x > y,\n  z { p: q; }\n\
                   @layer b {\n  @container c (width < 3rem) {\n    m { n: o; }\n  }\n  k { l: m; }\n}\n\
                   :is(a, b) [c] { d: e; }";
        let rule = |selectors: &[&str], body: &str, conditions: &[&str]| StyleRule {
            selectors: selectors.iter().map(ToString::to_string).collect(),
            body: body.to_string(),
            conditions: conditions.iter().map(ToString::to_string).collect(),
        };
        assert_eq!(
            style_rules(css),
            vec![
                rule(&["x > y", "z"], " p: q; ", &[]),
                rule(
                    &["m"],
                    " n: o; ",
                    &["@layer b", "@container c (width < 3rem)"]
                ),
                rule(&["k"], " l: m; ", &["@layer b"]),
                rule(&[":is(a, b) [c]"], " d: e; ", &[]),
            ],
        );
    }

    #[test]
    #[should_panic(expected = "never closes")]
    fn style_rules_refuses_an_unclosed_block() {
        style_rules("a { b: c; ");
    }

    #[test]
    #[should_panic(expected = "nested rules are not read: `a`")]
    fn style_rules_refuses_a_nested_rule() {
        style_rules("@layer l { a { b: c; &[d] { e: f; } } }");
    }

    /// `sheets` written into a fresh directory, by file name; the directory
    /// lives as long as the returned guard.
    fn sheets(sheets: &[(&str, &str)]) -> (tempfile::TempDir, Vec<String>) {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let paths = sheets
            .iter()
            .map(|(name, css)| {
                let path = dir.path().join(name);
                std::fs::write(&path, css).expect("writing a sheet");
                path.to_string_lossy().into_owned()
            })
            .collect();
        (dir, paths)
    }

    const KIT: &str = "@layer shell { [k] { a: b; } }\n";

    #[test]
    fn a_sheet_opening_with_the_kits_bytes_passes() {
        let (_dir, paths) = sheets(&[
            ("kit.css", KIT),
            ("staged.css", &format!("{KIT}\n[s] {{}}")),
        ]);
        assert_sheet_opens_with(&paths[1], &paths[0]);
    }

    #[test]
    #[should_panic(expected = "does not open with")]
    fn a_sheet_not_opening_with_the_kits_bytes_is_refused() {
        let (_dir, paths) = sheets(&[
            ("kit.css", KIT),
            ("staged.css", &format!("[s] {{}}\n{KIT}")),
        ]);
        assert_sheet_opens_with(&paths[1], &paths[0]);
    }

    #[test]
    fn a_sheet_overriding_a_kit_rule_by_a_longer_selector_copies_none() {
        let (_dir, paths) = sheets(&[
            ("kit.css", KIT),
            ("own.css", "@layer shell { [r] > [k] { a: c; } }"),
        ]);
        assert_copies_no_rule_of(&paths[1], &paths[0]);
    }

    #[test]
    #[should_panic(expected = "has a rule for `[k]`, which is the kit's")]
    fn a_sheet_repeating_a_kit_selector_is_refused() {
        let (_dir, paths) = sheets(&[
            ("kit.css", KIT),
            ("own.css", "/* [k] */ [s] { } [k] { a: c; }"),
        ]);
        assert_copies_no_rule_of(&paths[1], &paths[0]);
    }

    #[test]
    fn sole_rule_matches_the_whole_selector_list() {
        let rule = sole_rule("s.css", "a, b { c: d; } a { e: f; }", "a");
        assert_eq!(rule.body, " e: f; ");
    }

    #[test]
    #[should_panic(expected = "s.css holds 0 rules for `b`, not one")]
    fn sole_rule_refuses_a_missing_rule() {
        sole_rule("s.css", "a, b { c: d; }", "b");
    }

    #[test]
    #[should_panic(expected = "s.css holds 2 rules for `a`, not one")]
    fn sole_rule_refuses_a_repeated_rule() {
        sole_rule("s.css", "a { c: d; } @layer l { a { e: f; } }", "a");
    }

    #[test]
    fn declarations_reads_each_property_and_collapses_its_value() {
        assert_eq!(
            declarations(" a: b  c;\n d:url(x;y) ; e : f "),
            vec![
                ("a".to_string(), "b c".to_string()),
                ("d".to_string(), "url(x;y)".to_string()),
                ("e".to_string(), "f".to_string()),
            ],
        );
    }

    #[test]
    fn strip_css_comments_removes_every_comment_and_keeps_the_rules() {
        let css = "/* head [data-a] */\na { b: c; } /* x */ d /* multi\n line */{ e: f; }";
        assert_eq!(strip_css_comments(css), "\na { b: c; }  d { e: f; }");
    }

    #[test]
    fn strip_css_comments_does_not_nest() {
        // CSS comments do not nest: the first `*/` closes the comment.
        assert_eq!(strip_css_comments("/* a /* b */ c */"), " c */");
    }

    #[test]
    fn strip_css_comments_leaves_a_sheet_without_comments_alone() {
        let css = "a > b { c: d; }";
        assert_eq!(strip_css_comments(css), css);
    }

    #[test]
    #[should_panic(expected = "never closes")]
    fn strip_css_comments_refuses_an_unclosed_comment() {
        strip_css_comments("a { } /* open");
    }

    #[test]
    fn core_tokens_reads_each_first_word_beginning_two_dashes_as_the_stage_does() {
        let path = std::env::temp_dir().join(format!("core-tokens-{}.txt", std::process::id()));
        std::fs::write(
            &path,
            "# --not-a-token  a comment\n\n--surface-bg   the field\n--accent the colour\n  --indented\n",
        )
        .unwrap();
        let read = core_tokens(&path);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            read,
            BTreeSet::from([
                "--accent".to_string(),
                "--indented".to_string(),
                "--surface-bg".to_string(),
            ])
        );
    }

    #[test]
    fn tokens_read_names_every_var_in_order() {
        assert_eq!(
            tokens_read("a { color: var(--x-1); border: 1px solid var(--y, var(--z_2)); }"),
            ["--x-1", "--y", "--z_2"]
        );
    }

    #[test]
    fn a_colour_through_a_token_or_drawing_nothing_passes() {
        assert_colour_is_a_token("t", "border-left", "3px solid var(--alarm-border)");
        assert_colour_is_a_token("t", "scrollbar-color", "var(--a) transparent");
        assert_colour_is_a_token("t", "box-shadow", "none");
        assert_colour_is_a_token("t", "padding", "0.5rem");
        assert_colour_is_a_token("t", "border-left-color", "var(--alarm-border)");
    }

    #[test]
    fn a_property_carrying_no_colour_needs_no_token() {
        assert_colour_is_a_token("t", "border-radius", "4px");
        assert_colour_is_a_token("t", "border-collapse", "collapse");
        assert_colour_is_a_token("t", "background-size", "cover");
        assert_colour_is_a_token("t", "outline-offset", "2px");
    }

    #[test]
    #[should_panic(expected = "carries a literal colour")]
    fn a_literal_beside_a_token_is_refused() {
        assert_colour_is_a_token("t", "border", "1px solid rgb(0 0 0) var(--x)");
    }

    #[test]
    #[should_panic(expected = "carries a literal colour")]
    fn a_literal_in_a_property_carrying_no_colour_is_refused() {
        assert_colour_is_a_token("t", "--x", "#fff");
    }

    #[test]
    #[should_panic(expected = "names no token")]
    fn a_colour_bearing_property_naming_no_token_is_refused() {
        assert_colour_is_a_token("t", "fill", "currentcolor");
    }

    #[test]
    fn glue_marker_reads_a_constant_out_of_source_text() {
        let source = "const OTHER: &str = \"x\";\nconst MARKER: &str = \"data-thing\";\n";
        assert_eq!(glue_marker(source, "MARKER"), "data-thing");
    }
}
