//! A filter over context facts: parse one, and test an item against it.
//!
//! `ast`, `cst` and `parser` are generated from `grammar/facts_filter.fltkg` and
//! its sidecar at build time.

use std::cmp::Ordering;
use std::fmt;

use chrono::NaiveDate;
use graf_facts::Item;

#[allow(dead_code)]
mod ast;
#[allow(dead_code)]
mod cst;
#[allow(dead_code)]
mod parser;

use ast::{CmpValue, DateFieldValue};

/// The description of the input that takes a filter.
pub const FILTER_DESCRIPTION: &str = "\
Only items that match. Lines are ANDed. No expiry sorts after any expiry. Example:

ID>4
last_used>=20261224
text~garage OR text~\"front door\" OR (expiry>=20270101 AND expiry<20270201)";

/// How deep the parser may go. A Rust thread has a stack of 2 MiB by default,
/// which the generated parser's own limit is too high for.
const MAX_DEPTH: u32 = 250;

/// Most characters of a faulty filter that an error repeats.
const EXCERPT_CHARS: usize = 40;

/// Conditions that a fact has to meet, all of them. Without any, every fact does.
#[derive(Debug)]
pub struct Filter(Vec<AnyOf>);

#[derive(Debug)]
struct AnyOf(Vec<AllOf>);

#[derive(Debug)]
struct AllOf(Vec<Test>);

#[derive(Debug)]
enum Test {
    Group(AnyOf),
    Id(CmpValue, u32),
    Date(DateFieldValue, CmpValue, NaiveDate),
    /// The text to look for, [`normalized`].
    Text(String),
}

/// Why a filter was refused, on one line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterError {
    /// Not in the language, from this part of the filter on.
    Unreadable(String),
    Incomplete,
    TooDeep,
    NotADate(String),
    NotAnId(String),
}

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable(part) => write!(f, "cannot read this part: {part}"),
            Self::Incomplete => f.write_str("incomplete"),
            Self::TooDeep => f.write_str("too many nested parentheses"),
            Self::NotADate(text) => write!(f, "{text} is not a date"),
            Self::NotAnId(text) => write!(f, "{text} is not an ID"),
        }
    }
}

impl std::error::Error for FilterError {}

impl Filter {
    /// Needs up to 1 MiB of stack in a debug build.
    pub fn parse(text: &str) -> Result<Filter, FilterError> {
        let mut parser = parser::Parser::new(text, None, false);
        parser.set_max_depth(MAX_DEPTH);
        let parsed = parser.apply__parse_filter(0);
        // A depth-rejected parse can still come back as `Some` holding a wrong tree.
        if parser.depth_exceeded() {
            return Err(FilterError::TooDeep);
        }
        // Positions count characters, not bytes.
        match parsed {
            Some(parsed) if parsed.pos == text.chars().count() as i64 => {
                let tree = ast::Filter::from_cst(&parsed.result)
                    .expect("BUG: a parsed filter has no syntax tree");
                Ok(Filter(
                    tree.clause.iter().map(any_of).collect::<Result<_, _>>()?,
                ))
            }
            _ => {
                let position = parser
                    .error_position()
                    .and_then(|position| usize::try_from(position).ok())
                    .expect("BUG: a parse that stopped early failed nowhere");
                let rest: String = text.chars().skip(position).collect();
                Err(if rest.is_empty() {
                    FilterError::Incomplete
                } else {
                    FilterError::Unreadable(excerpt(&rest))
                })
            }
        }
    }

    /// Whether `item` meets every condition. Text is compared without regard to case,
    /// and any run of white space equals one space.
    pub fn matches(&self, item: &Item) -> bool {
        let text = normalized(&item.text);
        self.0.iter().all(|clause| clause.matches(item, &text))
    }
}

impl AnyOf {
    /// `text` is the item's, [`normalized`].
    fn matches(&self, item: &Item, text: &str) -> bool {
        self.0
            .iter()
            .any(|all| all.0.iter().all(|test| test.matches(item, text)))
    }
}

impl Test {
    fn matches(&self, item: &Item, text: &str) -> bool {
        match self {
            Test::Group(clause) => clause.matches(item, text),
            Test::Id(op, id) => holds(*op, item.id.cmp(id)),
            Test::Date(field, op, date) => {
                let of_item = match field {
                    DateFieldValue::LastUsed => Some(item.last_used),
                    DateFieldValue::Expiry => item.expiry,
                };
                // A missing date sorts after every date.
                holds(*op, of_item.map_or(Ordering::Greater, |d| d.cmp(date)))
            }
            Test::Text(wanted) => text.contains(wanted),
        }
    }
}

/// Whether `op` is true of two values that compare as `order`.
fn holds(op: CmpValue, order: Ordering) -> bool {
    match op {
        CmpValue::Le => order.is_le(),
        CmpValue::Ge => order.is_ge(),
        CmpValue::Ne => order.is_ne(),
        CmpValue::Lt => order.is_lt(),
        CmpValue::Gt => order.is_gt(),
        CmpValue::Eq => order.is_eq(),
    }
}

fn any_of(clause: &ast::AnyOf) -> Result<AnyOf, FilterError> {
    let all_of = |all: &ast::AllOf| all.term.iter().map(test).collect::<Result<_, _>>();
    let alternatives = clause.all_of.iter().map(|all| all_of(all).map(AllOf));
    Ok(AnyOf(alternatives.collect::<Result<_, _>>()?))
}

fn test(term: &ast::Term) -> Result<Test, FilterError> {
    Ok(match term {
        ast::Term::Group(group) => Test::Group(any_of(&group.clause)?),
        ast::Term::IdTest(test) => {
            let id = test.value.parse();
            Test::Id(
                test.op,
                id.map_err(|_| FilterError::NotAnId(test.value.clone()))?,
            )
        }
        ast::Term::DateTest(test) => {
            let date = graf_facts::parse_date(&test.value);
            Test::Date(
                test.field,
                test.op,
                date.ok_or_else(|| FilterError::NotADate(test.value.clone()))?,
            )
        }
        ast::Term::TextTest(test) => Test::Text(normalized(&match (&test.quoted, &test.word) {
            (Some(quoted), None) => unescaped(quoted),
            (None, Some(word)) => word.clone(),
            _ => unreachable!("BUG: a text condition has a word or a quoted text"),
        })),
    })
}

/// Undoes `\"` and `\\`, the only places where the grammar has a backslash.
fn unescaped(quoted: &str) -> String {
    let mut out = String::new();
    let mut chars = quoted.chars();
    while let Some(c) = chars.next() {
        out.extend(if c == '\\' { chars.next() } else { Some(c) });
    }
    out
}

/// `text` in lower case, with every run of white space as one space.
///
/// `to_lowercase` writes a capital sigma as `ς` at the end of a word and as `σ`
/// elsewhere. Both become `σ`, so that the start of a word is found in the word.
fn normalized(text: &str) -> String {
    single_spaced(text).to_lowercase().replace('ς', "σ")
}

fn single_spaced(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if !c.is_whitespace() {
            out.push(c);
        } else if !out.ends_with(' ') {
            out.push(' ');
        }
    }
    out
}

/// The start of `part`, on one line.
fn excerpt(part: &str) -> String {
    let line = single_spaced(part);
    let line = line.trim_end();
    match line.char_indices().nth(EXCERPT_CHARS) {
        Some((end, _)) => format!("{}[…]", &line[..end]),
        None => line.to_string(),
    }
}

#[cfg(test)]
mod tests;
