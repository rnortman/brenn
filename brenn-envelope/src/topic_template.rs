//! Topic templates: a hierarchical name in which a whole level may be a
//! placeholder that a publish's port parameters fill.
//!
//! A template is written `devices/{device}/state`. Each level is either text
//! or exactly `{name}`; a brace anywhere else, and the wildcards `+` and `#`
//! anywhere, are refused, so every rendering is a topic name and never a
//! filter. A template with no placeholder is one topic.
//!
//! The configuration front end and boot both read a template through this one
//! parser, so the two cannot disagree about what a binding states.

use std::collections::{BTreeMap, BTreeSet};

use crate::port_parameters::MAX_PORT_PARAMETER_VALUE_BYTES;

/// The longest topic name MQTT can carry, in bytes: a UTF-8 string's
/// two-byte length prefix.
pub const MAX_TOPIC_BYTES: usize = u16::MAX as usize;

/// Whether `topic` contains `+` or `#` anywhere. MQTT forbids both characters
/// in a topic name, so a topic for which this is `true` is not a valid name.
/// The publish side, inbound routing and topic templates all decide
/// wildcard-freedom here.
pub fn topic_name_has_wildcard(topic: &str) -> bool {
    topic.contains(['+', '#'])
}

/// One level of a template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopicLevel {
    /// Text that every rendering carries as written.
    Literal(String),
    /// A placeholder, by the parameter name between its braces.
    Placeholder(String),
}

/// A parsed topic template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicTemplate {
    levels: Vec<TopicLevel>,
}

impl TopicTemplate {
    /// Parse `text`, or say why it is not a template.
    ///
    /// The refusal names the fault and the offending level, never more of the
    /// text than that level.
    pub fn parse(text: &str) -> Result<TopicTemplate, String> {
        if text.is_empty() {
            return Err("the topic template is empty".to_string());
        }
        if topic_name_has_wildcard(text) {
            return Err(
                "the topic template contains `+` or `#`: a template renders a topic name, \
                 never a filter"
                    .to_string(),
            );
        }
        if text.contains('\0') {
            return Err("the topic template contains a NUL character".to_string());
        }
        let mut levels = Vec::new();
        for level in text.split('/') {
            levels.push(match placeholder(level) {
                Some(name) => {
                    if name.is_empty() {
                        return Err("the level `{}` names no parameter".to_string());
                    }
                    TopicLevel::Placeholder(name.to_string())
                }
                None if level.contains(['{', '}']) => {
                    return Err(format!(
                        "the level `{level}` holds a brace that is not a whole `{{name}}` \
                         level: a placeholder is a level of its own"
                    ));
                }
                None => TopicLevel::Literal(level.to_string()),
            });
        }
        Ok(TopicTemplate { levels })
    }

    /// The levels, in order.
    pub fn levels(&self) -> &[TopicLevel] {
        &self.levels
    }

    /// Every parameter name a placeholder of this template uses.
    pub fn placeholders(&self) -> BTreeSet<&str> {
        self.levels
            .iter()
            .filter_map(|level| match level {
                TopicLevel::Placeholder(name) => Some(name.as_str()),
                TopicLevel::Literal(_) => None,
            })
            .collect()
    }

    /// The topic filter every rendering of this template matches: the
    /// template with each placeholder level written `+`, and the topic itself
    /// for a template with no placeholder. A parameter value is one level with
    /// no wildcard, so this filter matches no topic the template cannot render.
    pub fn covering_filter(&self) -> String {
        self.levels
            .iter()
            .map(|level| match level {
                TopicLevel::Literal(text) => text.as_str(),
                TopicLevel::Placeholder(_) => "+",
            })
            .collect::<Vec<_>>()
            .join("/")
    }

    /// The longest topic this template can render, in bytes: its literal bytes
    /// and separators, and the longest legal parameter value per placeholder.
    pub fn max_rendered_len(&self) -> usize {
        let separators = self.levels.len() - 1;
        let levels: usize = self
            .levels
            .iter()
            .map(|level| match level {
                TopicLevel::Literal(text) => text.len(),
                TopicLevel::Placeholder(_) => MAX_PORT_PARAMETER_VALUE_BYTES,
            })
            .sum();
        separators + levels
    }

    /// The topic for one publish's parameters, or the first placeholder they
    /// do not name.
    pub fn render<'t>(&'t self, parameters: &BTreeMap<String, String>) -> Result<String, &'t str> {
        let mut levels = Vec::with_capacity(self.levels.len());
        for level in &self.levels {
            levels.push(match level {
                TopicLevel::Literal(text) => text.as_str(),
                TopicLevel::Placeholder(name) => match parameters.get(name) {
                    Some(value) => value.as_str(),
                    None => return Err(name),
                },
            });
        }
        Ok(levels.join("/"))
    }
}

/// The template as written: each placeholder as `{name}`.
impl std::fmt::Display for TopicTemplate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, level) in self.levels.iter().enumerate() {
            if i > 0 {
                f.write_str("/")?;
            }
            match level {
                TopicLevel::Literal(text) => f.write_str(text)?,
                TopicLevel::Placeholder(name) => write!(f, "{{{name}}}")?,
            }
        }
        Ok(())
    }
}

/// The name inside a level written as a whole `{name}`, or `None`.
fn placeholder(level: &str) -> Option<&str> {
    let name = level.strip_prefix('{')?.strip_suffix('}')?;
    (!name.contains(['{', '}'])).then_some(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_name_has_wildcard_detects_either_character_anywhere() {
        assert!(topic_name_has_wildcard("a/+"));
        assert!(topic_name_has_wildcard("a/#"));
        assert!(topic_name_has_wildcard("a#b"));
        assert!(topic_name_has_wildcard("+"));
        assert!(!topic_name_has_wildcard("a/b"));
        assert!(!topic_name_has_wildcard("$SYS/x"));
    }

    fn params(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn a_template_is_levels_of_text_and_placeholders() {
        let template = TopicTemplate::parse("devices/{device}/state").unwrap();
        assert_eq!(
            template.levels(),
            &[
                TopicLevel::Literal("devices".into()),
                TopicLevel::Placeholder("device".into()),
                TopicLevel::Literal("state".into()),
            ]
        );
        assert_eq!(template.placeholders(), BTreeSet::from(["device"]));
    }

    #[test]
    fn a_template_displays_as_written() {
        for text in ["devices/{device}/state", "home/lights", "{a}", "/x//{b}/"] {
            assert_eq!(TopicTemplate::parse(text).unwrap().to_string(), text);
        }
    }

    #[test]
    fn a_templates_covering_filter_writes_each_placeholder_as_plus() {
        for (text, filter) in [
            ("devices/{device}/state", "devices/+/state"),
            ("home/lights", "home/lights"),
            ("{a}", "+"),
            ("{a}/{b}", "+/+"),
            ("/x//{b}/", "/x//+/"),
        ] {
            assert_eq!(
                TopicTemplate::parse(text).unwrap().covering_filter(),
                filter,
                "{text}"
            );
        }
    }

    #[test]
    fn a_template_with_no_placeholder_is_one_topic() {
        let template = TopicTemplate::parse("home/lights").unwrap();
        assert!(template.placeholders().is_empty());
        assert_eq!(template.render(&BTreeMap::new()).unwrap(), "home/lights");
    }

    #[test]
    fn a_rendering_fills_every_placeholder() {
        let template = TopicTemplate::parse("{site}/sensors/{sensor}").unwrap();
        assert_eq!(
            template
                .render(&params(&[
                    ("site", "attic"),
                    ("sensor", "t1"),
                    ("extra", "x")
                ]))
                .unwrap(),
            "attic/sensors/t1"
        );
        assert_eq!(
            template.render(&params(&[("site", "attic")])),
            Err("sensor")
        );
    }

    #[test]
    fn empty_levels_are_text() {
        let template = TopicTemplate::parse("/a//{b}").unwrap();
        assert_eq!(template.render(&params(&[("b", "x")])).unwrap(), "/a//x");
    }

    #[test]
    fn each_fault_is_refused() {
        for (text, fault) in [
            ("", "is empty"),
            ("a/+/b", "`+` or `#`"),
            ("a/#", "`+` or `#`"),
            ("a/{b}+", "`+` or `#`"),
            ("a\0b", "NUL"),
            ("a/{}/b", "names no parameter"),
            ("a/x{b}/c", "the level `x{b}`"),
            ("a/{b/c}", "the level `{b`"),
            ("a/{{b}}", "the level `{{b}}`"),
            ("a/b}", "the level `b}`"),
        ] {
            let error = TopicTemplate::parse(text).unwrap_err();
            assert!(error.contains(fault), "{text:?}: {error}");
        }
    }

    #[test]
    fn the_longest_rendering_counts_each_placeholder_at_the_value_bound() {
        let template = TopicTemplate::parse("ab/{x}/{y}").unwrap();
        assert_eq!(
            template.max_rendered_len(),
            2 + 2 + 2 * MAX_PORT_PARAMETER_VALUE_BYTES
        );
        assert_eq!(TopicTemplate::parse("abc").unwrap().max_rendered_len(), 3);
    }
}
