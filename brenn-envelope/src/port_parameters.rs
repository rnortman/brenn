//! Port parameters: the named values a publish on a port supplies.
//!
//! A component's specification may declare, on an `out` or `io` port, the
//! names of the parameters every publish on that port gives. The names are the
//! specification's; the values are the publisher's, judged by one grammar on
//! every port whatever it is bound to. The grammar makes a value safe as one
//! level of a hierarchical name: never empty, never a separator or a wildcard,
//! never a level that reads as reserved.

use std::collections::BTreeSet;

use crate::PublishParameters;

/// The most parameters one port may declare.
pub const MAX_PORT_PARAMETERS: usize = 8;

/// The longest parameter value, in bytes.
pub const MAX_PORT_PARAMETER_VALUE_BYTES: usize = 128;

/// Why `value` is not a legal parameter value, or `None` when it is.
///
/// A legal value is 1 to [`MAX_PORT_PARAMETER_VALUE_BYTES`] bytes of UTF-8
/// with no control character, none of `/`, `+` and `#`, and a first character
/// that is not `$`. The diagnostic names the fault and never repeats the value.
pub fn port_parameter_value_fault(value: &str) -> Option<&'static str> {
    if value.is_empty() {
        return Some("is empty");
    }
    if value.len() > MAX_PORT_PARAMETER_VALUE_BYTES {
        return Some("is longer than 128 bytes");
    }
    if value.starts_with('$') {
        return Some("begins with `$`");
    }
    if value.chars().any(char::is_control) {
        return Some("contains a control character");
    }
    if value.contains(['/', '+', '#']) {
        return Some("contains `/`, `+` or `#`");
    }
    None
}

/// How a publish's given parameter names contradict its port's declaration:
/// the publisher contradicting its own specification, which the host treats
/// as a fault of the publisher and not as a refusal of the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParameterContradiction {
    /// A parameterless publish on a port that declares parameters.
    NoneGiven,
    /// A name the port does not declare.
    Undeclared(String),
    /// A name given more than once.
    Repeated(String),
    /// Declared names given no value, in name order.
    Missing(Vec<String>),
}

impl ParameterContradiction {
    /// The contradiction as the diagnostic a host's trap carries, after the
    /// host's own subject (`processor {slug}: `, `component {instance}: `).
    ///
    /// `cap` renders `port` and every name the publisher gave, so each host
    /// bounds and escapes them as its logs require; `declared` is the
    /// specification's and is written as it stands.
    pub fn describe(
        &self,
        port: &str,
        declared: &BTreeSet<String>,
        cap: impl Fn(&str) -> String,
    ) -> String {
        let port = cap(port);
        match self {
            Self::NoneGiven => format!(
                "published on port {port} without parameters; its specification declares \
                 {declared:?}, which only `publish-parameterized` and `mqtt-port.publish` give"
            ),
            Self::Undeclared(name) => format!(
                "publish on port {port} gave parameter {} that it does not declare; the port \
                 declares {declared:?}",
                cap(name),
            ),
            Self::Repeated(name) => format!(
                "publish on port {port} gave parameter {} more than once; the port declares \
                 {declared:?}",
                cap(name),
            ),
            Self::Missing(missing) => format!(
                "publish on port {port} gave no value for its declared parameters {missing:?}"
            ),
        }
    }
}

/// Why the parameters a publish gave are not the ones it may give.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParametersFault {
    /// The names contradict the declaration.
    Contradiction(ParameterContradiction),
    /// A value outside the grammar: the diagnostic of the first, in the order
    /// given, naming the parameter and the fault and never the value.
    InvalidValue(String),
}

/// The parameters a publish on a port gave, held to the port's `declared`
/// names. `given` is `None` for a parameterless publish and the publisher's
/// `(name, value)` list otherwise.
///
/// The names are judged first, in the order given — an undeclared name, then
/// a repeated one — and then the declared names left without a value; only
/// then each value, in the order given, by [`port_parameter_value_fault`].
pub fn judge_port_parameters(
    declared: &BTreeSet<String>,
    given: Option<Vec<(String, String)>>,
) -> Result<PublishParameters, ParametersFault> {
    let Some(given) = given else {
        if declared.is_empty() {
            return Ok(PublishParameters::new());
        }
        return Err(ParametersFault::Contradiction(
            ParameterContradiction::NoneGiven,
        ));
    };
    let mut parameters = PublishParameters::new();
    let mut order = Vec::with_capacity(given.len());
    for (name, value) in given {
        if !declared.contains(&name) {
            return Err(ParametersFault::Contradiction(
                ParameterContradiction::Undeclared(name),
            ));
        }
        if parameters.contains_key(&name) {
            return Err(ParametersFault::Contradiction(
                ParameterContradiction::Repeated(name),
            ));
        }
        order.push(name.clone());
        parameters.insert(name, value);
    }
    if parameters.len() != declared.len() {
        let missing = declared
            .iter()
            .filter(|name| !parameters.contains_key(*name))
            .cloned()
            .collect();
        return Err(ParametersFault::Contradiction(
            ParameterContradiction::Missing(missing),
        ));
    }
    for name in &order {
        if let Some(fault) = port_parameter_value_fault(&parameters[name]) {
            return Err(ParametersFault::InvalidValue(format!(
                "parameter `{name}` {fault}"
            )));
        }
    }
    Ok(parameters)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn declared(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn given(pairs: &[(&str, &str)]) -> Option<Vec<(String, String)>> {
        Some(
            pairs
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
        )
    }

    fn contradiction(c: ParameterContradiction) -> Result<PublishParameters, ParametersFault> {
        Err(ParametersFault::Contradiction(c))
    }

    #[test]
    fn the_declared_names_with_legal_values_are_the_parameters() {
        let judged = judge_port_parameters(
            &declared(&["room", "lamp"]),
            given(&[("lamp", "l1"), ("room", "k")]),
        )
        .unwrap();
        assert_eq!(
            judged.into_iter().collect::<Vec<_>>(),
            vec![
                ("lamp".to_string(), "l1".to_string()),
                ("room".to_string(), "k".to_string())
            ]
        );
    }

    #[test]
    fn a_parameterless_publish_is_legal_only_on_a_port_declaring_none() {
        assert_eq!(
            judge_port_parameters(&declared(&[]), None),
            Ok(PublishParameters::new())
        );
        assert_eq!(
            judge_port_parameters(&declared(&[]), given(&[])),
            Ok(PublishParameters::new())
        );
        assert_eq!(
            judge_port_parameters(&declared(&["room"]), None),
            contradiction(ParameterContradiction::NoneGiven)
        );
    }

    #[test]
    fn each_contradiction_is_named() {
        let room = declared(&["room", "lamp"]);
        assert_eq!(
            judge_port_parameters(&room, given(&[("room", "k"), ("floor", "1")])),
            contradiction(ParameterContradiction::Undeclared("floor".to_string()))
        );
        assert_eq!(
            judge_port_parameters(&room, given(&[("room", "k"), ("room", "k")])),
            contradiction(ParameterContradiction::Repeated("room".to_string()))
        );
        assert_eq!(
            judge_port_parameters(&room, given(&[("room", "k")])),
            contradiction(ParameterContradiction::Missing(vec!["lamp".to_string()]))
        );
        assert_eq!(
            judge_port_parameters(&room, given(&[])),
            contradiction(ParameterContradiction::Missing(vec![
                "lamp".to_string(),
                "room".to_string()
            ]))
        );
    }

    /// Every case names the capped port, and each publisher-given name passes
    /// through the cap; declared names are written as the specification has
    /// them.
    #[test]
    fn each_contradiction_is_described_with_every_given_name_capped() {
        let room = declared(&["lamp", "room"]);
        let cap = |raw: &str| format!("<{raw}>");
        assert_eq!(
            ParameterContradiction::NoneGiven.describe("p", &room, cap),
            "published on port <p> without parameters; its specification declares \
             {\"lamp\", \"room\"}, which only `publish-parameterized` and \
             `mqtt-port.publish` give"
        );
        assert_eq!(
            ParameterContradiction::Undeclared("floor".to_string()).describe("p", &room, cap),
            "publish on port <p> gave parameter <floor> that it does not declare; the port \
             declares {\"lamp\", \"room\"}"
        );
        assert_eq!(
            ParameterContradiction::Repeated("room".to_string()).describe("p", &room, cap),
            "publish on port <p> gave parameter <room> more than once; the port declares \
             {\"lamp\", \"room\"}"
        );
        assert_eq!(
            ParameterContradiction::Missing(vec!["lamp".to_string()]).describe("p", &room, cap),
            "publish on port <p> gave no value for its declared parameters [\"lamp\"]"
        );
    }

    /// Names are judged before any value, so a contradiction later in the
    /// list wins over a bad value earlier; values are judged in the order
    /// given.
    #[test]
    fn names_are_judged_before_values_and_values_in_the_order_given() {
        let room = declared(&["room", "lamp"]);
        assert_eq!(
            judge_port_parameters(&room, given(&[("room", "a/b"), ("floor", "1")])),
            contradiction(ParameterContradiction::Undeclared("floor".to_string()))
        );
        assert_eq!(
            judge_port_parameters(&room, given(&[("room", "a/b")])),
            contradiction(ParameterContradiction::Missing(vec!["lamp".to_string()]))
        );
        assert_eq!(
            judge_port_parameters(&room, given(&[("room", "+"), ("lamp", "")])),
            Err(ParametersFault::InvalidValue(
                "parameter `room` contains `/`, `+` or `#`".to_string()
            ))
        );
        assert_eq!(
            judge_port_parameters(&room, given(&[("lamp", ""), ("room", "+")])),
            Err(ParametersFault::InvalidValue(
                "parameter `lamp` is empty".to_string()
            ))
        );
    }

    #[test]
    fn a_value_one_level_of_a_name_can_hold_is_legal() {
        for value in [
            "a",
            "kitchen-light",
            "sensor.1",
            "größe",
            "a$b",
            "with space",
            &"x".repeat(MAX_PORT_PARAMETER_VALUE_BYTES),
        ] {
            assert_eq!(port_parameter_value_fault(value), None, "{value:?}");
        }
    }

    #[test]
    fn each_fault_is_named() {
        let cases = [
            ("", "is empty"),
            (
                &*"x".repeat(MAX_PORT_PARAMETER_VALUE_BYTES + 1),
                "is longer than 128 bytes",
            ),
            ("$SYS", "begins with `$`"),
            ("a\nb", "contains a control character"),
            ("a\u{7f}", "contains a control character"),
            ("a/b", "contains `/`, `+` or `#`"),
            ("+", "contains `/`, `+` or `#`"),
            ("a#", "contains `/`, `+` or `#`"),
        ];
        for (value, fault) in cases {
            assert_eq!(port_parameter_value_fault(value), Some(fault), "{value:?}");
        }
    }

    #[test]
    fn the_byte_bound_counts_bytes_not_characters() {
        // 64 two-byte characters are 128 bytes; one more is over.
        let at = "ß".repeat(64);
        assert_eq!(port_parameter_value_fault(&at), None);
        let over = "ß".repeat(65);
        assert_eq!(
            port_parameter_value_fault(&over),
            Some("is longer than 128 bytes")
        );
    }
}
