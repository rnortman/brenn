//! Port parameters: the named values a publish on a port supplies.
//!
//! A component's specification may declare, on an `out` or `io` port, the
//! names of the parameters every publish on that port gives. The names are the
//! specification's; the values are the publisher's, judged by one grammar on
//! every port whatever it is bound to. The grammar makes a value safe as one
//! level of a hierarchical name: never empty, never a separator or a wildcard,
//! never a level that reads as reserved.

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

#[cfg(test)]
mod tests {
    use super::*;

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
