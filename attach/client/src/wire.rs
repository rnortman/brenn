//! Rules for the protocol's byte-capped string fields.
//!
//! The protocol caps several string fields in bytes — an alert's title and
//! body, an error report's source and message, a failure reason.
//! [`truncate_field`] cuts an over-cap value on a UTF-8 boundary and marks the
//! cut, so the receiver sees the value was shortened.

/// The marker appended to a value [`truncate_field`] cut.
pub(crate) const TRUNCATION_MARKER: &str = "…[truncated]";

/// Cap a wire field at `cap` bytes, truncating on a UTF-8 boundary and
/// appending `…[truncated]` so the receiver sees the value was cut. A value
/// within the cap, the empty string included, is returned unchanged.
///
/// # Panics
///
/// When `cap` does not exceed the marker's length: a smaller cap would
/// underflow the cut position (a release-mode wrap into a hang), so it dies
/// loudly instead.
pub fn truncate_field(value: String, cap: usize) -> String {
    assert!(
        cap > TRUNCATION_MARKER.len(),
        "wire-field cap {cap} is smaller than the truncation marker"
    );
    if value.len() <= cap {
        return value;
    }
    let mut end = cap - TRUNCATION_MARKER.len();
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = value;
    out.truncate(end);
    out.push_str(TRUNCATION_MARKER);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_field_under_its_cap_is_untouched() {
        assert_eq!(truncate_field("short".to_string(), 64), "short");
    }

    #[test]
    fn an_empty_field_is_untouched() {
        assert_eq!(truncate_field(String::new(), 64), "");
    }

    #[test]
    fn an_oversized_field_is_cut_on_a_char_boundary_and_marked() {
        // 11 ASCII bytes then 16 two-byte code points, and a cap whose naive cut
        // (32 − the marker's 14 bytes = 18) lands *inside* the fourth `é`. The
        // walk back to 17 is what this pins: a byte truncation there would panic.
        let value = format!("{}{}", "a".repeat(11), "é".repeat(16));
        let out = truncate_field(value, 32);
        assert_eq!(
            out,
            format!("{}{}…[truncated]", "a".repeat(11), "é".repeat(3))
        );
        assert!(out.len() <= 32, "{} bytes", out.len());
    }

    #[test]
    #[should_panic(expected = "smaller than the truncation marker")]
    fn a_cap_under_the_marker_length_dies_loudly() {
        truncate_field("anything at all".to_string(), 4);
    }
}
