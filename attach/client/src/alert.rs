//! The alert frame's client-side rules.
//!
//! An alert pages the operator through the host's alerting pipeline. It is its
//! own wire frame ([`ClientFrame::Alert`]), not a channel publish, and the
//! server answers it with no frame. Two duties fall to the client: it sends an
//! alert only on an attachment whose
//! [`AttachmentFacts::alert_granted`](crate::conn::AttachmentFacts::alert_granted)
//! is true, and it truncates the title and body to
//! [`MAX_ALERT_TITLE_BYTES`] and [`MAX_ALERT_BODY_BYTES`]. [`alert_frame`]
//! does the second; the first is the caller's, because the grant is a fact of
//! the live attachment the caller holds.

use brenn_attach_proto::{AlertSeverity, ClientFrame, MAX_ALERT_BODY_BYTES, MAX_ALERT_TITLE_BYTES};

use crate::wire::truncate_field;

/// Build one [`ClientFrame::Alert`], its `title` truncated to
/// [`MAX_ALERT_TITLE_BYTES`] and its `body` to [`MAX_ALERT_BODY_BYTES`] by
/// [`truncate_field`].
///
/// This does not check the grant. The caller sends the frame only on an
/// attachment whose `alert_granted` is true: the server treats an alert from an
/// ungranted attacher as a protocol violation and ends the attachment.
/// `attribution` names a declared sub-identity of the attached principal, or
/// `None` for the attacher itself; an undeclared one is likewise a violation.
pub fn alert_frame(
    attribution: Option<String>,
    severity: AlertSeverity,
    title: String,
    body: String,
) -> ClientFrame {
    ClientFrame::Alert {
        attribution,
        severity,
        title: truncate_field(title, MAX_ALERT_TITLE_BYTES),
        body: truncate_field(body, MAX_ALERT_BODY_BYTES),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::TRUNCATION_MARKER;

    #[test]
    fn an_alert_within_its_caps_is_carried_whole() {
        let frame = alert_frame(
            Some("worker".to_string()),
            AlertSeverity::Critical,
            "disk full".to_string(),
            "the spool volume is at 100%".to_string(),
        );
        assert_eq!(
            frame,
            ClientFrame::Alert {
                attribution: Some("worker".to_string()),
                severity: AlertSeverity::Critical,
                title: "disk full".to_string(),
                body: "the spool volume is at 100%".to_string(),
            }
        );
    }

    #[test]
    fn each_alert_field_is_cut_to_its_own_cap() {
        // Three-byte code points, so neither cap lands on a boundary by luck.
        let title = "€".repeat(MAX_ALERT_TITLE_BYTES);
        let body = "€".repeat(MAX_ALERT_BODY_BYTES);
        let ClientFrame::Alert {
            attribution,
            severity,
            title,
            body,
        } = alert_frame(None, AlertSeverity::Info, title, body)
        else {
            panic!("alert_frame built a frame other than Alert");
        };
        assert_eq!(attribution, None);
        assert_eq!(severity, AlertSeverity::Info);
        assert!(
            title.len() <= MAX_ALERT_TITLE_BYTES,
            "{} bytes",
            title.len()
        );
        assert!(body.len() <= MAX_ALERT_BODY_BYTES, "{} bytes", body.len());
        assert!(title.ends_with(TRUNCATION_MARKER));
        assert!(body.ends_with(TRUNCATION_MARKER));
        // The cut is the longest run of whole code points that leaves room for
        // the marker.
        let keep = |cap: usize| "€".repeat((cap - TRUNCATION_MARKER.len()) / 3);
        assert_eq!(
            title,
            format!("{}{TRUNCATION_MARKER}", keep(MAX_ALERT_TITLE_BYTES))
        );
        assert_eq!(
            body,
            format!("{}{TRUNCATION_MARKER}", keep(MAX_ALERT_BODY_BYTES))
        );
    }

    #[test]
    fn a_title_over_its_cap_does_not_cut_a_body_within_the_body_cap() {
        let body = "b".repeat(MAX_ALERT_TITLE_BYTES + 1);
        let ClientFrame::Alert {
            title, body: sent, ..
        } = alert_frame(
            None,
            AlertSeverity::Warning,
            "t".repeat(MAX_ALERT_TITLE_BYTES + 1),
            body.clone(),
        )
        else {
            panic!("alert_frame built a frame other than Alert");
        };
        assert!(title.ends_with(TRUNCATION_MARKER));
        assert_eq!(sent, body);
    }
}
