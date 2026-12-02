//! The `messaging_messages.parameters` and `deferred_until` columns: a
//! [`PublishParameters`] map bound as its JSON text, NULL for a row published
//! with none; and the release time a released row was parked for, NULL on
//! every other row.

use chrono::{DateTime, Utc};
use rusqlite::Row;
use uuid::Uuid;

use brenn_lib::messaging::PublishParameters;

/// The value a write binds for `parameters`: NULL when the map is empty.
pub(crate) fn parameters_column(parameters: &PublishParameters) -> Option<String> {
    (!parameters.is_empty())
        .then(|| serde_json::to_string(parameters).expect("publish parameters serialize to JSON"))
}

/// Decode the `parameters` value (column `col`) of message `message_id`.
///
/// # Panics
///
/// The host wrote every row, so a value that does not parse as
/// [`PublishParameters`] is corruption or a host bug; panics naming the
/// message.
pub(crate) fn read_parameters(
    row: &Row<'_>,
    col: usize,
    message_id: Uuid,
) -> rusqlite::Result<PublishParameters> {
    let text: Option<String> = row.get(col)?;
    Ok(text.map_or_else(PublishParameters::new, |text| {
        serde_json::from_str(&text).unwrap_or_else(|e| {
            panic!(
                "messaging: message {message_id} has stored parameters that do not parse \
                 ({text:?}): {e} — host wrote every row"
            )
        })
    }))
}

/// Decode the `deferred_until` value (column `col`) of message `message_id`.
///
/// # Panics
///
/// On a value that is not an RFC 3339 instant: the host wrote every row.
pub(crate) fn read_deferred_until(
    row: &Row<'_>,
    col: usize,
    message_id: Uuid,
) -> rusqlite::Result<Option<DateTime<Utc>>> {
    let text: Option<String> = row.get(col)?;
    Ok(text.map(|text| {
        super::parse_rfc3339(&text).unwrap_or_else(|| {
            panic!(
                "messaging: message {message_id} has a malformed deferred_until {text:?} \
                 — host wrote every row"
            )
        })
    }))
}
