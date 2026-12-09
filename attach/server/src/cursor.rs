//! Server-side minting and parsing of the opaque [`Cursor`] a `Deliver` carries
//! and a `Subscribe` echoes.
//!
//! [`Cursor`] is opaque to the attacher: it stores and echoes the token
//! verbatim, never interpreting it. All interpretation lives here, on the
//! server. One shape serves every channel class: a store cursor `(epoch, seq)`
//! wrapped in a session-owned envelope (`incarnation` and the channel the cursor
//! was minted on) the store cannot see.
//!
//! The channel is part of the encoding because a store position means nothing
//! outside the channel that assigned it, and the store cannot tell: every ring
//! store in the process shares one epoch, so a position minted on one ephemeral
//! channel resolves as a position in another's numbering. Carrying the channel
//! makes that answerable here, before the store ever sees the position.
//!
//! The wire encoding is a JSON string wrapped into a [`Cursor`] via serde. The
//! attacher never sees inside it, so the encoding can change server-side with no
//! wire change.
//!
//! An attacher may hold a cursor at rest for as long as it likes and present it
//! to whatever build is running then. A cursor this build cannot honour is
//! answered as a gap with the channel's current window. It is never a protocol
//! violation: a cursor grants nothing, and an honest attacher comes to hold a
//! bad one through its own store.
//!
//! The one thing every later build must be able to read in every cursor is the
//! version: a JSON object's optional unsigned `v`, absent meaning 1. A change to
//! the body's shape or meaning takes a new [`CURSOR_VERSION`]. A build stops
//! honouring an old shape by raising [`MIN_CURSOR_VERSION`] and deleting its
//! parser; nothing has to stay parseable. The golden tests below pin what
//! [`mint`] writes and the reading of each honoured version.

use brenn_attach_proto::Cursor;
use brenn_messaging_store::store::ResumeCursor;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// The encoding version [`mint`] writes.
pub const CURSOR_VERSION: u32 = 1;

/// The oldest encoding version [`parse`] honours.
pub const MIN_CURSOR_VERSION: u32 = 1;

// Every version in `MIN_CURSOR_VERSION..=CURSOR_VERSION` needs its own body
// type and an arm in `parse_body`. Moving either constant without both stops
// the build here.
const _: () = assert!(
    MIN_CURSOR_VERSION == 1 && CURSOR_VERSION == 1,
    "the honoured cursor versions changed: give each one a body type and a parse_body arm"
);

/// A parsed cursor's meaning.
///
/// `resume` is the store's own resume position — the numbering domain that
/// assigned the position and the position itself, carried as the store's type
/// rather than re-assembled field by field at each subscribe. Every channel
/// shares one shape because a store answers a resume against those two fields
/// alone.
///
/// `incarnation` is the session's envelope around the store position: the
/// store's boot counter at mint time, which catches positions minted under a
/// boot the current store never counted (e.g. after a backup restore).
///
/// `channel` is the address the position was minted on, so a cursor presented
/// for a different channel is answerable without asking the store — which cannot
/// tell, since every ring store in the process numbers under one shared epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorState {
    pub incarnation: i64,
    pub channel: String,
    pub resume: ResumeCursor,
}

/// The internal serde shape of a version-1 cursor's inner JSON string.
/// Private: only this module builds or reads it, and the attacher never sees it.
/// Its shape and meaning are version 1's for as long as version 1 is honoured;
/// a different body is a new type under a new version.
///
/// Field names are terse (`v`, `i`, `c`, `e`, `s`) to match the rest of the
/// wire — this cursor rides every `Deliver`, and it is opaque, so there is no
/// readability cost to pay for the bytes.
///
/// `v` is written first and is optional on read: a cursor with no `v` is
/// version 1, the body every build before the version field minted. The body is
/// read only after the envelope has established the version, so `v` is not
/// read back here.
///
/// `c` is the channel address verbatim rather than a hash of it: a client holds
/// a cursor across restarts and upgrades, and a hash whose function changed
/// between builds would turn every held cursor into a mismatch.
#[derive(Debug, Serialize, Deserialize)]
struct WireV1 {
    #[serde(rename = "v", default, skip_deserializing)]
    version: u32,
    #[serde(rename = "i")]
    incarnation: i64,
    #[serde(rename = "c")]
    channel: String,
    #[serde(rename = "e")]
    epoch: Uuid,
    #[serde(rename = "s")]
    seq: u64,
}

/// Why [`parse`] does not honour a cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unhonoured {
    /// Not a JSON object, a `v` that is not an unsigned integer, or a body
    /// that is not its version's shape. The text is the cause, for the log.
    Malformed(String),
    /// A version below [`MIN_CURSOR_VERSION`].
    Older { version: u32 },
    /// A version above [`CURSOR_VERSION`]: minted by a newer build than this.
    Newer { version: u32 },
}

impl std::fmt::Display for Unhonoured {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(cause) => write!(f, "malformed: {cause}"),
            Self::Older { version } => write!(
                f,
                "encoding version {version}, older than this build reads ({MIN_CURSOR_VERSION})"
            ),
            Self::Newer { version } => write!(
                f,
                "encoding version {version}, newer than this build reads ({CURSOR_VERSION})"
            ),
        }
    }
}

/// Wrap an internal [`WireV1`] into an opaque [`Cursor`] via the sanctioned serde
/// round-trip: serialize to a JSON string, then build the newtype from a
/// `Value::String`. The `Cursor` newtype has no constructor, so this round-trip
/// is the only way to mint one.
fn wrap(wire: &WireV1) -> Cursor {
    let inner = serde_json::to_string(wire).expect("cursor body serialization is infallible");
    serde_json::from_value(Value::String(inner))
        .expect("a JSON string always deserializes into a transparent Cursor newtype")
}

/// Mint a cursor from the store's boot incarnation, the channel the position
/// belongs to, and the subscription's store position.
pub fn mint(incarnation: i64, channel: &str, resume: ResumeCursor) -> Cursor {
    wrap(&WireV1 {
        version: 1,
        incarnation,
        channel: channel.to_string(),
        epoch: resume.epoch,
        seq: resume.seq,
    })
}

/// The envelope every build reads first: a JSON object whose optional `v` is an
/// unsigned integer, absent meaning 1. Every other key is ignored here.
fn envelope_version(inner: &str) -> Result<u32, Unhonoured> {
    let object = match serde_json::from_str::<Value>(inner) {
        Ok(Value::Object(object)) => object,
        Ok(_) => return Err(Unhonoured::Malformed("not a JSON object".to_string())),
        Err(e) => return Err(Unhonoured::Malformed(format!("not JSON: {e}"))),
    };
    match object.get("v") {
        None => Ok(1),
        Some(v) => v
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| Unhonoured::Malformed(format!("version {v} is not a u32"))),
    }
}

/// Parse an echoed [`Cursor`] back to its [`CursorState`], or say why this
/// build does not honour it. The version is read first, from an envelope that
/// ignores every other key; the body is parsed only once its version is known
/// to be one this build reads. The cause in [`Unhonoured::Malformed`] names
/// what failed, for the warning the caller logs.
pub fn parse(cursor: &Cursor) -> Result<CursorState, Unhonoured> {
    // The sanctioned read: a `Cursor` serializes transparently to a JSON string.
    let inner = match serde_json::to_value(cursor) {
        Ok(Value::String(s)) => s,
        other => {
            return Err(Unhonoured::Malformed(format!(
                "cursor did not serialize to a JSON string: {other:?}"
            )));
        }
    };
    let version = envelope_version(&inner)?;
    if version < MIN_CURSOR_VERSION {
        return Err(Unhonoured::Older { version });
    }
    if version > CURSOR_VERSION {
        return Err(Unhonoured::Newer { version });
    }
    parse_body(version, &inner)
}

/// Read a body in the shape of `version`, which the caller has checked lies in
/// `MIN_CURSOR_VERSION..=CURSOR_VERSION`.
fn parse_body(version: u32, inner: &str) -> Result<CursorState, Unhonoured> {
    match version {
        1 => match serde_json::from_str::<WireV1>(inner) {
            Ok(WireV1 {
                version: _,
                incarnation,
                channel,
                epoch,
                seq,
            }) => Ok(CursorState {
                incarnation,
                channel,
                resume: ResumeCursor { epoch, seq },
            }),
            Err(e) => Err(Unhonoured::Malformed(format!("version 1 cursor body: {e}"))),
        },
        other => unreachable!("cursor version {other} passed the range check with no body parser"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mint_parse_round_trips() {
        let epoch = Uuid::from_u128(0x1234);
        for (inc, seq) in [(0i64, 0u64), (1, 1), (7, 42), (i64::MAX, u64::MAX)] {
            let c = mint(inc, "brenn:room", ResumeCursor { epoch, seq });
            assert_eq!(
                parse(&c),
                Ok(CursorState {
                    incarnation: inc,
                    channel: "brenn:room".to_string(),
                    resume: ResumeCursor { epoch, seq },
                })
            );
        }
    }

    /// Two channels' cursors are distinguishable even when their positions and
    /// epochs are identical — which is the ephemeral case, where every ring store
    /// numbers under one shared epoch and the store itself cannot tell them
    /// apart.
    #[test]
    fn cursors_for_two_channels_at_one_position_name_their_own_channel() {
        let epoch = Uuid::from_u128(0x5150);
        let resume = ResumeCursor { epoch, seq: 4 };
        let first = mint(3, "ephemeral:one", resume);
        let second = mint(3, "ephemeral:two", resume);
        assert_ne!(first, second);
        assert_eq!(parse(&first).unwrap().channel, "ephemeral:one");
        assert_eq!(parse(&second).unwrap().channel, "ephemeral:two");
    }

    /// One shape for both classes, named concretely: the encoding is the version
    /// (`v`), the store position (`e`, `s`) plus the session envelope (`i`, `c`).
    /// Asserting the key set
    /// rather than comparing two mints against each other is what makes this fail
    /// on a re-split enum, a re-introduced class tag, or a renamed field — all of
    /// which two mints from one `mint` would carry identically.
    #[test]
    fn ring_and_durable_positions_share_one_encoding() {
        // The key *set*, not its order — the object's iteration order is serde's
        // business, the field names are the contract.
        let shape = |c: &Cursor| match serde_json::to_value(c) {
            Ok(Value::String(s)) => {
                let mut keys = serde_json::from_str::<serde_json::Value>(&s)
                    .expect("inner cursor JSON")
                    .as_object()
                    .expect("cursor object")
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>();
                keys.sort();
                keys
            }
            other => panic!("expected string cursor, got {other:?}"),
        };
        let ring = mint(
            3,
            "ephemeral:room",
            ResumeCursor {
                epoch: Uuid::from_u128(0xabcd),
                seq: 9,
            },
        );
        assert_eq!(shape(&ring), vec!["c", "e", "i", "s", "v"]);
        let durable = mint(
            3,
            "brenn:room",
            ResumeCursor {
                epoch: Uuid::from_u128(0xbeef),
                seq: 9,
            },
        );
        assert_eq!(shape(&durable), vec!["c", "e", "i", "s", "v"]);
    }

    fn cursor_of(text: &str) -> Cursor {
        serde_json::from_value(Value::String(text.to_string())).expect("string cursor")
    }

    fn golden_state() -> CursorState {
        CursorState {
            incarnation: 3,
            channel: "brenn:room".to_string(),
            resume: ResumeCursor {
                epoch: Uuid::from_u128(0x1234),
                seq: 7,
            },
        }
    }

    #[test]
    fn garbage_is_malformed() {
        for text in [
            "not-a-cursor",
            "[1,2]",
            "7",
            r#"{"c":"Z"}"#,
            // A version-1 body with a field missing.
            r#"{"v":1,"i":3,"c":"brenn:room","e":"00000000-0000-0000-0000-000000001234"}"#,
            // A version that is not an unsigned integer.
            r#"{"v":"1","i":3,"c":"brenn:room","e":"00000000-0000-0000-0000-000000001234","s":7}"#,
            r#"{"v":-1}"#,
            r#"{"v":1.5}"#,
            r#"{"v":null}"#,
            r#"{"v":4294967296}"#,
        ] {
            assert!(
                matches!(parse(&cursor_of(text)), Err(Unhonoured::Malformed(_))),
                "{text}"
            );
        }
    }

    /// The version is judged before the body: a version this build does not
    /// read is named as such whatever the body holds.
    #[test]
    fn a_version_outside_the_honoured_range_is_older_or_newer() {
        assert_eq!(
            parse(&cursor_of(r#"{"v":0}"#)),
            Err(Unhonoured::Older { version: 0 })
        );
        assert_eq!(
            parse(&cursor_of(
                r#"{"v":0,"i":3,"c":"brenn:room","e":"00000000-0000-0000-0000-000000001234","s":7}"#
            )),
            Err(Unhonoured::Older { version: 0 })
        );
        assert_eq!(
            parse(&cursor_of(r#"{"v":2,"anything":["at",{"all":1}]}"#)),
            Err(Unhonoured::Newer { version: 2 })
        );
        assert_eq!(
            parse(&cursor_of(
                r#"{"v":2,"i":3,"c":"brenn:room","e":"00000000-0000-0000-0000-000000001234","s":7}"#
            )),
            Err(Unhonoured::Newer { version: 2 })
        );
    }

    /// A version-1 cursor as minted with its `v`, held at rest by attachers.
    /// A failure here means such a stored cursor is no longer read as the
    /// position it names. This test lives as long as version 1 is honoured.
    const V1_GOLDEN: &str =
        r#"{"v":1,"i":3,"c":"brenn:room","e":"00000000-0000-0000-0000-000000001234","s":7}"#;

    #[test]
    fn a_version_1_cursor_reads_as_its_position() {
        assert_eq!(parse(&cursor_of(V1_GOLDEN)), Ok(golden_state()));
    }

    /// What `mint` writes today, `v` first, and that it reads back.
    #[test]
    fn the_current_encoding_is_pinned() {
        const GOLDEN: &str = V1_GOLDEN;
        let state = golden_state();
        assert_eq!(
            mint(state.incarnation, &state.channel, state.resume),
            cursor_of(GOLDEN)
        );
        assert_eq!(parse(&cursor_of(GOLDEN)), Ok(state));
    }

    /// The four-field encoding every build before the version field minted is
    /// version 1, and reads as the same position.
    #[test]
    fn a_cursor_with_no_version_is_version_1() {
        const BEFORE_VERSIONING: &str =
            r#"{"i":3,"c":"brenn:room","e":"00000000-0000-0000-0000-000000001234","s":7}"#;
        assert_eq!(parse(&cursor_of(BEFORE_VERSIONING)), Ok(golden_state()));
    }

    #[test]
    fn cursor_serializes_transparently_as_a_string() {
        let c = mint(
            3,
            "brenn:room",
            ResumeCursor {
                epoch: Uuid::from_u128(0x1234),
                seq: 7,
            },
        );
        assert!(matches!(serde_json::to_value(&c), Ok(Value::String(_))));
    }
}
