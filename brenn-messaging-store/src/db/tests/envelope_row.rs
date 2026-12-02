//! The envelope-row contract, pinned in the crate that owns it: the SELECT
//! constant's literal text, and the positional decode of a real row into a
//! `MessageEnvelope`.
//!
//! Every field the decoder reads gets a distinct sentinel, so a transposition
//! between two same-typed columns (`source`/`sender`/`body`/`channel`/
//! `reply_to` are all `String`) fails here rather than surfacing as a wrong
//! field a crate away.

use super::helpers::*;
use crate::db::*;
use brenn_lib::messaging::{ChannelEntry, ChannelScheme, Impetus, Urgency, canonical_address};
use chrono::{DateTime, Utc};
use uuid::Uuid;

#[test]
fn select_envelope_base_matches_prerefactor_literal() {
    // Golden: the base SELECT fragment, verbatim. Fails loudly if the constant
    // is edited without updating `row_to_envelope`'s positional contract.
    let golden = "SELECT m.uuid, m.channel_uuid, m.source, m.sender, m.body, m.urgency, \
                  m.reply_to_uuid, m.delivery_deadline, m.deliver_after, m.publish_ts_ns, \
                  c.address, rc.address, m.envelope_type, m.impetus, m.content_type, m.transport, \
                  m.attachments, m.parameters, m.deferred_until \
           FROM messaging_messages m \
           JOIN messaging_channels c ON c.uuid = m.channel_uuid \
           LEFT JOIN messaging_channels rc ON rc.uuid = m.reply_to_uuid ";
    assert_eq!(SELECT_ENVELOPE_BASE, golden);
}

/// A channel row under `address`, upserted so the SELECT's JOINs resolve.
fn channel(conn: &rusqlite::Connection, address: &str) -> Uuid {
    let uuid = Uuid::new_v4();
    upsert_channels(
        conn,
        &[ChannelEntry {
            uuid,
            address: canonical_address(address),
            description: None,
            resolved_channel: default_resolved_channel(),
            subscribers: vec![],
            transport_type: ChannelScheme::Brenn,
            mount: None,
        }],
    );
    uuid
}

#[test]
fn select_envelope_base_decodes_every_column_into_its_field() {
    let db = init_db_memory();
    let conn = db.blocking_lock();

    let channel_uuid = channel(&conn, "row-channel");
    let reply_uuid = channel(&conn, "row-reply-channel");

    let deadline: DateTime<Utc> = "2026-03-04T05:06:07+00:00".parse().unwrap();
    let after: DateTime<Utc> = "2026-03-05T06:07:08+00:00".parse().unwrap();
    let publish_ts_ns = 1_772_000_000_000_000_000;

    let inserted = insert_message(
        &conn,
        channel_uuid,
        "row-source",
        "row-sender",
        &"row-body".into(),
        Urgency::High,
        ChannelScheme::Brenn,
        Some(reply_uuid),
        Some(deadline),
        Some(after),
        Some(Impetus::Replenish),
        publish_ts_ns,
    );

    let sql = format!("{SELECT_ENVELOPE_BASE}WHERE m.uuid = ?1");
    let mut stmt = conn.prepare(&sql).unwrap();
    let envelope = stmt
        .query_row([inserted.uuid.as_bytes().to_vec()], row_to_envelope)
        .unwrap();

    assert_eq!(envelope.message_id, inserted.uuid);
    assert_eq!(envelope.source, "row-source");
    assert_eq!(envelope.sender, "row-sender");
    assert_eq!(envelope.body.as_text(), Some("row-body"));
    assert_eq!(envelope.channel, canonical_address("row-channel"));
    assert_eq!(
        envelope.reply_to,
        Some(canonical_address("row-reply-channel"))
    );
    assert_eq!(envelope.urgency, Urgency::High);
    assert_eq!(envelope.envelope_type, ChannelScheme::Brenn);
    assert_eq!(envelope.impetus, Some(Impetus::Replenish));
    assert_eq!(envelope.delivery_deadline, Some(deadline));
    assert_eq!(envelope.deliver_after, Some(after));
    assert_eq!(envelope.publish_ts, ns_to_utc(publish_ts_ns));
}

/// The two publish columns decode into their fields: a stored parameter map
/// and a recorded release time, and NULL as none.
#[test]
fn the_publish_columns_decode_into_their_fields() {
    let db = init_db_memory();
    let conn = db.blocking_lock();
    let channel_uuid = channel(&conn, "row-channel");
    let parked_for: DateTime<Utc> = "2026-03-05T06:07:08+00:00".parse().unwrap();
    let parameters = brenn_lib::messaging::PublishParameters::from([
        ("device".to_string(), "pump-1".to_string()),
        ("site".to_string(), "north".to_string()),
    ]);
    let tx = conn.unchecked_transaction().unwrap();
    let with = insert_message_in_tx(
        &tx,
        channel_uuid,
        &MessageRow {
            message_id: None,
            source: "row-source",
            sender: "row-sender",
            body: &"with".into(),
            urgency: Urgency::Normal,
            envelope_type: ChannelScheme::Brenn,
            reply_to_uuid: None,
            delivery_deadline: None,
            deliver_after: None,
            impetus: None,
            transport: None,
            attachments: &crate::blob::HeldAttachments::none(),
            parameters: &parameters,
            publish_ts_ns: 0,
        },
    );
    tx.commit().unwrap();
    conn.execute(
        "UPDATE messaging_messages SET deferred_until = ?2 WHERE id = ?1",
        rusqlite::params![with.id, brenn_db::format_ts_for_db(parked_for)],
    )
    .unwrap();
    let without = insert_message(
        &conn,
        channel_uuid,
        "row-source",
        "row-sender",
        &"without".into(),
        Urgency::Normal,
        ChannelScheme::Brenn,
        None,
        None,
        None,
        None,
        1,
    );

    let sql = format!("{SELECT_ENVELOPE_BASE}WHERE m.uuid = ?1");
    let read = |uuid: Uuid| {
        conn.query_row(&sql, [uuid.as_bytes().to_vec()], row_to_envelope)
            .unwrap()
    };
    let envelope = read(with.uuid);
    assert_eq!(envelope.parameters, parameters);
    assert_eq!(envelope.deferred_until, Some(parked_for));
    let envelope = read(without.uuid);
    assert!(envelope.parameters.is_empty());
    assert_eq!(envelope.deferred_until, None);
}
