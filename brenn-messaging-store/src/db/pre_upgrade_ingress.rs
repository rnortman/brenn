//! The boot pass over `mqtt` and `webhook` rows stored in the transport's
//! wrapper JSON, or without the RETAIN flag: what the one ingress shape can
//! state exactly is rewritten into it, and what it cannot is evicted.

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension};
use uuid::Uuid;

use brenn_lib::messaging::{TransportMeta, WebhookTransport};

use super::transport_column;

/// An `mqtt` row the one shape cannot represent: the wrapper JSON as its body
/// (`transport IS NULL`), or an `mqtt` transport that never recorded the RETAIN
/// flag. Neither recorded `retained`, and a wrapper holding a binary payload's
/// placeholder holds no payload bytes either.
const UNREPRESENTABLE_MQTT_ROW: &str = "envelope_type = 'mqtt'
     AND (transport IS NULL
          OR (json_type(transport, '$.mqtt') = 'object'
              AND json_type(transport, '$.mqtt.retained') IS NULL))";

/// A `webhook` row whose body is the webhook wrapper JSON. Parsed only here.
#[derive(serde::Deserialize)]
struct WrappedWebhook {
    headers: Vec<(String, String)>,
    key_id: String,
    client_ip: String,
    received_at: DateTime<Utc>,
    body: String,
    endpoint_slug: String,
}

/// Settle every `mqtt` and `webhook` row the one ingress shape does not
/// already describe, in one transaction.
///
/// - A `webhook` row with no `transport` is rewritten in place: its body
///   becomes the wrapper's `body` text, untyped, and its `transport` the
///   wrapper's other members. Its `retained_seq` is unchanged.
/// - On each channel holding an unrepresentable `mqtt` row, every retained row
///   at or below the highest `retained_seq` such a row holds is deleted. Only
///   a prefix of retention goes, so retention stays dense;
///   `last_retained_seq` and the subscriber cursors are untouched, so each
///   cursor's next advance reports what it had not been served as dropped, as
///   after a GC eviction. The FTS and blob-reference triggers fire
///   for each deleted row. Nothing is archived.
///
/// Idempotent and run on every boot: after one pass no row matches either
/// case.
///
/// # Panics
///
/// On a wrapped `webhook` row whose body is not the wrapper, on an
/// unrepresentable `mqtt` row with no channel or no `retained_seq`, and on a
/// pending push naming a row to be evicted: the host writes none of them, and
/// the migration has already deleted every channel-backed pending push.
pub(super) fn settle_pre_upgrade_ingress_rows(conn: &Connection) {
    let tx = conn
        .unchecked_transaction()
        .expect("begin pre-upgrade ingress row transaction");
    rewrite_wrapped_webhook_rows(&tx);
    evict_unrepresentable_mqtt_prefixes(&tx);
    tx.commit()
        .expect("commit pre-upgrade ingress row transaction");
}

fn rewrite_wrapped_webhook_rows(conn: &Connection) {
    let rows: Vec<(i64, Vec<u8>, String, Option<String>)> = conn
        .prepare(
            "SELECT id, uuid, typeof(body), CASE WHEN typeof(body) = 'text' THEN body END
             FROM messaging_messages
             WHERE envelope_type = 'webhook' AND transport IS NULL",
        )
        .expect("prepare wrapped webhook row scan")
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .expect("query wrapped webhook row scan")
        .map(|r| r.expect("read wrapped webhook row"))
        .collect();

    for (id, uuid, storage_class, text) in rows {
        let message_id =
            Uuid::from_slice(&uuid).expect("messaging: malformed message uuid on a webhook row");
        let Some(text) = text else {
            panic!(
                "messaging: webhook message {message_id} has no transport and a {storage_class} \
                 body; a transport-less webhook row holds the wrapper JSON as text — host wrote \
                 every row"
            );
        };
        let wrapped: WrappedWebhook = serde_json::from_str(&text).unwrap_or_else(|e| {
            panic!(
                "messaging: webhook message {message_id} has no transport and its body does not \
                 parse as the webhook wrapper: {e} — host wrote every row"
            )
        });
        let transport = transport_column(&TransportMeta::Webhook(WebhookTransport {
            headers: wrapped.headers,
            key_id: wrapped.key_id,
            client_ip: wrapped.client_ip,
            received_at: wrapped.received_at,
            endpoint_slug: wrapped.endpoint_slug,
        }));
        conn.execute(
            "UPDATE messaging_messages SET body = ?2, content_type = NULL, transport = ?3
             WHERE id = ?1",
            rusqlite::params![id, wrapped.body, transport],
        )
        .expect("rewrite a wrapped webhook row");
    }
}

fn evict_unrepresentable_mqtt_prefixes(conn: &Connection) {
    let unnumbered: Option<(Option<Vec<u8>>, Vec<u8>)> = conn
        .query_row(
            &format!(
                "SELECT channel_uuid, uuid FROM messaging_messages
                 WHERE {UNREPRESENTABLE_MQTT_ROW}
                   AND (retained_seq IS NULL OR channel_uuid IS NULL)
                 LIMIT 1"
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .expect("query unrepresentable mqtt rows without a retention position");
    if let Some((channel, uuid)) = unnumbered {
        let message_id =
            Uuid::from_slice(&uuid).expect("messaging: malformed message uuid on an mqtt row");
        let channel = channel.map_or_else(|| "no channel".to_string(), |c| channel_name(conn, &c));
        panic!(
            "messaging: mqtt message {message_id} on {channel}, stored before the RETAIN flag \
             was recorded, holds no retention position; it cannot be evicted as a prefix of its \
             channel's retention — host never writes such a row"
        );
    }

    let channels: Vec<(Vec<u8>, i64, i64)> = conn
        .prepare(&format!(
            "SELECT channel_uuid, MAX(retained_seq), COUNT(*) FROM messaging_messages
             WHERE {UNREPRESENTABLE_MQTT_ROW}
             GROUP BY channel_uuid"
        ))
        .expect("prepare unrepresentable mqtt channel scan")
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .expect("query unrepresentable mqtt channel scan")
        .map(|r| r.expect("read unrepresentable mqtt channel row"))
        .collect();

    for (channel, highest, unrepresentable) in channels {
        let pushed: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messaging_pending_pushes WHERE message_id IN (
                     SELECT id FROM messaging_messages
                     WHERE channel_uuid = ?1 AND retained_seq IS NOT NULL AND retained_seq <= ?2)",
                rusqlite::params![channel, highest],
                |row| row.get(0),
            )
            .expect("count pending pushes of pre-upgrade mqtt rows");
        assert_eq!(
            pushed,
            0,
            "messaging: {} holds pending pushes for channel-backed rows after they were all \
             deleted; a path is writing them again",
            channel_name(conn, &channel)
        );
        let evicted = conn
            .execute(
                "DELETE FROM messaging_messages
                 WHERE channel_uuid = ?1 AND retained_seq IS NOT NULL AND retained_seq <= ?2",
                rusqlite::params![channel, highest],
            )
            .expect("evict pre-upgrade mqtt rows");
        let evicted = i64::try_from(evicted).expect("evicted row count fits i64");
        tracing::warn!(
            channel = %channel_name(conn, &channel),
            unrepresentable,
            one_shape_evicted = evicted - unrepresentable,
            "messaging migration: evicted mqtt rows stored before the RETAIN flag was recorded, \
             with every row retained below them; subscribers not yet served them see them as \
             dropped"
        );
    }
}

/// The address of the channel `uuid`, or its UUID where no channel row holds it.
fn channel_name(conn: &Connection, uuid: &[u8]) -> String {
    let address: Option<String> = conn
        .query_row(
            "SELECT address FROM messaging_channels WHERE uuid = ?1",
            rusqlite::params![uuid],
            |row| row.get(0),
        )
        .optional()
        .expect("query channel address");
    address.unwrap_or_else(|| {
        Uuid::from_slice(uuid).map_or_else(|_| format!("{uuid:?}"), |u| u.to_string())
    })
}
