//! The boot pass over `mqtt` and `webhook` rows stored before ingress had one
//! shape: wrapped webhook rows are rewritten in place, and each `mqtt:`
//! channel loses the prefix of retention that ends at its highest row without
//! the RETAIN flag, with retention left dense and every cursor where it stood.

use super::super::pre_upgrade_ingress::settle_pre_upgrade_ingress_rows;
use super::helpers::*;
use crate::db::*;
use crate::store::{DbStore, RetentionStore};
use brenn_lib::messaging::config::Depth;
use brenn_lib::messaging::{
    ChannelEntry, ChannelScheme, MessageBody, MqttTransport, ParticipantId, TransportMeta, Urgency,
    WebhookTransport,
};
use chrono::{DateTime, Utc};
use rusqlite::Connection;
use uuid::Uuid;

const RECEIVED_AT: &str = "2026-11-30T12:00:00Z";
const MQTT_ADDRESS: &str = "mqtt:broker:sensors/temp";
const WEBHOOK_ADDRESS: &str = "webhook:forge";

fn received_at() -> DateTime<Utc> {
    RECEIVED_AT.parse().unwrap()
}

fn channel(conn: &Connection, address: &str, scheme: ChannelScheme) -> Uuid {
    let uuid = Uuid::new_v4();
    upsert_channels(
        conn,
        &[ChannelEntry {
            uuid,
            address: address.to_string(),
            description: None,
            resolved_channel: default_resolved_channel(),
            subscribers: vec![],
            transport_type: scheme,
            mount: None,
        }],
    );
    uuid
}

/// One stored row, as some binary wrote it.
struct Row<'a> {
    envelope: &'a str,
    seq: Option<i64>,
    body: &'a str,
    transport: Option<String>,
    attachments: Option<String>,
}

/// Insert `row` with plain SQL at the retention position it names, raising the
/// channel's `last_retained_seq` to it. Returns the row id.
fn put(conn: &Connection, channel: Uuid, row: Row<'_>) -> i64 {
    conn.execute(
        "INSERT INTO messaging_messages
             (uuid, channel_uuid, source, sender, body, urgency, publish_ts_ns, created_at,
              envelope_type, retained_seq, transport, attachments)
         VALUES (?1, ?2, 'src', 'alice', ?3, 'normal', 0, ?4, ?5, ?6, ?7, ?8)",
        rusqlite::params![
            Uuid::new_v4().as_bytes().to_vec(),
            channel.as_bytes().to_vec(),
            row.body,
            RECEIVED_AT,
            row.envelope,
            row.seq,
            row.transport,
            row.attachments,
        ],
    )
    .unwrap();
    if let Some(seq) = row.seq {
        conn.execute(
            "UPDATE messaging_channels SET last_retained_seq = MAX(last_retained_seq, ?2)
             WHERE uuid = ?1",
            rusqlite::params![channel.as_bytes().to_vec(), seq],
        )
        .unwrap();
    }
    conn.last_insert_rowid()
}

fn one_shape_mqtt_transport() -> String {
    serde_json::to_string(&TransportMeta::Mqtt(MqttTransport {
        client_slug: "broker".to_string(),
        topic: "sensors/temp".to_string(),
        qos: 1,
        received_at: received_at(),
        retained: false,
        response_topic: None,
        correlation_data_base64: None,
        user_properties: Vec::new(),
    }))
    .unwrap()
}

/// The transport an `mqtt` row carried before the RETAIN flag was recorded.
fn pre_upgrade_mqtt_transport() -> String {
    format!(
        r#"{{"mqtt":{{"client_slug":"broker","topic":"sensors/temp","qos":1,"received_at":"{RECEIVED_AT}"}}}}"#
    )
}

fn wrapped_mqtt_text(text: &str) -> String {
    format!(
        r#"{{"client_slug":"broker","topic":"sensors/temp","payload":{{"text":"{text}"}},"received_at":"{RECEIVED_AT}","qos":1}}"#
    )
}

fn wrapped_mqtt_placeholder() -> String {
    format!(
        r#"{{"client_slug":"broker","topic":"sensors/temp","payload":{{"binary_placeholder":true,"content_type":null}},"received_at":"{RECEIVED_AT}","qos":1}}"#
    )
}

fn wrapped_webhook(body: &str) -> String {
    serde_json::json!({
        "headers": [["content-type", "application/json"], ["authorization", "[redacted]"]],
        "key_id": "k1",
        "client_ip": "192.0.2.7",
        "received_at": RECEIVED_AT,
        "body": body,
        "endpoint_slug": "forge",
    })
    .to_string()
}

fn webhook_transport() -> TransportMeta {
    TransportMeta::Webhook(WebhookTransport {
        headers: vec![
            ("content-type".to_string(), "application/json".to_string()),
            ("authorization".to_string(), "[redacted]".to_string()),
        ],
        key_id: "k1".to_string(),
        client_ip: "192.0.2.7".to_string(),
        received_at: received_at(),
        endpoint_slug: "forge".to_string(),
    })
}

fn one_shape_mqtt(seq: i64, body: &str) -> Row<'_> {
    Row {
        envelope: "mqtt",
        seq: Some(seq),
        body,
        transport: Some(one_shape_mqtt_transport()),
        attachments: None,
    }
}

fn wrapped_mqtt(seq: i64, body: &str) -> Row<'_> {
    Row {
        envelope: "mqtt",
        seq: Some(seq),
        body,
        transport: None,
        attachments: None,
    }
}

fn raw_pre_upgrade_mqtt(seq: i64, body: &str) -> Row<'_> {
    Row {
        envelope: "mqtt",
        seq: Some(seq),
        body,
        transport: Some(pre_upgrade_mqtt_transport()),
        attachments: None,
    }
}

fn webhook_row(seq: i64, body: &str, transport: Option<String>) -> Row<'_> {
    Row {
        envelope: "webhook",
        seq: Some(seq),
        body,
        transport,
        attachments: None,
    }
}

/// Every message row, in full, ordered by id: what a pass that changes
/// nothing leaves exactly as it found.
fn all_rows(conn: &Connection) -> Vec<Vec<Option<String>>> {
    conn.prepare(
        "SELECT hex(uuid), CAST(body AS TEXT), content_type, envelope_type, CAST(retained_seq AS TEXT),
                transport, attachments
         FROM messaging_messages ORDER BY id",
    )
    .unwrap()
    .query_map([], |r| (0..7).map(|i| r.get(i)).collect())
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

/// The retained seqs of `channel`, ascending.
fn seqs(conn: &Connection, channel: Uuid) -> Vec<i64> {
    conn.prepare(
        "SELECT retained_seq FROM messaging_messages WHERE channel_uuid = ?1
         ORDER BY retained_seq",
    )
    .unwrap()
    .query_map(rusqlite::params![channel.as_bytes().to_vec()], |r| r.get(0))
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

fn message_uuid(conn: &Connection, id: i64) -> Uuid {
    let bytes: Vec<u8> = conn
        .query_row(
            "SELECT uuid FROM messaging_messages WHERE id = ?1",
            rusqlite::params![id],
            |r| r.get(0),
        )
        .unwrap();
    Uuid::from_slice(&bytes).unwrap()
}

fn fts_ids(conn: &Connection, term: &str) -> Vec<i64> {
    conn.prepare("SELECT rowid FROM messaging_messages_fts WHERE messaging_messages_fts MATCH ?1")
        .unwrap()
        .query_map(rusqlite::params![term], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn push_for(conn: &Connection, message_id: i64) {
    conn.execute(
        "INSERT INTO messaging_pending_pushes
             (message_id, target_subscriber, target_app_slug, eager_wake, created_at)
         VALUES (?1, 'wasm:reader', 'reader', 1, ?2)",
        rusqlite::params![message_id, RECEIVED_AT],
    )
    .unwrap();
}

fn cursor_at(conn: &Connection, channel: Uuid, slug: &str, next_owed: i64) -> ParticipantId {
    let subscriber = ParticipantId::for_wasm(slug);
    ensure_subscriber_cursor(
        conn,
        channel,
        &subscriber,
        slug,
        Depth::Unbounded,
        next_owed,
    );
    subscriber
}

/// Read `subscriber`'s window and advance over all of it, returning the bodies
/// it served as new and the count the advance reported dropped.
async fn read_and_advance(store: &DbStore, subscriber: &ParticipantId) -> (Vec<String>, u64) {
    let window = store
        .window(subscriber, Depth::Unbounded, Depth::Unbounded)
        .await
        .expect("the subscriber holds a cursor");
    let served = window
        .new_entries()
        .iter()
        .map(|(_, envelope)| envelope.body.as_text().unwrap().to_string())
        .collect();
    let dropped = match window.advance_span() {
        Some((through, seen_floor)) => {
            store
                .advance(subscriber, through, seen_floor)
                .await
                .expect("the subscriber holds a cursor")
                .dropped
        }
        None => 0,
    };
    (served, dropped)
}

#[test]
fn wrapped_webhook_rows_are_rewritten_and_pre_upgrade_mqtt_rows_evicted() {
    let db = init_db_memory();
    let conn = db.blocking_lock();
    let webhook = channel(&conn, WEBHOOK_ADDRESS, ChannelScheme::Webhook);
    let mqtt = channel(&conn, MQTT_ADDRESS, ChannelScheme::Mqtt);

    let rewritten = put(
        &conn,
        webhook,
        webhook_row(1, &wrapped_webhook(r#"{"ref":"refs/heads/main"}"#), None),
    );
    put(&conn, mqtt, wrapped_mqtt(1, &wrapped_mqtt_text("21.5")));
    put(&conn, mqtt, wrapped_mqtt(2, &wrapped_mqtt_placeholder()));
    put(&conn, mqtt, raw_pre_upgrade_mqtt(3, "22.0"));

    settle_pre_upgrade_ingress_rows(&conn);

    let envelope = load_envelope_by_uuid(&conn, message_uuid(&conn, rewritten)).unwrap();
    assert_eq!(
        envelope.body,
        MessageBody::text(r#"{"ref":"refs/heads/main"}"#),
        "the wrapper's body text, untyped"
    );
    assert_eq!(envelope.transport, Some(webhook_transport()));
    assert_eq!(
        seqs(&conn, webhook),
        vec![1],
        "its retained_seq is unchanged"
    );
    assert_eq!(
        fts_ids(&conn, "\"refs/heads/main\""),
        vec![rewritten],
        "the index holds the new body"
    );
    assert!(
        fts_ids(&conn, "endpoint_slug").is_empty(),
        "and no longer the wrapper's"
    );

    assert!(
        seqs(&conn, mqtt).is_empty(),
        "every pre-upgrade mqtt row is gone"
    );
    assert_eq!(channel_last_retained_seq(&conn, mqtt), 3);
    assert_eq!(channel_last_retained_seq(&conn, webhook), 1);

    let settled = all_rows(&conn);
    settle_pre_upgrade_ingress_rows(&conn);
    assert_eq!(all_rows(&conn), settled, "a second pass changes nothing");
}

#[test]
#[should_panic(expected = "holds pending pushes for channel-backed rows")]
fn a_pending_push_on_a_row_to_be_evicted_panics() {
    let db = init_db_memory();
    let conn = db.blocking_lock();
    let mqtt = channel(&conn, MQTT_ADDRESS, ChannelScheme::Mqtt);
    let placeholder = put(&conn, mqtt, wrapped_mqtt(1, &wrapped_mqtt_placeholder()));
    push_for(&conn, placeholder);
    settle_pre_upgrade_ingress_rows(&conn);
}

#[test]
#[should_panic(expected = "does not parse as the webhook wrapper")]
fn an_unparsable_wrapped_webhook_row_panics() {
    let db = init_db_memory();
    let conn = db.blocking_lock();
    let webhook = channel(&conn, WEBHOOK_ADDRESS, ChannelScheme::Webhook);
    put(&conn, webhook, webhook_row(1, r#"{"body":"x"}"#, None));

    settle_pre_upgrade_ingress_rows(&conn);
}

/// A transport-less webhook row whose body is not stored as text cannot hold
/// the wrapper: the pass refuses it rather than skip or reread it.
#[test]
#[should_panic(expected = "has no transport and a blob body")]
fn a_transport_less_webhook_row_with_a_non_text_body_panics() {
    let db = init_db_memory();
    let conn = db.blocking_lock();
    let webhook = channel(&conn, WEBHOOK_ADDRESS, ChannelScheme::Webhook);
    let id = put(&conn, webhook, webhook_row(1, "", None));
    conn.execute(
        "UPDATE messaging_messages SET body = X'89504E47' WHERE id = ?1",
        [id],
    )
    .unwrap();

    settle_pre_upgrade_ingress_rows(&conn);
}

#[test]
fn a_channel_of_one_shape_mqtt_rows_is_untouched() {
    let db = init_db_memory();
    let conn = db.blocking_lock();
    let mqtt = channel(&conn, MQTT_ADDRESS, ChannelScheme::Mqtt);
    for seq in 1..=3 {
        put(&conn, mqtt, one_shape_mqtt(seq, "20.0"));
    }
    let before = all_rows(&conn);

    settle_pre_upgrade_ingress_rows(&conn);

    assert_eq!(all_rows(&conn), before);
}

#[test]
#[should_panic(expected = "holds no retention position")]
fn an_unrepresentable_mqtt_row_without_a_retained_seq_panics() {
    let db = init_db_memory();
    let conn = db.blocking_lock();
    let mqtt = channel(&conn, MQTT_ADDRESS, ChannelScheme::Mqtt);
    put(&conn, mqtt, one_shape_mqtt(1, "20.0"));
    put(
        &conn,
        mqtt,
        Row {
            seq: None,
            ..wrapped_mqtt(0, &wrapped_mqtt_text("21.0"))
        },
    );

    settle_pre_upgrade_ingress_rows(&conn);
}

/// The window a rollback and a second upgrade leave: rows of this binary
/// beneath and between rows the previous binary wrote. The prefix up to the
/// highest of the previous binary's rows goes, blob-carried row included, and
/// retention stays dense, so each cursor's next advance reports exactly what it
/// had not been served.
#[tokio::test]
async fn the_rollback_window_loses_its_prefix_and_keeps_retention_dense() {
    let db = init_db_memory();
    let (mqtt, first, second) = {
        let conn = db.lock().await;
        let mqtt = channel(&conn, MQTT_ADDRESS, ChannelScheme::Mqtt);
        let webhook = channel(&conn, WEBHOOK_ADDRESS, ChannelScheme::Webhook);

        put(&conn, mqtt, one_shape_mqtt(1, "1"));
        conn.execute(
            "INSERT INTO messaging_blobs (id, size, content_type, refs)
             VALUES ('b1', 3, 'application/octet-stream', 1)",
            [],
        )
        .unwrap();
        let blob_row = put(
            &conn,
            mqtt,
            Row {
                attachments: Some(
                    r#"{"payload":{"id":"b1","size":3,"content_type":"application/octet-stream"}}"#
                        .to_string(),
                ),
                ..one_shape_mqtt(2, "")
            },
        );
        conn.execute(
            "INSERT INTO messaging_blob_refs (message_id, blob_id) VALUES (?1, 'b1')",
            rusqlite::params![blob_row],
        )
        .unwrap();
        put(&conn, mqtt, wrapped_mqtt(3, &wrapped_mqtt_text("3")));
        put(&conn, mqtt, one_shape_mqtt(4, "4"));
        put(&conn, mqtt, raw_pre_upgrade_mqtt(5, "5"));
        put(&conn, mqtt, one_shape_mqtt(6, "6"));
        put(&conn, mqtt, one_shape_mqtt(7, "7"));
        let first = cursor_at(&conn, mqtt, "first", 2);
        let second = cursor_at(&conn, mqtt, "second", 8);

        let transport = Some(serde_json::to_string(&webhook_transport()).unwrap());
        put(&conn, webhook, webhook_row(1, "a", transport.clone()));
        let middle = put(&conn, webhook, webhook_row(2, &wrapped_webhook("b"), None));
        put(&conn, webhook, webhook_row(3, "c", transport));

        settle_pre_upgrade_ingress_rows(&conn);

        assert_eq!(
            seqs(&conn, mqtt),
            vec![6, 7],
            "the prefix through seq 5 is gone"
        );
        assert_eq!(channel_last_retained_seq(&conn, mqtt), 7);
        let refs: i64 = conn
            .query_row(
                "SELECT refs FROM messaging_blobs WHERE id = 'b1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(refs, 0, "the evicted blob-carried row released its blob");

        assert_eq!(
            seqs(&conn, webhook),
            vec![1, 2, 3],
            "no webhook row is evicted"
        );
        let rewritten = load_envelope_by_uuid(&conn, message_uuid(&conn, middle)).unwrap();
        assert_eq!(rewritten.body, MessageBody::text("b"));
        assert_eq!(rewritten.transport, Some(webhook_transport()));

        let settled = all_rows(&conn);
        settle_pre_upgrade_ingress_rows(&conn);
        assert_eq!(all_rows(&conn), settled, "a second pass changes nothing");
        (mqtt, first, second)
    };

    let store = DbStore::new(db.clone(), mqtt, MQTT_ADDRESS, Depth::Unbounded);
    assert_eq!(
        read_and_advance(&store, &first).await,
        (vec!["6".to_string(), "7".to_string()], 4),
        "served seq 1 only: seqs 2 through 5 are its loss, the survivors its window"
    );
    assert_eq!(
        read_and_advance(&store, &second).await,
        (Vec::new(), 0),
        "served all seven: nothing lost"
    );
}

/// Five pre-upgrade rows, one subscriber served two of them and one served
/// all five: after the eviction and one new publish, the first is told of the
/// three it never saw and the second of nothing.
#[tokio::test]
async fn an_advance_after_the_eviction_reports_what_was_not_served() {
    let db = init_db_memory();
    let (mqtt, behind, caught_up) = {
        let conn = db.lock().await;
        let mqtt = channel(&conn, MQTT_ADDRESS, ChannelScheme::Mqtt);
        for seq in 1..=5 {
            put(&conn, mqtt, wrapped_mqtt(seq, &wrapped_mqtt_text("old")));
        }
        let behind = cursor_at(&conn, mqtt, "behind", 3);
        let caught_up = cursor_at(&conn, mqtt, "caught-up", 6);

        settle_pre_upgrade_ingress_rows(&conn);
        assert!(seqs(&conn, mqtt).is_empty());

        let tx = conn.unchecked_transaction().unwrap();
        let transport: TransportMeta = serde_json::from_str(&one_shape_mqtt_transport()).unwrap();
        let inserted = insert_message_in_tx(
            &tx,
            mqtt,
            &MessageRow {
                message_id: None,
                source: "mqtt:broker",
                sender: "broker",
                body: &MessageBody::text("new"),
                urgency: Urgency::Normal,
                envelope_type: ChannelScheme::Mqtt,
                reply_to_uuid: None,
                delivery_deadline: None,
                deliver_after: None,
                impetus: None,
                transport: Some(&transport),
                attachments: &crate::blob::HeldAttachments::none(),
                parameters: &Default::default(),
                publish_ts_ns: 0,
            },
        );
        tx.commit().unwrap();
        assert_eq!(
            inserted.retained_seq,
            Some(6),
            "the sequence continues past the evicted rows"
        );
        (mqtt, behind, caught_up)
    };

    let store = DbStore::new(db.clone(), mqtt, MQTT_ADDRESS, Depth::Unbounded);
    assert_eq!(
        read_and_advance(&store, &behind).await,
        (vec!["new".to_string()], 3)
    );
    assert_eq!(
        read_and_advance(&store, &caught_up).await,
        (vec!["new".to_string()], 0)
    );
}
