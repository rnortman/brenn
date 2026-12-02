//! The refusal mapping, pinned as a table over (scheme of `to`,
//! [`PublishResult`]): the text each refusal answers with and the security
//! signal it raises.

use std::sync::Arc;

use brenn_messaging::{MqttRefusal, PublishResult, ReplyToRefusal, StatusToRefusal};
use serde_json::json;

use super::answer::refused;
use crate::active_bridge::{ActiveBridge, ToolOutcome};

const TOPIC: &str = "mqtt:home:cmd/light";

/// One row: the refusal of a send to `to`, the answer's JSON, and the alert
/// it raises as `(event, kind)`, if any.
struct Row {
    to: &'static str,
    refused: PublishResult,
    answer: serde_json::Value,
    alert: Option<(&'static str, &'static str)>,
}

fn err(text: &str) -> serde_json::Value {
    json!({ "ok": false, "error": text })
}

fn reason(reason: &str, text: &str) -> serde_json::Value {
    json!({ "ok": false, "error": text, "reason": reason })
}

fn rows() -> Vec<Row> {
    let row = |to, refused, answer, alert| Row {
        to,
        refused,
        answer,
        alert,
    };
    vec![
        // ── a channel ──
        row(
            "brenn:status",
            PublishResult::UnknownChannel("brenn:status".into()),
            err(
                "channel \"brenn:status\" does not exist or is not in this app's brenn_publish \
                 allowlist",
            ),
            Some(("brenn_publish_denied", "unknown_channel")),
        ),
        row(
            "brenn:status",
            PublishResult::AclDenied("brenn:status".into()),
            err(
                "channel \"brenn:status\" does not exist or is not in this app's brenn_publish \
                 allowlist",
            ),
            Some(("brenn_publish_denied", "acl_denied")),
        ),
        row(
            "ephemeral:ticks",
            PublishResult::AclDenied("ephemeral:ticks".into()),
            err(
                "channel \"ephemeral:ticks\" does not exist or is not in this app's \
                 ephemeral_publish allowlist",
            ),
            Some(("ephemeral_publish_denied", "acl_denied")),
        ),
        row(
            "brenn:status",
            PublishResult::AclDenied("brenn:replies".into()),
            err(
                "channel \"brenn:replies\" does not exist or is not in this app's brenn_publish \
                 allowlist",
            ),
            Some(("brenn_publish_denied", "acl_denied")),
        ),
        row(
            "brenn:a b",
            PublishResult::MalformedAddress("brenn:a b".into()),
            err(
                "malformed channel address \"brenn:a b\": must be of the form \"brenn:<name>\" \
                 (or \"ephemeral:<name>\") with name matching ^[A-Za-z0-9._~-]+$",
            ),
            Some(("brenn_publish_denied", "malformed_address")),
        ),
        row(
            "brenn:status",
            PublishResult::MissingSender,
            err("messaging not configured for this app (sender missing)"),
            Some(("brenn_publish_denied", "missing_sender")),
        ),
        row(
            "brenn:status",
            PublishResult::BodyTooLarge { len: 10, max: 5 },
            err("body too large: 10 bytes (max 5)"),
            Some(("brenn_publish_denied", "body_too_large")),
        ),
        row(
            "brenn:status",
            PublishResult::RateLimited,
            err("rate limited: too many publishes to this channel; slow down"),
            None,
        ),
        row(
            "brenn:status",
            PublishResult::BudgetExhausted,
            err("budget exhausted: 0 remaining; ask the user to send a chat message to reset"),
            None,
        ),
        row(
            "brenn:status",
            PublishResult::DeferredQuotaExceeded { cap: 3 },
            err(
                "deferred-message quota exceeded: this channel already holds its cap of 3 \
                 scheduled messages; retry after some release",
            ),
            None,
        ),
        // ── an MQTT topic ──
        row(
            TOPIC,
            PublishResult::MissingSender,
            err(
                "MQTT publish is not enabled for this app: the operator adds an `acl publish` \
                 entry `topic_filter \"mqtt:<client>:<filter>\"`, with `publish` in the app's \
                 `grants`",
            ),
            Some(("mqtt_publish_denied", "grant_absent")),
        ),
        row(
            TOPIC,
            PublishResult::AclDenied(TOPIC.into()),
            err(
                "MQTT publish to `mqtt:home:cmd/light` is not allowed for this app: no `acl \
                 publish` entry admits that topic on client `home`; the operator adds \
                 `topic_filter \"mqtt:home:<filter>\"` to the app's `acl publish`",
            ),
            Some(("mqtt_publish_denied", "acl_denied")),
        ),
        row(
            TOPIC,
            PublishResult::UnknownChannel(TOPIC.into()),
            err("MQTT client `home` is not configured on this server"),
            None,
        ),
        row(
            TOPIC,
            PublishResult::BodyTooLarge { len: 10, max: 5 },
            err("body too large: 10 bytes (max 5)"),
            Some(("mqtt_publish_denied", "body_too_large")),
        ),
        row(
            TOPIC,
            PublishResult::MqttRefused(MqttRefusal::StatusTo {
                address: "brenn:light-status".into(),
                why: StatusToRefusal::GrantAbsent,
            }),
            err("`status_to` is refused: this app has no `publish` grant for `brenn:` channels"),
            Some(("brenn_publish_denied", "grant_absent")),
        ),
        row(
            TOPIC,
            PublishResult::MqttRefused(MqttRefusal::StatusTo {
                address: "brenn:light-status".into(),
                why: StatusToRefusal::Unknown,
            }),
            err(
                "`status_to`: channel \"brenn:light-status\" does not exist or is not in this \
                 app's brenn_publish allowlist",
            ),
            Some(("brenn_publish_denied", "unknown_channel")),
        ),
        row(
            TOPIC,
            PublishResult::MqttRefused(MqttRefusal::StatusTo {
                address: "brenn:a b".into(),
                why: StatusToRefusal::Malformed,
            }),
            err(
                "malformed `status_to` \"brenn:a b\": must be of the form \"brenn:<name>\" with \
                 name matching ^[A-Za-z0-9._~-]+$",
            ),
            None,
        ),
        row(
            TOPIC,
            PublishResult::MqttRefused(MqttRefusal::ReplyTo {
                address: "mqtt:home:secret".into(),
                why: ReplyToRefusal::AclDenied,
            }),
            err(
                "`reply_to` \"mqtt:home:secret\" is not allowed for this app: no `acl publish` \
                 entry admits that topic on client `home`; a reply topic must be one this app \
                 may publish to",
            ),
            Some(("mqtt_publish_denied", "acl_denied")),
        ),
        row(
            TOPIC,
            PublishResult::MqttRefused(MqttRefusal::ReplyTo {
                address: "mqtt:away:x".into(),
                why: ReplyToRefusal::OtherClient,
            }),
            err(
                "`reply_to` must name a topic on the client the message is published through \
                 (`home`)",
            ),
            None,
        ),
        row(
            TOPIC,
            PublishResult::MqttRefused(MqttRefusal::InvalidQos { qos: 3 }),
            err("invalid `qos`: must be 0, 1, or 2"),
            None,
        ),
        row(
            TOPIC,
            PublishResult::MqttRefused(MqttRefusal::PayloadShape),
            err("the payload must be exactly one of `body`, `body_base64` and `attachment`"),
            None,
        ),
        row(
            TOPIC,
            PublishResult::MqttRefused(MqttRefusal::PayloadOverClientCap { len: 9, cap: 4 }),
            reason(
                "payload_too_large",
                "payload is 9 bytes; MQTT client `home` publishes at most 4 \
                 (`outbound_payload_cap_bytes`)",
            ),
            None,
        ),
        row(
            TOPIC,
            PublishResult::MqttRefused(MqttRefusal::NeedsBlobStore {
                len: 9,
                max_body: 4,
            }),
            reason(
                "payload_unstorable",
                "payload is 9 bytes, over the bus's 4-byte message body cap, and this server \
                 has no blob store to carry it",
            ),
            None,
        ),
        row(
            TOPIC,
            PublishResult::RateLimited,
            err("rate limited: too many publishes to this MQTT client; slow down"),
            None,
        ),
        row(
            TOPIC,
            PublishResult::BudgetExhausted,
            err("budget exhausted: 0 remaining; ask the user to send a chat message to reset"),
            None,
        ),
        row(
            TOPIC,
            PublishResult::DeferredQuotaExceeded { cap: 3 },
            err(
                "deferred-message quota exceeded: MQTT client `home` already holds its cap of 3 \
                 scheduled messages; retry after some are released, or cancel one",
            ),
            None,
        ),
    ]
}

/// A bridge whose alerts are captured, fresh for each row: an alert is
/// raised once per process per kind.
async fn capturing_bridge() -> (
    Arc<ActiveBridge>,
    Arc<std::sync::Mutex<Vec<(String, String)>>>,
) {
    let (dispatcher, captured, _handle) = brenn_obs::alerting::make_capturing_alerter();
    let messenger = brenn_messaging::testutils::empty_directory_messenger_over(
        crate::test_support::init_db_memory(),
        "test",
    );
    let bridge = ActiveBridge::test_new_with_messenger_and_dispatcher(messenger, dispatcher).await;
    (bridge, captured)
}

#[tokio::test]
async fn each_refusal_answers_with_its_text_and_signal() {
    for Row {
        to,
        refused: result,
        answer,
        alert,
    } in rows()
    {
        let label = format!("{to} {result:?}");
        let (bridge, captured) = capturing_bridge().await;
        let outcome = refused(&bridge, "test tool", "mcp__brenn__Test", to, result);
        assert_eq!(outcome, ToolOutcome::Err(answer), "{label}");
        bridge.alert_dispatcher().flush().await;
        let alerts = captured.lock().unwrap().clone();
        match alert {
            None => assert!(alerts.is_empty(), "{label}: no alert expected: {alerts:?}"),
            Some((event, kind)) => {
                assert_eq!(alerts.len(), 1, "{label}: one alert expected: {alerts:?}");
                let (title, body) = &alerts[0];
                assert_eq!(title, &format!("Security: {event}"), "{label}");
                assert!(body.contains(&format!("kind={kind} ")), "{label}: {body}");
            }
        }
    }
}

/// The answer to a committed channel send keeps its alphabetical wire shape.
#[test]
fn a_committed_channel_send_keeps_its_wire_shape() {
    let ok = super::answer::ChannelSendOk {
        ok: true,
        message_id: "00000000-0000-0000-0000-000000000001".to_string(),
        address: "brenn:my-channel",
        remaining_budget: 99,
    };
    let produced = serde_json::to_string(&ok).expect("ChannelSendOk serialization is infallible");
    let reference = serde_json::json!({
        "ok": true,
        "message_id": "00000000-0000-0000-0000-000000000001",
        "address": "brenn:my-channel",
        "remaining_budget": 99_u32,
    })
    .to_string();
    assert_eq!(produced, reference);
}
