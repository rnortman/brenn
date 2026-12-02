//! `Messenger::edit` of a parked MQTT publish: what each field changes in
//! the row and its transport, and the admission the edited message must pass
//! now — the topic's grant and ACL, the client, a stated reply topic, the
//! payload's shape and the client's cap — while an address the row already
//! holds and the edit does not state is not judged again.

use super::super::*;
use super::mqtt::{
    ADDR, APP, CLIENT, CLIENT_CAP, Fixture, MqttPayload, OTHER, STATUS, fixture, grant_sets, held,
    mqtt_transport, options, replying, seconds, whole_seconds_from_now,
};
use crate::{EditFields, EditResult, MessageBody, MqttExpiry, MqttRefusal, ReplyToRefusal};
use brenn_lib::access::acl::MqttMatcher;
use brenn_lib::mqtt::{MqttLifetime, MqttPublishOptions};
use chrono::Duration;
use std::sync::Arc;

const REPLY: &str = "mqtt:home:lights/hall/set";

impl Fixture {
    /// Park an inline publish of `bytes` to [`ADDR`] with `options`, released
    /// at `release_at`.
    async fn park(
        &self,
        bytes: &[u8],
        options: &MqttPublishOptions,
        release_at: DateTime<Utc>,
    ) -> uuid::Uuid {
        self.send_at(bytes, options, release_at)
            .await
            .expect("parked")
            .message_id
    }

    async fn edit(&self, message_id: uuid::Uuid, fields: EditFields) -> EditResult {
        self.m.edit(APP, message_id, fields).await
    }

    /// The one parked row on `home`'s egress channel.
    async fn the_parked(&self) -> brenn_messaging_store::store::DeferredMessage {
        let mut parked = self.parked_home().await;
        assert_eq!(parked.len(), 1, "one parked row");
        parked.pop().unwrap()
    }

    /// The app's MQTT publish ACL, replaced with `filters` on `home`.
    fn narrow_topic_acl(&self, filters: &[&str]) {
        let mut apps = (*self.m.apps.load()).clone();
        apps.get_mut(APP).unwrap().policy_mut().acls.mqtt_publish = filters
            .iter()
            .map(|filter| MqttMatcher {
                client: CLIENT.to_string(),
                topic_filter: (*filter).to_string(),
            })
            .collect();
        self.m.apps.store(Arc::new(apps));
    }
}

fn body(text: &str) -> EditFields {
    EditFields {
        body: Some(MessageBody::text(text)),
        ..Default::default()
    }
}

fn release(at: Option<DateTime<Utc>>) -> EditFields {
    EditFields {
        deliver_after: Some(at),
        ..Default::default()
    }
}

fn reply(to: Option<&str>) -> EditFields {
    EditFields {
        reply_to: Some(to.map(str::to_owned)),
        ..Default::default()
    }
}

/// A body edit replaces the payload and the MQTT Content Type with the
/// body's, present or absent; the released row the egress reader hands on
/// carries both. By an app holding every grant and by one holding only
/// `MqttPublish`.
#[tokio::test]
async fn a_body_edit_is_what_the_released_row_carries() {
    for (f, label) in grant_sets().await {
        let release_at = whole_seconds_from_now(3600);
        let typed = MqttPublishOptions {
            content_type: Some("text/plain".to_string()),
            ..options()
        };
        let mid = f.park(b"on", &typed, release_at).await;

        let json = MessageBody::from_parts(Some("application/json"), br#"{"on":false}"#).unwrap();
        let result = f
            .edit(
                mid,
                EditFields {
                    body: Some(json),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(result, EditResult::Ok { .. }),
            "{label}: {result:?}"
        );
        let parked = f.the_parked().await;
        assert_eq!(
            mqtt_transport(&parked.envelope).content_type.as_deref(),
            Some("application/json"),
            "{label}"
        );

        f.m.release_due_messages(release_at + Duration::seconds(1))
            .await;
        let rows = f.rows(&f.outbound).await;
        let [row] = rows.as_slice() else {
            panic!("{label}: one released row, got {}", rows.len());
        };
        assert_eq!(row.message_id, mid, "{label}");
        assert_eq!(row.body.as_bytes(), br#"{"on":false}"#, "{label}");
        let t = mqtt_transport(row);
        assert_eq!(
            t.content_type.as_deref(),
            Some("application/json"),
            "{label}"
        );
        assert_eq!(
            t.expires,
            MqttExpiry::At(release_at + Duration::seconds(60))
        );
        assert_eq!((t.qos, t.retain), (1, false), "{label}: options as stored");
    }
}

/// An untyped body clears the stored Content Type, as an `MqttSend` with a
/// string body and no `content_type` states none.
#[tokio::test]
async fn an_untyped_body_edit_clears_the_content_type() {
    let f = fixture().await;
    let typed = MqttPublishOptions {
        content_type: Some("text/plain".to_string()),
        ..options()
    };
    let mid = f.park(b"on", &typed, whole_seconds_from_now(3600)).await;
    assert!(matches!(
        f.edit(mid, body("off")).await,
        EditResult::Ok { .. }
    ));
    let parked = f.the_parked().await;
    assert_eq!(parked.envelope.body.as_bytes(), b"off");
    assert_eq!(mqtt_transport(&parked.envelope).content_type, None);
}

/// Moving the release time moves the stored expiry by the same amount, so
/// the lifetime still counts from when the message may first be sent; a
/// cleared release time counts it from now and the row releases.
#[tokio::test]
async fn a_release_time_edit_moves_the_expiry_with_it() {
    let f = fixture().await;
    let release_at = whole_seconds_from_now(3600);
    let mid = f.park(b"on", &options(), release_at).await;

    let later = release_at + Duration::seconds(600);
    assert!(matches!(
        f.edit(mid, release(Some(later))).await,
        EditResult::Ok { .. }
    ));
    let parked = f.the_parked().await;
    assert_eq!(parked.release_at, later);
    let t = mqtt_transport(&parked.envelope);
    assert_eq!(t.expires, MqttExpiry::At(later + Duration::seconds(60)));
    assert_eq!(parked.envelope.body.as_bytes(), b"on", "payload unchanged");

    let before = Utc::now();
    assert!(matches!(
        f.edit(mid, release(None)).await,
        EditResult::Ok { .. }
    ));
    let after = Utc::now();
    f.m.release_due_messages(Utc::now()).await;
    let rows = f.rows(&f.outbound).await;
    let [row] = rows.as_slice() else {
        panic!("one released row, got {}", rows.len());
    };
    let MqttExpiry::At(expires) = mqtt_transport(row).expires else {
        panic!("a counted lifetime");
    };
    assert!(
        expires >= before + Duration::seconds(60) && expires <= after + Duration::seconds(60),
        "counted from the edit: {expires}"
    );
}

/// A release time edit of a row parked at a fractional instant keeps the
/// lifetime exact: the row keeps its release time cut to the second, and the
/// lifetime read back from it is the whole seconds stated.
#[tokio::test]
async fn a_fractional_release_time_reads_back_the_stated_lifetime() {
    let f = fixture().await;
    let release_at = whole_seconds_from_now(3600) + Duration::milliseconds(999);
    let mid = f.park(b"on", &options(), release_at).await;
    let later = whole_seconds_from_now(7200);
    assert!(matches!(
        f.edit(mid, release(Some(later))).await,
        EditResult::Ok { .. }
    ));
    let parked = f.the_parked().await;
    assert_eq!(
        mqtt_transport(&parked.envelope).expires,
        MqttExpiry::At(later + Duration::seconds(60))
    );
}

/// A `forever` lifetime stays `never` through a release time edit.
#[tokio::test]
async fn a_forever_lifetime_stays_never() {
    let f = fixture().await;
    let forever = MqttPublishOptions {
        lifetime: MqttLifetime::Forever,
        ..options()
    };
    let release_at = whole_seconds_from_now(3600);
    let mid = f.park(b"on", &forever, release_at).await;
    assert!(matches!(
        f.edit(mid, release(Some(release_at + Duration::seconds(5))))
            .await,
        EditResult::Ok { .. }
    ));
    assert_eq!(
        mqtt_transport(&f.the_parked().await.envelope).expires,
        MqttExpiry::Never
    );
}

/// An edit that leaves the release time alone keeps the stored expiry as it
/// was computed.
#[tokio::test]
async fn an_edit_that_keeps_the_release_time_keeps_the_expiry() {
    let f = fixture().await;
    let release_at = whole_seconds_from_now(3600) + Duration::milliseconds(250);
    let mid = f.park(b"on", &options(), release_at).await;
    let stored = mqtt_transport(&f.the_parked().await.envelope).expires;
    assert!(matches!(
        f.edit(mid, body("off")).await,
        EditResult::Ok { .. }
    ));
    assert_eq!(
        mqtt_transport(&f.the_parked().await.envelope).expires,
        stored
    );
}

/// A reply topic is set, changed and cleared; the stored envelope carries no
/// bus reply channel throughout.
#[tokio::test]
async fn a_reply_topic_is_set_changed_and_cleared() {
    let f = fixture().await;
    let mid = f
        .park(b"on", &options(), whole_seconds_from_now(3600))
        .await;
    for (fields, expected) in [
        (reply(Some(REPLY)), Some("lights/hall/set")),
        (reply(Some(ADDR)), Some("lights/kitchen/set")),
        (reply(None), None),
    ] {
        let result = f.edit(mid, fields).await;
        assert!(matches!(result, EditResult::Ok { .. }), "{result:?}");
        let parked = f.the_parked().await;
        assert_eq!(
            mqtt_transport(&parked.envelope).response_topic.as_deref(),
            expected
        );
        assert_eq!(parked.envelope.reply_to, None);
    }
}

/// A reply topic on another client, or outside the publish ACL, is refused
/// as `MqttSend` refuses it, and the row is unchanged.
#[tokio::test]
async fn a_reply_topic_the_publish_would_refuse_is_refused() {
    let f = fixture().await;
    let mid = f
        .park(b"on", &options(), whole_seconds_from_now(3600))
        .await;
    let other_client = format!("mqtt:{OTHER}:lights/hall/set");
    for (addr, why) in [
        (other_client.as_str(), ReplyToRefusal::OtherClient),
        ("mqtt:home:doors/front", ReplyToRefusal::AclDenied),
    ] {
        let result = f.edit(mid, reply(Some(addr))).await;
        let EditResult::Refused { to, refused } = result else {
            panic!("{addr}: expected a refusal, got {result:?}");
        };
        assert_eq!(to, ADDR);
        assert_eq!(
            format!("{refused:?}"),
            format!(
                "{:?}",
                PublishResult::MqttRefused(MqttRefusal::ReplyTo {
                    address: addr.to_string(),
                    why,
                })
            )
        );
    }
    assert_eq!(
        mqtt_transport(&f.the_parked().await.envelope).response_topic,
        None
    );
}

/// `urgency` and `delivery_deadline` are options a publish to an MQTT topic
/// does not have.
#[tokio::test]
async fn urgency_and_a_deadline_are_not_on_mqtt() {
    let f = fixture().await;
    let mid = f
        .park(b"on", &options(), whole_seconds_from_now(3600))
        .await;
    let urgency = f
        .edit(
            mid,
            EditFields {
                urgency: Some(Urgency::High),
                ..Default::default()
            },
        )
        .await;
    assert!(
        matches!(urgency, EditResult::NotOnMqtt { field: "urgency" }),
        "{urgency:?}"
    );
    let deadline = f
        .edit(
            mid,
            EditFields {
                delivery_deadline: Some(Some(Utc::now() + Duration::seconds(10))),
                ..Default::default()
            },
        )
        .await;
    assert!(
        matches!(
            deadline,
            EditResult::NotOnMqtt {
                field: "delivery_deadline"
            }
        ),
        "{deadline:?}"
    );
}

/// A body over the client's cap is refused on the cap, and a body on a row
/// whose payload is an attachment, the empty body included, is refused on the
/// payload's shape; neither row changes, and the second still takes a release
/// time edit.
#[tokio::test]
async fn a_body_the_client_or_the_payload_shape_refuses_changes_nothing() {
    let f = fixture().await;
    let release_at = whole_seconds_from_now(3600);
    let mid = f.park(b"on", &options(), release_at).await;
    let big = "x".repeat(CLIENT_CAP as usize + 1);
    let result = f.edit(mid, body(&big)).await;
    assert!(
        matches!(
            result,
            EditResult::Refused {
                refused: PublishResult::MqttRefused(MqttRefusal::PayloadOverClientCap { .. }),
                ..
            }
        ),
        "{result:?}"
    );
    assert_eq!(f.the_parked().await.envelope.body.as_bytes(), b"on");
    assert!(matches!(
        f.m.cancel(APP, mid).await,
        crate::CancelResult::Ok { .. }
    ));

    let attached = f
        .publish(
            ADDR,
            MqttPayload::Attached(held(&f, &[("photo", b"jpeg bytes")])),
            &options(),
            Some(release_at),
        )
        .await
        .expect("parked")
        .message_id;
    let stored_transport = f.the_parked().await.envelope.transport.clone();
    let empty_typed = EditFields {
        body: Some(MessageBody::from_parts(Some("text/plain"), b"").unwrap()),
        ..Default::default()
    };
    for fields in [body("text"), body(""), empty_typed] {
        let result = f.edit(attached, fields).await;
        assert!(
            matches!(
                &result,
                EditResult::Refused {
                    to,
                    refused: PublishResult::MqttRefused(MqttRefusal::PayloadShape),
                } if to == ADDR
            ),
            "{result:?}"
        );
        let parked = f.the_parked().await;
        assert_eq!(parked.envelope.body.as_bytes(), b"");
        assert_eq!(parked.envelope.attachments.len(), 1);
        assert_eq!(
            parked.envelope.transport, stored_transport,
            "the Content Type is unchanged"
        );
    }
    let later = release_at + Duration::seconds(30);
    assert!(matches!(
        f.edit(attached, release(Some(later))).await,
        EditResult::Ok { .. }
    ));
    assert_eq!(f.the_parked().await.release_at, later);
}

/// After the topic ACL was narrowed to exclude the topic, or the client's
/// egress channel left the directory, every edit is refused and the row is
/// unchanged.
#[tokio::test]
async fn an_edit_after_the_acl_narrowed_or_the_client_went_is_refused() {
    let release_at = whole_seconds_from_now(3600);

    let f = fixture().await;
    let mid = f.park(b"on", &options(), release_at).await;
    f.narrow_topic_acl(&["doors/+"]);
    for fields in [body("off"), release(None), reply(None)] {
        let result = f.edit(mid, fields).await;
        assert!(
            matches!(&result, EditResult::Refused { to, refused: PublishResult::AclDenied(a) }
                if to == ADDR && a == ADDR),
            "{result:?}"
        );
    }
    assert_eq!(f.the_parked().await.release_at, release_at);

    let f = fixture().await;
    let mid = f.park(b"on", &options(), release_at).await;
    assert!(f.m.directory.remove_channel(&f.outbound.uuid));
    for fields in [body("off"), release(None)] {
        let result = f.edit(mid, fields).await;
        assert!(
            matches!(
                result,
                EditResult::Refused {
                    refused: PublishResult::UnknownChannel(_),
                    ..
                }
            ),
            "{result:?}"
        );
    }
    assert_eq!(f.the_parked().await.envelope.body.as_bytes(), b"on");
}

/// A stored `status_to` whose channel has been removed, and a stored reply
/// topic that has left the ACL, are not judged again: a release time edit and
/// a body edit succeed and the stored transport keeps both. An edit that
/// states that reply topic anew is refused.
#[tokio::test]
async fn a_stored_address_no_longer_admissible_does_not_refuse_an_edit() {
    let f = fixture().await;
    let release_at = whole_seconds_from_now(3600);
    let stated = MqttPublishOptions {
        status_to: Some(STATUS.to_string()),
        ..replying(REPLY)
    };
    let mid = f.park(b"on", &stated, release_at).await;
    assert!(f.m.directory.remove_channel(&f.status.uuid));
    f.narrow_topic_acl(&["lights/kitchen/set"]);

    for fields in [
        release(Some(release_at + Duration::seconds(60))),
        body("off"),
    ] {
        let result = f.edit(mid, fields).await;
        assert!(matches!(result, EditResult::Ok { .. }), "{result:?}");
        let t = mqtt_transport(&f.the_parked().await.envelope).clone();
        assert_eq!(t.status_to.as_deref(), Some(STATUS));
        assert_eq!(t.response_topic.as_deref(), Some("lights/hall/set"));
    }
    let restated = f.edit(mid, reply(Some(REPLY))).await;
    assert!(
        matches!(
            &restated,
            EditResult::Refused {
                refused: PublishResult::MqttRefused(MqttRefusal::ReplyTo {
                    why: ReplyToRefusal::AclDenied,
                    ..
                }),
                ..
            }
        ),
        "{restated:?}"
    );
    assert_eq!(f.the_parked().await.envelope.body.as_bytes(), b"off");
}

/// The lifetime read back from a stored row is the one stated at the park,
/// whatever its length.
#[tokio::test]
async fn the_stated_lifetime_survives_each_edit() {
    let f = fixture().await;
    let release_at = whole_seconds_from_now(3600);
    let long = MqttPublishOptions {
        lifetime: seconds(86_400),
        ..options()
    };
    let mid = f.park(b"on", &long, release_at).await;
    let mut at = release_at;
    for step in 1..=3 {
        at += Duration::seconds(step * 7);
        assert!(matches!(
            f.edit(mid, release(Some(at))).await,
            EditResult::Ok { .. }
        ));
        assert_eq!(
            mqtt_transport(&f.the_parked().await.envelope).expires,
            MqttExpiry::At(at + Duration::seconds(86_400))
        );
    }
}
