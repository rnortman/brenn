//! `Messenger::check_publish`: the gates of a publish that decide without
//! spending, run alone. Every refusal is the one `publish_request` answers for
//! the same publish, spends nothing, and is counted as a denied publish.

use super::super::*;
use super::mqtt::{
    ADDR, APP, CLIENT_CAP, Fixture, ORIGIN, STATUS, fixture, fixture_with, options, sender,
};
use crate::MessageBody;
use brenn_envelope::grants::AppCapability;
use brenn_lib::access::acl::ChannelMatcher;
use brenn_lib::access::{AppPolicy, GrantSet};
use brenn_lib::mqtt::MqttPublishOptions;

/// What a case publishes: a body, or an inline payload of this many bytes,
/// which over the body cap rides as [`PublishPayload::Oversize`].
#[derive(Clone)]
enum Payload {
    Body(MessageBody),
    Inline(usize),
}

/// The destination of a case, owned so a case can be built before its fixture.
#[derive(Clone)]
enum Dest {
    Channel {
        address: &'static str,
        reply_to: Option<&'static str>,
    },
    Mqtt {
        address: &'static str,
        options: MqttPublishOptions,
    },
}

impl Dest {
    fn channel(address: &'static str) -> Self {
        Self::Channel {
            address,
            reply_to: None,
        }
    }

    fn replying(reply_to: &'static str) -> Self {
        Self::Channel {
            address: STATUS,
            reply_to: Some(reply_to),
        }
    }

    fn mqtt(address: &'static str) -> Self {
        Self::Mqtt {
            address,
            options: options(),
        }
    }

    fn to(&self) -> PublishTo<'_> {
        match self {
            Self::Channel { address, reply_to } => PublishTo::Channel {
                address,
                options: ChannelPublishOptions {
                    reply_to: *reply_to,
                    ..ChannelPublishOptions::at(Urgency::Normal)
                },
            },
            Self::Mqtt { address, options } => PublishTo::Mqtt { address, options },
        }
    }
}

struct Case {
    name: &'static str,
    /// Narrows the app's policy before the case runs.
    narrow: fn(&mut AppPolicy),
    dest: Dest,
    payload: Payload,
    /// The refusal both entries give, as `{:?}` renders it.
    expect: String,
}

fn unchanged(_: &mut AppPolicy) {}

fn narrow_policy(f: &Fixture, narrow: fn(&mut AppPolicy)) {
    let mut apps = (*f.m.apps.load()).clone();
    narrow(apps.get_mut(APP).unwrap().policy_mut());
    f.m.apps.store(Arc::new(apps));
}

fn body(text: &str) -> Payload {
    Payload::Body(MessageBody::text(text))
}

fn cases(max_body: usize) -> Vec<Case> {
    let over_body = "x".repeat(max_body + 1);
    let over_client = CLIENT_CAP as usize + 1;
    vec![
        Case {
            name: "channel: malformed address",
            narrow: unchanged,
            dest: Dest::channel("brenn:bad name"),
            payload: body("hi"),
            expect: format!(
                "{:?}",
                PublishResult::MalformedAddress("brenn:bad name".into())
            ),
        },
        Case {
            name: "channel: no scheme",
            narrow: unchanged,
            dest: Dest::channel("light-status"),
            payload: body("hi"),
            expect: format!(
                "{:?}",
                PublishResult::MalformedAddress("light-status".into())
            ),
        },
        Case {
            name: "channel: unknown",
            narrow: unchanged,
            dest: Dest::channel("brenn:nowhere"),
            payload: body("hi"),
            expect: format!(
                "{:?}",
                PublishResult::UnknownChannel("brenn:nowhere".into())
            ),
        },
        Case {
            name: "channel: no publish grant",
            narrow: |p| {
                p.grants = GrantSet::default();
                p.grants.insert(AppCapability::MqttPublish);
            },
            dest: Dest::channel(STATUS),
            payload: body("hi"),
            expect: format!("{:?}", PublishResult::MissingSender),
        },
        Case {
            name: "channel: outside the publish ACL",
            narrow: |p| p.acls.brenn_publish = vec![ChannelMatcher::Exact("elsewhere".into())],
            dest: Dest::channel(STATUS),
            payload: body("hi"),
            expect: format!("{:?}", PublishResult::AclDenied(STATUS.into())),
        },
        Case {
            name: "channel: body over the cap",
            narrow: unchanged,
            dest: Dest::channel(STATUS),
            payload: Payload::Body(MessageBody::text(over_body.clone())),
            expect: format!(
                "{:?}",
                PublishResult::BodyTooLarge {
                    len: max_body + 1,
                    max: max_body
                }
            ),
        },
        Case {
            name: "channel: malformed reply_to",
            narrow: unchanged,
            dest: Dest::replying("nowhere"),
            payload: body("hi"),
            expect: format!("{:?}", PublishResult::MalformedAddress("nowhere".into())),
        },
        Case {
            name: "channel: reply_to outside visibility",
            narrow: |p| {
                p.acls.brenn_publish = vec![ChannelMatcher::Exact("light-status".into())];
                p.acls.brenn_subscribe = vec![];
            },
            dest: Dest::replying("brenn:elsewhere"),
            payload: body("hi"),
            expect: format!("{:?}", PublishResult::AclDenied("brenn:elsewhere".into())),
        },
        Case {
            name: "channel: unknown reply_to",
            narrow: unchanged,
            dest: Dest::replying("brenn:elsewhere"),
            payload: body("hi"),
            expect: format!(
                "{:?}",
                PublishResult::UnknownChannel("brenn:elsewhere".into())
            ),
        },
        Case {
            name: "mqtt: malformed address",
            narrow: unchanged,
            dest: Dest::mqtt("mqtt:home"),
            payload: body("on"),
            expect: format!("{:?}", PublishResult::MalformedAddress("mqtt:home".into())),
        },
        Case {
            name: "mqtt: no publish grant",
            narrow: |p| {
                p.grants = GrantSet::default();
                p.grants.insert(AppCapability::MessagingPublish);
            },
            dest: Dest::mqtt(ADDR),
            payload: body("on"),
            expect: format!("{:?}", PublishResult::MissingSender),
        },
        Case {
            name: "mqtt: outside the topic ACL",
            narrow: unchanged,
            dest: Dest::mqtt("mqtt:home:lights/kitchen/get"),
            payload: body("on"),
            expect: format!(
                "{:?}",
                PublishResult::AclDenied("mqtt:home:lights/kitchen/get".into())
            ),
        },
        Case {
            name: "mqtt: unknown client",
            narrow: unchanged,
            dest: Dest::mqtt("mqtt:loft:lights/kitchen/set"),
            payload: body("on"),
            expect: format!(
                "{:?}",
                PublishResult::UnknownChannel("mqtt:loft:lights/kitchen/set".into())
            ),
        },
        Case {
            name: "mqtt: reply topic on another client",
            narrow: unchanged,
            dest: Dest::Mqtt {
                address: ADDR,
                options: MqttPublishOptions {
                    reply_to: Some("mqtt:away:lights/replies/set".into()),
                    ..options()
                },
            },
            payload: body("on"),
            expect: format!(
                "{:?}",
                PublishResult::MqttRefused(MqttRefusal::ReplyTo {
                    address: "mqtt:away:lights/replies/set".into(),
                    why: ReplyToRefusal::OtherClient,
                })
            ),
        },
        Case {
            name: "mqtt: status_to outside the publish ACL",
            narrow: |p| p.acls.brenn_publish = vec![ChannelMatcher::Exact("elsewhere".into())],
            dest: Dest::Mqtt {
                address: ADDR,
                options: MqttPublishOptions {
                    status_to: Some(STATUS.into()),
                    ..options()
                },
            },
            payload: body("on"),
            expect: format!(
                "{:?}",
                PublishResult::MqttRefused(MqttRefusal::StatusTo {
                    address: STATUS.into(),
                    why: StatusToRefusal::AclDenied,
                })
            ),
        },
        Case {
            name: "mqtt: qos over 2",
            narrow: unchanged,
            dest: Dest::Mqtt {
                address: ADDR,
                options: MqttPublishOptions {
                    qos: 3,
                    ..options()
                },
            },
            payload: body("on"),
            expect: format!(
                "{:?}",
                PublishResult::MqttRefused(MqttRefusal::InvalidQos { qos: 3 })
            ),
        },
        Case {
            name: "mqtt: inline payload over the client's cap",
            narrow: unchanged,
            dest: Dest::mqtt(ADDR),
            payload: Payload::Inline(over_client),
            expect: format!(
                "{:?}",
                PublishResult::MqttRefused(MqttRefusal::PayloadOverClientCap {
                    len: over_client as u64,
                    cap: CLIENT_CAP,
                })
            ),
        },
    ]
}

/// `check_publish` for `dest` and `payload`, as the publish would read them.
fn check(f: &Fixture, dest: &Dest, payload: &Payload) -> Result<(), PublishResult> {
    let empty = MessageBody::text("");
    let (body, oversize_len) = match payload {
        Payload::Body(body) => (body, None),
        Payload::Inline(len) if *len > f.m.max_body_bytes() => (&empty, Some(*len as u64)),
        Payload::Inline(_) => panic!("an inline case is over the body cap"),
    };
    f.m.check_publish(
        APP,
        &PublishCheck {
            to: dest.to(),
            body,
            attachment_sizes: &[],
            oversize_len,
        },
    )
}

async fn publish(f: &Fixture, dest: &Dest, payload: &Payload) -> PublishResult {
    let payload = match payload {
        Payload::Body(body) => PublishPayload::Body(body.clone()),
        Payload::Inline(len) => f.m.payload_of_bytes(vec![b'x'; *len], None),
    };
    f.m.publish_request(ORIGIN, APP, PublishRequest::new(dest.to(), payload))
        .await
}

fn denied(f: &Fixture, refused: &PublishResult) -> u64 {
    refused
        .signal_kind()
        .map_or(0, |kind| f.m.publish_denied_count(&sender(), kind.as_str()))
}

/// Every validate-only refusal, through both entries: the same answer, nothing
/// spent by either, and one denied publish counted by each.
#[tokio::test]
async fn check_publish_answers_what_the_publish_answers() {
    let max_body = fixture().await.m.max_body_bytes();
    for case in cases(max_body) {
        let f = fixture().await;
        narrow_policy(&f, case.narrow);
        let name = case.name;

        let checked = match check(&f, &case.dest, &case.payload) {
            Ok(()) => panic!("{name}: check_publish admitted it"),
            Err(refused) => refused,
        };
        assert_eq!(format!("{checked:?}"), case.expect, "{name}: check_publish");
        f.assert_spent_nothing().await;
        let after_check = denied(&f, &checked);
        assert_eq!(
            after_check,
            u64::from(checked.signal_kind().is_some()),
            "{name}: a refused check counts as a denied publish"
        );

        let published = publish(&f, &case.dest, &case.payload).await;
        assert_eq!(format!("{published:?}"), case.expect, "{name}: publish");
        f.assert_spent_nothing().await;
        assert_eq!(
            denied(&f, &published),
            after_check * 2,
            "{name}: the publish counts its own denial"
        );
    }
}

/// An admitted check spends and writes nothing, and the publish it describes
/// then commits, for each destination.
#[tokio::test]
async fn an_admitted_check_spends_nothing() {
    let max_body = fixture().await.m.max_body_bytes();
    for (dest, payload) in [
        (Dest::channel(STATUS), body("hi")),
        (Dest::replying(STATUS), body("hi")),
        (Dest::mqtt(ADDR), body("on")),
        (Dest::mqtt(ADDR), Payload::Inline(max_body + 1)),
    ] {
        let f = fixture().await;
        check(&f, &dest, &payload).expect("admitted");
        f.assert_spent_nothing().await;
        let published = publish(&f, &dest, &payload).await;
        assert!(
            matches!(published, PublishResult::Ok { .. }),
            "{published:?}"
        );
    }
}

/// The MQTT payload's shape and length are read from the declared attachment
/// sizes: no blob needs to exist.
#[tokio::test]
async fn an_mqtt_check_reads_the_attachment_sizes() {
    let f = fixture().await;
    let opts = options();
    let empty = MessageBody::text("");
    let check = |body: &MessageBody, sizes: &[u64]| {
        f.m.check_publish(
            APP,
            &PublishCheck {
                to: PublishTo::Mqtt {
                    address: ADDR,
                    options: &opts,
                },
                body,
                attachment_sizes: sizes,
                oversize_len: None,
            },
        )
    };
    assert!(check(&empty, &[u64::from(CLIENT_CAP)]).is_ok());
    for (body, sizes) in [
        (&empty, &[1, 2][..]),
        (&MessageBody::text("beside"), &[3][..]),
    ] {
        let refused = check(body, sizes).expect_err("not one payload");
        assert!(
            matches!(
                refused,
                PublishResult::MqttRefused(MqttRefusal::PayloadShape)
            ),
            "{refused:?}"
        );
    }
    let refused = check(&empty, &[u64::from(CLIENT_CAP) + 1]).expect_err("over the cap");
    assert!(
        matches!(
            refused,
            PublishResult::MqttRefused(MqttRefusal::PayloadOverClientCap { .. })
        ),
        "{refused:?}"
    );
    f.assert_spent_nothing().await;
}

/// An oversize payload needs the blob store; with none it is refused at the
/// check as at the publish.
#[tokio::test]
async fn an_oversize_check_needs_the_blob_store() {
    let f = fixture_with(true, false).await;
    let payload = Payload::Inline(f.m.max_body_bytes() + 1);
    let dest = Dest::mqtt(ADDR);
    let checked = check(&f, &dest, &payload).expect_err("no blob store");
    assert!(
        matches!(
            checked,
            PublishResult::MqttRefused(MqttRefusal::NeedsBlobStore { .. })
        ),
        "{checked:?}"
    );
    let published = publish(&f, &dest, &payload).await;
    assert_eq!(format!("{published:?}"), format!("{checked:?}"));
    f.assert_spent_nothing().await;
}
