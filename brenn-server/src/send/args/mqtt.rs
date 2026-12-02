//! The arguments of a send to an MQTT topic, as `MqttSend`, `brenn-tool send`
//! and an automation's `mqtt_publish` action take them. This module is the one
//! reader of [`KEYS`] but `to` in a tool's input; `to` is read by
//! [`super::to`]. Each `Err` is the text the caller answers with.

use std::num::NonZeroU32;

use brenn_lib::mqtt::MqttLifetime;
use brenn_lib::mqtt::address::MqttAddress;
use brenn_mqtt::payload::{OutboundArg, OutboundPayload, decode_outbound};
use chrono::{DateTime, Utc};

use crate::messaging_intercept;

/// Every argument name an MQTT publish takes.
pub(crate) const KEYS: [&str; 11] = [
    "to",
    "body",
    "body_base64",
    "content_type",
    "attachment",
    "qos",
    "retain",
    "lifetime_s",
    "status_to",
    "reply_to",
    "deliver_after",
];

/// How `lifetime_s` is given, for every rejection of it.
const LIFETIME_FORMS: &str =
    "give a whole number of seconds from 1 to 4294967295, or the string \"forever\"";

/// One MQTT publish's arguments, parsed.
#[derive(Debug)]
pub(crate) struct MqttPublishArgs<'a> {
    pub(crate) address: MqttAddress,
    pub(crate) payload: ArgPayload<'a>,
    pub(crate) qos: u8,
    pub(crate) retain: bool,
    pub(crate) lifetime: MqttLifetime,
    pub(crate) status_to: Option<String>,
    /// The reply address as given; the admission judges it.
    pub(crate) reply_to: Option<String>,
    /// The release time, in `BrennSend`'s forms; the publish decides whether
    /// it parks.
    pub(crate) deliver_after: Option<DateTime<Utc>>,
}

/// The payload as the arguments give it.
#[derive(Debug)]
pub(crate) enum ArgPayload<'a> {
    /// `body` or `body_base64`, decoded, with the `content_type` given.
    Inline(OutboundPayload),
    /// An `attachment` reference, not yet admitted.
    Attachment { message_id: &'a str, name: &'a str },
    /// The one file of a `brenn-tool send`, whose bytes follow the go-ahead.
    File,
}

/// Every argument of an MQTT publish to `address`, the topic its `to` names,
/// in this order: the payload, `qos`, `retain`, `lifetime_s`, `status_to`,
/// `reply_to`, `deliver_after`. The first refusal is returned.
pub(crate) fn parse(
    address: MqttAddress,
    args: &serde_json::Value,
) -> Result<MqttPublishArgs<'_>, String> {
    parse_with(address, args, payload)
}

/// [`parse`] for a `brenn-tool send`, whose one file is the payload: none of
/// `body`, `body_base64`, `attachment` and `content_type` is taken.
pub(crate) fn parse_file(
    address: MqttAddress,
    args: &serde_json::Value,
) -> Result<MqttPublishArgs<'_>, String> {
    parse_with(address, args, file_payload)
}

fn parse_with<'a>(
    address: MqttAddress,
    args: &'a serde_json::Value,
    payload: fn(&'a serde_json::Value) -> Result<ArgPayload<'a>, String>,
) -> Result<MqttPublishArgs<'a>, String> {
    let payload = payload(args)?;
    let qos = match args.get("qos") {
        None => 1,
        Some(v) => match v.as_u64().and_then(|n| u8::try_from(n).ok()) {
            Some(qos) if qos <= 2 => qos,
            _ => return Err("invalid `qos`: must be 0, 1, or 2".to_string()),
        },
    };
    let retain = match args.get("retain") {
        None => false,
        Some(serde_json::Value::Bool(b)) => *b,
        Some(_) => return Err("invalid `retain`: must be true or false".to_string()),
    };
    let lifetime = lifetime(args)?;
    let status_to = optional_address(args, "status_to", "a `brenn:<channel>`")?;
    let reply_to = optional_address(args, "reply_to", "an `mqtt:<client>:<topic>`")?;
    let deliver_after = messaging_intercept::parse_optional_rfc3339(args.get("deliver_after"))
        .map_err(|e| format!("invalid `deliver_after` argument: {e}"))?;
    Ok(MqttPublishArgs {
        address,
        payload,
        qos,
        retain,
        lifetime,
        status_to,
        reply_to,
        deliver_after,
    })
}

/// The address argument `key`: absent, or a non-empty string. `form` names the
/// address form in the refusal.
fn optional_address(
    args: &serde_json::Value,
    key: &str,
    form: &str,
) -> Result<Option<String>, String> {
    match args.get(key) {
        None => Ok(None),
        Some(serde_json::Value::String(s)) if !s.is_empty() => Ok(Some(s.clone())),
        Some(_) => Err(format!(
            "invalid `{key}` argument: give {form} address as a string"
        )),
    }
}

/// The one payload argument of `body`, `body_base64` and `attachment`, with
/// `content_type`.
fn payload(args: &serde_json::Value) -> Result<ArgPayload<'_>, String> {
    let content_type = args.get("content_type");
    match (
        args.get("body"),
        args.get("body_base64"),
        args.get("attachment"),
    ) {
        (Some(body), None, None) => decode_outbound(OutboundArg::Body(body), content_type)
            .map(ArgPayload::Inline)
            .map_err(|e| e.to_string()),
        (None, Some(b64), None) => decode_outbound(OutboundArg::Base64(b64), content_type)
            .map(ArgPayload::Inline)
            .map_err(|e| e.to_string()),
        (None, None, Some(reference)) => {
            if content_type.is_some() {
                return Err(
                    "`content_type` is given with `attachment`: an attachment publishes its \
                     own recorded content type; drop `content_type`"
                        .to_string(),
                );
            }
            let Some((message_id, name)) = messaging_intercept::attachment_reference(reference)
            else {
                return Err(format!(
                    "`attachment` must be {}",
                    messaging_intercept::ATTACHMENT_REFERENCE_SHAPE
                ));
            };
            Ok(ArgPayload::Attachment { message_id, name })
        }
        (None, None, None) => Err(
            "missing payload: give exactly one of `body`, `body_base64` and `attachment`"
                .to_string(),
        ),
        _ => Err(
            "more than one payload argument is given: give exactly one of `body`, \
                  `body_base64` and `attachment`"
                .to_string(),
        ),
    }
}

/// The payload of a send whose file is the payload: a refusal of each
/// payload argument given beside it.
fn file_payload(args: &serde_json::Value) -> Result<ArgPayload<'_>, String> {
    for key in ["body", "body_base64", "attachment"] {
        if args.get(key).is_some() {
            return Err(format!(
                "`{key}` is given with a file: a file sent to an MQTT topic is the whole \
                 payload; drop `{key}`"
            ));
        }
    }
    if args.get("content_type").is_some() {
        return Err(
            "`content_type` is given with a file: a file publishes the content type it is \
             declared with (`--file-type`); drop `content_type`"
                .to_string(),
        );
    }
    Ok(ArgPayload::File)
}

/// The required `lifetime_s` argument: whole seconds from 1 to `u32::MAX`, or
/// `"forever"`. The `Err` text names both forms.
fn lifetime(args: &serde_json::Value) -> Result<MqttLifetime, String> {
    let Some(value) = args.get("lifetime_s") else {
        return Err(format!("missing `lifetime_s` argument: {LIFETIME_FORMS}"));
    };
    let lifetime = match value {
        serde_json::Value::String(s) if s == "forever" => Some(MqttLifetime::Forever),
        serde_json::Value::Number(n) => n
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .and_then(NonZeroU32::new)
            .map(MqttLifetime::Seconds),
        _ => None,
    };
    lifetime.ok_or_else(|| format!("invalid `lifetime_s` argument: {LIFETIME_FORMS}"))
}

#[cfg(test)]
mod tests {
    use brenn_lib::mqtt::address::parse_topic_name;
    use serde_json::json;

    use super::*;

    /// The address `input`'s `to` names, as a caller reads it ahead of
    /// [`parse`].
    fn address(input: &serde_json::Value) -> MqttAddress {
        parse_topic_name(super::super::to(input).unwrap()).unwrap()
    }

    /// A complete argument set on `mqtt:home:cmd/light` with `fields` laid over
    /// it; a `null` field removes the key.
    fn args(fields: serde_json::Value) -> serde_json::Value {
        let mut v = json!({ "to": "mqtt:home:cmd/light", "body": "on", "lifetime_s": 60 });
        for (k, field) in fields.as_object().unwrap() {
            if field.is_null() {
                v.as_object_mut().unwrap().remove(k);
            } else {
                v[k] = field.clone();
            }
        }
        v
    }

    fn read(input: &serde_json::Value) -> Result<MqttPublishArgs<'_>, String> {
        parse(address(input), input)
    }

    fn refusal(fields: serde_json::Value) -> String {
        read(&args(fields)).expect_err("refused")
    }

    #[test]
    fn defaults_are_qos_1_unretained_with_no_status_to() {
        let input = args(json!({}));
        let parsed = read(&input).unwrap();
        assert_eq!(
            (
                parsed.address.client.as_str(),
                parsed.address.topic.as_str()
            ),
            ("home", "cmd/light")
        );
        assert_eq!((parsed.qos, parsed.retain), (1, false));
        assert_eq!(
            parsed.lifetime,
            MqttLifetime::Seconds(NonZeroU32::new(60).unwrap())
        );
        assert_eq!(parsed.status_to, None);
        assert_eq!(parsed.reply_to, None);
        assert_eq!(parsed.deliver_after, None);
        let ArgPayload::Inline(p) = parsed.payload else {
            panic!("inline payload expected");
        };
        assert_eq!((p.bytes.as_slice(), p.content_type), (&b"on"[..], None));
    }

    #[test]
    fn each_payload_form_parses() {
        let cases: [(serde_json::Value, &[u8], Option<&str>); 6] = [
            (json!({ "body": "on" }), b"on", None),
            (json!({ "body": 42 }), b"42", None),
            (json!({ "body": true }), b"true", None),
            (
                json!({ "body": { "state": "ON" }, "content_type": "application/json" }),
                br#"{"state":"ON"}"#,
                Some("application/json"),
            ),
            (json!({ "body": [1, 2] }), b"[1,2]", None),
            (
                json!({ "body": null, "body_base64": "/wA=" }),
                &[0xff, 0x00],
                None,
            ),
        ];
        for (fields, bytes, content_type) in cases {
            let ArgPayload::Inline(p) = read(&args(fields.clone())).unwrap().payload else {
                panic!("{fields}: inline payload expected");
            };
            assert_eq!(p.bytes, bytes, "{fields}");
            assert_eq!(p.content_type.as_deref(), content_type, "{fields}");
        }
        let reference =
            json!({ "body": null, "attachment": { "message_id": "m-1", "name": "a.bin" } });
        match read(&args(reference.clone())) {
            Ok(MqttPublishArgs {
                payload: ArgPayload::Attachment { message_id, name },
                ..
            }) => assert_eq!((message_id, name), ("m-1", "a.bin")),
            other => panic!("{reference}: {other:?}"),
        }
    }

    #[test]
    fn payload_shape_errors_keep_their_texts() {
        assert_eq!(
            refusal(json!({ "body": null })),
            "missing payload: give exactly one of `body`, `body_base64` and `attachment`"
        );
        assert_eq!(
            refusal(json!({ "body_base64": "AA==" })),
            "more than one payload argument is given: give exactly one of `body`, \
             `body_base64` and `attachment`"
        );
        assert_eq!(
            refusal(json!({
                "body": null,
                "attachment": { "message_id": "m-1", "name": "a.bin" },
                "content_type": "text/plain",
            })),
            "`content_type` is given with `attachment`: an attachment publishes its own \
             recorded content type; drop `content_type`"
        );
        assert!(
            refusal(json!({ "body": null, "attachment": 3 })).starts_with("`attachment` must be "),
        );
        let mut null_body = args(json!({}));
        null_body["body"] = serde_json::Value::Null;
        assert_eq!(
            read(&null_body).expect_err("refused"),
            "`body` is null: an argument that is not used is left out, not given as null. To \
             publish the text `null`, give its base64, `bnVsbA==`, in `body_base64`"
        );
        null_body["body_base64"] = json!("AA==");
        assert_eq!(
            read(&null_body).expect_err("refused"),
            "more than one payload argument is given: give exactly one of `body`, \
             `body_base64` and `attachment`"
        );
        let bad_base64 = refusal(json!({ "body": null, "body_base64": "!!" }));
        assert!(
            bad_base64.starts_with("invalid `body_base64` argument: "),
            "{bad_base64}"
        );
        assert_eq!(
            refusal(json!({ "content_type": 5 })),
            "invalid `content_type` argument: must be a string"
        );
    }

    #[test]
    fn qos_retain_lifetime_and_status_to() {
        let input = args(json!({
            "qos": 2,
            "retain": true,
            "lifetime_s": "forever",
            "status_to": "brenn:light-status",
        }));
        let parsed = read(&input).unwrap();
        assert_eq!((parsed.qos, parsed.retain), (2, true));
        assert_eq!(parsed.lifetime, MqttLifetime::Forever);
        assert_eq!(parsed.status_to.as_deref(), Some("brenn:light-status"));

        for qos in [json!(3), json!(258), json!(-1), json!("1")] {
            assert_eq!(
                refusal(json!({ "qos": qos })),
                "invalid `qos`: must be 0, 1, or 2"
            );
        }
        for retain in [json!("true"), json!(1), json!({})] {
            assert_eq!(
                refusal(json!({ "retain": retain })),
                "invalid `retain`: must be true or false"
            );
        }
        assert_eq!(
            refusal(json!({ "lifetime_s": null })),
            "missing `lifetime_s` argument: give a whole number of seconds from 1 to \
             4294967295, or the string \"forever\""
        );
        for lifetime in [json!(0), json!(1.5), json!(4_294_967_296_u64), json!("60")] {
            assert_eq!(
                refusal(json!({ "lifetime_s": lifetime })),
                "invalid `lifetime_s` argument: give a whole number of seconds from 1 to \
                 4294967295, or the string \"forever\""
            );
        }
        for status_to in [json!(""), json!(7)] {
            assert_eq!(
                refusal(json!({ "status_to": status_to })),
                "invalid `status_to` argument: give a `brenn:<channel>` address as a string"
            );
        }
    }

    /// `reply_to` is read as a non-empty string and judged by the admission,
    /// not here: a wildcard or another client's address parses.
    #[test]
    fn reply_to_is_a_non_empty_string() {
        for given in ["mqtt:home:cmd/light/result", "mqtt:away:x/#"] {
            let input = args(json!({ "reply_to": given }));
            assert_eq!(read(&input).unwrap().reply_to.as_deref(), Some(given));
        }
        for reply_to in [json!(""), json!(7), json!({ "topic": "x" })] {
            assert_eq!(
                refusal(json!({ "reply_to": reply_to })),
                "invalid `reply_to` argument: give an `mqtt:<client>:<topic>` address as a string"
            );
        }
        assert_eq!(
            refusal(json!({ "status_to": 7, "reply_to": 7 })),
            "invalid `status_to` argument: give a `brenn:<channel>` address as a string",
            "`status_to` is read before `reply_to`"
        );
    }

    /// `deliver_after` takes `BrennSend`'s forms: absent, `null` or `""` is
    /// none, an RFC 3339 string is the time, anything else is refused.
    #[test]
    fn deliver_after_takes_the_rfc3339_forms() {
        let input = args(json!({ "deliver_after": "2030-01-02T03:04:05Z" }));
        assert_eq!(
            read(&input).unwrap().deliver_after,
            Some(
                DateTime::parse_from_rfc3339("2030-01-02T03:04:05Z")
                    .unwrap()
                    .with_timezone(&Utc)
            )
        );
        for none in [json!(""), json!(null)] {
            let mut input = args(json!({}));
            input["deliver_after"] = none.clone();
            assert_eq!(read(&input).unwrap().deliver_after, None, "{none}");
        }
        for bad in [json!("tomorrow"), json!(7), json!({})] {
            let err = refusal(json!({ "deliver_after": bad }));
            assert!(
                err.starts_with("invalid `deliver_after` argument: "),
                "{bad}: {err}"
            );
        }
        assert_eq!(
            refusal(json!({ "reply_to": 7, "deliver_after": 7 })),
            "invalid `reply_to` argument: give an `mqtt:<client>:<topic>` address as a string",
            "`reply_to` is read before `deliver_after`"
        );
    }

    /// A file is the payload: every other payload argument is refused beside
    /// it, by name, and the options read as for any MQTT publish.
    #[test]
    fn a_file_send_takes_no_other_payload_argument() {
        let file = |fields: serde_json::Value| {
            let mut input = args(json!({ "body": null }));
            for (k, field) in fields.as_object().unwrap() {
                if field.is_null() {
                    input.as_object_mut().unwrap().remove(k);
                } else {
                    input[k] = field.clone();
                }
            }
            input
        };
        let input = file(json!({ "qos": 0, "deliver_after": "2030-01-02T03:04:05Z" }));
        let parsed = parse_file(address(&input), &input).unwrap();
        assert!(matches!(parsed.payload, ArgPayload::File));
        assert_eq!(parsed.qos, 0);
        assert!(parsed.deliver_after.is_some());
        for key in ["body", "body_base64", "attachment"] {
            assert_eq!(
                {
                    let input = file(json!({ key: "x" }));
                    parse_file(address(&input), &input).unwrap_err()
                },
                format!(
                    "`{key}` is given with a file: a file sent to an MQTT topic is the whole \
                     payload; drop `{key}`"
                )
            );
        }
        assert_eq!(
            {
                let input = file(json!({ "content_type": "image/png" }));
                parse_file(address(&input), &input).unwrap_err()
            },
            "`content_type` is given with a file: a file publishes the content type it is \
             declared with (`--file-type`); drop `content_type`"
        );
        assert_eq!(
            {
                let input = file(json!({ "lifetime_s": null }));
                parse_file(address(&input), &input).unwrap_err()
            },
            "missing `lifetime_s` argument: give a whole number of seconds from 1 to \
             4294967295, or the string \"forever\""
        );
    }
}
