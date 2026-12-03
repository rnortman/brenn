//! A publish judged against its port's declared form: the parameters it gives
//! and the MQTT options it states, at their place in the check order, on a
//! wired and on an unwired port, and what the buffer then holds and charges.

use std::collections::BTreeSet;

use brenn_attach_proto::BatchEntry;
use brenn_envelope::{MqttLifetime, StatedMqttLifetime};

use super::*;

const WIRE: &str = "brenn:site.lamps.command";
const PLAIN_WIRE: &str = "brenn:site.lamps.plain";
const LOCAL: &str = "local:page/notes";
/// The principal the page was welcomed under.
const PRINCIPAL: &str = "surface:desk";

/// Typed, wired to [`WIRE`], declaring `room` and `lamp`.
const LAMP: &str = "lamp";
/// Untyped, wired to [`LOCAL`], declaring `room`.
const NOTE: &str = "note";
/// Untyped, wired to [`PLAIN_WIRE`], declaring nothing.
const PLAIN: &str = "plain";
/// Typed and declaring `room`, left unwired.
const SPARE: &str = "spare";

fn spec(channel: &str) -> OutputSpec {
    OutputSpec {
        channel: channel.to_string(),
        default_urgency: Urgency::Normal,
        non_text: false,
    }
}

fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| name.to_string()).collect()
}

fn forms() -> Arc<DeclaredOutPorts> {
    let declared: DeclaredOutPorts = [LAMP, NOTE, PLAIN, SPARE]
        .into_iter()
        .map(str::to_string)
        .collect();
    Arc::new(declared.with_forms(
        [
            (LAMP.to_string(), names(&["lamp", "room"])),
            (NOTE.to_string(), names(&["room"])),
            (SPARE.to_string(), names(&["room"])),
        ],
        [(LAMP.to_string(), None), (SPARE.to_string(), None)],
    ))
}

fn buffer_capped(max_body_bytes: u64) -> PublishBuffer {
    let bound = [(LAMP, WIRE), (NOTE, LOCAL), (PLAIN, PLAIN_WIRE)];
    PublishBuffer::new(
        "panel",
        Some(PRINCIPAL),
        bound
            .iter()
            .map(|(port, channel)| (port.to_string(), spec(channel)))
            .collect(),
        forms(),
        bound
            .iter()
            .map(|(port, _)| (port.to_string(), 1_000_000))
            .collect(),
        max_body_bytes,
        HashMap::new(),
    )
}

fn buffer() -> PublishBuffer {
    buffer_capped(4_096)
}

fn id(n: u128) -> PublishedId {
    PublishedId {
        seed: Uuid::from_u128(n),
        id: Uuid::from_u128(n << 64),
    }
}

fn given(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

/// What `publish-parameterized` gives.
fn parameterized(pairs: &[(&str, &str)]) -> PortPublishMembers {
    PortPublishMembers {
        parameters: Some(given(pairs)),
        options: None,
        id: Some(id(1)),
    }
}

/// What `mqtt-port.publish` gives.
fn typed(pairs: &[(&str, &str)], options: StatedMqttPortOptions) -> PortPublishMembers {
    PortPublishMembers {
        options: Some(options),
        ..parameterized(pairs)
    }
}

fn qos(qos: u8) -> StatedMqttPortOptions {
    StatedMqttPortOptions {
        qos: Some(qos),
        ..StatedMqttPortOptions::default()
    }
}

const ROOM_AND_LAMP: &[(&str, &str)] = &[("room", "kitchen"), ("lamp", "l1")];

type Answer = Result<Result<(), BlobsPublishFault>, UnknownHandle>;

fn publish_with(
    buf: &mut PublishBuffer,
    grants: GrantVerdict,
    port: &str,
    body: GuestBody,
    members: PortPublishMembers,
) -> Answer {
    buf.publish_attached(
        &BlobScope::empty(),
        grants,
        None,
        port,
        body,
        &[],
        None,
        None,
        members,
    )
}

fn publish(buf: &mut PublishBuffer, port: &str, members: PortPublishMembers) -> Answer {
    publish_with(
        buf,
        GrantVerdict::Held,
        port,
        GuestBody::Text("on".to_string()),
        members,
    )
}

fn refused(error: BlobsPublishError) -> Answer {
    Ok(Err(PortFault::Refused(error)))
}

/// The diagnostic of a contradiction, or a failure naming what came instead.
fn contradiction(answer: Answer) -> String {
    match answer {
        Ok(Err(PortFault::Contradiction(diagnostic))) => diagnostic,
        other => panic!("expected a contradiction, got {other:?}"),
    }
}

#[test]
fn a_parameterized_publish_buffers_its_parameters_and_its_id() {
    let mut buf = buffer();
    assert_eq!(
        publish(&mut buf, LAMP, parameterized(ROOM_AND_LAMP)),
        Ok(Ok(()))
    );
    assert_eq!(publish(&mut buf, PLAIN, parameterized(&[])), Ok(Ok(())));
    let flushed = buf.take().publishes;
    assert_eq!(
        flushed[0].parameters,
        PublishParameters::from([
            ("lamp".to_string(), "l1".to_string()),
            ("room".to_string(), "kitchen".to_string()),
        ])
    );
    assert_eq!(flushed[0].id, Some(id(1)));
    assert_eq!(flushed[0].mqtt, None);
    assert!(
        flushed[1].parameters.is_empty(),
        "a port declaring none takes an empty list"
    );
    assert_eq!(flushed[1].id, Some(id(1)));
}

#[test]
fn a_generic_publish_buffers_no_member() {
    let mut buf = buffer();
    assert_eq!(
        publish(&mut buf, PLAIN, PortPublishMembers::default()),
        Ok(Ok(()))
    );
    let flushed = buf.take().publishes;
    assert!(flushed[0].parameters.is_empty());
    assert_eq!((flushed[0].mqtt, flushed[0].id), (None, None));
}

#[test]
fn a_typed_publish_buffers_the_options_it_stated() {
    let mut buf = buffer();
    let stated = StatedMqttPortOptions {
        qos: Some(1),
        retain: Some(true),
        lifetime: Some(StatedMqttLifetime::Seconds(90)),
    };
    assert_eq!(
        publish(&mut buf, LAMP, typed(ROOM_AND_LAMP, stated)),
        Ok(Ok(()))
    );
    let flushed = buf.take().publishes;
    assert_eq!(
        flushed[0].mqtt,
        Some(MqttPortOptions {
            qos: Some(1),
            retain: Some(true),
            lifetime: Some(MqttLifetime::Seconds(90u32.try_into().unwrap())),
        })
    );
}

#[test]
fn a_typed_publish_stating_nothing_buffers_what_a_parameterized_one_does() {
    let mut typed_buf = buffer();
    let mut parameterized_buf = buffer();
    assert_eq!(
        publish(
            &mut typed_buf,
            LAMP,
            typed(ROOM_AND_LAMP, StatedMqttPortOptions::default())
        ),
        Ok(Ok(()))
    );
    assert_eq!(
        publish(&mut parameterized_buf, LAMP, parameterized(ROOM_AND_LAMP)),
        Ok(Ok(()))
    );
    assert_eq!(
        typed_buf.take().publishes,
        parameterized_buf.take().publishes
    );
}

#[test]
fn stated_options_on_a_port_not_typed_trap_before_the_parameters_are_read() {
    for port in [NOTE, PLAIN] {
        let mut buf = buffer();
        let diagnostic = contradiction(publish(
            &mut buf,
            port,
            typed(&[("floor", "1")], StatedMqttPortOptions::default()),
        ));
        assert_eq!(
            diagnostic,
            format!(
                "named port \"{port}\" to `mqtt-port.publish`, which its specification does \
                 not declare `on mqtt`"
            )
        );
        assert_eq!(buf.len(), 0);
    }
}

#[test]
fn each_parameter_contradiction_traps_on_a_wired_and_an_unwired_port() {
    for port in [LAMP, SPARE] {
        let declared = if port == LAMP {
            r#"{"lamp", "room"}"#
        } else {
            r#"{"room"}"#
        };
        let mut buf = buffer();
        assert_eq!(
            contradiction(publish(&mut buf, port, PortPublishMembers::default())),
            format!(
                "published on port \"{port}\" without parameters; its specification declares \
                 {declared}, which only `publish-parameterized` and `mqtt-port.publish` give"
            )
        );
        assert_eq!(
            contradiction(publish(
                &mut buf,
                port,
                parameterized(&[("room", "k"), ("floor", "1")])
            )),
            format!(
                "publish on port \"{port}\" gave parameter \"floor\" that it does not declare; \
                 the port declares {declared}"
            )
        );
        assert_eq!(
            contradiction(publish(
                &mut buf,
                port,
                parameterized(&[("room", "k"), ("room", "k")])
            )),
            format!(
                "publish on port \"{port}\" gave parameter \"room\" more than once; the port \
                 declares {declared}"
            )
        );
        if port == LAMP {
            assert_eq!(
                contradiction(publish(&mut buf, port, parameterized(&[("room", "k")]))),
                "publish on port \"lamp\" gave no value for its declared parameters [\"lamp\"]"
            );
        }
        assert_eq!(buf.len(), 0, "{port}");
        assert_eq!(buf.dropped(), 0, "{port}: a trap drops nothing");
    }
}

#[test]
fn parameters_on_a_port_declaring_none_trap() {
    let mut buf = buffer();
    assert_eq!(
        contradiction(publish(&mut buf, PLAIN, parameterized(&[("room", "k")]))),
        "publish on port \"plain\" gave parameter \"room\" that it does not declare; the port \
         declares {}"
    );
}

#[test]
fn a_guest_supplied_parameter_name_is_capped_and_escaped_in_the_diagnostic() {
    let mut buf = buffer();
    let hostile = format!("\u{1b}[31m{}", "x".repeat(MAX_PORT_NAME_REPORT_BYTES * 2));
    let diagnostic = contradiction(publish(
        &mut buf,
        NOTE,
        PortPublishMembers {
            parameters: Some(vec![(hostile, "v".to_string())]),
            options: None,
            id: Some(id(1)),
        },
    ));
    assert!(!diagnostic.contains('\u{1b}'), "the escape is not literal");
    assert!(
        diagnostic.len() < MAX_PORT_NAME_REPORT_BYTES * 2,
        "{}",
        diagnostic.len()
    );
}

#[test]
fn a_value_outside_the_grammar_is_invalid_parameter_on_a_wired_and_an_unwired_port() {
    for port in [NOTE, SPARE] {
        let mut buf = buffer();
        assert_eq!(
            publish(&mut buf, port, parameterized(&[("room", "a/b")])),
            refused(BlobsPublishError::InvalidParameter(
                "parameter `room` contains `/`, `+` or `#`".to_string()
            )),
            "{port}"
        );
        assert_eq!(
            publish(&mut buf, port, parameterized(&[("room", "$SYS")])),
            refused(BlobsPublishError::InvalidParameter(
                "parameter `room` begins with `$`".to_string()
            )),
            "{port}"
        );
        assert_eq!(buf.len(), 0);
        assert_eq!(buf.dropped(), 0, "{port}: a refusal drops nothing");
    }
}

#[test]
fn the_names_are_judged_before_the_values() {
    let mut buf = buffer();
    contradiction(publish(
        &mut buf,
        LAMP,
        parameterized(&[("room", "a/b"), ("floor", "1")]),
    ));
}

#[test]
fn an_option_out_of_range_is_invalid_option_on_a_wired_and_an_unwired_port() {
    let zero_lifetime = StatedMqttPortOptions {
        lifetime: Some(StatedMqttLifetime::Seconds(0)),
        ..StatedMqttPortOptions::default()
    };
    for (port, pairs) in [(LAMP, ROOM_AND_LAMP), (SPARE, &[("room", "k")][..])] {
        let mut buf = buffer();
        assert_eq!(
            publish(&mut buf, port, typed(pairs, qos(3))),
            refused(BlobsPublishError::InvalidOption(
                "qos 3 is not 0, 1 or 2".to_string()
            )),
            "{port}"
        );
        assert_eq!(
            publish(&mut buf, port, typed(pairs, zero_lifetime)),
            refused(BlobsPublishError::InvalidOption(
                "lifetime of zero seconds".to_string()
            )),
            "{port}"
        );
        assert_eq!(buf.len(), 0);
        assert_eq!(buf.dropped(), 0);
    }
}

#[test]
fn the_values_are_judged_before_the_options() {
    let mut buf = buffer();
    assert_eq!(
        publish(
            &mut buf,
            LAMP,
            typed(&[("room", "a/b"), ("lamp", "l1")], qos(3))
        ),
        refused(BlobsPublishError::InvalidParameter(
            "parameter `room` contains `/`, `+` or `#`".to_string()
        ))
    );
}

#[test]
fn a_declared_unwired_port_drops_a_publish_whose_members_pass() {
    let mut buf = buffer();
    assert_eq!(
        publish(&mut buf, SPARE, typed(&[("room", "k")], qos(2))),
        Ok(Ok(()))
    );
    assert_eq!(buf.dropped(), 1);
    assert_eq!(buf.len(), 0);
}

#[test]
fn the_grant_and_the_port_are_judged_before_the_members() {
    let mut buf = buffer();
    assert_eq!(
        publish_with(
            &mut buf,
            GrantVerdict::Missing,
            NOTE,
            GuestBody::Text("on".to_string()),
            parameterized(&[("floor", "1")]),
        ),
        refused(BlobsPublishError::Plain(PublishError::NotPermitted))
    );
    assert_eq!(
        publish(&mut buf, "ghost", typed(&[("floor", "1")], qos(3))),
        Ok(Err(PortFault::Undeclared("\"ghost\"".to_string())))
    );
}

#[test]
fn the_members_are_judged_before_the_body() {
    let malformed = || GuestBody::Parts {
        content_type: None,
        bytes: vec![0xff],
    };
    let mut buf = buffer();
    contradiction(publish_with(
        &mut buf,
        GrantVerdict::Held,
        NOTE,
        malformed(),
        PortPublishMembers::default(),
    ));
    assert_eq!(
        publish_with(
            &mut buf,
            GrantVerdict::Held,
            NOTE,
            malformed(),
            parameterized(&[("room", "")]),
        ),
        refused(BlobsPublishError::InvalidParameter(
            "parameter `room` is empty".to_string()
        ))
    );
}

#[test]
fn a_contradiction_through_the_ports_entry_points_is_the_same_trap() {
    let mut buf = buffer();
    let Err(PortFault::Contradiction(diagnostic)) =
        buf.publish(NOTE, GuestBody::Text("hi".to_string()))
    else {
        panic!("a parameterless publish on a parameterized port traps");
    };
    assert!(diagnostic.starts_with("published on port \"note\" without parameters"));
    assert!(matches!(
        buf.publish_deferred(SPARE, GuestBody::Text("hi".to_string()), 60_000),
        Err(PortFault::Contradiction(_))
    ));
}

#[test]
#[should_panic(expected = "are no call's")]
fn members_no_call_gives_are_a_kernel_bug() {
    let mut buf = buffer();
    let _ = publish(
        &mut buf,
        NOTE,
        PortPublishMembers {
            parameters: Some(given(&[("room", "k")])),
            options: None,
            id: None,
        },
    );
}

/// The running charge counts the parameters exactly as the codec charges the
/// batch the flush composes.
#[test]
fn the_running_charge_counts_parameters_as_the_codec_does() {
    let mut buf = buffer();
    assert_eq!(
        publish(&mut buf, LAMP, typed(ROOM_AND_LAMP, qos(1))),
        Ok(Ok(()))
    );
    assert_eq!(
        publish(&mut buf, NOTE, parameterized(&[("room", "k")])),
        Ok(Ok(()))
    );
    assert_eq!(publish(&mut buf, PLAIN, parameterized(&[])), Ok(Ok(())));
    let charge = buf.batch_charge();
    let entries: Vec<BatchEntry> = buf
        .take()
        .publishes
        .into_iter()
        .filter(|p| channel_is_transportable(&p.channel))
        .map(|p| {
            let mut entry = BatchEntry::new(p.channel, p.body, p.urgency).parameters(p.parameters);
            if let Some(mqtt) = p.mqtt {
                entry = entry.mqtt(mqtt);
            }
            match p.id {
                Some(id) => entry.id_seed(id.seed),
                None => entry,
            }
        })
        .collect();
    assert_eq!(entries.len(), 2);
    assert_eq!(
        charge,
        Codec::negotiated(SURFACE_ATTACH_VERSION).batch_charged_bytes(&entries, &[])
    );
}

/// Parameters a body alone would fit beside overrun the batch budget, and
/// the publish is refused at the call.
#[test]
fn parameters_spend_the_batch_budget() {
    let parameters = PublishParameters::from([
        ("lamp".to_string(), "l".repeat(100)),
        ("room".to_string(), "r".repeat(100)),
    ]);
    let body = "x".repeat(64);
    let without = wire_charge(WIRE, Some(&MessageBody::text(body.clone())));
    let with = without + parameters_charge(&parameters);
    assert!(with > without);

    let mut buf = buffer_capped(with as u64 - 1);
    let members = parameterized(&[("room", &"r".repeat(100)), ("lamp", &"l".repeat(100))]);
    assert_eq!(
        publish_with(
            &mut buf,
            GrantVerdict::Held,
            LAMP,
            GuestBody::Text(body.clone()),
            members.clone()
        ),
        refused(BlobsPublishError::Plain(PublishError::QuotaExceeded))
    );
    let mut buf = buffer_capped(with as u64);
    assert_eq!(
        publish_with(
            &mut buf,
            GrantVerdict::Held,
            LAMP,
            GuestBody::Text(body),
            members
        ),
        Ok(Ok(()))
    );
}

/// The id a publish answers is the one the server derives from the page's
/// principal, the instance as attribution, and the seed the call minted; the
/// buffered entry carries that id and that seed.
#[test]
fn the_answered_id_is_the_derivation_of_principal_instance_and_seed() {
    let mut buf = buffer();
    let seed = Uuid::from_u128(0x1234_5678);
    let minted = buf.published_id(seed);
    assert_eq!(
        minted,
        PublishedId {
            seed,
            id: brenn_attach_proto::publisher_message_id(PRINCIPAL, Some("panel"), seed),
        }
    );
    assert_eq!(minted.id.get_version_num(), 5);
    let answer = publish(
        &mut buf,
        LAMP,
        PortPublishMembers {
            parameters: Some(given(&[("room", "hall"), ("lamp", "desk")])),
            options: None,
            id: Some(minted),
        },
    );
    assert_eq!(answer, Ok(Ok(())));
    assert_eq!(buf.entries[0].id, Some(minted));
}

/// Another seed, another id; the same seed, the same id.
#[test]
fn the_answered_id_follows_the_seed() {
    let buf = buffer();
    let one = buf.published_id(Uuid::from_u128(1));
    assert_eq!(one, buf.published_id(Uuid::from_u128(1)));
    assert_ne!(one.id, buf.published_id(Uuid::from_u128(2)).id);
}

#[test]
#[should_panic(expected = "with no principal")]
fn minting_an_id_on_a_page_with_no_principal_is_a_kernel_bug() {
    let buf = PublishBuffer::new(
        "panel",
        None,
        HashMap::new(),
        forms(),
        HashMap::new(),
        4_096,
        HashMap::new(),
    );
    buf.published_id(Uuid::from_u128(1));
}
