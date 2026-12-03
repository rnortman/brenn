//! v7: the three entry members byte for byte, each alone and all together;
//! v6's bytes for every frame that carries none of them; each malformation;
//! the parameter charge and the frame cap; the older encoders' refusals.

use std::num::NonZeroU32;
use std::panic::{AssertUnwindSafe, catch_unwind};

use brenn_envelope::MqttLifetime;
use uuid::Uuid;

use crate::wire::{Codec, WireMessage};
use crate::*;

fn v6() -> Codec {
    Codec::negotiated(6)
}

fn v7() -> Codec {
    Codec::negotiated(7)
}

/// A binary message from a literal header and a body section.
fn raw(header: &str, bodies: &[u8]) -> WireMessage {
    let mut out = u32::try_from(header.len()).unwrap().to_be_bytes().to_vec();
    out.extend_from_slice(header.as_bytes());
    out.extend_from_slice(bodies);
    WireMessage::Binary(out)
}

fn client_rule(msg: WireMessage) -> &'static str {
    v7().decode_client(msg).unwrap_err().rule()
}

/// `frame` is written as `msg` under v7 and read back as itself.
fn client_pinned(frame: ClientFrame, msg: WireMessage) {
    assert_eq!(v7().encode_client(&frame), msg, "{frame:?}");
    assert_eq!(v7().decode_client(msg).unwrap(), frame);
}

fn batch(publishes: Vec<BatchEntry>) -> ClientFrame {
    ClientFrame::PublishBatch {
        attribution: None,
        correlation: 2,
        publishes,
        deferred_ops: Vec::new(),
    }
}

fn room_lamp() -> PublishParameters {
    PublishParameters::from([
        ("room".to_string(), "kitchen".to_string()),
        ("lamp".to_string(), "l1".to_string()),
    ])
}

fn stated() -> MqttPortOptions {
    MqttPortOptions {
        qos: Some(1),
        retain: Some(true),
        lifetime: Some(MqttLifetime::Seconds(NonZeroU32::new(60).unwrap())),
    }
}

const SEED: Uuid = Uuid::from_u128(0x0123_4567_89ab_4cde_8f01_2345_6789_abcd);

fn entry() -> BatchEntry {
    BatchEntry::new("brenn:a", "x".into(), Urgency::Normal)
}

const ENTRY: &str = r#""channel":"brenn:a","body":{"len":1},"urgency":"normal""#;

fn batch_header(entry_tail: &str) -> String {
    format!(r#"{{"type":"PublishBatch","correlation":2,"publishes":[{{{ENTRY}{entry_tail}}}]}}"#)
}

#[test]
fn each_member_alone_is_written_byte_for_byte() {
    client_pinned(
        batch(vec![entry().parameters(room_lamp())]),
        raw(
            &batch_header(r#","parameters":{"lamp":"l1","room":"kitchen"}"#),
            b"x",
        ),
    );
    client_pinned(
        batch(vec![entry().mqtt(stated())]),
        raw(
            &batch_header(r#","mqtt":{"qos":1,"retain":true,"lifetime":{"seconds":60}}"#),
            b"x",
        ),
    );
    client_pinned(
        batch(vec![entry().mqtt(MqttPortOptions {
            lifetime: Some(MqttLifetime::Forever),
            ..MqttPortOptions::default()
        })]),
        raw(&batch_header(r#","mqtt":{"lifetime":"forever"}"#), b"x"),
    );
    client_pinned(
        batch(vec![entry().id_seed(SEED)]),
        raw(
            &batch_header(r#","id_seed":"01234567-89ab-4cde-8f01-23456789abcd""#),
            b"x",
        ),
    );
}

#[test]
fn all_three_members_follow_the_v6_fields() {
    let photo = PublishAttachment::new(AttachmentName::new("photo").unwrap(), BlobHandle(7));
    client_pinned(
        batch(vec![
            entry()
                .deliver_after(5)
                .attachments(vec![photo])
                .parameters(room_lamp())
                .mqtt(MqttPortOptions {
                    qos: Some(0),
                    ..MqttPortOptions::default()
                })
                .id_seed(SEED),
        ]),
        raw(
            &batch_header(
                r#","deliver_after":5,"attachments":[{"name":"photo","handle":7}],"parameters":{"lamp":"l1","room":"kitchen"},"mqtt":{"qos":0},"id_seed":"01234567-89ab-4cde-8f01-23456789abcd""#,
            ),
            b"x",
        ),
    );
}

/// Every frame kind v6 writes, with none of v7's members, in v6's bytes.
#[test]
fn a_frame_with_none_of_v7s_members_keeps_its_v6_bytes() {
    let client = vec![
        ClientFrame::Hello {
            versions: SUPPORTED_VERSIONS,
            ident: "x".to_string(),
        },
        ClientFrame::Subscribe {
            channel: "brenn:a".to_string(),
            push_depth: 1,
            retain_depth: 2,
            resume: None,
        },
        ClientFrame::Publish {
            channel: "brenn:a".to_string(),
            attribution: Some("cam".to_string()),
            body: "p".into(),
            urgency: Urgency::High,
            correlation: Some(3),
            attachments: vec![PublishAttachment::new(
                AttachmentName::new("photo").unwrap(),
                BlobHandle(1),
            )],
        },
        ClientFrame::PublishBatch {
            attribution: Some("cam".to_string()),
            correlation: 9,
            publishes: vec![entry().deliver_after(5)],
            deferred_ops: vec![BatchDeferredOp {
                channel: "brenn:a".to_string(),
                message_id: Uuid::from_u128(3),
                op: DeferredOpKind::Edit {
                    body: Some("e".into()),
                    deliver_after: None,
                },
            }],
        },
        ClientFrame::BlobWrite {
            handle: BlobHandle(1),
            offset: 0,
            bytes: vec![1, 2],
        },
        ClientFrame::BlobClose {
            handle: BlobHandle(1),
        },
    ];
    for frame in client {
        let msg = v6().encode_client(&frame);
        assert_eq!(v7().encode_client(&frame), msg, "{frame:?}");
        assert_eq!(v7().decode_client(msg).unwrap(), frame);
    }
    let server = vec![
        ServerFrame::Heartbeat,
        ServerFrame::PublishBatchResult {
            correlation: 1,
            outcome: PublishBatchOutcome::AttachmentNotHeld,
        },
        ServerFrame::BlobReadResult {
            correlation: 1,
            outcome: BlobReadOutcome::Ok { bytes: vec![9] },
        },
    ];
    for frame in server {
        let msg = v6().encode_server(&frame);
        assert_eq!(v7().encode_server(&frame), msg, "{frame:?}");
        assert_eq!(v7().decode_server(msg).unwrap(), frame);
    }
}

#[test]
fn an_empty_member_is_refused_by_its_rule() {
    for tail in [r#","parameters":{}"#, r#","mqtt":{}"#] {
        assert_eq!(
            client_rule(raw(&batch_header(tail), b"x")),
            "empty publish member",
            "{tail}"
        );
    }
}

#[test]
fn a_malformed_member_is_unparseable() {
    for tail in [
        // A parameter named twice.
        r#","parameters":{"room":"a","room":"b"}"#,
        // A parameter value that is not a string.
        r#","parameters":{"room":1}"#,
        // A lifetime of zero seconds.
        r#","mqtt":{"lifetime":{"seconds":0}}"#,
        // An unknown option, and an unknown lifetime shape.
        r#","mqtt":{"qos":1,"dup":true}"#,
        r#","mqtt":{"lifetime":"never"}"#,
        r#","mqtt":{"lifetime":{"seconds":5,"x":1}}"#,
        // A QoS no u8 holds.
        r#","mqtt":{"qos":256}"#,
        // A seed that is not a uuid.
        r#","id_seed":"seed""#,
        // A member the entry does not have.
        r#","message_id":"01234567-89ab-4cde-8f01-23456789abcd""#,
    ] {
        assert_eq!(
            client_rule(raw(&batch_header(tail), b"x")),
            "unparseable client frame",
            "{tail}"
        );
    }
}

/// QoS and parameter values are the server's judgement, not the codec's.
#[test]
fn values_are_carried_unjudged() {
    let frame = batch(vec![
        entry()
            .parameters(PublishParameters::from([(
                "room".to_string(),
                "a/#".to_string(),
            )]))
            .mqtt(MqttPortOptions {
                qos: Some(3),
                ..MqttPortOptions::default()
            }),
    ]);
    assert_eq!(
        v7().decode_client(v7().encode_client(&frame)).unwrap(),
        frame
    );
}

#[test]
fn a_v6_session_cannot_read_v7s_members() {
    for tail in [
        r#","parameters":{"room":"a"}"#,
        r#","mqtt":{"qos":1}"#,
        r#","id_seed":"01234567-89ab-4cde-8f01-23456789abcd""#,
    ] {
        assert_eq!(
            v6().decode_client(raw(&batch_header(tail), b"x"))
                .unwrap_err()
                .rule(),
            "unparseable client frame",
            "{tail}"
        );
    }
}

#[test]
fn a_parameter_is_charged_its_escaped_name_and_value_and_the_allowance() {
    let codec = v7();
    assert_eq!(codec.parameters_charged_bytes(&PublishParameters::new()), 0);
    assert_eq!(
        codec.parameters_charged_bytes(&room_lamp()),
        4 + 7 + PARAMETER_OVERHEAD_BYTES + 4 + 2 + PARAMETER_OVERHEAD_BYTES
    );
    let quoted = PublishParameters::from([("n".to_string(), "a\"b".to_string())]);
    assert_eq!(
        codec.parameters_charged_bytes(&quoted),
        1 + 4 + PARAMETER_OVERHEAD_BYTES
    );
    let with = [entry().parameters(room_lamp())];
    assert_eq!(
        codec.batch_charged_bytes(&with, &[]),
        codec.op_charged_bytes("brenn:a", Some(&"x".into()))
            + codec.parameters_charged_bytes(&room_lamp())
    );
}

#[test]
fn parameters_can_make_a_legal_batch_illegal() {
    let codec = v7();
    let plain = [entry()];
    let charge = codec.batch_charged_bytes(&plain, &[]);
    assert_eq!(codec.check_batch_legality(&plain, &[], charge), Ok(()));
    let with = [entry().parameters(room_lamp())];
    assert!(matches!(
        codec.check_batch_legality(&with, &[], charge),
        Err(BatchIllegal::TooManyBytes { .. })
    ));
}

#[test]
fn the_v7_frame_cap_widens_v6s_per_operation_allowance() {
    assert_eq!(v7().max_client_frame_bytes(65_536), 290_816);
    assert_eq!(
        v7().max_client_frame_bytes(1 << 20),
        v6().max_client_frame_bytes(1 << 20) + MAX_BATCH_OPS * PUBLISH_MEMBERS_OVERHEAD_BYTES
    );
    // At the default body cap the route's read cap is still v4's.
    assert_eq!(
        max_transport_frame_bytes(SUPPORTED_VERSIONS, 65_536),
        Codec::negotiated(4).max_client_frame_bytes(65_536)
    );
}

/// The widest options, the widest seed, and a parameter at every bound.
fn widest(i: usize, parameters: PublishParameters) -> BatchEntry {
    BatchEntry::new(
        "",
        MessageBody::from_parts(None, &[]).unwrap(),
        Urgency::VeryLow,
    )
    .deliver_after(u64::MAX)
    .parameters(parameters)
    .mqtt(MqttPortOptions {
        qos: Some(u8::MAX),
        retain: Some(false),
        lifetime: Some(MqttLifetime::Seconds(NonZeroU32::MAX)),
    })
    .id_seed(Uuid::from_u128(u128::MAX - i as u128))
}

#[test]
fn the_widest_legal_entry_fits_the_cap() {
    let max = 65_536;
    let cap = v7().max_client_frame_bytes(max);
    let parameters = (0..8)
        .map(|i| (format!("p{i}"), "\u{1}".repeat(1000)))
        .collect();
    let entries = [widest(0, parameters)];
    assert_eq!(v7().check_batch_legality(&entries, &[], max), Ok(()));
    let frame = v7().batch_frame_bytes(Some(&"a".repeat(256)), &entries, &[]);
    assert!(frame <= cap, "{frame} > {cap}");
}

/// The cap is the sum of fixed allowances, so the batch that spends the most
/// of them — every operation an entry with every bounded member and one
/// cheapest parameter — must fit too.
#[test]
fn the_widest_legal_batch_fits_the_cap() {
    let max = 65_536;
    let cap = v7().max_client_frame_bytes(max);
    let entries: Vec<BatchEntry> = (0..MAX_BATCH_OPS)
        .map(|i| widest(i, PublishParameters::from([(String::new(), String::new())])))
        .collect();
    assert_eq!(v7().check_batch_legality(&entries, &[], max), Ok(()));
    let frame = v7().batch_frame_bytes(Some(&"a".repeat(256)), &entries, &[]);
    assert!(frame <= cap, "{frame} > {cap}");
    // The per-operation allowance is what holds the bounded members: a frame
    // of these entries spends more than v6's allowance would cover.
    let per_entry = v7().batch_frame_bytes(None, &entries[..1], &[]);
    assert!(per_entry > BATCH_OP_OVERHEAD_BYTES, "{per_entry}");
}

/// Whether `f` panics with a message containing `needle`.
fn panics_with(needle: &str, f: impl FnOnce()) -> bool {
    let Err(payload) = catch_unwind(AssertUnwindSafe(f)) else {
        return false;
    };
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or_default();
    message.contains(needle)
}

#[test]
fn the_older_encoders_refuse_each_member() {
    let members = [
        entry().parameters(room_lamp()),
        entry().mqtt(stated()),
        entry().id_seed(SEED),
    ];
    for version in 4..=6 {
        let codec = Codec::negotiated(version);
        for with in &members {
            assert!(
                panics_with("cannot carry publish members", || {
                    codec.encode_client(&batch(vec![with.clone()]));
                }),
                "v{version} wrote {with:?}"
            );
        }
        assert!(panics_with("cannot carry publish members", || {
            codec.parameters_charged_bytes(&room_lamp());
        }));
        assert!(panics_with("cannot carry publish members", || {
            codec.batch_charged_bytes(&members[..1], &[]);
        }));
        assert_eq!(codec.parameters_charged_bytes(&PublishParameters::new()), 0);
    }
}
