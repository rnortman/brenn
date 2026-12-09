//! v8: the `CursorUnusable` gap byte for byte; v7's bytes for every other
//! frame, `SubscribeResult` with an older gap or none included; an unknown or
//! loose gap kind refused; the older codecs' refusals of the new reason.

use std::panic::{AssertUnwindSafe, catch_unwind};

use uuid::Uuid;

use crate::wire::{Codec, WireMessage};
use crate::*;

fn v7() -> Codec {
    Codec::negotiated(7)
}

fn v8() -> Codec {
    Codec::negotiated(8)
}

fn text(s: &str) -> WireMessage {
    WireMessage::Text(s.to_string())
}

fn subscribe_result(gap: Option<GapReason>) -> ServerFrame {
    ServerFrame::SubscribeResult {
        channel: "brenn:a".to_string(),
        outcome: SubscribeOutcome::Ok,
        replay_count: 3,
        gap: gap.map(|reason| GapInfo { reason }),
    }
}

const CURSOR_UNUSABLE: &str = r#"{"type":"SubscribeResult","channel":"brenn:a","outcome":{"kind":"Ok"},"replay_count":3,"gap":{"reason":{"kind":"CursorUnusable"}}}"#;

#[test]
fn the_cursor_unusable_gap_is_written_byte_for_byte() {
    let frame = subscribe_result(Some(GapReason::CursorUnusable));
    assert_eq!(v8().encode_server(&frame), text(CURSOR_UNUSABLE));
    assert_eq!(v8().decode_server(text(CURSOR_UNUSABLE)).unwrap(), frame);
}

/// Every frame kind v7 writes, a `SubscribeResult` with each older gap reason
/// and with none among them, in v7's bytes.
#[test]
fn every_other_frame_keeps_its_v7_bytes() {
    let client = vec![
        ClientFrame::Hello {
            versions: SUPPORTED_VERSIONS,
            ident: "x".to_string(),
        },
        ClientFrame::Subscribe {
            channel: "brenn:a".to_string(),
            push_depth: 1,
            retain_depth: 2,
            resume: Some(serde_json::from_value(serde_json::json!("c")).unwrap()),
        },
        ClientFrame::Unsubscribe {
            channel: "brenn:a".to_string(),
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
            attribution: None,
            correlation: 9,
            publishes: vec![
                BatchEntry::new("brenn:a", "x".into(), Urgency::Normal).id_seed(Uuid::from_u128(5)),
            ],
            deferred_ops: vec![BatchDeferredOp {
                channel: "brenn:a".to_string(),
                message_id: Uuid::from_u128(3),
                op: DeferredOpKind::Cancel,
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
        let msg = v7().encode_client(&frame);
        assert_eq!(v8().encode_client(&frame), msg, "{frame:?}");
        assert_eq!(v8().decode_client(msg).unwrap(), frame);
    }
    let server = vec![
        ServerFrame::Heartbeat,
        subscribe_result(None),
        subscribe_result(Some(GapReason::EpochChanged)),
        subscribe_result(Some(GapReason::BeyondRetained)),
        ServerFrame::SubscribeResult {
            channel: "brenn:a".to_string(),
            outcome: SubscribeOutcome::Unavailable,
            replay_count: 0,
            gap: None,
        },
        ServerFrame::PublishBatchResult {
            correlation: 1,
            outcome: PublishBatchOutcome::AttachmentNotHeld,
        },
        ServerFrame::Deliver {
            channel: "brenn:a".to_string(),
            rows: Vec::new(),
        },
        ServerFrame::BlobReadResult {
            correlation: 1,
            outcome: BlobReadOutcome::Ok { bytes: vec![9] },
        },
    ];
    for frame in server {
        let msg = v7().encode_server(&frame);
        assert_eq!(v8().encode_server(&frame), msg, "{frame:?}");
        assert_eq!(v8().decode_server(msg).unwrap(), frame);
    }
}

#[test]
fn an_unknown_or_loose_gap_kind_is_unparseable() {
    for bad in [
        r#"{"type":"SubscribeResult","channel":"brenn:a","outcome":{"kind":"Ok"},"replay_count":3,"gap":{"reason":{"kind":"ResumeAhead"}}}"#,
        r#"{"type":"SubscribeResult","channel":"brenn:a","outcome":{"kind":"Ok"},"replay_count":3,"gap":{"reason":{"kind":"CursorUnusable","x":0}}}"#,
        r#"{"type":"SubscribeResult","channel":"brenn:a","outcome":{"kind":"Ok"},"replay_count":3,"gap":{"reason":{"kind":"CursorUnusable"},"x":0}}"#,
        r#"{"type":"SubscribeResult","channel":"brenn:a","outcome":{"kind":"Ok","x":0},"replay_count":3}"#,
        r#"{"type":"SubscribeResult","channel":"brenn:a","outcome":{"kind":"Ok"}}"#,
    ] {
        assert_eq!(
            v8().decode_server(text(bad)).unwrap_err().rule(),
            "unparseable server frame",
            "{bad}"
        );
    }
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
fn the_older_codecs_neither_write_nor_read_the_cursor_unusable_gap() {
    let frame = subscribe_result(Some(GapReason::CursorUnusable));
    for version in 4..=7 {
        let codec = Codec::negotiated(version);
        assert!(
            panics_with("cannot carry the CursorUnusable gap reason", || {
                codec.encode_server(&frame);
            }),
            "v{version} wrote the reason"
        );
        assert_eq!(
            codec
                .decode_server(text(CURSOR_UNUSABLE))
                .unwrap_err()
                .rule(),
            "unparseable server frame",
            "v{version} read the reason"
        );
        // The older reasons are still theirs.
        let older = subscribe_result(Some(GapReason::EpochChanged));
        assert_eq!(
            codec.decode_server(codec.encode_server(&older)).unwrap(),
            older
        );
    }
}
