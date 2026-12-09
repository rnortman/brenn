//! Connection-lifecycle tests. Everything is driven through [`ConnInput`] with
//! an explicit clock, so the whole state machine is exercised without a socket,
//! a timer, or a runtime — and without naming any application concept, which is
//! the crate's purity proof restated as a test property.

use super::*;
use brenn_attach_proto::VIOLATION_CLOSE_CODE;

const IDENT: &str = "attacher-test-build";
const HEARTBEAT_SECS: u32 = 20;

fn config() -> ConnConfig {
    ConnConfig {
        url: "wss://host.example/attach".to_string(),
        ident: IDENT.to_string(),
        initial_backoff: Duration::from_secs(3),
        max_backoff: Duration::from_secs(60),
        connect_timeout: Duration::from_secs(10),
        liveness_multiplier: 3,
        backoff_jitter_seed: 0x5EED,
        terminal_close_codes: vec![4001],
        versions: SUPPORTED_VERSIONS,
    }
}

fn peer_hello(versions: VersionRange) -> ConnInput {
    frame(ServerFrame::Hello {
        versions,
        ident: "peer-build".to_string(),
    })
}

fn welcome_frame(version: u32) -> ServerFrame {
    ServerFrame::Welcome {
        version,
        participant_id: "surface:console".to_string(),
        session_id: "sess-1".to_string(),
        heartbeat_secs: HEARTBEAT_SECS,
        max_body_bytes: 65_536,
        max_frame_bytes: 70_000,
        alert_granted: true,
        blobs: None,
    }
}

/// A server frame as v4 writes it, which is how every frame without a body is
/// written in every version.
fn frame(frame: ServerFrame) -> ConnInput {
    frame_at(4, frame)
}

fn frame_at(version: u32, frame: ServerFrame) -> ConnInput {
    ConnInput::Frame(Codec::negotiated(version).encode_server(&frame))
}

/// A connection driven to `Active` on v4 at `now = 0`, with the effects of
/// getting there discarded.
fn attached() -> Connection {
    attached_with(config())
}

/// [`attached`] over a stated config, for the tests that vary one of its fields.
fn attached_with(config: ConnConfig) -> Connection {
    attached_at(config, 4)
}

/// A connection driven to `Active` on `version`.
fn attached_at(config: ConnConfig, version: u32) -> Connection {
    let (mut conn, _) = Connection::start(config, Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    conn.on_input(peer_hello(VersionRange::exactly(version)), Millis(0));
    conn.on_input(frame(welcome_frame(version)), Millis(0));
    assert_eq!(conn.state(), ConnState::Active);
    assert_eq!(conn.version(), Some(version));
    conn
}

fn wakeup(effects: &[ConnEffect]) -> Option<Millis> {
    effects
        .iter()
        .find_map(|e| match e {
            ConnEffect::SetWakeup(at) => Some(*at),
            _ => None,
        })
        .expect("a wakeup was armed or disarmed")
}

fn fatal_detail(effects: &[ConnEffect]) -> String {
    effects
        .iter()
        .find_map(|e| match e {
            ConnEffect::Emit(ConnEvent::Fatal { detail }) => Some(detail.clone()),
            _ => None,
        })
        .expect("a Fatal event")
}

#[test]
fn starting_connects_and_arms_the_handshake_deadline() {
    let (conn, effects) = Connection::start(config(), Millis(1_000));
    assert_eq!(conn.state(), ConnState::Connecting);
    assert_eq!(
        effects[0],
        ConnEffect::Connect {
            url: "wss://host.example/attach".to_string()
        }
    );
    assert_eq!(wakeup(&effects), Some(Millis(11_000)));
}

/// The exchange is symmetric: this end states its whole range as soon as the
/// socket opens, without waiting to be asked.
#[test]
fn an_open_socket_sends_our_hello_unprompted() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    let step = conn.on_input(ConnInput::Opened, Millis(0));
    assert_eq!(conn.state(), ConnState::Negotiating);
    assert_eq!(
        step.effects,
        vec![ConnEffect::SendFrame(ClientFrame::Hello {
            versions: SUPPORTED_VERSIONS,
            ident: IDENT.to_string(),
        })]
    );
}

#[test]
fn an_overlapping_peer_range_agrees_on_the_highest_both_speak() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    let step = conn.on_input(peer_hello(VersionRange { min: 1, max: 9 }), Millis(0));
    assert_eq!(conn.state(), ConnState::AwaitingWelcome);
    assert_eq!(conn.version(), Some(SUPPORTED_VERSIONS.max));
    assert!(step.effects.is_empty(), "{:?}", step.effects);
    assert_eq!(step.routed, None);
}

/// Both ends compute the same verdict, so an incompatibility needs no refusal
/// frame — and no backoff either: the ranges are build constants.
#[test]
fn a_disjoint_peer_range_closes_terminally_without_a_refusal_frame() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    let theirs = VersionRange {
        min: SUPPORTED_VERSIONS.max + 1,
        max: SUPPORTED_VERSIONS.max + 2,
    };
    let step = conn.on_input(peer_hello(theirs), Millis(0));
    assert_eq!(conn.state(), ConnState::Terminal);
    assert_eq!(
        step.effects,
        vec![
            ConnEffect::CloseTransport,
            ConnEffect::Emit(ConnEvent::Incompatible {
                ours: SUPPORTED_VERSIONS,
                theirs,
            }),
            ConnEffect::SetWakeup(None),
        ]
    );
}

#[test]
fn an_empty_peer_range_is_incompatible_rather_than_a_protocol_error() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    let step = conn.on_input(peer_hello(VersionRange { min: 4, max: 1 }), Millis(0));
    assert!(matches!(
        step.effects[1],
        ConnEffect::Emit(ConnEvent::Incompatible { .. })
    ));
}

#[test]
fn a_first_frame_that_is_not_hello_is_fatal_and_names_what_arrived() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    let step = conn.on_input(frame(welcome_frame(SUPPORTED_VERSIONS.max)), Millis(0));
    assert_eq!(conn.state(), ConnState::Terminal);
    assert!(fatal_detail(&step.effects).contains("got Welcome"));
}

/// A frame this end cannot parse kills the attachment, and the diagnosis names
/// the field that failed — the attacher's own logs are the only place anyone
/// will ever learn what the peer sent.
#[test]
fn unparseable_text_is_fatal_and_diagnoses_the_failing_field() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    let step = conn.on_input(
        ConnInput::Frame(WireMessage::Text(
            r#"{"type":"Hello","versions":"not-a-range"}"#.to_string(),
        )),
        Millis(0),
    );
    let detail = fatal_detail(&step.effects);
    assert!(detail.contains("unparseable server frame"), "{detail}");
    assert!(detail.contains("VersionRange"), "{detail}");
}

/// Strictness is the negotiated schema's whole point: an unknown field inside a
/// known frame is a bug, not something to shrug at.
#[test]
fn an_unknown_field_in_a_known_frame_is_fatal() {
    let mut conn = attached();
    let step = conn.on_input(
        ConnInput::Frame(WireMessage::Text(
            r#"{"type":"SubscribeResult","channel":"brenn:orders","outcome":{"kind":"Ok"},
                "replay_count":0,"depth":4}"#
                .to_string(),
        )),
        Millis(0),
    );
    assert_eq!(conn.state(), ConnState::Terminal);
    assert!(fatal_detail(&step.effects).contains("unparseable server frame"));
}

#[test]
fn welcome_states_the_attachment_contract_and_arms_liveness() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    conn.on_input(peer_hello(SUPPORTED_VERSIONS), Millis(0));
    let step = conn.on_input(frame(welcome_frame(SUPPORTED_VERSIONS.max)), Millis(5_000));
    assert_eq!(conn.state(), ConnState::Active);
    assert!(conn.is_active());
    assert_eq!(
        step.effects[0],
        ConnEffect::Emit(ConnEvent::Attached(AttachmentFacts {
            version: SUPPORTED_VERSIONS.max,
            participant_id: "surface:console".to_string(),
            session_id: "sess-1".to_string(),
            heartbeat_secs: HEARTBEAT_SECS,
            max_body_bytes: 65_536,
            max_frame_bytes: 70_000,
            alert_granted: true,
            blobs: None,
        }))
    );
    // 20s heartbeat × 3 = 60s of tolerated inbound silence.
    assert_eq!(wakeup(&step.effects), Some(Millis(65_000)));
}

#[test]
fn a_welcome_restating_a_version_the_handshake_did_not_agree_is_fatal() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    conn.on_input(peer_hello(SUPPORTED_VERSIONS), Millis(0));
    let stated = SUPPORTED_VERSIONS.max + 1;
    let step = conn.on_input(frame(welcome_frame(stated)), Millis(0));
    let detail = fatal_detail(&step.effects);
    assert!(detail.contains(&format!("version {stated}")), "{detail}");
    assert!(
        detail.contains(&format!("agreed {}", SUPPORTED_VERSIONS.max)),
        "{detail}"
    );
}

/// A liveness window of zero would reap the attachment on its first tick and
/// reconnect into the same `Welcome`, so the peer's number is refused rather than
/// churned on.
#[test]
fn a_welcome_stating_a_zero_heartbeat_is_fatal() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    conn.on_input(peer_hello(SUPPORTED_VERSIONS), Millis(0));
    let mut welcome = welcome_frame(SUPPORTED_VERSIONS.max);
    let ServerFrame::Welcome { heartbeat_secs, .. } = &mut welcome else {
        unreachable!("welcome_frame builds a Welcome")
    };
    *heartbeat_secs = 0;
    let step = conn.on_input(frame(welcome), Millis(0));
    assert_eq!(conn.state(), ConnState::Terminal);
    assert!(
        fatal_detail(&step.effects).contains("zero heartbeat interval"),
        "{:?}",
        step.effects
    );
}

/// The embedder's own half of the same window. Its configuration is not peer
/// input, so a zero there is a bug in the embedder and panics.
#[test]
#[should_panic(expected = "liveness multiplier of zero")]
fn a_zero_liveness_multiplier_is_an_embedder_bug() {
    Connection::start(
        ConnConfig {
            liveness_multiplier: 0,
            ..config()
        },
        Millis(0),
    );
}

#[test]
fn a_frame_other_than_welcome_after_negotiation_is_fatal() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    conn.on_input(peer_hello(SUPPORTED_VERSIONS), Millis(0));
    let step = conn.on_input(frame(ServerFrame::Heartbeat), Millis(0));
    assert!(fatal_detail(&step.effects).contains("got Heartbeat"));
}

#[test]
fn a_heartbeat_re_arms_liveness_and_routes_nothing() {
    let mut conn = attached();
    let step = conn.on_input(frame(ServerFrame::Heartbeat), Millis(30_000));
    assert_eq!(step.routed, None);
    assert_eq!(wakeup(&step.effects), Some(Millis(90_000)));
}

/// A frame belonging to a plane above this one is handed back untouched — and
/// still counts as evidence the peer is alive.
#[test]
fn a_frame_of_another_plane_is_routed_and_still_re_arms_liveness() {
    let mut conn = attached();
    let result = ServerFrame::SubscribeResult {
        channel: "brenn:orders".to_string(),
        outcome: brenn_attach_proto::SubscribeOutcome::Ok,
        replay_count: 3,
        gap: None,
    };
    let step = conn.on_input(frame(result.clone()), Millis(10_000));
    assert_eq!(step.routed, Some(result));
    assert_eq!(wakeup(&step.effects), Some(Millis(70_000)));
}

#[test]
fn a_repeated_handshake_frame_on_a_live_attachment_is_fatal() {
    for (input, expected) in [
        (peer_hello(SUPPORTED_VERSIONS), "second Hello frame"),
        (
            frame(welcome_frame(SUPPORTED_VERSIONS.max)),
            "second Welcome frame",
        ),
    ] {
        let mut conn = attached();
        let step = conn.on_input(input, Millis(0));
        assert_eq!(fatal_detail(&step.effects), expected);
    }
}

#[test]
fn a_binary_frame_is_fatal_on_a_v4_attachment() {
    let mut conn = attached();
    let step = conn.on_input(ConnInput::Frame(WireMessage::Binary(vec![1])), Millis(0));
    assert_eq!(
        fatal_detail(&step.effects),
        "unexpected binary frame from peer"
    );
}

/// A v5 attachment reads the body-carrying frames as binary messages and
/// routes them, bodies intact.
#[test]
fn a_v5_attachment_routes_binary_frames() {
    let mut conn = attached_at(config(), 5);
    let view = ServerFrame::DeferredView {
        channel: "brenn:frames".to_string(),
        attribution: None,
        entries: vec![brenn_attach_proto::DeferredViewEntry {
            message_id: uuid::Uuid::from_u128(1),
            body: MessageBody::from_parts(Some("image/jpeg"), &[0xff, 0xd8]).unwrap(),
            deliver_after: 5,
        }],
    };
    let step = conn.on_input(frame_at(5, view.clone()), Millis(0));
    assert_eq!(step.routed, Some(view));
}

/// A binary message whose header and bodies disagree is fatal, naming the
/// rule.
#[test]
fn a_malformed_binary_frame_is_fatal_on_a_v5_attachment() {
    let mut conn = attached_at(config(), 5);
    let step = conn.on_input(ConnInput::Frame(WireMessage::Binary(vec![0, 0])), Millis(0));
    assert_eq!(conn.state(), ConnState::Terminal);
    assert_eq!(
        fatal_detail(&step.effects),
        "frame header and bodies disagree"
    );
}

/// Under v5 a body-carrying kind written as text is fatal.
#[test]
fn a_text_deliver_is_fatal_on_a_v5_attachment() {
    let mut conn = attached_at(config(), 5);
    let text = r#"{"type":"Deliver","channel":"brenn:frames","rows":[]}"#;
    let step = conn.on_input(
        ConnInput::Frame(WireMessage::Text(text.to_string())),
        Millis(0),
    );
    assert_eq!(fatal_detail(&step.effects), "text frame of a binary kind");
}

/// Before a version is in force a binary message cannot be the peer's `Hello`.
#[test]
fn a_binary_frame_while_negotiating_is_fatal() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    let step = conn.on_input(ConnInput::Frame(WireMessage::Binary(vec![1])), Millis(0));
    assert_eq!(conn.state(), ConnState::Terminal);
    assert!(fatal_detail(&step.effects).contains("binary frame"));
}

/// The `Hello` this end sends states the configured range, and an
/// incompatibility reports that range as ours.
#[test]
fn the_offered_range_is_the_configured_one() {
    let offered = VersionRange::exactly(SUPPORTED_VERSIONS.min);
    let (mut conn, _) = Connection::start(
        ConnConfig {
            versions: offered,
            ..config()
        },
        Millis(0),
    );
    let step = conn.on_input(ConnInput::Opened, Millis(0));
    assert_eq!(
        step.effects,
        vec![ConnEffect::SendFrame(ClientFrame::Hello {
            versions: offered,
            ident: IDENT.to_string(),
        })]
    );
    let theirs = VersionRange {
        min: offered.max + 1,
        max: offered.max + 2,
    };
    let step = conn.on_input(peer_hello(theirs), Millis(0));
    assert!(
        step.effects
            .contains(&ConnEffect::Emit(ConnEvent::Incompatible {
                ours: offered,
                theirs,
            }))
    );
}

/// Every offered range against every range a server may serve: the highest
/// version both speak, or a terminal `Incompatible` naming the configured
/// range as ours.
#[test]
fn each_offered_range_against_each_served_range() {
    let v4 = VersionRange::exactly(4);
    let v5 = VersionRange::exactly(5);
    let both = VersionRange { min: 4, max: 5 };
    let later = VersionRange { min: 6, max: 9 };
    let table = [
        (v4, v4, Some(4)),
        (v4, v5, None),
        (v4, both, Some(4)),
        (v4, later, None),
        (v5, v4, None),
        (v5, v5, Some(5)),
        (v5, both, Some(5)),
        (v5, later, None),
        (both, v4, Some(4)),
        (both, v5, Some(5)),
        (both, both, Some(5)),
        (both, later, None),
    ];
    for (offered, served, agreed) in table {
        let (mut conn, _) = Connection::start(
            ConnConfig {
                versions: offered,
                ..config()
            },
            Millis(0),
        );
        conn.on_input(ConnInput::Opened, Millis(0));
        let step = conn.on_input(peer_hello(served), Millis(0));
        let context = format!("offered {offered:?}, served {served:?}");
        match agreed {
            Some(version) => {
                assert_eq!(conn.state(), ConnState::AwaitingWelcome, "{context}");
                assert_eq!(conn.version(), Some(version), "{context}");
                conn.on_input(frame(welcome_frame(version)), Millis(0));
                assert_eq!(conn.state(), ConnState::Active, "{context}");
                assert_eq!(conn.codec().map(Codec::version), Some(version), "{context}");
            }
            None => {
                assert_eq!(conn.state(), ConnState::Terminal, "{context}");
                assert!(
                    step.effects
                        .contains(&ConnEffect::Emit(ConnEvent::Incompatible {
                            ours: offered,
                            theirs: served,
                        })),
                    "{context}: {:?}",
                    step.effects
                );
            }
        }
    }
}

#[test]
#[should_panic(expected = "outside this build's")]
fn an_offered_range_outside_this_build_is_an_embedder_bug() {
    Connection::start(
        ConnConfig {
            versions: VersionRange {
                min: SUPPORTED_VERSIONS.min,
                max: SUPPORTED_VERSIONS.max + 1,
            },
            ..config()
        },
        Millis(0),
    );
}

#[test]
#[should_panic(expected = "is empty")]
fn an_empty_offered_range_is_an_embedder_bug() {
    Connection::start(
        ConnConfig {
            versions: VersionRange {
                min: SUPPORTED_VERSIONS.max,
                max: SUPPORTED_VERSIONS.min - 1,
            },
            ..config()
        },
        Millis(0),
    );
}

#[test]
fn inbound_silence_past_the_liveness_deadline_detaches_and_backs_off() {
    let mut conn = attached();
    let step = conn.on_input(ConnInput::Tick, Millis(60_001));
    assert_eq!(conn.state(), ConnState::Backoff);
    assert_eq!(step.effects[0], ConnEffect::CloseTransport);
    assert_eq!(
        step.effects[1],
        ConnEffect::Emit(ConnEvent::Detached {
            reason: DetachReason::LivenessTimeout
        })
    );
}

#[test]
fn a_tick_before_the_deadline_only_re_arms_it() {
    let mut conn = attached();
    let step = conn.on_input(ConnInput::Tick, Millis(1_000));
    assert_eq!(conn.state(), ConnState::Active);
    assert_eq!(
        step.effects,
        vec![ConnEffect::SetWakeup(Some(Millis(60_000)))]
    );
}

#[test]
fn a_handshake_that_never_completes_closes_the_transport_and_backs_off() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    let step = conn.on_input(ConnInput::Tick, Millis(10_000));
    assert_eq!(conn.state(), ConnState::Backoff);
    assert_eq!(step.effects[0], ConnEffect::CloseTransport);
    assert!(
        !step
            .effects
            .iter()
            .any(|e| matches!(e, ConnEffect::Emit(ConnEvent::Detached { .. }))),
        "nothing was ever attached, so nothing detached"
    );
}

/// The driver already dropped the connection before feeding the input, so the
/// state machine must not ask for a second close.
#[test]
fn a_transport_drop_while_live_detaches_without_closing_again() {
    let mut conn = attached();
    let step = conn.on_input(
        ConnInput::Disconnected {
            code: Some(1011),
            reason: "publish outside the publishable set".to_string(),
        },
        Millis(1_000),
    );
    assert_eq!(conn.state(), ConnState::Backoff);
    assert_eq!(
        step.effects[0],
        ConnEffect::Emit(ConnEvent::Detached {
            reason: DetachReason::TransportClosed {
                code: Some(1011),
                reason: "publish outside the publishable set".to_string(),
            }
        }),
        "what the loss said about itself reaches the embedder"
    );
    assert!(!step.effects.contains(&ConnEffect::CloseTransport));
}

#[test]
fn the_embedder_declared_close_code_is_terminal_rather_than_a_backoff() {
    let mut conn = attached();
    let step = conn.on_input(
        ConnInput::Disconnected {
            code: Some(4001),
            reason: "build 9f2c1a".to_string(),
        },
        Millis(1_000),
    );
    assert_eq!(conn.state(), ConnState::Terminal);
    assert_eq!(
        step.effects,
        vec![
            ConnEffect::Emit(ConnEvent::PeerClosedTerminal {
                code: 4001,
                reason: "build 9f2c1a".to_string(),
            }),
            ConnEffect::SetWakeup(None),
        ]
    );
}

/// An embedder with several terminal outcomes declares several codes, and each
/// one arrives with its own number: the connection ends the schedule on any of
/// them and hands the code through so the embedder can tell them apart.
#[test]
fn every_declared_close_code_is_terminal_and_carries_its_own_number() {
    for code in [4001u16, 4002, 4003] {
        let mut conn = {
            let mut config = config();
            config.terminal_close_codes = vec![4001, 4002, 4003];
            attached_with(config)
        };
        let step = conn.on_input(
            ConnInput::Disconnected {
                code: Some(code),
                reason: "why".to_string(),
            },
            Millis(1_000),
        );
        assert_eq!(conn.state(), ConnState::Terminal, "code {code}");
        assert_eq!(
            step.effects,
            vec![
                ConnEffect::Emit(ConnEvent::PeerClosedTerminal {
                    code,
                    reason: "why".to_string(),
                }),
                ConnEffect::SetWakeup(None),
            ]
        );
    }
}

/// A code outside the declared set is an ordinary drop: the schedule backs off
/// and reconnects, which is what every close that means nothing to the embedder
/// must do.
#[test]
fn an_undeclared_close_code_backs_off_instead() {
    let mut conn = attached();
    let step = conn.on_input(
        ConnInput::Disconnected {
            code: Some(4002),
            reason: "why".to_string(),
        },
        Millis(1_000),
    );
    assert_ne!(conn.state(), ConnState::Terminal);
    assert!(
        step.effects.iter().any(|e| matches!(
            e,
            ConnEffect::Emit(ConnEvent::Detached {
                reason: DetachReason::TransportClosed { .. }
            })
        )),
        "expected an ordinary detach, got {:?}",
        step.effects
    );
}

/// The server's violation close may land while this end is still opening: in
/// `Negotiating` and in `AwaitingWelcome` it is a detach carrying the code, and
/// the schedule backs off, so a client that declares no terminal code sees the
/// code and reconnects.
#[test]
fn a_violation_close_while_opening_detaches_with_its_code() {
    for awaiting_welcome in [false, true] {
        let (mut conn, _) = Connection::start(config(), Millis(0));
        conn.on_input(ConnInput::Opened, Millis(0));
        if awaiting_welcome {
            conn.on_input(peer_hello(SUPPORTED_VERSIONS), Millis(0));
            assert_eq!(conn.state(), ConnState::AwaitingWelcome);
        } else {
            assert_eq!(conn.state(), ConnState::Negotiating);
        }
        let step = conn.on_input(
            ConnInput::Disconnected {
                code: Some(VIOLATION_CLOSE_CODE),
                reason: "protocol violation".to_string(),
            },
            Millis(1_000),
        );
        assert_eq!(conn.state(), ConnState::Backoff, "{awaiting_welcome}");
        assert!(
            step.effects.iter().any(|e| matches!(
                e,
                ConnEffect::Emit(ConnEvent::Detached {
                    reason: DetachReason::TransportClosed {
                        code: Some(VIOLATION_CLOSE_CODE),
                        ..
                    }
                })
            )),
            "{awaiting_welcome}: expected a detach carrying the code, got {:?}",
            step.effects
        );
    }
}

/// A close while the socket is still being opened cannot be from the attempt in
/// flight — the connector resolves the handshake, and a close during it arrives
/// as `ConnectFailed`. So this is a straggler from a transport the driver has
/// already stopped feeding, terminal code and all, and the attempt runs on to
/// its own deadline.
#[test]
fn a_close_while_connecting_is_absorbed_as_a_straggler() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    let step = conn.on_input(
        ConnInput::Disconnected {
            code: Some(4001),
            reason: "build 9f2c1a".to_string(),
        },
        Millis(1_000),
    );
    assert!(step.effects.is_empty(), "{:?}", step.effects);
    assert_eq!(step.routed, None);
    assert_eq!(conn.state(), ConnState::Connecting);
    // The handshake deadline still governs the live attempt.
    let step = conn.on_input(ConnInput::Tick, Millis(10_000));
    assert_eq!(step.effects[0], ConnEffect::CloseTransport);
    assert_eq!(conn.state(), ConnState::Backoff);
}

#[test]
fn a_failed_connect_backs_off_without_claiming_a_detach() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    let step = conn.on_input(ConnInput::ConnectFailed, Millis(0));
    assert_eq!(conn.state(), ConnState::Backoff);
    assert_eq!(step.effects.len(), 1);
    assert!(matches!(step.effects[0], ConnEffect::SetWakeup(Some(_))));
}

/// The backoff deadlines of `count` successive failed connects, each fired to
/// get back to `Connecting` for the next one.
fn backoff_delays(config: ConnConfig, count: usize) -> Vec<u64> {
    let (mut conn, _) = Connection::start(config, Millis(0));
    let mut delays = Vec::new();
    for _ in 0..count {
        let step = conn.on_input(ConnInput::ConnectFailed, Millis(0));
        let Some(Millis(at)) = wakeup(&step.effects) else {
            panic!("backoff arms a deadline");
        };
        delays.push(at);
        conn.on_input(ConnInput::Tick, Millis(at));
    }
    delays
}

/// The nominal schedule the jitter band is measured against.
const NOMINALS: [u64; 8] = [3_000, 6_000, 12_000, 24_000, 48_000, 60_000, 60_000, 60_000];

/// The nominal doubles and caps; equal jitter keeps every draw inside
/// `[nominal/2, nominal]`, so backoff stays meaningful while a fleet
/// decorrelates.
#[test]
fn backoff_doubles_within_its_jitter_band_and_caps() {
    for (step, nominal) in backoff_delays(config(), 8).iter().zip(NOMINALS) {
        assert!(
            *step >= nominal / 2 && *step <= nominal,
            "delay {step} outside [{}, {nominal}]",
            nominal / 2
        );
    }
}

/// The jitter is load-spreading entropy, so the seed must actually reach the
/// draw: two attachers of one fleet must not share a reconnect schedule, and one
/// attacher's own draws must not sit at a fixed point in the band.
#[test]
fn different_jitter_seeds_produce_different_backoff_schedules() {
    let ours = backoff_delays(config(), 8);
    let theirs = backoff_delays(
        ConnConfig {
            backoff_jitter_seed: 0xD1FF,
            ..config()
        },
        8,
    );
    assert_ne!(ours, theirs, "a fleet on one seed reconnects in lockstep");

    assert!(
        ours.iter()
            .zip(NOMINALS)
            .any(|(delay, nominal)| *delay != nominal / 2),
        "every draw at the band floor means the jitter never moved: {ours:?}"
    );
}

#[test]
fn a_completed_handshake_resets_the_backoff_schedule() {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    for _ in 0..4 {
        let step = conn.on_input(ConnInput::ConnectFailed, Millis(0));
        let Some(Millis(at)) = wakeup(&step.effects) else {
            panic!("backoff arms a deadline");
        };
        conn.on_input(ConnInput::Tick, Millis(at));
    }
    conn.on_input(ConnInput::Opened, Millis(0));
    conn.on_input(peer_hello(SUPPORTED_VERSIONS), Millis(0));
    conn.on_input(frame(welcome_frame(SUPPORTED_VERSIONS.max)), Millis(0));
    let step = conn.on_input(
        ConnInput::Disconnected {
            code: None,
            reason: String::new(),
        },
        Millis(0),
    );
    let Some(Millis(at)) = wakeup(&step.effects) else {
        panic!("backoff arms a deadline");
    };
    assert!(
        (1_500..=3_000).contains(&at),
        "first step again, not the fifth: {at}"
    );
}

#[test]
fn the_embedders_own_fatal_takes_the_ordinary_terminal_path() {
    let mut conn = attached();
    let effects = conn.go_fatal("bindings document failed validation".to_string());
    assert_eq!(conn.state(), ConnState::Terminal);
    assert_eq!(effects[0], ConnEffect::CloseTransport);
    assert_eq!(
        fatal_detail(&effects),
        "bindings document failed validation"
    );
    assert_eq!(wakeup(&effects), None);
}

#[test]
fn an_embedder_requested_close_is_terminal_and_silent() {
    let mut conn = attached();
    let effects = conn.close();
    assert_eq!(conn.state(), ConnState::Terminal);
    assert_eq!(
        effects,
        vec![ConnEffect::CloseTransport, ConnEffect::SetWakeup(None)]
    );
}

/// After the death decision, in-flight transport and timer events are expected
/// and absorbed — peer input never panics, and a terminal state never revives.
#[test]
fn a_terminal_connection_absorbs_every_further_input() {
    let mut conn = attached();
    conn.go_fatal("done".to_string());
    for input in [
        ConnInput::Opened,
        ConnInput::ConnectFailed,
        ConnInput::Disconnected {
            code: Some(4001),
            reason: String::new(),
        },
        frame(ServerFrame::Heartbeat),
        ConnInput::Frame(WireMessage::Binary(Vec::new())),
        ConnInput::Tick,
    ] {
        let step = conn.on_input(input, Millis(1_000_000));
        assert!(step.effects.is_empty(), "{:?}", step.effects);
        assert_eq!(step.routed, None);
        assert_eq!(conn.state(), ConnState::Terminal);
    }
}

/// A frame from the connection that was just torn down is an ordinary async
/// race, not a bug.
#[test]
fn a_straggler_from_a_dropped_transport_is_absorbed_while_backing_off() {
    let mut conn = attached();
    conn.on_input(
        ConnInput::Disconnected {
            code: None,
            reason: String::new(),
        },
        Millis(0),
    );
    let step = conn.on_input(frame(ServerFrame::Heartbeat), Millis(0));
    assert!(step.effects.is_empty());
    assert_eq!(conn.state(), ConnState::Backoff);
}

/// A host-side precondition failure is terminal wherever it is raised — it is
/// the same death as a protocol error, with its own diagnosis.
#[test]
fn a_host_fatal_is_terminal_from_any_live_state() {
    for mut conn in [
        {
            let (c, _) = Connection::start(config(), Millis(0));
            c
        },
        attached(),
    ] {
        let step = conn.on_input(
            ConnInput::HostFatal {
                detail: "the device clock reads before the Unix epoch".to_string(),
            },
            Millis(0),
        );
        assert_eq!(conn.state(), ConnState::Terminal);
        assert!(fatal_detail(&step.effects).contains("Unix epoch"));
    }
}

#[test]
fn a_dropped_connection_forgets_the_version_it_negotiated() {
    let mut conn = attached_at(config(), SUPPORTED_VERSIONS.max);
    conn.on_input(
        ConnInput::Disconnected {
            code: None,
            reason: String::new(),
        },
        Millis(0),
    );
    assert_eq!(conn.version(), None);
}

fn blob_door() -> BlobFacts {
    BlobFacts {
        max_blob_bytes: 1 << 26,
        max_chunk_bytes: 1 << 18,
        max_handles: 64,
        max_bytes_held: 1 << 28,
        max_inflight_reads: 4,
        upload: true,
    }
}

/// A v6 connection that has agreed a version and is handed `blobs` in its
/// `Welcome`.
fn welcome_v6_with(blobs: BlobFacts) -> (Connection, ConnStep) {
    let (mut conn, _) = Connection::start(config(), Millis(0));
    conn.on_input(ConnInput::Opened, Millis(0));
    conn.on_input(peer_hello(VersionRange::exactly(6)), Millis(0));
    let mut welcome = welcome_frame(6);
    let ServerFrame::Welcome { blobs: door, .. } = &mut welcome else {
        unreachable!("welcome_frame builds a Welcome")
    };
    *door = Some(blobs);
    let step = conn.on_input(frame_at(6, welcome), Millis(0));
    (conn, step)
}

/// A zero chunk bound never advances an upload or a read: the plane would
/// spin on empty chunks. The peer's number is refused.
#[test]
fn a_welcome_stating_a_zero_blob_chunk_bound_is_fatal() {
    let (conn, step) = welcome_v6_with(BlobFacts {
        max_chunk_bytes: 0,
        ..blob_door()
    });
    assert_eq!(conn.state(), ConnState::Terminal);
    assert!(
        fatal_detail(&step.effects).contains("zero blob max_chunk_bytes"),
        "{:?}",
        step.effects
    );
}

/// A zero read window never sends a read: every read would hang unanswered.
#[test]
fn a_welcome_stating_a_zero_blob_read_window_is_fatal() {
    let (conn, step) = welcome_v6_with(BlobFacts {
        max_inflight_reads: 0,
        ..blob_door()
    });
    assert_eq!(conn.state(), ConnState::Terminal);
    assert!(
        fatal_detail(&step.effects).contains("zero blob max_inflight_reads"),
        "{:?}",
        step.effects
    );
}

/// A zero handle bound hangs nothing: the plane refuses every create and open
/// locally with a typed error. It is a door that admits nothing, and is
/// accepted as stated.
#[test]
fn a_welcome_stating_a_zero_handle_bound_attaches() {
    let (conn, step) = welcome_v6_with(BlobFacts {
        max_handles: 0,
        ..blob_door()
    });
    assert_eq!(conn.state(), ConnState::Active);
    assert!(
        matches!(&step.effects[0], ConnEffect::Emit(ConnEvent::Attached(facts))
            if facts.blobs.map(|b| b.max_handles) == Some(0)),
        "{:?}",
        step.effects
    );
}

/// The facts' blob door is what `Welcome.blobs` states: present on a v6
/// attachment whose server opened one, absent on v5.
#[test]
fn attachment_facts_carry_the_welcomes_blob_door() {
    let door = blob_door();
    for (version, blobs) in [(6, Some(door)), (5, None)] {
        let (mut conn, _) = Connection::start(config(), Millis(0));
        conn.on_input(ConnInput::Opened, Millis(0));
        conn.on_input(peer_hello(VersionRange::exactly(version)), Millis(0));
        let step = conn.on_input(
            frame_at(
                version,
                ServerFrame::Welcome {
                    version,
                    participant_id: "surface:console".to_string(),
                    session_id: "sess-1".to_string(),
                    heartbeat_secs: HEARTBEAT_SECS,
                    max_body_bytes: 65_536,
                    max_frame_bytes: 70_000,
                    alert_granted: true,
                    blobs,
                },
            ),
            Millis(0),
        );
        let ConnEffect::Emit(ConnEvent::Attached(facts)) = &step.effects[0] else {
            panic!("expected Attached, got {:?}", step.effects);
        };
        assert_eq!(facts.blobs, blobs, "v{version}");
        assert_eq!(facts.blobs(), blobs.as_ref(), "v{version}");
    }
}
