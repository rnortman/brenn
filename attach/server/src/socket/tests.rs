//! Socket-lifecycle tests: the handshake against a stream of websocket messages,
//! and the writer against a sink of them.

use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use brenn_attach_proto::{ClientFrame, SUPPORTED_VERSIONS, VersionRange};
use futures::stream;
use uuid::Uuid;

use super::*;
use crate::test_support::{AttachCtxBuilder, TEST_BODY_BYTES, TestProfile};

/// A client frame as the v4 text message it is written as.
fn client_text(frame: &ClientFrame) -> Message {
    let WireMessage::Text(text) = Codec::negotiated(4).encode_client(frame) else {
        panic!("a v4 frame is text");
    };
    Message::Text(text.into())
}

/// A `Hello` from a peer speaking `[min, max]`.
fn client_hello(min: u32, max: u32) -> Message {
    let frame = ClientFrame::Hello {
        versions: VersionRange { min, max },
        ident: "test-attacher".to_string(),
    };
    client_text(&frame)
}

/// A handshake over exactly these inbound messages, with a bound no test reaches
/// except the one about the bound.
async fn handshake(messages: Vec<Result<Message, axum::Error>>) -> Handshake {
    let mut stream = stream::iter(messages);
    read_client_hello(&mut stream, Duration::from_secs(60), SUPPORTED_VERSIONS).await
}

fn agreed(verdict: Handshake) -> u32 {
    match verdict {
        Handshake::Agreed(version) => version,
        Handshake::Incompatible(range) => panic!("expected agreement, got incompatible {range:?}"),
        Handshake::Violation(detail) => panic!("expected agreement, got violation: {detail}"),
        Handshake::Disconnect => panic!("expected agreement, got disconnect"),
    }
}

fn violation(verdict: Handshake) -> String {
    match verdict {
        Handshake::Violation(detail) => detail,
        Handshake::Agreed(version) => panic!("expected a violation, got agreement on {version}"),
        Handshake::Incompatible(range) => {
            panic!("expected a violation, got incompatible {range:?}")
        }
        Handshake::Disconnect => panic!("expected a violation, got disconnect"),
    }
}

/// The two ends deploying the same build is the ordinary case, and the version
/// it agrees on is this build's own.
#[tokio::test]
async fn matching_ranges_agree_on_this_builds_version() {
    let range = SUPPORTED_VERSIONS;
    assert_eq!(
        agreed(handshake(vec![Ok(client_hello(range.min, range.max))]).await),
        range.max
    );
}

/// A peer that can speak more than this build does not force it up: the
/// agreement is the highest *both* hold.
#[tokio::test]
async fn a_wider_peer_range_agrees_on_the_highest_both_speak() {
    assert_eq!(
        agreed(handshake(vec![Ok(client_hello(SUPPORTED_VERSIONS.min, 99))]).await),
        SUPPORTED_VERSIONS.max
    );
}

/// A peer whose whole range sits above this build's is conforming — it stated
/// what it speaks — so the answer is a close carrying its range for the log, not
/// a security event.
#[tokio::test]
async fn a_disjoint_peer_range_is_incompatible_not_a_violation() {
    let peer = VersionRange {
        min: SUPPORTED_VERSIONS.max + 1,
        max: SUPPORTED_VERSIONS.max + 4,
    };
    match handshake(vec![Ok(client_hello(peer.min, peer.max))]).await {
        Handshake::Incompatible(range) => assert_eq!(range, peer),
        _ => panic!("expected incompatible"),
    }
}

/// An empty range (`min > max`) needs no check of its own: it overlaps nothing,
/// so it falls out of the negotiation as an ordinary incompatibility.
#[tokio::test]
async fn an_empty_peer_range_is_incompatible() {
    assert!(matches!(
        handshake(vec![Ok(client_hello(9, 2))]).await,
        Handshake::Incompatible(VersionRange { min: 9, max: 2 })
    ));
}

/// Liveness frames are not application frames, so they do not stand in for the
/// `Hello` the handshake is waiting for.
#[tokio::test]
async fn liveness_frames_ahead_of_the_hello_are_skipped() {
    let messages = vec![
        Ok(Message::Ping(Vec::new().into())),
        Ok(Message::Pong(Vec::new().into())),
        Ok(client_hello(SUPPORTED_VERSIONS.min, SUPPORTED_VERSIONS.max)),
    ];
    assert_eq!(agreed(handshake(messages).await), SUPPORTED_VERSIONS.max);
}

/// Until a version is agreed there is no schema under which a second frame kind
/// could be read, so anything else first is non-conforming.
#[tokio::test]
async fn a_first_frame_that_is_not_hello_is_a_violation() {
    let subscribe = ClientFrame::Subscribe {
        channel: "brenn:demo".to_string(),
        push_depth: 1,
        retain_depth: 1,
        resume: None,
    };
    let text = client_text(&subscribe);
    assert_eq!(
        violation(handshake(vec![Ok(text)]).await),
        "first client frame is not Hello"
    );
}

/// The first frame is classified by its `type` tag alone, since no version is
/// in force to read the rest by: a malformed frame of another kind is still
/// "not Hello".
#[tokio::test]
async fn a_malformed_first_frame_of_another_kind_is_not_hello() {
    let text = Message::Text(r#"{"type":"Subscribe","channel":7}"#.into());
    assert_eq!(
        violation(handshake(vec![Ok(text)]).await),
        "first client frame is not Hello"
    );
}

/// The peer's range is negotiated against the range the route serves, not
/// against everything this build speaks.
#[tokio::test]
async fn the_hello_negotiates_against_the_served_range() {
    let served = VersionRange::exactly(SUPPORTED_VERSIONS.min);
    let mut stream = stream::iter(vec![Ok(client_hello(served.min, served.max + 3))]);
    assert_eq!(
        agreed(read_client_hello(&mut stream, Duration::from_secs(60), served).await),
        served.min
    );
    let mut stream = stream::iter(vec![Ok(client_hello(served.max + 1, served.max + 3))]);
    assert!(matches!(
        read_client_hello(&mut stream, Duration::from_secs(60), served).await,
        Handshake::Incompatible(_)
    ));
}

/// A remote route serves every supported version and the surface route one:
/// each offer meets the served range at the highest version both hold, or at
/// none.
#[tokio::test]
async fn each_offer_against_each_served_range() {
    let both = SUPPORTED_VERSIONS;
    let v4 = VersionRange::exactly(4);
    // A peer ahead of this build, with and without a version in common.
    let ahead_reaching_back = VersionRange {
        min: 4,
        max: both.max + 1,
    };
    let ahead = VersionRange {
        min: both.max + 1,
        max: both.max + 2,
    };
    let cases = [
        (both, VersionRange::exactly(4), Some(4)),
        (both, VersionRange::exactly(5), Some(5)),
        (both, VersionRange::exactly(6), Some(6)),
        (both, VersionRange::exactly(7), Some(7)),
        (both, VersionRange::exactly(8), Some(8)),
        (both, VersionRange { min: 4, max: 5 }, Some(5)),
        (both, ahead_reaching_back, Some(both.max)),
        (both, ahead, None),
        (v4, VersionRange::exactly(5), None),
        (v4, VersionRange { min: 4, max: 5 }, Some(4)),
    ];
    for (served, offered, expected) in cases {
        let mut stream = stream::iter(vec![Ok(client_hello(offered.min, offered.max))]);
        let outcome = read_client_hello(&mut stream, Duration::from_secs(60), served).await;
        match expected {
            Some(version) => assert_eq!(agreed(outcome), version, "{served:?} vs {offered:?}"),
            None => assert!(
                matches!(outcome, Handshake::Incompatible(_)),
                "{served:?} vs {offered:?}"
            ),
        }
    }
}

/// The `Hello` shape is frozen across every version, so junk here is a client
/// that cannot speak the handshake — and its bytes never reach the security log.
#[tokio::test]
async fn unparseable_text_is_a_violation_that_never_echoes_it() {
    let junk = Message::Text("{\"type\":\"Hello\",\"smuggled\":\"CANARY\"}".into());
    let detail = violation(handshake(vec![Ok(junk)]).await);
    assert_eq!(detail, "unparseable client frame before Hello");
    assert!(!detail.contains("CANARY"), "payload echoed: {detail}");
}

/// The `Hello` is a text frame in every version, so a binary message before it
/// is not a handshake.
#[tokio::test]
async fn a_binary_frame_before_the_hello_is_a_violation() {
    assert_eq!(
        violation(handshake(vec![Ok(Message::Binary(Vec::new().into()))]).await),
        "binary frame before Hello"
    );
}

/// A peer that opens a socket and closes it said nothing wrong.
#[tokio::test]
async fn a_close_before_the_hello_is_a_disconnect() {
    assert!(matches!(
        handshake(vec![Ok(Message::Close(None))]).await,
        Handshake::Disconnect
    ));
    assert!(matches!(handshake(vec![]).await, Handshake::Disconnect));
}

/// The read cap firing is tampering or a serious client bug — no config-legal
/// frame can reach it — so it is fail2ban signal even before a version is agreed.
#[tokio::test]
async fn an_oversized_frame_before_the_hello_is_a_violation() {
    let err = axum::Error::new(tungstenite::Error::Capacity(
        tungstenite::error::CapacityError::MessageTooLong {
            size: 4_000_000,
            max_size: 1_000,
        },
    ));
    assert_eq!(
        violation(handshake(vec![Err(err)]).await),
        "inbound frame exceeds size cap"
    );
}

/// Every other read error is the network, not the peer: tear down, no security
/// event.
#[tokio::test]
async fn an_ordinary_read_error_before_the_hello_is_a_disconnect() {
    let err = axum::Error::new(std::io::Error::other("connection reset"));
    assert!(matches!(
        handshake(vec![Err(err)]).await,
        Handshake::Disconnect
    ));
}

/// The attacher sends `Hello` first without waiting, so silence past the bound is
/// a client holding an attachment slot without attaching.
#[tokio::test(start_paused = true)]
async fn silence_past_the_bound_is_a_violation() {
    let mut quiet = stream::pending::<Result<Message, axum::Error>>();
    let verdict = read_client_hello(&mut quiet, Duration::from_secs(45), SUPPORTED_VERSIONS).await;
    assert_eq!(violation(verdict), "no Hello within 45s of upgrade");
}

#[test]
fn the_server_hello_states_the_served_range_and_ident() {
    match server_hello(VersionRange::exactly(4), "brenn-server-test") {
        ServerFrame::Hello { versions, ident } => {
            assert_eq!(versions, VersionRange::exactly(4));
            assert_eq!(ident, "brenn-server-test");
        }
        _ => panic!("expected Hello"),
    }
}

// ---------------------------------------------------------------------------
// Welcome
// ---------------------------------------------------------------------------

/// An attachment context carrying only what `Welcome` reads: an identity, a
/// session id, a body cap, and a grant.
fn welcome_ctx(alert_granted: bool) -> (AttachSessionCtx, Uuid) {
    let session_id = Uuid::new_v4();
    let (ctx, _rx) = AttachCtxBuilder::new(TestProfile {
        alert_granted,
        ..TestProfile::new()
    })
    .session_id(session_id)
    .build();
    (ctx, session_id)
}

#[tokio::test]
async fn welcome_states_the_transport_contract_of_this_attachment() {
    let (ctx, session_id) = welcome_ctx(false);
    match welcome(&ctx, 4, 20) {
        ServerFrame::Welcome {
            version,
            participant_id,
            session_id: id,
            heartbeat_secs,
            max_body_bytes,
            max_frame_bytes,
            alert_granted,
            blobs: None,
        } => {
            assert_eq!(version, 4);
            assert_eq!(participant_id, "surface:deskbar");
            assert_eq!(id, session_id.simple().to_string());
            assert_eq!(heartbeat_secs, 20);
            assert_eq!(max_body_bytes, TEST_BODY_BYTES as u64);
            assert_eq!(
                max_frame_bytes,
                Codec::negotiated(4).max_client_frame_bytes(TEST_BODY_BYTES) as u64
            );
            assert!(!alert_granted);
        }
        _ => panic!("expected Welcome"),
    }
}

/// The grant is the profile's answer and nothing else — an attacher learns its
/// rights from the server rather than guessing them.
#[tokio::test]
async fn welcome_advertises_the_profiles_alert_grant() {
    let (granted, _) = welcome_ctx(true);
    assert!(matches!(
        welcome(&granted, 4, 20),
        ServerFrame::Welcome {
            alert_granted: true,
            ..
        }
    ));
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// How the sink under test behaves: take everything, fail the next write, or
/// never complete one.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SinkMode {
    Record,
    Fail,
    Stall,
}

/// A `Sink<Message>` standing in for the socket half, recording what the writer
/// hands it.
struct TestSink {
    mode: SinkMode,
    written: Arc<Mutex<Vec<Message>>>,
}

impl TestSink {
    fn new(mode: SinkMode) -> (Self, Arc<Mutex<Vec<Message>>>) {
        let written = Arc::new(Mutex::new(Vec::new()));
        (
            TestSink {
                mode,
                written: written.clone(),
            },
            written,
        )
    }
}

impl Sink<Message> for TestSink {
    type Error = String;

    fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), String>> {
        match self.mode {
            SinkMode::Record => Poll::Ready(Ok(())),
            SinkMode::Fail => Poll::Ready(Err("sink is broken".to_string())),
            SinkMode::Stall => Poll::Pending,
        }
    }

    fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), String> {
        self.written.lock().expect("written poisoned").push(item);
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), String>> {
        self.poll_ready(cx)
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), String>> {
        Poll::Ready(Ok(()))
    }
}

/// The writer under test, its session having agreed `version` (`None`: still
/// negotiating).
fn spawn_writer(
    sink: TestSink,
    rx: mpsc::Receiver<Outbound>,
    close_rx: oneshot::Receiver<CloseReason>,
    heartbeat: Duration,
    version: Option<u32>,
) -> (tokio::task::JoinHandle<()>, Arc<OnceLock<u32>>) {
    let cell = Arc::new(OnceLock::new());
    if let Some(version) = version {
        cell.set(version).unwrap();
    }
    let writer = tokio::spawn(writer_task(
        sink,
        rx,
        close_rx,
        heartbeat,
        Arc::clone(&cell),
    ));
    (writer, cell)
}

/// The frames the writer wrote, in order, decoded with the v4 codec — liveness
/// pings and close frames dropped. A message the codec cannot decode fails the
/// test.
fn written_frames(written: &Arc<Mutex<Vec<Message>>>) -> Vec<ServerFrame> {
    let codec = Codec::negotiated(4);
    written
        .lock()
        .expect("written poisoned")
        .iter()
        .filter_map(|msg| {
            let wire = match msg {
                Message::Text(text) => WireMessage::Text(text.as_str().to_string()),
                Message::Binary(bytes) => WireMessage::Binary(bytes.to_vec()),
                _ => return None,
            };
            Some(
                codec
                    .decode_server(wire)
                    .unwrap_or_else(|err| panic!("the writer wrote an undecodable message: {err}")),
            )
        })
        .collect()
}

/// How many native pings the writer emitted.
fn written_pings(written: &Arc<Mutex<Vec<Message>>>) -> usize {
    written
        .lock()
        .expect("written poisoned")
        .iter()
        .filter(|msg| matches!(msg, Message::Ping(_)))
        .count()
}

/// The writer is the connection's one serializer: frames reach the socket in the
/// order the session enqueued them, and dropping the sender is what ends it.
#[tokio::test]
async fn the_writer_serializes_in_order_and_exits_when_the_session_drops_its_sender() {
    let (sink, written) = TestSink::new(SinkMode::Record);
    let (tx, rx) = mpsc::channel(4);
    // A heartbeat far past the test's own lifetime: this test is about the frame
    // path, and an idle tick would add frames nobody enqueued.
    let (_close_tx, close_rx) = oneshot::channel();
    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(3600), Some(4));

    tx.send(server_hello(SUPPORTED_VERSIONS, "brenn-server-test").into())
        .await
        .unwrap();
    tx.send(ServerFrame::Heartbeat.into()).await.unwrap();
    drop(tx);
    writer.await.unwrap();

    assert!(matches!(
        written_frames(&written).as_slice(),
        [ServerFrame::Hello { .. }, ServerFrame::Heartbeat]
    ));
}

/// Idle liveness is both probes at once: the native ping the transport sees, and
/// the application `Heartbeat` a browser websocket can actually observe.
#[tokio::test(start_paused = true)]
async fn an_idle_tick_writes_a_ping_and_a_heartbeat() {
    let (sink, written) = TestSink::new(SinkMode::Record);
    let (tx, rx) = mpsc::channel(4);
    let (_close_tx, close_rx) = oneshot::channel();
    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(10), Some(4));

    tokio::time::sleep(Duration::from_secs(11)).await;
    assert_eq!(written_pings(&written), 1);
    assert!(matches!(
        written_frames(&written).as_slice(),
        [ServerFrame::Heartbeat]
    ));

    drop(tx);
    writer.await.unwrap();
}

/// A tick that follows real traffic still probes, but adds no idle `Heartbeat`:
/// the frame already proved the connection alive.
#[tokio::test(start_paused = true)]
async fn a_frame_written_since_the_tick_suppresses_the_idle_heartbeat() {
    let (sink, written) = TestSink::new(SinkMode::Record);
    let (tx, rx) = mpsc::channel(4);
    let (_close_tx, close_rx) = oneshot::channel();
    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(10), Some(4));

    tx.send(server_hello(SUPPORTED_VERSIONS, "brenn-server-test").into())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert_eq!(written_pings(&written), 1);
    assert!(
        matches!(
            written_frames(&written).as_slice(),
            [ServerFrame::Hello { .. }]
        ),
        "the idle heartbeat rode along anyway"
    );

    drop(tx);
    writer.await.unwrap();
}

/// A dead sink ends the writer, which drops its receiver — the session's own
/// teardown signal.
#[tokio::test]
async fn a_sink_error_exits_the_writer() {
    let (sink, written) = TestSink::new(SinkMode::Fail);
    let (tx, rx) = mpsc::channel(4);
    let (_close_tx, close_rx) = oneshot::channel();
    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(3600), Some(4));

    tx.send(ServerFrame::Heartbeat.into()).await.unwrap();
    writer.await.unwrap();
    assert!(written_frames(&written).is_empty());
    // The session learns of it the same way it learns of any writer exit.
    assert!(tx.send(ServerFrame::Heartbeat.into()).await.is_err());
}

/// A reader that stops draining cannot pin the connection open: the watchdog
/// bounds every write, and a write still pending past it tears the session down.
#[tokio::test(start_paused = true)]
async fn a_stalled_sink_exits_the_writer_after_the_watchdog() {
    let (sink, written) = TestSink::new(SinkMode::Stall);
    let (tx, rx) = mpsc::channel(4);
    let (_close_tx, close_rx) = oneshot::channel();
    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(10), Some(4));

    tx.send(ServerFrame::Heartbeat.into()).await.unwrap();
    writer.await.unwrap();
    assert!(written_frames(&written).is_empty());
    assert!(tx.send(ServerFrame::Heartbeat.into()).await.is_err());
}

fn written_closes(written: &Arc<Mutex<Vec<Message>>>) -> Vec<(u16, String)> {
    written
        .lock()
        .expect("written poisoned")
        .iter()
        .filter_map(|msg| match msg {
            Message::Close(Some(frame)) => Some((frame.code, frame.reason.to_string())),
            _ => None,
        })
        .collect()
}

/// A host-initiated close writes the code and reason the caller named, and ends
/// the writer — which is what tears the session down.
#[tokio::test]
async fn a_host_close_writes_the_close_frame_and_exits_the_writer() {
    let (sink, written) = TestSink::new(SinkMode::Record);
    let (tx, rx) = mpsc::channel(4);
    let (close_tx, close_rx) = oneshot::channel();
    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(3600), Some(4));

    close_tx
        .send(CloseReason::new(3003, "surface retired"))
        .expect("writer is listening");
    writer.await.unwrap();

    assert_eq!(
        written_closes(&written),
        vec![(3003, "surface retired".to_string())]
    );
    assert!(tx.send(ServerFrame::Heartbeat.into()).await.is_err());
}

/// Frames already queued when the close is decided still reach the peer: they
/// answer requests it made before anything was retired, and the queue is bounded
/// so the flush is too.
#[tokio::test]
async fn a_host_close_flushes_what_was_already_queued_first() {
    let (sink, written) = TestSink::new(SinkMode::Record);
    let (tx, rx) = mpsc::channel(4);
    let (close_tx, close_rx) = oneshot::channel();

    tx.send(server_hello(SUPPORTED_VERSIONS, "brenn-server-test").into())
        .await
        .unwrap();
    tx.send(ServerFrame::Heartbeat.into()).await.unwrap();
    close_tx
        .send(CloseReason::new(3002, "surface reconfigured"))
        .expect("receiver is alive");

    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(3600), Some(4));
    writer.await.unwrap();

    assert!(matches!(
        written_frames(&written).as_slice(),
        [ServerFrame::Hello { .. }, ServerFrame::Heartbeat]
    ));
    assert_eq!(
        written_closes(&written),
        vec![(3002, "surface reconfigured".to_string())]
    );
}

/// A session that drops its close sender without using it is an ordinary
/// teardown: no close frame, and the writer still exits on its receiver.
#[tokio::test]
async fn dropping_the_close_sender_writes_no_close_frame() {
    let (sink, written) = TestSink::new(SinkMode::Record);
    let (tx, rx) = mpsc::channel(4);
    let (close_tx, close_rx) = oneshot::channel();
    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(3600), Some(4));

    tx.send(ServerFrame::Heartbeat.into()).await.unwrap();
    drop(close_tx);
    drop(tx);
    writer.await.unwrap();

    assert!(written_closes(&written).is_empty());
    assert!(matches!(
        written_frames(&written).as_slice(),
        [ServerFrame::Heartbeat]
    ));
}

/// **The production ordering: the session hands over the close reason and drops
/// its frame sender in the same breath.** Both select arms are then ready on the
/// first poll and `select!` picks between them at random, so the close arm and
/// the `rx`-closed arm's `try_recv` recovery are each reached. Repeated because
/// that is what makes the coin land both ways: without the `try_recv` the run
/// where the closed-`rx` arm wins writes no close frame, and the peer
/// reconnect-loops instead of learning why it was closed.
#[tokio::test]
async fn a_close_racing_the_senders_drop_still_writes_the_close_frame() {
    for attempt in 0..64 {
        let (sink, written) = TestSink::new(SinkMode::Record);
        let (tx, rx) = mpsc::channel(4);
        let (close_tx, close_rx) = oneshot::channel();

        close_tx
            .send(CloseReason::new(3002, "surface reconfigured"))
            .expect("receiver is alive");
        drop(tx);

        let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(3600), Some(4));
        writer.await.unwrap();

        assert_eq!(
            written_closes(&written),
            vec![(3002, "surface reconfigured".to_string())],
            "attempt {attempt}: whichever arm won the tie, the peer is told why",
        );
    }
}

/// Before a version is in force there is no schema to write a `Heartbeat` in:
/// an idle tick then writes the native ping alone, and the idle `Heartbeat`
/// joins it once the opening sequence has set the version.
#[tokio::test(start_paused = true)]
async fn no_idle_heartbeat_is_written_before_a_version_is_in_force() {
    let (sink, written) = TestSink::new(SinkMode::Record);
    let (tx, rx) = mpsc::channel(4);
    let (_close_tx, close_rx) = oneshot::channel();
    let (writer, version) = spawn_writer(sink, rx, close_rx, Duration::from_secs(10), None);

    tokio::time::sleep(Duration::from_secs(11)).await;
    assert_eq!(written_pings(&written), 1);
    assert!(written_frames(&written).is_empty());

    version.set(4).unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(written_pings(&written), 2);
    assert!(matches!(
        written_frames(&written).as_slice(),
        [ServerFrame::Heartbeat]
    ));

    drop(tx);
    writer.await.unwrap();
}

/// `Hello` is written in its frozen shell before any version is set.
#[tokio::test]
async fn the_hello_is_written_before_a_version_is_in_force() {
    let (sink, written) = TestSink::new(SinkMode::Record);
    let (tx, rx) = mpsc::channel(4);
    let (_close_tx, close_rx) = oneshot::channel();
    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(3600), None);

    tx.send(server_hello(SUPPORTED_VERSIONS, "brenn-server-test").into())
        .await
        .unwrap();
    drop(tx);
    writer.await.unwrap();

    let written = written.lock().expect("written poisoned");
    let [Message::Text(text)] = written.as_slice() else {
        panic!("expected one text message, got {written:?}");
    };
    assert_eq!(
        WireMessage::Text(text.as_str().to_string()),
        encode_server_hello(SUPPORTED_VERSIONS, "brenn-server-test")
    );
}

/// Any other frame with no version set is a host bug: the writer panics rather
/// than guess an encoding.
#[tokio::test]
async fn a_frame_before_a_version_is_in_force_panics_the_writer() {
    let (sink, _written) = TestSink::new(SinkMode::Record);
    let (tx, rx) = mpsc::channel(4);
    let (_close_tx, close_rx) = oneshot::channel();
    let (writer, _) = spawn_writer(sink, rx, close_rx, Duration::from_secs(3600), None);

    tx.send(ServerFrame::Heartbeat.into()).await.unwrap();
    let err = writer.await.unwrap_err();
    assert!(err.is_panic());
}
