//! Positions against the scripted server: the starting map, acknowledgement
//! in each mode, the snapshot, and the drops a position survives.

use brenn_attach_proto::VIOLATION_CLOSE_CODE;

use super::*;

const THIRD: &str = "ephemeral:lab.third";

fn positions(entries: &[(&str, &str)]) -> BTreeMap<String, Cursor> {
    entries
        .iter()
        .map(|(channel, token)| (channel.to_string(), cursor(token)))
        .collect()
}

/// Subscribe `channel` under `resume`, let `answer` play the server once the
/// `Subscribe` is read, and return the claim it carried with the call's
/// result.
fn subscribe_with(
    client: &BlockingClient,
    socket: &Socket,
    channel: &str,
    resume: ResumePolicy,
    answer: impl FnOnce(&Socket),
) -> (Option<Cursor>, Result<SubscribeAnswer, CallError>) {
    thread::scope(|scope| {
        let call =
            scope.spawn(|| client.subscribe(channel, depths(), resume, PATIENCE, &mut never()));
        let ClientFrame::Subscribe {
            channel: sent,
            resume: claim,
            ..
        } = socket.next_frame()
        else {
            panic!("expected a Subscribe");
        };
        assert_eq!(sent, channel);
        answer(socket);
        (claim, call.join().unwrap())
    })
}

/// A `Resume` subscribe of `channel` the server opens; the claim it carried.
fn open(client: &BlockingClient, socket: &Socket, channel: &str) -> Option<Cursor> {
    let (claim, answer) = subscribe_with(client, socket, channel, ResumePolicy::Resume, |s| {
        s.send(opened(channel, 0, None))
    });
    assert_eq!(
        answer,
        Ok(SubscribeAnswer::Subscribed {
            replay_count: 0,
            gap: None
        })
    );
    claim
}

/// A `Resume` subscribe of `channel` that times out unanswered; the claim its
/// `Subscribe` carried.
fn time_out(client: &BlockingClient, socket: &Socket, channel: &str) -> Option<Cursor> {
    let short = Duration::from_millis(50);
    assert_eq!(
        client.subscribe(channel, depths(), ResumePolicy::Resume, short, &mut never()),
        Err(CallError::Timeout)
    );
    let ClientFrame::Subscribe { resume, .. } = socket.next_frame() else {
        panic!("expected a Subscribe");
    };
    resume
}

#[test]
fn attach_with_no_map_starts_every_channel_fresh() {
    let controls = Controls::new();
    let (client, socket) = controls.attached();
    assert_eq!(client.cursors(), BTreeMap::new());
    assert_eq!(open(&client, &socket, CHANNEL), None);
    assert_eq!(client.cursors(), BTreeMap::new());
}

#[test]
fn a_starting_cursor_is_presented_on_its_own_channel_only() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0"), (OTHER, "o0")]));

    assert_eq!(open(&client, &socket, THIRD), None);
    assert_eq!(open(&client, &socket, CHANNEL), Some(cursor("c0")));
    let (claim, answer) = subscribe_with(&client, &socket, OTHER, ResumePolicy::Cursorless, |s| {
        s.send(opened(OTHER, 0, None))
    });
    assert_eq!(claim, None, "a cursorless subscribe presents nothing");
    assert!(answer.is_ok());
    assert_eq!(
        client.cursors(),
        positions(&[(CHANNEL, "c0")]),
        "a cursorless subscribe gives up the channel's position"
    );

    drop_and_wait(&client, &socket);
    assert_eq!(
        client.cursors(),
        positions(&[(CHANNEL, "c0")]),
        "a drop gives up no position"
    );
}

/// End the attachment for good with a frame the client is never owed.
fn end_fatally(client: &BlockingClient, socket: &Socket) {
    socket.send(ServerFrame::PublishBatchResult {
        correlation: 9,
        outcome: PublishBatchOutcome::Ok,
    });
    wait_until("a fatal end", || {
        matches!(client.status(), Status::Ended(EndCause::Fatal { .. }))
    });
}

#[test]
fn the_snapshot_reports_acknowledged_positions_only() {
    let controls = Controls::new();
    let start = positions(&[(CHANNEL, "c0"), (OTHER, "o0")]);
    let (client, socket) = controls.attached_from(start.clone());
    assert_eq!(
        client.cursors(),
        start,
        "the starting map before any subscribe"
    );

    open(&client, &socket, CHANNEL);
    open(&client, &socket, OTHER);
    let (_, answer) = subscribe_with(&client, &socket, THIRD, ResumePolicy::Cursorless, |s| {
        s.send(opened(THIRD, 0, None))
    });
    assert!(answer.is_ok());
    assert_eq!(client.cursors(), start, "a subscribe moves no position");

    socket.send(deliver(
        CHANNEL,
        vec![row(CHANNEL, 1, 0), row(CHANNEL, 2, 0)],
    ));
    socket.send(deliver(THIRD, vec![row(THIRD, 1, 0)]));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(
        client.cursors(),
        start,
        "the delivery in hand is not counted"
    );
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c2"));
    assert_eq!(
        client.cursors(),
        positions(&[(CHANNEL, "c1"), (OTHER, "o0")])
    );
    assert_eq!(delivery(recv_now(&client)).channel, THIRD);
    assert_eq!(recv_now(&client), None);
    assert_eq!(
        client.cursors(),
        positions(&[(CHANNEL, "c2"), (OTHER, "o0")]),
        "a recv that times out counts the delivery before it; a quiet channel \
         keeps its start; a cursorless channel is never reported"
    );

    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 3, 0)]));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c3"));
    client.close();
    assert_eq!(
        client.cursors(),
        positions(&[(CHANNEL, "c3"), (OTHER, "o0")]),
        "close acknowledges the delivery in hand, and the snapshot answers after it"
    );
}

#[test]
fn the_snapshot_is_behind_unread_deliveries() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    open(&client, &socket, CHANNEL);
    socket.send(deliver(
        CHANNEL,
        vec![row(CHANNEL, 1, 0), row(CHANNEL, 2, 0), row(CHANNEL, 3, 0)],
    ));
    wait_until("three buffered deliveries", || buffered(&client) == 3);
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));

    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c2"));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
}

#[test]
fn an_unsubscribe_gives_up_the_position() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    open(&client, &socket, CHANNEL);
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    recv_now(&client);

    assert_eq!(client.unsubscribe(CHANNEL, &mut never()), Ok(()));
    assert!(matches!(
        socket.next_frame(),
        ClientFrame::Unsubscribe { .. }
    ));
    assert_eq!(recv_now(&client), None);
    assert_eq!(
        client.cursors(),
        BTreeMap::new(),
        "neither the start nor the delivery in hand outlives the unsubscribe"
    );
    assert_eq!(open(&client, &socket, CHANNEL), None);
}

#[test]
fn a_seeded_subscribe_that_times_out_keeps_its_position_for_the_retry() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    assert_eq!(time_out(&client, &socket, CHANNEL), Some(cursor("c0")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));

    socket.send(opened(CHANNEL, 0, None));
    assert!(matches!(
        socket.next_frame(),
        ClientFrame::Unsubscribe { .. }
    ));
    assert_eq!(open(&client, &socket, CHANNEL), Some(cursor("c0")));
}

#[test]
fn a_seeded_subscribe_answered_after_its_timeout_keeps_its_position_through_a_drop() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    time_out(&client, &socket, CHANNEL);
    socket.send(opened(CHANNEL, 0, None));
    assert!(matches!(
        socket.next_frame(),
        ClientFrame::Unsubscribe { .. }
    ));

    let second = controls.succeed();
    drop_and_wait(&client, &socket);
    reattach(&client, &second, "sess-2");
    second.no_frame();
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
    assert_eq!(open(&client, &second, CHANNEL), Some(cursor("c0")));
}

/// A first subscribe that presented a position and was cut by a drop fails to
/// its caller and is not repeated, but the position stays: the next subscribe
/// presents it.
#[test]
fn a_seeded_first_subscribe_cut_by_a_drop_keeps_its_place() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    let second = controls.succeed();
    let (claim, answer) = subscribe_with(
        &client,
        &socket,
        CHANNEL,
        ResumePolicy::Resume,
        Socket::drop_connection,
    );
    assert_eq!(claim, Some(cursor("c0")));
    assert_eq!(answer, Err(CallError::ConnectionLost { reason: gone() }));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));

    reattach(&client, &second, "sess-2");
    second.no_frame();
    assert!(matches!(recv_now(&client), Some(Event::Attached(_))));
    assert_eq!(open(&client, &second, CHANNEL), Some(cursor("c0")));
}

/// The server's violation close during a seeded subscribe is a detach like any
/// other: the call's error carries the code, the position stays, and the
/// client reattaches.
#[test]
fn a_violation_close_during_a_seeded_subscribe_keeps_the_place_and_reattaches() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    let second = controls.succeed();
    let (claim, answer) = subscribe_with(&client, &socket, CHANNEL, ResumePolicy::Resume, |s| {
        s.close_with(VIOLATION_CLOSE_CODE, "protocol violation")
    });
    assert_eq!(claim, Some(cursor("c0")));
    assert_eq!(
        answer,
        Err(CallError::ConnectionLost {
            reason: DetachReason::TransportClosed {
                code: Some(VIOLATION_CLOSE_CODE),
                reason: "protocol violation".to_string(),
            }
        })
    );
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));

    reattach(&client, &second, "sess-2");
    second.no_frame();
    assert_eq!(open(&client, &second, CHANNEL), Some(cursor("c0")));
}

/// A cursor the server cannot use is answered with a gap of its own reason,
/// which reaches the subscribe's answer as that reason.
#[test]
fn a_cursor_unusable_gap_reaches_the_answer() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    let gap = GapInfo {
        reason: GapReason::CursorUnusable,
    };
    let (claim, answer) = subscribe_with(&client, &socket, CHANNEL, ResumePolicy::Resume, |s| {
        s.send(opened(CHANNEL, 2, Some(gap)))
    });
    assert_eq!(claim, Some(cursor("c0")));
    assert_eq!(
        answer,
        Ok(SubscribeAnswer::Subscribed {
            replay_count: 2,
            gap: Some(gap)
        })
    );
}

#[test]
fn a_timed_out_seeded_subscribe_cut_by_a_drop_keeps_its_place() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    time_out(&client, &socket, CHANNEL);

    let second = controls.succeed();
    drop_and_wait(&client, &socket);
    assert!(matches!(recv_now(&client), Some(Event::Detached { .. })));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));

    reattach(&client, &second, "sess-2");
    second.no_frame();
    assert_eq!(open(&client, &second, CHANNEL), Some(cursor("c0")));
}

#[test]
fn a_retry_after_a_drop_presents_the_cursor_again() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    assert_eq!(time_out(&client, &socket, CHANNEL), Some(cursor("c0")));

    let second = controls.succeed();
    let answer = thread::scope(|scope| {
        let call = scope.spawn(|| {
            client.subscribe(
                CHANNEL,
                depths(),
                ResumePolicy::Resume,
                PATIENCE,
                &mut never(),
            )
        });
        // The retry states what is on the wire: no second frame.
        socket.no_frame();
        socket.drop_connection();
        call.join().unwrap()
    });
    assert_eq!(answer, Err(CallError::ConnectionLost { reason: gone() }));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
    reattach(&client, &second, "sess-2");
    second.no_frame();
    assert_eq!(open(&client, &second, CHANNEL), Some(cursor("c0")));
}

/// A retry stating other depths while the timed-out `Subscribe` is unanswered
/// is enacted by a restate at the answer; the restated `Subscribe` carries the
/// position, and a drop before its answer leaves the position for the next
/// subscribe.
#[test]
fn a_restated_seeded_subscribe_unanswered_at_a_drop_keeps_its_place() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    assert_eq!(time_out(&client, &socket, CHANNEL), Some(cursor("c0")));

    let wider = SubscriptionDepths {
        push_depth: 8,
        retain_depth: 8,
    };
    let second = controls.succeed();
    let answer = thread::scope(|scope| {
        let call = scope.spawn(|| {
            client.subscribe(CHANNEL, wider, ResumePolicy::Resume, PATIENCE, &mut never())
        });
        socket.no_frame();
        socket.send(opened(CHANNEL, 0, None));
        assert!(matches!(
            socket.next_frame(),
            ClientFrame::Unsubscribe { .. }
        ));
        let ClientFrame::Subscribe {
            push_depth,
            retain_depth,
            resume,
            ..
        } = socket.next_frame()
        else {
            panic!("expected the restated Subscribe");
        };
        assert_eq!(resume, Some(cursor("c0")));
        assert_eq!((push_depth, retain_depth), (8, 8));
        socket.drop_connection();
        call.join().unwrap()
    });
    assert_eq!(answer, Err(CallError::ConnectionLost { reason: gone() }));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
    reattach(&client, &second, "sess-2");
    second.no_frame();
    assert_eq!(open(&client, &second, CHANNEL), Some(cursor("c0")));
}

#[test]
fn a_held_channel_whose_resend_is_cut_by_a_drop_keeps_its_position_and_hold() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    open(&client, &socket, CHANNEL);
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(recv_now(&client), None);
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));

    let second = controls.succeed();
    drop_and_wait(&client, &socket);
    reattach(&client, &second, "sess-2");
    let ClientFrame::Subscribe { resume, .. } = second.next_frame() else {
        panic!("expected the held channel's resend");
    };
    assert_eq!(resume, Some(cursor("c1")));

    let third = controls.succeed();
    drop_and_wait(&client, &second);
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
    reattach(&client, &third, "sess-3");
    let ClientFrame::Subscribe { resume, .. } = third.next_frame() else {
        panic!("expected the held channel's resend");
    };
    assert_eq!(resume, Some(cursor("c1")));
    third.send(opened(CHANNEL, 0, None));
    wait_until("the settlement", || buffered(&client) == 1);
    assert!(matches!(
        recv_now(&client),
        Some(Event::Resubscribed { .. })
    ));
    assert_eq!(client.unsubscribe(CHANNEL, &mut never()), Ok(()));
}

#[test]
fn a_seeded_subscribe_answered_unavailable_keeps_its_position() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    let (claim, answer) = subscribe_with(&client, &socket, CHANNEL, ResumePolicy::Resume, |s| {
        s.send(unavailable(CHANNEL))
    });
    assert_eq!(claim, Some(cursor("c0")));
    assert_eq!(answer, Ok(SubscribeAnswer::Unavailable));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));

    let second = controls.succeed();
    drop_and_wait(&client, &socket);
    reattach(&client, &second, "sess-2");
    second.no_frame();
    assert_eq!(open(&client, &second, CHANNEL), Some(cursor("c0")));
}

#[test]
fn a_resubscribe_after_a_dropped_subscription_resumes_from_the_handled_position() {
    let controls = Controls::new();
    let (client, socket) = controls.attached();
    hold(&client, &socket, CHANNEL);
    socket.send(deliver(
        CHANNEL,
        vec![row(CHANNEL, 1, 0), row(CHANNEL, 2, 0)],
    ));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c2"));
    assert_eq!(recv_now(&client), None);

    let second = resend_answered_unavailable(&controls, &client, &socket);
    assert_eq!(
        recv_now(&client),
        Some(Event::SubscriptionDropped {
            channel: CHANNEL.to_string()
        })
    );

    let third = controls.succeed();
    drop_and_wait(&client, &second);
    reattach(&client, &third, "sess-3");
    third.no_frame();
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c2")]));
    assert_eq!(open(&client, &third, CHANNEL), Some(cursor("c2")));
}

/// Drop `socket` with `CHANNEL` held and nothing buffered, reattach, and answer
/// the held channel's resend `Unavailable`; the new attachment's socket, with
/// `SubscriptionDropped` the one buffered event.
fn resend_answered_unavailable(
    controls: &Controls,
    client: &BlockingClient,
    socket: &Socket,
) -> Socket {
    let second = controls.succeed();
    drop_and_wait(client, socket);
    reattach(client, &second, "sess-2");
    assert!(matches!(second.next_frame(), ClientFrame::Subscribe { .. }));
    second.send(unavailable(CHANNEL));
    wait_until("the settlement", || buffered(client) == 1);
    second
}

/// Subscribe `channel` `Resume` with nothing held, deliver `c1` and `c2`, then
/// drop and reattach with the held channel's resend answered `Unavailable`; the
/// new attachment's socket, with `SubscriptionDropped` buffered behind the
/// deliveries.
fn dropped_after_two_deliveries(
    controls: &Controls,
    client: &BlockingClient,
    socket: &Socket,
) -> Socket {
    hold(client, socket, CHANNEL);
    socket.send(deliver(
        CHANNEL,
        vec![row(CHANNEL, 1, 0), row(CHANNEL, 2, 0)],
    ));
    wait_until("two buffered deliveries", || buffered(client) == 2);
    let second = controls.succeed();
    drop_and_wait(client, socket);
    reattach(client, &second, "sess-2");
    let ClientFrame::Subscribe { resume, .. } = second.next_frame() else {
        panic!("expected the held channel's resend");
    };
    assert_eq!(
        resume,
        Some(cursor("c2")),
        "the resend presents the wire position"
    );
    second.send(unavailable(CHANNEL));
    wait_until("the settlement", || buffered(client) == 3);
    second
}

#[test]
fn a_resubscribe_with_no_handled_position_presents_nothing() {
    let controls = Controls::new();
    let (client, socket) = controls.attached();
    let second = dropped_after_two_deliveries(&controls, &client, &socket);
    assert_eq!(client.cursors(), BTreeMap::new());

    // Re-subscribed before anything is read: the wire layer kept `c2`, past
    // both unread deliveries, and nothing was handled.
    assert_eq!(open(&client, &second, CHANNEL), None, "a fresh attach");
}

#[test]
fn a_cursorless_subscribe_gives_up_the_wire_position_too() {
    let controls = Controls::new();
    let (client, socket) = controls.attached();
    let second = dropped_after_two_deliveries(&controls, &client, &socket);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c2"));
    assert_eq!(
        recv_now(&client),
        Some(Event::SubscriptionDropped {
            channel: CHANNEL.to_string()
        })
    );
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c2")]));

    let (claim, answer) =
        subscribe_with(&client, &second, CHANNEL, ResumePolicy::Cursorless, |s| {
            s.send(unavailable(CHANNEL))
        });
    assert_eq!(claim, None);
    assert_eq!(answer, Ok(SubscribeAnswer::Unavailable));
    assert_eq!(client.cursors(), BTreeMap::new());

    assert_eq!(
        open(&client, &second, CHANNEL),
        None,
        "the place given up is not presented from the wire layer"
    );
}

#[test]
fn a_recv_that_ends_counts_the_delivery_in_hand() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    open(&client, &socket, CHANNEL);
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    end_fatally(&client, &socket);
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
    assert!(matches!(
        client.recv(Some(QUIET), &mut never()),
        Err(RecvError::Ended(EndCause::Fatal { .. }))
    ));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
}

#[test]
fn an_interrupted_recv_counts_the_delivery_in_hand() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    open(&client, &socket, CHANNEL);
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
    assert_eq!(client.recv(None, &mut || true), Err(RecvError::Interrupted));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
}

/// A re-subscribe after `SubscriptionDropped` that presented the handled
/// position and was cut by a drop keeps it, and presents it again.
#[test]
fn a_resubscribe_cut_by_a_drop_keeps_the_handled_position() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    assert_eq!(open(&client, &socket, CHANNEL), Some(cursor("c0")));
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(recv_now(&client), None);
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));

    let second = resend_answered_unavailable(&controls, &client, &socket);
    assert_eq!(
        recv_now(&client),
        Some(Event::SubscriptionDropped {
            channel: CHANNEL.to_string()
        })
    );

    let third = controls.succeed();
    let (claim, answer) = subscribe_with(
        &client,
        &second,
        CHANNEL,
        ResumePolicy::Resume,
        Socket::drop_connection,
    );
    assert_eq!(claim, Some(cursor("c1")));
    assert_eq!(answer, Err(CallError::ConnectionLost { reason: gone() }));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
    reattach(&client, &third, "sess-3");
    third.no_frame();
    assert_eq!(open(&client, &third, CHANNEL), Some(cursor("c1")));
}

// ── acknowledgement, `Auto` ───────────────────────────────────────────────

/// A client seeded at `c0` with `CHANNEL` open and `count` deliveries sent,
/// acknowledging by `ack`.
fn delivered(controls: &Controls, ack: AckMode, count: u64) -> (BlockingClient, Socket) {
    let (client, socket) = controls.attached_with(positions(&[(CHANNEL, "c0")]), ack);
    open(&client, &socket, CHANNEL);
    socket.send(deliver(
        CHANNEL,
        (1..=count).map(|seq| row(CHANNEL, seq, 0)).collect(),
    ));
    wait_until("the deliveries", || buffered(&client) == count as usize);
    (client, socket)
}

#[test]
fn close_unhandled_leaves_the_delivery_in_hand_and_decides_for_later_closes() {
    let controls = Controls::new();
    let (client, _socket) = delivered(&controls, AckMode::Auto, 1);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    client.close_unhandled();
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
    client.close();
    assert_eq!(
        client.cursors(),
        positions(&[(CHANNEL, "c0")]),
        "a close after close_unhandled changes nothing"
    );
}

#[test]
fn close_unhandled_after_close_changes_nothing() {
    let controls = Controls::new();
    let (client, _socket) = delivered(&controls, AckMode::Auto, 1);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    client.close();
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
    client.close_unhandled();
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
}

#[test]
fn a_recv_after_close_unhandled_acknowledges_nothing() {
    let controls = Controls::new();
    let (client, _socket) = delivered(&controls, AckMode::Auto, 2);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    client.close_unhandled();
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c2"));
    assert_eq!(
        client.recv(Some(QUIET), &mut never()),
        Err(RecvError::Ended(EndCause::Closed))
    );
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
}

#[test]
fn a_recv_after_close_acknowledges_nothing_but_ack_still_does() {
    let controls = Controls::new();
    let (client, _socket) = delivered(&controls, AckMode::Auto, 2);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    client.close();
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c2"));
    assert_eq!(
        client.recv(Some(QUIET), &mut never()),
        Err(RecvError::Ended(EndCause::Closed))
    );
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
    assert!(client.ack(CHANNEL, &cursor("c2")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c2")]));
}

#[test]
fn ack_of_the_delivery_in_hand_moves_the_position_before_the_next_recv() {
    let controls = Controls::new();
    let (client, _socket) = delivered(&controls, AckMode::Auto, 1);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert!(client.ack(CHANNEL, &cursor("c1")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
    assert!(
        !client.ack(CHANNEL, &cursor("c1")),
        "a repeat acknowledges nothing"
    );
    assert_eq!(recv_now(&client), None);
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
}

// ── acknowledgement, `Explicit` ───────────────────────────────────────────

#[test]
fn explicit_recv_and_close_move_no_position() {
    let controls = Controls::new();
    let (client, _socket) = delivered(&controls, AckMode::Explicit, 2);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c2"));
    assert_eq!(recv_now(&client), None);
    assert_eq!(recv_now(&client), None);
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
    client.close();
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
}

#[test]
fn explicit_out_of_order_acks_move_the_position_past_the_oldest_only() {
    let controls = Controls::new();
    let (client, _socket) = delivered(&controls, AckMode::Explicit, 3);
    for _ in 0..3 {
        delivery(recv_now(&client));
    }
    assert!(client.ack(CHANNEL, &cursor("c3")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
    assert!(client.ack(CHANNEL, &cursor("c1")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
    assert!(client.ack(CHANNEL, &cursor("c2")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c3")]));
    assert!(!client.ack(CHANNEL, &cursor("c3")));
}

#[test]
fn explicit_acks_on_one_channel_move_only_its_position() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_with(
        positions(&[(CHANNEL, "c0"), (OTHER, "o0")]),
        AckMode::Explicit,
    );
    open(&client, &socket, CHANNEL);
    open(&client, &socket, OTHER);
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    socket.send(deliver(OTHER, vec![row(OTHER, 1, 0)]));
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 2, 0)]));
    socket.send(deliver(OTHER, vec![row(OTHER, 2, 0)]));
    for _ in 0..4 {
        delivery(recv_now(&client));
    }
    assert!(client.ack(OTHER, &cursor("c1")));
    assert_eq!(
        client.cursors(),
        positions(&[(CHANNEL, "c0"), (OTHER, "c1")])
    );
    assert!(client.ack(CHANNEL, &cursor("c1")));
    assert!(client.ack(CHANNEL, &cursor("c2")));
    assert_eq!(
        client.cursors(),
        positions(&[(CHANNEL, "c2"), (OTHER, "c1")])
    );
}

/// The sequence number a test cursor `c<seq>` names.
fn seq_of(cursor: &Cursor) -> u64 {
    let text = serde_json::to_value(cursor).expect("a cursor serialises");
    text.as_str()
        .and_then(|text| text.strip_prefix('c'))
        .and_then(|seq| seq.parse().ok())
        .expect("a test cursor")
}

/// One reader hands deliveries to workers that acknowledge in scrambled order
/// while a sampler reads `cursors()`: no sample runs past a delivery whose
/// acknowledgement had not begun.
#[test]
fn explicit_acks_from_many_workers_never_run_the_snapshot_ahead() {
    const COUNT: u64 = 300;
    const WORKERS: usize = 4;
    let controls = Controls::new();
    let (client, socket) = controls.attached_with(positions(&[(CHANNEL, "c0")]), AckMode::Explicit);
    open(&client, &socket, CHANNEL);
    for first in (1..=COUNT).step_by(10) {
        socket.send(deliver(
            CHANNEL,
            (first..first + 10)
                .map(|seq| row(CHANNEL, seq, 0))
                .collect(),
        ));
    }

    let begun = Mutex::new(std::collections::BTreeSet::new());
    let (work, queue) = std_mpsc::channel::<Delivery>();
    let queue = Mutex::new(queue);
    let done = AtomicBool::new(false);
    let samples = AtomicUsize::new(0);
    thread::scope(|scope| {
        for _ in 0..WORKERS {
            scope.spawn(|| {
                loop {
                    let mut batch = Vec::new();
                    {
                        let queue = queue.lock().unwrap();
                        let Ok(first) = queue.recv() else { break };
                        batch.push(first);
                        while batch.len() < 5
                            && let Ok(next) = queue.try_recv()
                        {
                            batch.push(next);
                        }
                    }
                    for delivery in batch.into_iter().rev() {
                        begun.lock().unwrap().insert(seq_of(&delivery.cursor));
                        assert!(client.ack(&delivery.channel, &delivery.cursor));
                    }
                }
            });
        }
        scope.spawn(|| {
            while !done.load(Ordering::SeqCst) {
                let begun = begun.lock().unwrap();
                let oldest_unbegun = (1..=COUNT)
                    .find(|seq| !begun.contains(seq))
                    .unwrap_or(COUNT + 1);
                let position = client.cursors()[CHANNEL].clone();
                drop(begun);
                assert!(
                    seq_of(&position) < oldest_unbegun,
                    "position {position:?} is past c{oldest_unbegun}, not yet acknowledged"
                );
                samples.fetch_add(1, Ordering::SeqCst);
                thread::yield_now();
            }
        });
        for _ in 0..COUNT {
            let event = client
                .recv(Some(PATIENCE), &mut never())
                .expect("the attachment is not over");
            work.send(delivery(event)).unwrap();
        }
        drop(work);
        wait_until("every acknowledgement", || {
            begun.lock().unwrap().len() == COUNT as usize
                && client.cursors() == positions(&[(CHANNEL, "c300")])
        });
        done.store(true, Ordering::SeqCst);
    });
    assert!(samples.load(Ordering::SeqCst) > 0);
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c300")]));
}

#[test]
fn explicit_ack_of_what_is_not_outstanding_is_false_and_moves_nothing() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_with(BTreeMap::new(), AckMode::Explicit);
    open(&client, &socket, CHANNEL);
    let (_, answer) = subscribe_with(&client, &socket, OTHER, ResumePolicy::Cursorless, |s| {
        s.send(opened(OTHER, 0, None))
    });
    assert!(answer.is_ok());
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    socket.send(deliver(OTHER, vec![row(OTHER, 1, 0)]));
    assert_eq!(delivery(recv_now(&client)).channel, CHANNEL);
    assert_eq!(delivery(recv_now(&client)).channel, OTHER);

    assert!(!client.ack(OTHER, &cursor("c1")), "a cursorless channel");
    assert!(
        !client.ack(CHANNEL, &cursor("c9")),
        "a cursor never returned"
    );
    assert_eq!(client.cursors(), BTreeMap::new());

    assert_eq!(client.unsubscribe(CHANNEL, &mut never()), Ok(()));
    assert!(
        !client.ack(CHANNEL, &cursor("c1")),
        "an unsubscribed channel"
    );
    assert_eq!(client.cursors(), BTreeMap::new());
}

#[test]
fn explicit_ack_after_close_moves_the_position() {
    let controls = Controls::new();
    let (client, _socket) = delivered(&controls, AckMode::Explicit, 1);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    client.close();
    assert!(client.ack(CHANNEL, &cursor("c1")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
}

#[test]
fn explicit_ack_after_the_end_moves_the_position() {
    let controls = Controls::new();
    let (client, socket) = delivered(&controls, AckMode::Explicit, 1);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    end_fatally(&client, &socket);
    assert!(client.ack(CHANNEL, &cursor("c1")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
}

/// Read `c1` under `Explicit`, lose the subscription to `SubscriptionDropped`,
/// subscribe again, and have the replay re-send seq 1 under `copy`.
fn replayed(controls: &Controls, copy: &str) -> BlockingClient {
    let (client, socket) = controls.attached_with(positions(&[(CHANNEL, "c0")]), AckMode::Explicit);
    open(&client, &socket, CHANNEL);
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(recv_now(&client), None);

    let second = resend_answered_unavailable(controls, &client, &socket);
    assert_eq!(
        recv_now(&client),
        Some(Event::SubscriptionDropped {
            channel: CHANNEL.to_string()
        })
    );
    assert_eq!(
        open(&client, &second, CHANNEL),
        Some(cursor("c0")),
        "the re-subscribe presents the position before the unacknowledged delivery"
    );
    let mut again = row(CHANNEL, 1, 0);
    again.cursor = cursor(copy);
    second.send(deliver(CHANNEL, vec![again]));
    wait_until("the replayed copy", || buffered(&client) == 1);
    assert_eq!(delivery(recv_now(&client)).cursor, cursor(copy));
    client
}

#[test]
fn one_ack_covers_a_replayed_copy_with_an_equal_cursor() {
    let controls = Controls::new();
    let client = replayed(&controls, "c1");
    assert!(client.ack(CHANNEL, &cursor("c1")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
    assert!(!client.ack(CHANNEL, &cursor("c1")));
}

#[test]
fn a_replayed_copy_with_another_cursor_is_acknowledged_by_its_own() {
    let controls = Controls::new();
    let client = replayed(&controls, "c1-again");
    assert!(client.ack(CHANNEL, &cursor("c1")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1")]));
    assert!(client.ack(CHANNEL, &cursor("c1-again")));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c1-again")]));
}
