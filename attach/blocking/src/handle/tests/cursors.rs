//! Positions against the scripted server: the starting map, the handled
//! position `recv` keeps, the snapshot, the drop that discards a position
//! presented and unanswered, and the starting cursors so discarded.

use std::collections::BTreeSet;

use super::*;

const THIRD: &str = "ephemeral:lab.third";

fn positions(entries: &[(&str, &str)]) -> BTreeMap<String, Cursor> {
    entries
        .iter()
        .map(|(channel, token)| (channel.to_string(), cursor(token)))
        .collect()
}

fn named(channels: &[&str]) -> BTreeSet<String> {
    channels.iter().map(|channel| channel.to_string()).collect()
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
    assert_eq!(client.lost_places(), named(&[]));
    assert_eq!(open(&client, &socket, CHANNEL), None);
    assert_eq!(client.cursors(), BTreeMap::new());
    assert_eq!(client.lost_places(), named(&[]));
}

#[test]
fn a_starting_cursor_is_presented_on_its_own_channel_only() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0"), (OTHER, "o0")]));
    assert_eq!(
        client.lost_places(),
        named(&[]),
        "nothing is lost before any subscribe"
    );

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
        client.lost_places(),
        named(&[]),
        "a cursor never presented, and one answered, are never lost"
    );
}

#[test]
fn the_snapshot_reports_handled_positions_only() {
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
        positions(&[(CHANNEL, "c2"), (OTHER, "o0")]),
        "close does not count the delivery in hand, and the snapshot answers after it"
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

#[test]
fn a_seeded_first_subscribe_cut_by_a_drop_loses_its_place() {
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
    assert_eq!(client.lost_places(), named(&[CHANNEL]));
    assert_eq!(client.cursors(), BTreeMap::new());

    reattach(&client, &second, "sess-2");
    second.no_frame();
    assert!(matches!(recv_now(&client), Some(Event::Attached(_))));
    assert_eq!(open(&client, &second, CHANNEL), None, "a fresh attach");
    assert_eq!(client.lost_places(), named(&[CHANNEL]));

    // Subscribed again, a delivery buffered and unread: still lost.
    second.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    wait_until("one buffered delivery", || buffered(&client) == 1);
    assert_eq!(client.lost_places(), named(&[CHANNEL]));

    // The delivery read and closed with no further recv: the channel has no
    // handled position yet, and is no longer lost.
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));
    assert_eq!(client.lost_places(), named(&[]));
    client.close();
    assert_eq!(client.cursors(), BTreeMap::new());
    assert_eq!(client.lost_places(), named(&[]));
}

/// The supervisor writes the discard and the loss before it answers the
/// waiting subscribe: while the test holds the shared state, a drop leaves the
/// caller unanswered; once released, the caller sees both.
#[test]
fn a_drop_records_the_lost_place_before_it_answers_the_subscribe() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    thread::scope(|scope| {
        let call = scope.spawn(|| {
            client.subscribe(
                CHANNEL,
                depths(),
                ResumePolicy::Resume,
                PATIENCE,
                &mut never(),
            )
        });
        let ClientFrame::Subscribe { resume, .. } = socket.next_frame() else {
            panic!("expected a Subscribe");
        };
        assert_eq!(resume, Some(cursor("c0")));
        // The supervisor checks the buffer's room under the lock before it
        // waits on the wire; let it get past that and park.
        thread::sleep(QUIET);
        let state = client.shared.lock();
        socket.drop_connection();
        thread::sleep(QUIET);
        assert!(
            !call.is_finished(),
            "the caller was answered before the discard was written"
        );
        assert!(state.lost.is_empty());
        drop(state);
        assert_eq!(
            call.join().unwrap(),
            Err(CallError::ConnectionLost { reason: gone() })
        );
    });
    assert_eq!(client.lost_places(), named(&[CHANNEL]));
    assert_eq!(client.cursors(), BTreeMap::new());
}

#[test]
fn a_timed_out_seeded_subscribe_cut_by_a_drop_loses_its_place() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    time_out(&client, &socket, CHANNEL);

    let second = controls.succeed();
    drop_and_wait(&client, &socket);
    assert!(matches!(recv_now(&client), Some(Event::Detached { .. })));
    assert_eq!(client.cursors(), BTreeMap::new());
    assert_eq!(client.lost_places(), named(&[CHANNEL]));

    reattach(&client, &second, "sess-2");
    second.no_frame();
    assert_eq!(open(&client, &second, CHANNEL), None);
}

#[test]
fn a_lost_place_read_after_the_reattach_shows_as_attached_alone() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    time_out(&client, &socket, CHANNEL);

    let second = controls.succeed();
    drop_and_wait(&client, &socket);
    reattach(&client, &second, "sess-2");
    assert_eq!(
        client.lost_places(),
        named(&[CHANNEL]),
        "lost after a reattach the application has not read"
    );
    assert!(matches!(recv_now(&client), Some(Event::Attached(_))));
    assert_eq!(recv_now(&client), None);
    assert_eq!(client.cursors(), BTreeMap::new());
    assert_eq!(client.lost_places(), named(&[CHANNEL]));
}

#[test]
fn a_lost_place_shows_in_the_snapshot_after_the_end() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    time_out(&client, &socket, CHANNEL);

    drop_and_wait(&client, &socket);
    client.close();
    assert_eq!(
        client.recv(Some(QUIET), &mut never()),
        Err(RecvError::Ended(EndCause::Closed)),
        "no connection state before the end"
    );
    assert_eq!(client.cursors(), BTreeMap::new());
    assert_eq!(
        client.lost_places(),
        named(&[CHANNEL]),
        "answered after the end"
    );
}

#[test]
fn a_retry_unanswered_at_a_drop_presents_the_cursor_once() {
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
    assert_eq!(client.cursors(), BTreeMap::new());
    reattach(&client, &second, "sess-2");
    second.no_frame();
}

/// A retry stating other depths while the timed-out `Subscribe` is unanswered
/// is enacted by a restate at the answer; the restated `Subscribe` carries the
/// position and is unanswered in its turn, so a drop before its answer
/// discards the position.
#[test]
fn a_restated_seeded_subscribe_unanswered_at_a_drop_loses_its_place() {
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
    assert_eq!(client.cursors(), BTreeMap::new());
    reattach(&client, &second, "sess-2");
    second.no_frame();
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
    client.close();
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
    assert_eq!(
        client.recv(Some(QUIET), &mut never()),
        Err(RecvError::Ended(EndCause::Closed))
    );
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

/// A seeded first subscribe cut by a drop, reattached on `second`.
fn lost_and_reattached(controls: &Controls) -> (BlockingClient, Socket) {
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    let second = controls.succeed();
    let (_, answer) = subscribe_with(
        &client,
        &socket,
        CHANNEL,
        ResumePolicy::Resume,
        Socket::drop_connection,
    );
    assert_eq!(answer, Err(CallError::ConnectionLost { reason: gone() }));
    reattach(&client, &second, "sess-2");
    second.no_frame();
    (client, second)
}

#[test]
fn a_lost_place_subscribed_again_and_unsubscribed_before_a_delivery_stays_lost() {
    let controls = Controls::new();
    let (client, second) = lost_and_reattached(&controls);
    assert_eq!(open(&client, &second, CHANNEL), None);
    assert_eq!(client.unsubscribe(CHANNEL, &mut never()), Ok(()));
    assert!(matches!(
        second.next_frame(),
        ClientFrame::Unsubscribe { .. }
    ));
    assert_eq!(client.lost_places(), named(&[CHANNEL]));
}

#[test]
fn a_timed_out_seeded_subscribe_then_a_cursorless_one_cut_by_a_drop_is_lost() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    assert_eq!(time_out(&client, &socket, CHANNEL), Some(cursor("c0")));
    let short = Duration::from_millis(50);
    assert_eq!(
        client.subscribe(
            CHANNEL,
            depths(),
            ResumePolicy::Cursorless,
            short,
            &mut never()
        ),
        Err(CallError::Timeout)
    );
    assert_eq!(client.cursors(), BTreeMap::new());
    assert_eq!(client.lost_places(), named(&[]));

    drop_and_wait(&client, &socket);
    assert_eq!(
        client.lost_places(),
        named(&[CHANNEL]),
        "the starting cursor was on the wire unanswered at the drop"
    );
}

#[test]
fn a_handled_position_discarded_at_a_drop_is_not_lost() {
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
    assert_eq!(client.cursors(), BTreeMap::new());
    assert_eq!(client.lost_places(), named(&[]));
    reattach(&client, &third, "sess-3");
    third.no_frame();
}

#[test]
fn a_starting_cursor_discarded_after_a_delivery_was_returned_is_not_lost() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    assert_eq!(open(&client, &socket, CHANNEL), Some(cursor("c0")));
    socket.send(deliver(CHANNEL, vec![row(CHANNEL, 1, 0)]));
    assert_eq!(delivery(recv_now(&client)).cursor, cursor("c1"));

    let second = resend_answered_unavailable(&controls, &client, &socket);

    // No recv in between: the delivery is still in hand, uncounted.
    let third = controls.succeed();
    let (claim, answer) = subscribe_with(
        &client,
        &second,
        CHANNEL,
        ResumePolicy::Resume,
        Socket::drop_connection,
    );
    assert_eq!(claim, Some(cursor("c0")));
    assert_eq!(answer, Err(CallError::ConnectionLost { reason: gone() }));
    assert_eq!(client.cursors(), BTreeMap::new());
    assert_eq!(client.lost_places(), named(&[]));
    reattach(&client, &third, "sess-3");
    third.no_frame();
}

#[test]
fn an_answered_starting_cursor_is_never_lost() {
    let controls = Controls::new();
    let (client, socket) = controls.attached_from(positions(&[(CHANNEL, "c0")]));
    assert_eq!(open(&client, &socket, CHANNEL), Some(cursor("c0")));

    let second = controls.succeed();
    drop_and_wait(&client, &socket);
    reattach(&client, &second, "sess-2");
    let ClientFrame::Subscribe { resume, .. } = second.next_frame() else {
        panic!("expected the held channel's resend");
    };
    assert_eq!(resume, Some(cursor("c0")));
    second.send(opened(CHANNEL, 0, None));
    wait_until("the settlement", || buffered(&client) == 1);
    assert_eq!(client.lost_places(), named(&[]));

    let third = controls.succeed();
    drop_and_wait(&client, &second);
    reattach(&client, &third, "sess-3");
    assert!(matches!(third.next_frame(), ClientFrame::Subscribe { .. }));
    drop_and_wait(&client, &third);
    assert_eq!(client.lost_places(), named(&[]));
    assert_eq!(client.cursors(), positions(&[(CHANNEL, "c0")]));
}
