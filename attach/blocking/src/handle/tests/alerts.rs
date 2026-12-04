//! Alerts against the scripted server: the grant, the caps, the futile rule,
//! and what a detach, a full buffer, a timeout and a close do to the call.

use brenn_attach_proto::{MAX_ALERT_BODY_BYTES, MAX_ALERT_TITLE_BYTES};

use super::*;
use crate::supervisor::MAX_FUTILE_ATTACHMENTS;

const MARKER: &str = "…[truncated]";

/// A client whose first attachment grants alerts.
fn granted(controls: &Controls) -> (BlockingClient, Socket) {
    let socket = controls.succeed();
    let client = controls.start(timings());
    socket.handshake_with("sess-1", Some(door()), true);
    client
        .await_attachment(PATIENCE, &mut never())
        .expect("the first attachment");
    (client, socket)
}

/// Open the next socket on a grant of `alert_granted` and wait until the
/// client is attached on it.
fn reattach_with(client: &BlockingClient, socket: &Socket, id: &str, alert_granted: bool) {
    socket.handshake_with(id, Some(door()), alert_granted);
    wait_until("the reattachment", || {
        session(client).as_deref() == Some(id)
    });
}

fn page(client: &BlockingClient, title: &str) -> Result<(), CallError> {
    client.alert(
        AlertSeverity::Critical,
        title.to_string(),
        "the body".to_string(),
        PATIENCE,
        &mut never(),
    )
}

/// Assert the next frame on `socket` is the alert [`page`] sends for `title`.
fn read_page(socket: &Socket, title: &str) {
    assert_eq!(
        socket.next_frame(),
        ClientFrame::Alert {
            attribution: None,
            severity: AlertSeverity::Critical,
            title: title.to_string(),
            body: "the body".to_string(),
        }
    );
}

#[test]
fn a_granted_alert_is_sent_as_the_attacher_itself() {
    let controls = Controls::new();
    let (client, socket) = granted(&controls);
    assert!(client.facts().alert_granted);
    assert_eq!(
        client.alert(
            AlertSeverity::Warning,
            "disk filling".to_string(),
            "the spool volume is at 91%".to_string(),
            PATIENCE,
            &mut never(),
        ),
        Ok(())
    );
    assert_eq!(
        socket.next_frame(),
        ClientFrame::Alert {
            attribution: None,
            severity: AlertSeverity::Warning,
            title: "disk filling".to_string(),
            body: "the spool volume is at 91%".to_string(),
        }
    );
    socket.no_frame();
}

#[test]
fn an_over_cap_title_and_body_arrive_truncated_to_the_caps() {
    let controls = Controls::new();
    let (client, socket) = granted(&controls);
    assert_eq!(
        client.alert(
            AlertSeverity::Info,
            "t".repeat(MAX_ALERT_TITLE_BYTES + 1),
            "b".repeat(MAX_ALERT_BODY_BYTES * 2),
            PATIENCE,
            &mut never(),
        ),
        Ok(())
    );
    let ClientFrame::Alert { title, body, .. } = socket.next_frame() else {
        panic!("expected the alert");
    };
    assert_eq!(
        title,
        format!(
            "{}{MARKER}",
            "t".repeat(MAX_ALERT_TITLE_BYTES - MARKER.len())
        )
    );
    assert_eq!(
        body,
        format!(
            "{}{MARKER}",
            "b".repeat(MAX_ALERT_BODY_BYTES - MARKER.len())
        )
    );
}

#[test]
fn an_ungranted_alert_is_refused_before_the_wire() {
    let controls = Controls::new();
    let (client, socket) = controls.attached();
    assert!(!client.facts().alert_granted);
    assert_eq!(page(&client, "down"), Err(CallError::AlertNotGranted));

    // The next frame on the wire is the later publish's: the alert wrote none,
    // and the attachment it would have broken is still up.
    let answer = thread::scope(|scope| {
        let call = scope.spawn(|| client.publish(publish_request(CHANNEL), PATIENCE, &mut never()));
        let ClientFrame::Publish { correlation, .. } = socket.next_frame() else {
            panic!("expected the publish, not an alert");
        };
        socket.send(ServerFrame::PublishResult {
            correlation,
            outcome: WireOutcome::Ok,
        });
        call.join().unwrap()
    });
    assert_eq!(answer, Ok(PublishOutcome::Ok));
}

#[test]
fn an_alert_with_no_attachment_is_not_held_for_the_next() {
    let controls = Controls::new();
    let (client, socket) = granted(&controls);
    drop_and_wait(&client, &socket);
    assert_eq!(page(&client, "down"), Err(CallError::NotAttached));

    let next = controls.succeed();
    reattach_with(&client, &next, "sess-2", true);
    next.no_frame();
}

#[test]
fn a_grant_withdrawn_at_the_next_attachment_refuses_there() {
    let controls = Controls::new();
    let (client, socket) = granted(&controls);
    assert_eq!(page(&client, "first"), Ok(()));
    read_page(&socket, "first");

    let next = controls.succeed();
    drop_and_wait(&client, &socket);
    reattach_with(&client, &next, "sess-2", false);
    assert_eq!(page(&client, "second"), Err(CallError::AlertNotGranted));
    next.no_frame();
}

#[test]
fn an_alert_after_close_is_the_end() {
    let controls = Controls::new();
    let (client, _socket) = granted(&controls);
    client.close();
    assert_eq!(
        page(&client, "late"),
        Err(CallError::Ended(EndCause::Closed))
    );
}

#[test]
fn a_full_buffer_does_not_hold_an_alert_back() {
    let controls = Controls::new();
    let (client, socket) = granted(&controls);
    hold(&client, &socket, CHANNEL);
    let full = (1..=EVENT_CAPACITY as u64)
        .map(|seq| row(CHANNEL, seq, 0))
        .collect();
    socket.send(deliver(CHANNEL, full));
    wait_until("a full buffer", || buffered(&client) == EVENT_CAPACITY);

    assert_eq!(page(&client, "stuck reader"), Ok(()));
    read_page(&socket, "stuck reader");
    assert_eq!(buffered(&client), EVENT_CAPACITY, "nothing was read");
}

#[test]
fn an_alert_that_timed_out_is_still_sent() {
    let controls = Controls::new();
    let (client, socket) = granted(&controls);
    // A zero timeout gives up before the reply is read, whenever the
    // supervisor answers.
    assert_eq!(
        client.alert(
            AlertSeverity::Critical,
            "late".to_string(),
            "the body".to_string(),
            Duration::ZERO,
            &mut never(),
        ),
        Err(CallError::Timeout)
    );
    read_page(&socket, "late");
    assert_eq!(page(&client, "after"), Ok(()));
    read_page(&socket, "after");
    socket.no_frame();
}

#[test]
fn attachments_that_only_alert_are_not_futile() {
    let controls = Controls::new();
    let (client, mut socket) = granted(&controls);
    for attachment in 2..=MAX_FUTILE_ATTACHMENTS + 1 {
        assert_eq!(page(&client, "flapping"), Ok(()));
        read_page(&socket, "flapping");
        let next = controls.succeed();
        drop_and_wait(&client, &socket);
        reattach_with(&client, &next, &format!("sess-{attachment}"), true);
        socket = next;
    }
    assert!(matches!(client.status(), Status::Attached(_)));
}

#[test]
fn an_alert_beside_an_unanswered_publish_still_counts_as_futile() {
    let controls = Controls::new();
    let (client, mut socket) = granted(&controls);
    for attachment in 2..=MAX_FUTILE_ATTACHMENTS + 1 {
        let lost = thread::scope(|scope| {
            let call =
                scope.spawn(|| client.publish(publish_request(CHANNEL), PATIENCE, &mut never()));
            assert!(matches!(socket.next_frame(), ClientFrame::Publish { .. }));
            assert_eq!(page(&client, "flapping"), Ok(()));
            read_page(&socket, "flapping");
            socket.drop_connection();
            call.join().unwrap()
        });
        assert!(
            matches!(lost, Err(CallError::ConnectionLost { .. })),
            "{lost:?}"
        );
        if attachment > MAX_FUTILE_ATTACHMENTS {
            break;
        }
        wait_until("the detach", || detached(&client));
        let next = controls.succeed();
        reattach_with(&client, &next, &format!("sess-{attachment}"), true);
        socket = next;
    }
    let futile = EndCause::Futile {
        attachments: MAX_FUTILE_ATTACHMENTS,
    };
    wait_until("the end", || {
        client.status() == Status::Ended(futile.clone())
    });
}
