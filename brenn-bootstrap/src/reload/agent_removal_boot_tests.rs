//! A boot over the rows a removed agent left behind: the boot completes, the
//! rows stay, and the dispatcher holds back the agent's pending ingress rows
//! rather than dispatching them to a subscriber with no delivery binding.

use std::time::Duration;

use brenn_lib::messaging::{
    DynamicSubscriptionRow, ParticipantId, Urgency, WakeMin,
    config::{Depth, NoiseLevel},
};
use tracing_test::traced_test;

use super::driver::tests::{
    BootFixture, Booted, Tree, boot_with, document_subscribing, seat_a_conversation,
};

/// The agent the operator removes.
const REMOVED: &str = "retiring-boot-agent";

/// The removed agent's conversation.
const CONVERSATION: i64 = 7301;

/// The fixture document with the removed agent instantiated beside the reader,
/// or without it.
fn document(with_removed: bool) -> String {
    let removed = if with_removed {
        format!(
            r#"
agent Retiring() {{
    working_dir = ".";
}}

new {REMOVED}: Retiring();
"#
        )
    } else {
        String::new()
    };
    document_subscribing(&removed, &[])
}

async fn boot_over(tree: &Tree, db: &brenn_db::Db, dispatcher: bool) -> Booted {
    boot_with(
        tree,
        BootFixture {
            db: Some(db.clone()),
            dispatcher,
            ..BootFixture::default()
        },
    )
    .await
}

/// Stop a booted process's dispatcher, so it does not run on beside the next
/// boot over the same database.
fn stop(mut booted: Booted) {
    if let Some(handle) = booted.dispatcher.take() {
        handle.abort();
    }
}

/// How many captured `lines` contain every one of `needles`.
fn count_lines_with(lines: &[&str], needles: &[&str]) -> usize {
    lines
        .iter()
        .filter(|line| needles.iter().all(|needle| line.contains(needle)))
        .count()
}

fn undelivered(conn: &rusqlite::Connection, push_id: i64) -> bool {
    conn.query_row(
        "SELECT delivered_at IS NULL FROM messaging_pending_pushes WHERE id = ?1",
        [push_id],
        |row| row.get(0),
    )
    .expect("the ingress row is still stored")
}

fn channel_row_present(conn: &rusqlite::Connection, uuid: &uuid::Uuid) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM messaging_channels WHERE uuid = ?1",
        [uuid.as_bytes().to_vec()],
        |row| row.get::<_, i64>(0),
    )
    .expect("count channel rows")
        == 1
}

/// An agent removed from the document with a conversation, chat channels, a
/// dynamic subscription, a cursor and a pending eager ingress row behind it:
/// the boot without it completes and keeps the rows, and the dispatcher holds
/// the ingress row back with one warning instead of handing it to the router.
/// Restoring the agent brings the conversation's chat channels back with the
/// row still waiting.
#[tokio::test(flavor = "multi_thread")]
#[traced_test]
async fn a_boot_over_a_removed_agents_rows_completes_and_holds_its_ingress_back() {
    let db = brenn_server::test_support::init_db_memory();
    let tree = Tree::holding(&document(true));

    // First process: the agent is configured and has been used.
    let first = boot_over(&tree, &db, false).await;
    let subscriber = ParticipantId::for_conversation(CONVERSATION);
    seat_a_conversation(&db, CONVERSATION, REMOVED).await;
    let (chat_channels, push_id) = {
        let conn = db.lock().await;
        let chat_channels =
            first
                .messenger
                .provision_conversation_chat_channels(&conn, REMOVED, CONVERSATION);
        let work = first
            .messenger
            .directory()
            .resolve("brenn:work")
            .expect("the work channel is declared")
            .uuid;
        brenn_messaging_store::db::insert_dynamic_subscription(
            &conn,
            &DynamicSubscriptionRow {
                channel_uuid: work,
                app_slug: REMOVED.to_string(),
                push_depth: Depth::Bounded(1),
                retain_depth: Depth::Bounded(2),
                noise: NoiseLevel::Silent,
                wake_min: WakeMin::Never,
                created_at: "2026-09-07T00:00:00Z".to_string(),
            },
        );
        conn.execute(
            "INSERT INTO messaging_subscriber_cursors \
             (channel_uuid, subscriber, app_slug, push_depth, next_owed_seq) \
             VALUES (?1, ?2, ?3, '1', 1)",
            rusqlite::params![work.as_bytes().to_vec(), subscriber.as_str(), REMOVED],
        )
        .expect("the cursor seats");
        let (_, push_id) = brenn_messaging_store::db::insert_ingress_message(
            &conn,
            &subscriber,
            REMOVED,
            "mqtt:acceptance",
            "removal-summary",
            "removal-body",
            Urgency::Normal,
            0,
        );
        (chat_channels, push_id)
    };
    assert!(
        !chat_channels.is_empty(),
        "the conversation has chat channels"
    );
    stop(first);

    // Second process: the agent is gone from the document.
    tree.write(&document(false));
    let second = boot_over(&tree, &db, true).await;
    {
        let conn = db.lock().await;
        let conversations: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM conversations WHERE id = ?1 AND app_slug = ?2",
                rusqlite::params![CONVERSATION, REMOVED],
                |row| row.get(0),
            )
            .expect("count conversations");
        assert_eq!(conversations, 1, "the conversation row is kept");
        for entry in chat_channels.iter().filter(|e| e.capabilities().durable) {
            assert!(
                channel_row_present(&conn, &entry.uuid),
                "chat channel row {} is kept",
                entry.address,
            );
        }
        let dynamic = brenn_messaging_store::db::load_dynamic_subscriptions(&conn);
        assert!(
            dynamic.iter().any(|row| row.app_slug == REMOVED),
            "the dynamic subscription row is kept: {dynamic:?}",
        );
    }
    for entry in &chat_channels {
        assert!(
            second.messenger.directory().by_uuid(&entry.uuid).is_none(),
            "chat channel {} is not in the directory",
            entry.address,
        );
    }

    // The hold-back report is the observable: it appears only once a pass
    // has run over the row and held it.
    let subscriber_field = format!("subscriber={} ", subscriber.as_str());
    second.messenger.dispatch_kick();
    let held_back = || {
        let count = std::cell::Cell::new(0);
        logs_assert(|lines: &[&str]| {
            count.set(count_lines_with(
                lines,
                &["ingress rows held back", &subscriber_field],
            ));
            Ok(())
        });
        count.get()
    };
    let mut reported = held_back();
    for _ in 0..400 {
        if reported > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        reported = held_back();
    }
    assert_eq!(reported, 1, "one hold-back report");
    assert!(
        undelivered(&*db.lock().await, push_id),
        "the ingress row stays undelivered"
    );
    // No subscriber in this fixture panics legitimately, so any fan-out panic
    // line fails the test; the needle does not depend on where the fmt layer
    // places the subscriber field.
    logs_assert(|lines: &[&str]| {
        match count_lines_with(lines, &["dispatcher fan-out task panicked"]) {
            0 => Ok(()),
            n => Err(format!("{n} fan-out panic lines")),
        }
    });
    stop(second);

    // Third process: the agent is restored.
    tree.write(&document(true));
    let third = boot_over(&tree, &db, false).await;
    for entry in &chat_channels {
        assert!(
            third.messenger.directory().by_uuid(&entry.uuid).is_some(),
            "chat channel {} is back in the directory",
            entry.address,
        );
    }
    assert!(
        undelivered(&*db.lock().await, push_id),
        "the ingress row is still waiting"
    );
    stop(third);
}
