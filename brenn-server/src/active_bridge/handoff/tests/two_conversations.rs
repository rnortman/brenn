//! Two conversations of one agent that is not a singleton.

use std::path::Path;

use super::*;

/// The block of an agent whose list is in `repo`, or kept by Brenn without one.
fn block(repo: Option<&Path>, name: &str) -> ContextHandoff {
    ContextHandoff::with_defaults(match repo {
        None => FactsStore::Brenn,
        Some(repo) => FactsStore::AgentFile {
            host_root: repo.to_path_buf(),
            relative: name.into(),
            agent_path: Path::new("/ws-alice").join(name),
            read_only: false,
        },
    })
}

const PER_CONVERSATION: &str = "context/{conversation}.facts";

fn agent(handoff: ContextHandoff) -> brenn_lib::config::AppTable {
    single_app_table("test", |app| app.context_handoff = Some(handoff))
}

/// Conversations A and B, each in a turn, with one fact and one typed message of
/// its own.
async fn two(repo: Option<&Path>) -> [Handoff; 2] {
    let config = TestBridgeConfig {
        apps: Some(agent(block(repo, PER_CONVERSATION))),
        ..Default::default()
    };
    let a = handoff_with(Start::Works, config).await;
    let b = a.another().await;
    let mut both = [a, b];
    for (h, (name, fact)) in both
        .iter_mut()
        .zip([("A", "The fact of A"), ("B", "The fact of B is longer")])
    {
        let list = format!("// facts v1. Next ID: 2\n1 20261222 {fact}\n");
        match repo {
            None => h.write_facts(&list),
            Some(repo) => {
                let path = repo.join(format!("context/{}.facts", h.rig.bridge.conversation_id));
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, list).unwrap();
            }
        }
        type_message(&h.rig.bridge, &format!("typed in {name}")).await;
        h.rig.sent();
    }
    both
}

#[tokio::test(start_paused = true)]
async fn both_are_prompted_and_handed_off_at_once_with_their_own_list_and_chat() {
    let repo = tempfile::tempdir().unwrap();
    for repo in [None, Some(repo.path())] {
        let mut both = two(repo).await;
        for h in &both {
            set_context_usage(&h.rig.bridge, 80);
            h.rig.turn_ends().await;
        }
        both[0].idle_time_passes().await;
        for (h, size) in both.iter_mut().zip([25, 35]) {
            let prompt = h.prompt();
            let summary = format!("now 1 item, {size} characters");
            assert!(prompt.contains(&summary), "{prompt}");
            assert!(!prompt.contains("The fact of"), "{prompt}");
            assert!(!prompt.contains("{conversation}"), "{prompt}");
        }

        // Both replacements are being started at the same time.
        let mut gates = vec![];
        for (h, name) in both.iter().zip(["A", "B"]) {
            h.agent_calls().await;
            let held = format!("held in {name}");
            h.rig.bridge.send_message(&held).await.unwrap();
            let (open, gate) = oneshot::channel();
            *h.host.gate.lock().unwrap() = Some(gate);
            gates.push(open);
            h.rig.turn_ends().await;
            h.old_process_dies().await;
            until("the start is asked for", async || h.starts() == 1).await;
        }
        for open in gates {
            open.send(()).unwrap();
        }
        for (h, (name, other)) in both.iter_mut().zip([("A", "B"), ("B", "A")]) {
            h.new_session_runs().await;
            let sent = texts(&mut h.new);
            assert_eq!(sent.len(), 1, "{sent:?}");
            let facts = &sent[0][0];
            let path = format!("/ws-alice/context/{}.facts", h.rig.bridge.conversation_id);
            assert_eq!(facts.contains(&path), repo.is_some(), "{facts}");
            assert!(facts.contains(&format!("The fact of {name}")), "{facts}");
            assert!(facts.contains(&format!("typed in {name}")), "{facts}");
            assert!(!facts.contains(&format!("The fact of {other}")), "{facts}");
            assert!(!facts.contains(&format!("typed in {other}")), "{facts}");
            assert_eq!(sent[0][1..], [format!("held in {name}")]);
            {
                let conn = h.rig.bridge.db.lock().await;
                let session = format!("new {name}");
                conversation::set_cc_session_id(
                    &conn,
                    h.rig.bridge.conversation_id,
                    &session,
                    false,
                );
            }
            h.rig.turn_ends().await;
        }
        for (h, name) in both.iter().zip(["A", "B"]) {
            let session = Some(format!("new {name}"));
            assert_eq!(h.stored_session().await, session);
            assert_eq!(h.informed_session().await, session);
            h.rig.assert_alerts(0).await;
        }
    }
}

#[tokio::test]
async fn one_is_handed_off_while_the_other_is_in_a_turn() {
    let [mut a, mut b] = two(None).await;
    a.agent_calls().await;
    a.rig.bridge.send_message("held").await.unwrap();
    a.rig.turn_ends().await;
    a.old_process_dies().await;
    a.new_session_runs().await;
    assert_eq!(texts(&mut a.new)[0][1], "held");

    assert!(!b.rig.bridge.is_cc_idle());
    assert!(!b.rig.bridge.is_holding_messages());
    assert_eq!(b.phase().await, "Normal");
    assert_eq!(b.stored_session().await.as_deref(), Some("old"));
    b.rig.bridge.send_message("goes on").await.unwrap();
    assert_eq!(b.rig.sent(), [["goes on"]]);
    assert_eq!(b.starts(), 0);
}

#[tokio::test]
async fn a_list_of_each_conversation_has_moved_only_if_its_path_did() {
    let repo = tempfile::tempdir().unwrap();
    let [a, b] = two(Some(repo.path())).await;
    let reload = |name: &str| {
        let table = agent(block(Some(repo.path()), name));
        a.rig.bridge.apps.store(table.load());
    };
    reload(PER_CONVERSATION);
    for h in [&a, &b] {
        assert_eq!(h.refusal().await, None);
        h.rig.bridge.compaction.lock().await.phase = CompactionPhase::Normal;
    }
    reload("elsewhere/{conversation}.facts");
    for h in [&a, &b] {
        let refusal = h.refusal().await.unwrap();
        assert!(refusal.contains("has changed"), "{refusal}");
    }
}
