//! ContextFactsQuery and ContextFactsEdit: read and edit the conversation's context
//! facts, wherever the list is.

use brenn_cc::session::{ApprovalDecision as CcApprovalDecision, ApprovalKind, ApprovalRequest};
use brenn_facts_filter::Filter;
use brenn_lib::config::{ContextHandoff, FactsStore};
use brenn_render::context_facts::{
    MISSING_FILE, UnusableList, malformed_remedy, unreadable_remedy,
};
use chrono::{Local, NaiveDate};
use tracing::{error, info};

use super::super::ActiveBridge;
use super::super::mcp_constants::{MCP_CONTEXT_FACTS_EDIT_TOOL, MCP_CONTEXT_FACTS_QUERY_TOOL};
use super::super::tool_summary::{
    FamilyCard, HandleBrennToolResult, emit_family_card, mark_tool_handled,
};
use crate::context_facts::{EditFailure, edit_list, list_text, run_blocking, summary_line};

fn is_facts_tool(tool_name: &str) -> bool {
    [MCP_CONTEXT_FACTS_QUERY_TOOL, MCP_CONTEXT_FACTS_EDIT_TOOL].contains(&tool_name)
}

/// Answers a request for one of the two tools; `None` for any other.
pub(super) async fn handle(
    bridge: &ActiveBridge,
    req: &ApprovalRequest,
) -> Option<HandleBrennToolResult> {
    match &req.kind {
        ApprovalKind::PreToolUse { tool_name, .. } if is_facts_tool(tool_name) => {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Allow {
                updated_input: None,
            }))
        }

        ApprovalKind::PostToolUse {
            tool_name,
            tool_input,
            tool_use_id,
            ..
        } if is_facts_tool(tool_name) => {
            mark_tool_handled(bridge, tool_use_id, tool_name, FamilyCard::Owed).await;
            let result = execute(bridge, tool_name, tool_input).await;
            emit_family_card(bridge, tool_use_id, tool_name, tool_input, result.is_err()).await;
            Some(HandleBrennToolResult::Respond(
                CcApprovalDecision::Continue {
                    updated_output: Some(result.unwrap_or_else(|refusal| refusal)),
                },
            ))
        }

        _ => None,
    }
}

/// The answer for the agent, or the reason nothing was done.
async fn execute(
    bridge: &ActiveBridge,
    tool_name: &str,
    input: &serde_json::Value,
) -> Result<String, String> {
    // The list is that of the running session, which a reload does not change.
    let Some(handoff) = &bridge.context_handoff else {
        return Err("error: this session has no context facts".to_string());
    };
    if tool_name == MCP_CONTEXT_FACTS_QUERY_TOOL {
        query(bridge, handoff, input).await
    } else {
        edit(bridge, handoff, input).await
    }
}

async fn query(
    bridge: &ActiveBridge,
    handoff: &ContextHandoff,
    input: &serde_json::Value,
) -> Result<String, String> {
    let filter = input.get("filter").map_or("", |filter| {
        filter
            .as_str()
            .expect("BUG: a call with a filter that is no string was admitted")
    });
    let filter = filter.to_string();
    // The parser needs more stack than an async worker may have left.
    let filter = run_blocking(move || Filter::parse(&filter))
        .await
        .map_err(|error| format!("error in filter: {error}"))?;
    let facts = match bridge.load_facts(handoff).await {
        Ok(Some(facts)) => facts,
        Ok(None) => return Ok(MISSING_FILE.to_string()),
        Err(list) => {
            return Err(format!(
                "error, the context facts cannot be read\n{}",
                unusable(&handoff.store, &list)
            ));
        }
    };
    if facts.items().is_empty() {
        return Ok("There are no context facts yet.".to_string());
    }
    let summary = summary_line(&facts, handoff.target_chars, Local::now().date_naive());
    let list = list_text(&facts, |item| filter.matches(item));
    if list.is_empty() {
        return Ok(format!("{summary}.\n\nNo items match."));
    }
    Ok(format!("{summary}.\n\n{list}"))
}

async fn edit(
    bridge: &ActiveBridge,
    handoff: &ContextHandoff,
    input: &serde_json::Value,
) -> Result<String, String> {
    let store = &handoff.store;
    let text = |key: &str| {
        input
            .get(key)
            .and_then(serde_json::Value::as_str)
            .expect("BUG: a call without a required input was admitted")
    };
    let ops = text("ops").to_string();
    let today = text("today");
    // chrono alone also takes shorter numbers, and reads `26-12-22` as the year 26.
    let today = NaiveDate::parse_from_str(today, "%Y-%m-%d")
        .ok()
        .filter(|date| date.format("%Y-%m-%d").to_string() == today)
        .ok_or_else(|| {
            format!("error, nothing changed\n`today`: {today:?} is not a date; write YYYY-MM-DD")
        })?;
    let place = bridge.list_place(store);
    let host_path = place.host_path();
    let edited = run_blocking(move || edit_list(&place, &ops, today))
        .await
        .map_err(|failure| {
            let problem = match failure {
                EditFailure::Refused(problem) => problem,
                EditFailure::Unusable(list) => {
                    let problem = unusable(store, &list);
                    error!(file = %host_path.display(), problem, "the context facts cannot be edited");
                    problem
                }
            };
            format!("error, nothing changed\n{problem}")
        })?;
    match store {
        FactsStore::Brenn => bridge
            .facts_commit
            .note_kept_edit(&bridge.context_facts_dir),
        FactsStore::AgentFile {
            host_root,
            relative,
            read_only: true,
            ..
        } => bridge.facts_commit.note_file_edit(host_root, relative),
        FactsStore::AgentFile {
            read_only: false, ..
        } => {}
    }
    info!(
        conversation_id = bridge.conversation_id,
        "context facts edited"
    );
    Ok(format!(
        "context facts now have {}",
        summary_line(&edited.facts, handoff.target_chars, today)
    ))
}

/// What is wrong with a list that cannot be used, and its remedy, for the agent.
/// The remedy can point to Brenn's log for the file's path, so the problem has to
/// be logged there with it.
fn unusable(store: &FactsStore, list: &UnusableList) -> String {
    match list {
        UnusableList::Malformed { faults, .. } => format!("{faults}\n{}", malformed_remedy(store)),
        UnusableList::Unreadable(reason) => format!(
            "Brenn cannot use the file: {reason}\n{}",
            unreadable_remedy(store)
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use serde_json::json;

    use super::super::handle_brenn_tools;
    use super::*;
    use crate::active_bridge::test_fixtures::{TestBridgeConfig, single_app_table};
    use crate::active_bridge::test_support::{post_tool_use_req, pre_tool_use_req};
    use crate::context_facts::kept_file;
    use crate::facts_commit::FactsCommitSender;
    use brenn_lib::config::ContextHandoff;
    use brenn_render::context_facts::KEPT_LIST_REMEDY;

    /// A bridge for conversation `conversation_id` of an agent whose list Brenn
    /// keeps in `dir`.
    async fn bridge(dir: &Path, conversation_id: i64) -> Arc<ActiveBridge> {
        bridge_of(dir, conversation_id, Some(FactsStore::Brenn)).await
    }

    /// [`bridge`] for an agent whose list is in `store`; `None` is no list.
    async fn bridge_of(
        dir: &Path,
        conversation_id: i64,
        store: Option<FactsStore>,
    ) -> Arc<ActiveBridge> {
        bridge_with(dir, conversation_id, store, FactsCommitSender::unattended()).await
    }

    async fn bridge_with(
        dir: &Path,
        conversation_id: i64,
        store: Option<FactsStore>,
        facts_commit: FactsCommitSender,
    ) -> Arc<ActiveBridge> {
        let db = crate::test_support::init_db_memory();
        let user_id = {
            let conn = db.lock().await;
            let user_id = brenn_db::auth::user::create_user(&conn, "alice", "$argon2id$fake");
            // Ids are given out from 1.
            while brenn_db::conversation::create_conversation(&conn, user_id, "test", false)
                < conversation_id
            {}
            user_id
        };
        let apps = single_app_table("testapp", |app| {
            app.singleton = true;
            app.context_handoff = store.map(ContextHandoff::with_defaults);
        });
        ActiveBridge::inject_for_test_full(
            user_id,
            conversation_id,
            "testapp",
            db,
            tokio::sync::broadcast::channel(64).0,
            brenn_obs::alerting::noop_alert_dispatcher().0,
            TestBridgeConfig {
                apps: Some(apps),
                context_facts_dir: dir.join("brenn.db.context"),
                facts_commit,
                ..Default::default()
            },
        )
    }

    async fn call(bridge: &ActiveBridge, tool: &str, input: serde_json::Value) -> String {
        let req = post_tool_use_req(tool, input);
        match handle_brenn_tools(bridge, &req).await {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Continue {
                updated_output: Some(output),
            })) => output,
            other => panic!("expected an output, got {other:?}"),
        }
    }

    async fn query(bridge: &ActiveBridge) -> String {
        call(bridge, MCP_CONTEXT_FACTS_QUERY_TOOL, json!({})).await
    }

    async fn query_with(bridge: &ActiveBridge, filter: &str) -> String {
        let input = json!({"filter": filter});
        call(bridge, MCP_CONTEXT_FACTS_QUERY_TOOL, input).await
    }

    async fn edit(bridge: &ActiveBridge, ops: &str, today: &str) -> String {
        let input = json!({"ops": ops, "today": today});
        call(bridge, MCP_CONTEXT_FACTS_EDIT_TOOL, input).await
    }

    async fn query_and_edit(bridge: &ActiveBridge) -> [String; 2] {
        [
            query(bridge).await,
            edit(bridge, "+ One", "2026-12-22").await,
        ]
    }

    async fn items(bridge: &ActiveBridge) -> String {
        let answer = query(bridge).await;
        let (_, list) = answer.split_once("\n\n").expect("a summary and the list");
        let (_, items) = list.split_once('\n').expect("a first line");
        items.to_string()
    }

    #[tokio::test]
    async fn the_call_is_allowed_without_approval() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        for tool in [MCP_CONTEXT_FACTS_QUERY_TOOL, MCP_CONTEXT_FACTS_EDIT_TOOL] {
            let decision = handle_brenn_tools(&bridge, &pre_tool_use_req(tool)).await;
            assert!(
                matches!(
                    decision,
                    Some(HandleBrennToolResult::Respond(
                        CcApprovalDecision::Allow { .. }
                    ))
                ),
                "{decision:?}"
            );
        }
    }

    #[tokio::test]
    async fn an_edit_is_answered_with_the_size_and_a_query_with_the_list() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        assert_eq!(query(&bridge).await, "There are no context facts yet.");
        let ops = "+ Garage door fixed\n - it was the capacitor\n+ 20201224 Party";
        assert_eq!(
            edit(&bridge, ops, "2020-12-22").await,
            "context facts now have 2 items, 79 characters (target 25000)"
        );
        // What has expired is decided by the server's date.
        assert_eq!(
            query(&bridge).await,
            "2 items, 79 characters (target 25000); past their expiry date: 2.\n\n\
             // facts v1. Each item: ID, last-used date, optional expiry date, text. Continuation \
             lines start with space. Next ID: 3.\n\
             1 20201222 Garage door fixed\n - it was the capacitor\n2 20201222 20201224 Party"
        );
    }

    #[tokio::test]
    async fn a_filter_selects_items_and_the_size_stays_that_of_the_whole_list() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        let ops = "+ Garage door fixed\n - it was the capacitor\n+ 20201224 Party\n+ Dentist";
        edit(&bridge, ops, "2020-12-22").await;
        let size = "3 items, 98 characters (target 25000); past their expiry date: 2.\n\n";
        assert_eq!(
            query_with(
                &bridge,
                "last_used>=20201222\ntext~\"THE capacitor\" OR ID>2"
            )
            .await,
            format!(
                "{size}// facts v1. Each item: ID, last-used date, optional expiry date, text. \
                 Continuation lines start with space. Next ID: 4.\n\
                 1 20201222 Garage door fixed\n - it was the capacitor\n3 20201222 Dentist"
            )
        );
        assert_eq!(
            query_with(&bridge, "ID>3").await,
            format!("{size}No items match.")
        );
        assert_eq!(
            query_with(&bridge, "ID>2 or ID<2").await,
            "error in filter: cannot read this part: or ID<2"
        );
        let whole = query(&bridge).await;
        for filter in ["", "ID>0"] {
            assert_eq!(query_with(&bridge, filter).await, whole, "{filter:?}");
        }
    }

    #[tokio::test]
    async fn a_filter_changes_nothing_for_a_list_without_items_to_select_from() {
        let dir = tempfile::tempdir().unwrap();
        let empty = bridge(dir.path(), 1).await;
        let malformed = bridge(dir.path(), 2).await;
        let file = kept_file(&malformed.context_facts_dir, 2);
        std::fs::create_dir(file.parent().unwrap()).unwrap();
        std::fs::write(&file, "not a fact\n").unwrap();
        let missing = FactsStore::AgentFile {
            host_root: dir.path().to_path_buf(),
            relative: "context.facts".into(),
            agent_path: "/ws/context.facts".into(),
            read_only: false,
        };
        let missing = bridge_of(dir.path(), 3, Some(missing)).await;
        for (bridge, start) in [
            (&empty, "There are no context facts yet."),
            (
                &malformed,
                "error, the context facts cannot be read\nfile line 1: ",
            ),
            (&missing, MISSING_FILE),
        ] {
            let unfiltered = query(bridge).await;
            assert!(unfiltered.starts_with(start), "{unfiltered}");
            assert_eq!(query_with(bridge, "ID>4").await, unfiltered);
            assert_eq!(
                query_with(bridge, "ID>").await,
                "error in filter: incomplete"
            );
        }
    }

    #[tokio::test]
    async fn one_batch_rewords_an_expired_item_and_marks_what_was_used() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        let ops = "+ 20261203 Party on Dec 3\n+ Wifi for guests\n+ Dentist";
        edit(&bridge, ops, "2026-12-01").await;
        assert_eq!(
            edit(&bridge, "= 1 Party went well\n! 1 2", "2026-12-22").await,
            "context facts now have 3 items, 82 characters (target 25000); past their expiry \
             date: 1"
        );
        assert_eq!(
            items(&bridge).await,
            "1 20261222 20261203 Party went well\n2 20261222 Wifi for guests\n3 20261201 Dentist"
        );
    }

    #[tokio::test]
    async fn a_rejected_edit_names_every_problem_and_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        edit(&bridge, "+ One", "2026-12-22").await;

        let refused = edit(&bridge, "+ Two\n- 8\n- 9", "2026-12-22").await;
        let lines: Vec<&str> = refused.lines().collect();
        assert_eq!(lines[0], "error, nothing changed");
        assert!(lines[1].starts_with("line 2: "), "{refused}");
        assert!(lines[2].starts_with("line 3: "), "{refused}");
        assert!(query(&bridge).await.ends_with(" One"));

        let bracketed = edit(&bridge, "+ [20270110] Two", "2026-12-22").await;
        assert_eq!(
            bracketed,
            "error, nothing changed\nline 1: write the expiry without the brackets: 20270110"
        );
        assert!(query(&bridge).await.ends_with(" One"));
    }

    #[tokio::test]
    async fn an_edit_needs_edits_and_a_real_date() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        for (input, missing) in [
            (json!({"ops": "+ One"}), "today"),
            (json!({"today": "2026-12-22"}), "ops"),
        ] {
            let refused = call(&bridge, MCP_CONTEXT_FACTS_EDIT_TOOL, input).await;
            let refused: serde_json::Value = serde_json::from_str(&refused).unwrap();
            assert_eq!(
                refused["detail"],
                format!(
                    "invalid arguments for ContextFactsEdit: missing required argument(s): \
                     [\"{missing}\"] (allowed: [\"ops\", \"today\"])"
                )
            );
        }
        for today in ["2026-02-30", "26-12-26", "2026-1-2"] {
            assert_eq!(
                edit(&bridge, "+ One", today).await,
                format!(
                    "error, nothing changed\n`today`: \"{today}\" is not a date; write YYYY-MM-DD"
                )
            );
            assert_eq!(query(&bridge).await, "There are no context facts yet.");
        }
    }

    #[tokio::test]
    async fn two_conversations_do_not_share_a_list() {
        let dir = tempfile::tempdir().unwrap();
        let first = bridge(dir.path(), 1).await;
        let second = bridge(dir.path(), 2).await;
        edit(&first, "+ One", "2026-12-22").await;
        assert_eq!(query(&second).await, "There are no context facts yet.");
    }

    #[tokio::test]
    async fn a_malformed_list_is_reported_and_kept() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        let file = kept_file(&bridge.context_facts_dir, 1);
        std::fs::create_dir(file.parent().unwrap()).unwrap();
        std::fs::write(&file, "not a fact\n").unwrap();

        let read = query(&bridge).await;
        assert!(
            read.starts_with("error, the context facts cannot be read\nfile line 1: "),
            "{read}"
        );
        let edit = edit(&bridge, "+ One", "2026-12-22").await;
        assert!(
            edit.starts_with("error, nothing changed\nfile line 1: "),
            "{edit}"
        );
        assert!(edit.contains("You cannot repair it"), "{edit}");
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "not a fact\n");
    }

    #[tokio::test]
    async fn a_list_in_a_newer_version_is_to_be_left_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        let file = kept_file(&bridge.context_facts_dir, 1);
        std::fs::create_dir(file.parent().unwrap()).unwrap();
        let list = "// facts v2. Next ID: 2\nan item of another form\n";
        std::fs::write(&file, list).unwrap();

        let errors = [
            "error, the context facts cannot be read",
            "error, nothing changed",
        ];
        for (answer, error) in query_and_edit(&bridge).await.into_iter().zip(errors) {
            assert_eq!(
                answer,
                format!(
                    "{error}\nfile line 1: the list is in facts format v2, and this program reads \
                     only v1; leave the list as it is and update the program\n{KEPT_LIST_REMEDY}"
                )
            );
        }
        assert_eq!(std::fs::read_to_string(&file).unwrap(), list);
    }

    fn in_repo(repo: &Path, name: &str) -> FactsStore {
        FactsStore::AgentFile {
            host_root: repo.to_path_buf(),
            relative: name.into(),
            agent_path: Path::new("/ws").join(name),
            read_only: false,
        }
    }

    fn read_only(repo: &Path, name: &str) -> FactsStore {
        let mut store = in_repo(repo, name);
        if let FactsStore::AgentFile { read_only, .. } = &mut store {
            *read_only = true;
        }
        store
    }

    #[tokio::test]
    async fn a_missing_file_in_a_repo_is_created_by_the_first_edit() {
        for (name, store) in [
            ("context.facts", in_repo as fn(&Path, &str) -> FactsStore),
            ("context.md", in_repo),
            ("context.facts", read_only),
            ("context.md", read_only),
        ] {
            let repo = tempfile::tempdir().unwrap();
            let bridge = bridge_of(repo.path(), 1, Some(store(repo.path(), name))).await;
            assert_eq!(
                query(&bridge).await,
                "There are no facts yet: the file does not exist, and the first edit creates it."
            );
            assert!(!repo.path().join(name).exists());

            assert_eq!(
                edit(&bridge, "+ One", "2026-12-22").await,
                "context facts now have 1 item, 15 characters (target 25000)"
            );
            edit(&bridge, "! 1", "2026-12-23").await;
            assert_eq!(items(&bridge).await, "1 20261223 One");
            assert!(repo.path().join(name).exists());
            assert!(
                !bridge.context_facts_dir.exists(),
                "nothing is kept as well"
            );
        }
    }

    #[tokio::test]
    async fn the_committer_is_told_of_each_edit_that_the_agent_cannot_commit() {
        let dir = tempfile::tempdir().unwrap();
        let (sender, mut edited) = FactsCommitSender::recording();
        let kept = bridge_with(dir.path(), 1, Some(FactsStore::Brenn), sender).await;
        query(&kept).await;
        edit(&kept, "- 8", "2026-12-22").await;
        assert!(edited().is_empty(), "nothing was changed");
        edit(&kept, "+ One", "2026-12-22").await;
        assert_eq!(
            edited(),
            [(kept.context_facts_dir.clone(), ":(glob)*.facts".to_string())]
        );

        let (sender, mut edited) = FactsCommitSender::recording();
        let store = read_only(dir.path(), "sub/a.facts");
        let read_only = bridge_with(dir.path(), 1, Some(store), sender).await;
        query(&read_only).await;
        edit(&read_only, "- 8", "2026-12-22").await;
        assert!(edited().is_empty(), "nothing was changed");
        edit(&read_only, "+ One", "2026-12-22").await;
        assert_eq!(
            edited(),
            [(
                dir.path().to_path_buf(),
                ":(literal)sub/a.facts".to_string()
            )]
        );

        let (sender, mut edited) = FactsCommitSender::recording();
        let store = in_repo(dir.path(), "a.facts");
        let in_repo = bridge_with(dir.path(), 1, Some(store), sender).await;
        edit(&in_repo, "+ One", "2026-12-22").await;
        assert_eq!(items(&in_repo).await, "1 20261222 One");
        assert!(edited().is_empty(), "the agent commits its own file");
    }

    #[tokio::test]
    async fn an_unusable_file_in_a_repo_comes_with_what_the_agent_can_do() {
        let repo = tempfile::tempdir().unwrap();
        let bridge = bridge_of(repo.path(), 1, Some(in_repo(repo.path(), "a.facts"))).await;
        let file = repo.path().join("a.facts");

        std::fs::write(&file, "not a fact\n").unwrap();
        for answer in query_and_edit(&bridge).await {
            assert!(answer.contains("\nfile line 1: "), "{answer}");
            assert!(
                answer.contains("\nRepair the file before you edit any facts."),
                "{answer}"
            );
        }
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "not a fact\n");

        std::fs::remove_file(&file).unwrap();
        std::os::unix::fs::symlink("/etc/hostname", &file).unwrap();
        for answer in query_and_edit(&bridge).await {
            assert!(
                answer.ends_with(
                    "\nBrenn cannot use the file: it is a symlink, or is reached through one\n\
                     Put a regular file there, or tell the user if you cannot."
                ),
                "{answer}"
            );
        }
    }

    #[tokio::test]
    async fn an_unusable_read_only_file_is_for_the_user_to_repair() {
        let repo = tempfile::tempdir().unwrap();
        let bridge = bridge_of(repo.path(), 1, Some(read_only(repo.path(), "a.facts"))).await;
        let file = repo.path().join("a.facts");
        let remedy = "\nYou cannot repair it. Tell the user what the problem is, word for word, \
                      and that the list is /ws/a.facts.";

        std::fs::write(&file, "not a fact\n").unwrap();
        for answer in query_and_edit(&bridge).await {
            assert!(answer.contains("\nfile line 1: "), "{answer}");
            assert!(answer.ends_with(remedy), "{answer}");
        }

        std::fs::remove_file(&file).unwrap();
        std::os::unix::fs::symlink("/etc/hostname", &file).unwrap();
        for answer in query_and_edit(&bridge).await {
            assert!(answer.contains("it is a symlink"), "{answer}");
            assert!(answer.ends_with(remedy), "{answer}");
        }
    }

    /// Fails for root, who may write anywhere.
    #[tokio::test]
    async fn a_list_that_cannot_be_written_is_not_called_unusable() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        for (store, file) in [
            (
                FactsStore::Brenn,
                kept_file(&dir.path().join("brenn.db.context"), 1),
            ),
            (in_repo(dir.path(), "a.facts"), dir.path().join("a.facts")),
            (read_only(dir.path(), "b.facts"), dir.path().join("b.facts")),
        ] {
            let bridge = bridge_of(dir.path(), 1, Some(store)).await;
            edit(&bridge, "+ One", "2026-12-22").await;
            let before = std::fs::read_to_string(&file).unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o444)).unwrap();
            assert_eq!(
                edit(&bridge, "+ Two", "2026-12-22").await,
                "error, nothing changed\nBrenn cannot open the file for writing: Permission \
                 denied (os error 13)\nThe list is as it was. Tell the user what the problem is, \
                 word for word."
            );
            assert_eq!(std::fs::read_to_string(&file).unwrap(), before);
        }
    }

    /// Fails for root, who may write anywhere.
    #[tokio::test]
    async fn a_directory_that_cannot_be_created_is_no_unusable_list() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("protected");
        std::fs::create_dir(&parent).unwrap();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o555)).unwrap();
        for store in [
            FactsStore::Brenn,
            in_repo(&parent, "sub/a.facts"),
            read_only(&parent, "sub/a.facts"),
        ] {
            let bridge = bridge_of(&parent, 1, Some(store)).await;
            assert_eq!(
                edit(&bridge, "+ One", "2026-12-22").await,
                "error, nothing changed\nBrenn cannot create the file's directory: Permission \
                 denied (os error 13)\nThe list is as it was. Tell the user what the problem is, \
                 word for word."
            );
        }
    }

    /// A reload can offer the tool to a session that runs without a list.
    #[tokio::test]
    async fn a_session_without_facts_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge_of(dir.path(), 1, None).await;
        let reloaded = single_app_table("testapp", |app| {
            app.singleton = true;
            app.context_handoff = Some(ContextHandoff::with_defaults(FactsStore::Brenn));
        });
        bridge.apps.store(reloaded.load());
        for answer in query_and_edit(&bridge).await {
            assert_eq!(answer, "error: this session has no context facts");
        }
    }

    #[tokio::test]
    async fn the_target_is_that_of_the_running_session() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        let reloaded = single_app_table("testapp", |app| {
            app.singleton = true;
            app.context_handoff = Some(ContextHandoff {
                target_chars: 10,
                ..ContextHandoff::with_defaults(FactsStore::Brenn)
            });
        });
        bridge.apps.store(reloaded.load());
        let edited = edit(&bridge, "+ One", "2026-12-22").await;
        assert!(edited.contains("(target 25000)"), "{edited}");
        assert!(query(&bridge).await.contains("(target 25000)"));
    }

    #[tokio::test]
    async fn an_agent_without_the_block_is_refused() {
        let (bridge, _event_tx, _broadcast_rx, _bridges) =
            crate::active_bridge::test_support::test_bridge().await;
        for refused in query_and_edit(&bridge).await {
            assert!(refused.contains("unknown_tool"), "{refused}");
        }
    }
}
