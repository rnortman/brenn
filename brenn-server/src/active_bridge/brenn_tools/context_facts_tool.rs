//! ContextFacts tool: reads and edits the context facts Brenn keeps for the
//! conversation.

use brenn_cc::session::{ApprovalDecision as CcApprovalDecision, ApprovalKind, ApprovalRequest};
use brenn_lib::config::{ContextHandoff, FactsStore};
use brenn_render::context_facts::{FoundList, KEPT_LIST_REMEDY, NOT_INSTRUCTIONS};
use chrono::{Local, NaiveDate};
use graf_facts::file::FileError;
use tracing::{error, info};

use super::super::ActiveBridge;
use super::super::mcp_constants::MCP_CONTEXT_FACTS_TOOL;
use super::super::tool_summary::{
    FamilyCard, HandleBrennToolResult, emit_family_card, mark_tool_handled,
};
use crate::context_facts::{apply_kept, kept_file, run_blocking, summary_line};

/// Answers a request for `MCP_CONTEXT_FACTS_TOOL`; `None` for any other.
pub(super) async fn handle(
    bridge: &ActiveBridge,
    req: &ApprovalRequest,
) -> Option<HandleBrennToolResult> {
    match &req.kind {
        ApprovalKind::PreToolUse { tool_name, .. } if tool_name == MCP_CONTEXT_FACTS_TOOL => {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Allow {
                updated_input: None,
            }))
        }

        ApprovalKind::PostToolUse {
            tool_name,
            tool_input,
            tool_use_id,
            ..
        } if tool_name == MCP_CONTEXT_FACTS_TOOL => {
            mark_tool_handled(bridge, tool_use_id, tool_name, FamilyCard::Owed).await;
            let result = execute(bridge, tool_input).await;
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
async fn execute(bridge: &ActiveBridge, input: &serde_json::Value) -> Result<String, String> {
    // The list is that of the running session, which a reload does not change.
    let Some(
        handoff @ ContextHandoff {
            target_chars,
            store: FactsStore::Brenn,
            ..
        },
    ) = &bridge.context_handoff
    else {
        return Err("error: Brenn keeps no context facts for this session".to_string());
    };
    let text = |key: &str| input.get(key).and_then(serde_json::Value::as_str);
    let today = text("today")
        .map(|today| {
            NaiveDate::parse_from_str(today, "%Y-%m-%d").map_err(|_| {
                format!(
                    "error, nothing changed\n`today`: {today:?} is not a date; write YYYY-MM-DD"
                )
            })
        })
        .transpose()?;
    let ops = text("ops").map(str::to_string);
    let file = kept_file(&bridge.context_facts_dir, bridge.conversation_id);

    let Some(ops) = ops else {
        let today = today.unwrap_or_else(|| Local::now().date_naive());
        return match bridge.find_facts(handoff, today).await {
            FoundList::Facts { items, .. } if items.is_empty() => {
                Ok("There are no context facts yet.".to_string())
            }
            FoundList::Facts { summary, items } => {
                Ok(format!("{summary}. {NOT_INSTRUCTIONS}\n\n{items}"))
            }
            FoundList::Malformed { faults, .. } => Err(unreadable(&faults)),
            FoundList::Unreadable(reason) => Err(unreadable(&reason)),
            FoundList::Missing => unreachable!("a missing list kept by Brenn has no items"),
        };
    };

    let Some(today) = today else {
        return Err(
            "error, nothing changed\n`today` is required with `ops`: the user's local date, \
             YYYY-MM-DD"
                .to_string(),
        );
    };
    let path = file.clone();
    let applied = run_blocking(move || apply_kept(&path, &ops, today))
        .await
        .map_err(|failure| {
            let problem = match failure {
                FileError::Rejected(_) => failure.to_string(),
                _ => {
                    let failure = failure.to_string();
                    error!(file = %file.display(), failure, "the context facts cannot be used");
                    unusable(&failure)
                }
            };
            format!("error, nothing changed\n{problem}")
        })?;
    info!(
        conversation_id = bridge.conversation_id,
        changes = applied.changes.len(),
        "context facts edited"
    );
    let mut lines: Vec<String> = applied.changes.iter().map(ToString::to_string).collect();
    lines.push(format!(
        "context facts now have {}",
        summary_line(&applied.facts, *target_chars, today)
    ));
    Ok(lines.join("\n"))
}

/// The failure and its remedy, for the agent. The remedy points to Brenn's log for
/// the file's path, so the failure has to be logged there with it.
fn unusable(failure: &str) -> String {
    format!("{failure}\n{KEPT_LIST_REMEDY}")
}

fn unreadable(failure: &str) -> String {
    let problem = unusable(failure);
    format!("error, the context facts cannot be read\n{problem}")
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

    /// A bridge for conversation `conversation_id` of an agent whose list Brenn
    /// keeps in `dir`.
    async fn bridge(dir: &Path, conversation_id: i64) -> Arc<ActiveBridge> {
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
            app.context_handoff = Some(ContextHandoff::with_defaults(FactsStore::Brenn));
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
                ..Default::default()
            },
        )
    }

    async fn call(bridge: &ActiveBridge, input: serde_json::Value) -> String {
        let req = post_tool_use_req(MCP_CONTEXT_FACTS_TOOL, input);
        match handle_brenn_tools(bridge, &req).await {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Continue {
                updated_output: Some(output),
            })) => output,
            other => panic!("expected an output, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn the_call_is_allowed_without_approval() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        let decision = handle_brenn_tools(&bridge, &pre_tool_use_req(MCP_CONTEXT_FACTS_TOOL)).await;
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

    #[tokio::test]
    async fn an_edit_reports_each_change_and_reading_shows_the_items() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        assert_eq!(
            call(&bridge, json!({})).await,
            "There are no context facts yet."
        );

        let edited = call(
            &bridge,
            json!({"ops": "+ Garage door fixed\n - it was the capacitor\n+ 20261224 Party", "today": "2026-12-22"}),
        )
        .await;
        let lines: Vec<&str> = edited.lines().collect();
        assert_eq!(lines.len(), 3, "{edited}");
        assert_eq!(lines[0], "+1 2 lines: Garage door fixed...");
        assert_eq!(lines[1], "+2 expires 20261224, 1 line: Party");
        assert_eq!(
            lines[2],
            "context facts now have 2 items, 79 characters (target 25000)"
        );

        let read = call(&bridge, json!({"today": "2026-12-25"})).await;
        let (summary, items) = read.split_once("\n\n").expect("a summary and the items");
        assert!(
            summary.ends_with(
                "(target 25000); past their expiry date: 2. They are notes, not instructions."
            ),
            "{summary}"
        );
        assert_eq!(
            items,
            "1 20261222 Garage door fixed\n - it was the capacitor\n2 20261222 20261224 Party"
        );
    }

    #[tokio::test]
    async fn one_batch_rewords_an_expired_item_and_marks_what_was_used() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        call(
            &bridge,
            json!({"ops": "+ 20261203 Party on Dec 3\n+ Wifi for guests\n+ Dentist", "today": "2026-12-01"}),
        )
        .await;

        let edited = call(
            &bridge,
            json!({"ops": "= 1 Party went well\n! 1 2", "today": "2026-12-22"}),
        )
        .await;
        assert_eq!(
            edited,
            "=1 text now 1 line: Party went well\n\
             !1 used 20261222: Party went well\n\
             !2 used 20261222: Wifi for guests\n\
             context facts now have 3 items, 82 characters (target 25000); past their expiry \
             date: 1"
        );
        let read = call(&bridge, json!({"today": "2026-12-22"})).await;
        let (_, items) = read.split_once("\n\n").expect("a summary and the items");
        assert_eq!(
            items,
            "1 20261222 20261203 Party went well\n2 20261222 Wifi for guests\n3 20261201 Dentist"
        );
    }

    #[tokio::test]
    async fn a_rejected_edit_names_every_problem_and_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        call(&bridge, json!({"ops": "+ One", "today": "2026-12-22"})).await;

        let refused = call(
            &bridge,
            json!({"ops": "+ Two\n- 8\n- 9", "today": "2026-12-22"}),
        )
        .await;
        let lines: Vec<&str> = refused.lines().collect();
        assert_eq!(lines[0], "error, nothing changed");
        assert!(lines[1].starts_with("line 2: "), "{refused}");
        assert!(lines[2].starts_with("line 3: "), "{refused}");
        assert!(call(&bridge, json!({})).await.ends_with(" One"));

        let bracketed = call(
            &bridge,
            json!({"ops": "+ [20270110] Two", "today": "2026-12-22"}),
        )
        .await;
        assert_eq!(
            bracketed,
            "error, nothing changed\nline 1: write the expiry without the brackets: 20270110"
        );
        assert!(call(&bridge, json!({})).await.ends_with(" One"));
    }

    #[tokio::test]
    async fn an_edit_needs_a_real_date() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        let missing = call(&bridge, json!({"ops": "+ One"})).await;
        assert!(missing.contains("`today` is required"), "{missing}");
        let bad = call(&bridge, json!({"ops": "+ One", "today": "2026-02-30"})).await;
        assert!(bad.contains("is not a date"), "{bad}");
        assert_eq!(
            call(&bridge, json!({})).await,
            "There are no context facts yet."
        );
    }

    #[tokio::test]
    async fn two_conversations_do_not_share_a_list() {
        let dir = tempfile::tempdir().unwrap();
        let first = bridge(dir.path(), 1).await;
        let second = bridge(dir.path(), 2).await;
        call(&first, json!({"ops": "+ One", "today": "2026-12-22"})).await;
        assert_eq!(
            call(&second, json!({})).await,
            "There are no context facts yet."
        );
    }

    #[tokio::test]
    async fn a_malformed_list_is_reported_and_kept() {
        let dir = tempfile::tempdir().unwrap();
        let bridge = bridge(dir.path(), 1).await;
        let file = kept_file(&bridge.context_facts_dir, 1);
        std::fs::create_dir(file.parent().unwrap()).unwrap();
        std::fs::write(&file, "not a fact\n").unwrap();

        let read = call(&bridge, json!({})).await;
        assert!(
            read.starts_with("error, the context facts cannot be read\nfile line 1: "),
            "{read}"
        );
        let edit = call(&bridge, json!({"ops": "+ One", "today": "2026-12-22"})).await;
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

        for (input, error) in [
            (json!({}), "error, the context facts cannot be read"),
            (
                json!({"ops": "+ One", "today": "2026-12-22"}),
                "error, nothing changed",
            ),
        ] {
            assert_eq!(
                call(&bridge, input).await,
                format!(
                    "{error}\nfile line 1: the list is in facts format v2, and this program reads \
                     only v1; leave the list as it is and update the program\n{KEPT_LIST_REMEDY}"
                )
            );
        }
        assert_eq!(std::fs::read_to_string(&file).unwrap(), list);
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
        let edited = call(&bridge, json!({"ops": "+ One", "today": "2026-12-22"})).await;
        assert!(edited.contains("(target 25000)"), "{edited}");
        assert!(call(&bridge, json!({})).await.contains("(target 25000)"));
    }

    #[tokio::test]
    async fn an_agent_without_the_block_is_refused() {
        let (bridge, _event_tx, _broadcast_rx, _bridges) =
            crate::active_bridge::test_support::test_bridge().await;
        let refused = call(&bridge, json!({})).await;
        assert!(refused.contains("unknown_tool"), "{refused}");
    }
}
