//! pfin tool family: ProposeReconciliation, BatchReconcile, BatchAssign.
//! Includes pfin-specific batch-item enrichment, persisted-extra decoding,
//! and the render-dispatch override for pfin tool cards.

use brenn_cc::session::{ApprovalDecision as CcApprovalDecision, ApprovalKind, ApprovalRequest};
use brenn_lib::integration::{IntegrationToolAction, ToolPhase};
use brenn_lib::subprocess::SubprocessExecContext;
use brenn_ws_types::ViewportClass;
use tracing::{info, warn};

use super::super::ActiveBridge;
use super::super::mcp_constants::{
    MCP_BATCH_ASSIGN_TOOL, MCP_BATCH_RECONCILE_TOOL, MCP_PROPOSE_RECONCILIATION_TOOL,
};
use super::super::tool_summary::{
    FamilyCard, HandleBrennToolResult, emit_family_card, mark_tool_handled,
};

/// Handle ProposeReconciliation, BatchReconcile, and BatchAssign Pre+Post
/// approval flows.
///
/// Decision logic (Pre `Allow`, BatchAssign `user` validation, tool-name
/// matching) is delegated to `PfinIntegration::intercept_tool`. This function
/// is translation glue: it calls `intercept_tool`, marks the tool handled at
/// the right moment, then dispatches enrichment orchestration for `Proceed`.
///
/// Returns `Some(...)` when the request is for one of these three tool names
/// and `None` otherwise — letting the dispatcher fall through.
pub(super) async fn handle(
    bridge: &ActiveBridge,
    req: &ApprovalRequest,
) -> Option<HandleBrennToolResult> {
    let (phase, tool_name, tool_input, tool_use_id) = match &req.kind {
        ApprovalKind::PreToolUse {
            tool_name,
            tool_input,
            tool_use_id,
            ..
        } => (ToolPhase::Pre, tool_name, tool_input, tool_use_id),
        ApprovalKind::PostToolUse {
            tool_name,
            tool_input,
            tool_use_id,
            ..
        } => (ToolPhase::Post, tool_name, tool_input, tool_use_id),
        _ => return None,
    };

    // Look up the pfin integration. If pfin is not enabled for this app,
    // no pfin tools will appear — return None to let the dispatcher fall
    // through. In a correctly-configured deployment this guard is never hit
    // for pfin tool names, but it keeps the dispatcher safe in tests and
    // for non-pfin tools routed here before any name check.
    let integration = bridge
        .integrations
        .get(brenn_pfin::INTEGRATION_NAME)
        .cloned()?;

    // Reached for every tool name. `None` means not a pfin tool; that call
    // must fall through unmarked so the ToolResult path emits its card.
    let action = integration
        .intercept_tool(phase, tool_name, tool_input)
        .await?;

    // Mark before matching the action: every PostToolUse answer below emits a
    // family card, which requires a marked call. PreToolUse marks nothing.
    if phase == ToolPhase::Post {
        mark_tool_handled(bridge, tool_use_id, tool_name, FamilyCard::Owed).await;
    }

    match action {
        // --- PreToolUse: grant permission immediately ---
        IntegrationToolAction::GrantPermission => {
            debug_assert!(
                phase == ToolPhase::Pre,
                "GrantPermission is a PreToolUse-only action; returning it for Post \
                 phase is a logic error in intercept_tool"
            );
            info!("intercepting {tool_name} PreToolUse — granting permission");
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Allow {
                updated_input: None,
            }))
        }

        // --- PostToolUse validation failed ---
        IntegrationToolAction::Reject { message } => {
            warn!("{tool_name}: intercept_tool rejected: {message}");
            answer_error(
                bridge,
                tool_use_id,
                tool_name,
                tool_input,
                serde_json::json!({"status": "error", "error": message}),
            )
            .await
        }

        // --- PostToolUse: proceed with brenn-side enrichment orchestration ---
        IntegrationToolAction::Proceed => {
            info!("intercepting {tool_name} PostToolUse — async persist");
            if tool_name == MCP_PROPOSE_RECONCILIATION_TOOL {
                // Fetch pending import details from pfin to display as context.
                let enriched_input = bridge.enrich_with_import_details(tool_input.clone()).await;

                emit_family_card(bridge, tool_use_id, tool_name, tool_input, false).await;

                Some(HandleBrennToolResult::PersistAndBroadcast {
                    tool_name: tool_name.clone(),
                    tool_input: enriched_input,
                    extra: None,
                })
            } else if tool_name == MCP_BATCH_RECONCILE_TOOL || tool_name == MCP_BATCH_ASSIGN_TOOL {
                // BatchReconcile or BatchAssign: shared enrichment scaffold.
                // No extra_validation needed — intercept_tool already validated.
                handle_batch_post_tool_use(bridge, tool_use_id, tool_name, tool_input).await
            } else {
                // intercept_tool returned Proceed for a tool name not handled here.
                // This is an invariant violation: a new pfin tool was added to
                // intercept_tool without a corresponding dispatch arm here.
                unreachable!(
                    "intercept_tool returned Proceed for unrecognised pfin tool: {tool_name}"
                );
            }
        }
    }
}

/// Shared PostToolUse scaffold for BatchReconcile and BatchAssign.
///
/// Validates the `items` array, enforces the server-side cap, enriches items
/// in parallel, emits a tool summary, and returns a `PersistAndBroadcast`
/// result. Callers are expected to have run all input validation via
/// `intercept_tool` before dispatching here.
///
/// # Pre-condition
/// The caller has established that `tool_name` is a pfin tool and marked the
/// call handled with `FamilyCard::Owed`. Every path emits that card.
async fn handle_batch_post_tool_use(
    bridge: &ActiveBridge,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: &serde_json::Value,
) -> Option<HandleBrennToolResult> {
    let items = match tool_input.get("items").and_then(|v| v.as_array()) {
        Some(items) => items,
        None => {
            warn!("{tool_name}: missing items array");
            return answer_error(
                bridge,
                tool_use_id,
                tool_name,
                tool_input,
                serde_json::json!({
                    "status": "error",
                    "error": "missing items array in tool input",
                }),
            )
            .await;
        }
    };

    // Enforce server-side item cap.
    if items.len() > brenn_pfin::batch::MAX_BATCH_ITEMS {
        warn!(
            count = items.len(),
            max = brenn_pfin::batch::MAX_BATCH_ITEMS,
            "{tool_name}: too many items"
        );
        return answer_error(
            bridge,
            tool_use_id,
            tool_name,
            tool_input,
            serde_json::json!({
                "status": "error",
                "error": format!(
                    "too many items: {} (max {})",
                    items.len(),
                    brenn_pfin::batch::MAX_BATCH_ITEMS,
                ),
            }),
        )
        .await;
    }

    // Parallel enrichment with bounded concurrency.
    let (enriched, enrichment_failures) = enrich_batch_items(bridge, items).await;

    // If all items failed enrichment, return error immediately.
    if enriched.is_empty() {
        warn!("{tool_name}: all items failed enrichment");
        let mut result = serde_json::json!({
            "status": "error",
            "error": "all items failed enrichment",
            "total": items.len(),
            "enrichment_failed": enrichment_failures.len(),
        });
        let failures: Vec<_> = enrichment_failures
            .iter()
            .map(|(idx, id, err)| {
                serde_json::json!({
                    "index": idx,
                    "import_id": id,
                    "status": "enrichment_failed",
                    "error": err,
                })
            })
            .collect();
        result["results"] = serde_json::Value::Array(failures);
        return answer_error(bridge, tool_use_id, tool_name, tool_input, result).await;
    }

    emit_family_card(bridge, tool_use_id, tool_name, tool_input, false).await;

    // Serialize enriched items and enrichment failures for DB storage.
    // The enriched items are needed to render on replay without re-enriching.
    let enriched_json: Vec<_> = enriched
        .iter()
        .map(|e| {
            serde_json::json!({
                "original_index": e.original_index,
                "item": e.item,
                "pending_import": e.pending_import,
            })
        })
        .collect();
    let mut extra_obj = serde_json::json!({
        "enriched_items": enriched_json,
    });
    if !enrichment_failures.is_empty() {
        let failures: Vec<_> = enrichment_failures
            .iter()
            .map(|(idx, id, err)| {
                serde_json::json!({
                    "index": idx,
                    "import_id": id,
                    "error": err,
                })
            })
            .collect();
        extra_obj["enrichment_failures"] = serde_json::Value::Array(failures);
    }

    Some(HandleBrennToolResult::PersistAndBroadcast {
        tool_name: tool_name.to_string(),
        tool_input: tool_input.clone(),
        extra: Some(extra_obj.to_string()),
    })
}

/// Answer a marked pfin PostToolUse with an error: emit the call's error card
/// and hand `output` to the model as the tool's result.
async fn answer_error(
    bridge: &ActiveBridge,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: &serde_json::Value,
    output: serde_json::Value,
) -> Option<HandleBrennToolResult> {
    emit_family_card(bridge, tool_use_id, tool_name, tool_input, true).await;
    Some(HandleBrennToolResult::Respond(
        CcApprovalDecision::Continue {
            updated_output: Some(output.to_string()),
        },
    ))
}

/// Render a pending tool request for display in the browser.
///
/// This is the single render path for both live requests and replays. It dispatches
/// on `tool_name` to tool-specific renderers (catalog pattern). Adding a new
/// interactive tool means adding a new match arm here.
pub(crate) fn render_pending_tool_request(
    tool_registry: &std::collections::HashMap<String, std::sync::Arc<dyn brenn_lib::app::AppTool>>,
    tool_name: &str,
    tool_input: &serde_json::Value,
    extra: Option<&str>,
    viewport: ViewportClass,
) -> String {
    match tool_name {
        name if name == MCP_BATCH_RECONCILE_TOOL => {
            let enriched = decode_enriched_items(extra);

            let renderer = match viewport {
                ViewportClass::Wide => brenn_pfin::batch::render_batch_table,
                ViewportClass::Compact => brenn_pfin::batch::render_batch_swipe,
            };
            renderer(&enriched).unwrap_or_else(|| {
                brenn_render::approval_formatter::format_tool_display(
                    tool_registry,
                    tool_name,
                    tool_input,
                )
            })
        }
        name if name == MCP_BATCH_ASSIGN_TOOL => {
            let enriched = decode_enriched_items(extra);
            let user = tool_input
                .get("user")
                .and_then(|v| v.as_str())
                .unwrap_or("");

            let result = match viewport {
                ViewportClass::Wide => {
                    brenn_pfin::batch_assign::render_assign_table(&enriched, user)
                }
                ViewportClass::Compact => {
                    brenn_pfin::batch_assign::render_assign_swipe(&enriched, user)
                }
            };
            result.unwrap_or_else(|| {
                brenn_render::approval_formatter::format_tool_display(
                    tool_registry,
                    tool_name,
                    tool_input,
                )
            })
        }
        _ => {
            // ProposeReconciliation and any other tools: render via the tool registry.
            brenn_render::approval_formatter::format_tool_display(
                tool_registry,
                tool_name,
                tool_input,
            )
        }
    }
}

/// Reconstruct `EnrichedBatchItem`s from the persisted `extra` JSON.
///
/// Used by both `BatchReconcile` and `BatchAssign` render dispatches — the
/// shape is identical: `{ "enriched_items": [{ original_index, item,
/// pending_import }, ...] }`. Returns an empty vec when `extra` is `None` so
/// the caller falls back to the generic display.
///
/// This data was written by us — parse failures are broken invariants and panic.
fn decode_enriched_items(extra: Option<&str>) -> Vec<brenn_pfin::batch::EnrichedBatchItem> {
    extra
        .map(|e| {
            let parsed: serde_json::Value =
                serde_json::from_str(e).expect("stored extra must be valid JSON");
            let items = parsed
                .get("enriched_items")
                .and_then(|v| v.as_array())
                .expect("stored extra must contain enriched_items array");
            items
                .iter()
                .map(|obj| brenn_pfin::batch::EnrichedBatchItem {
                    original_index: obj
                        .get("original_index")
                        .and_then(|v| v.as_u64())
                        .expect("enriched item must have original_index")
                        as usize,
                    item: obj
                        .get("item")
                        .expect("enriched item must have item")
                        .clone(),
                    pending_import: obj
                        .get("pending_import")
                        .expect("enriched item must have pending_import")
                        .clone(),
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

/// Enrich batch items with import details in parallel, bounded by concurrency.
///
/// Returns (enriched_items, enrichment_failures). Failures are excluded from
/// the enriched list but tracked for inclusion in the tool result.
async fn enrich_batch_items(
    bridge: &ActiveBridge,
    items: &[serde_json::Value],
) -> (
    Vec<brenn_pfin::batch::EnrichedBatchItem>,
    Vec<(usize, String, String)>,
) {
    use futures::stream::StreamExt;

    let pfin_config = bridge
        .pfin_config()
        .expect("pfin enabled ⇒ config present; missing config is a startup bug");

    let mut enriched = Vec::with_capacity(items.len());
    let mut failures = Vec::new();

    // Clone config values upfront — closures below must be 'static (buffer_unordered),
    // so they cannot borrow from pfin_config or bridge. SubprocessExecContext borrows;
    // we clone the underlying values for the per-future closures.
    let pfin_command = pfin_config.command.clone();
    let pfin_env = pfin_config.env.clone();
    let container_spawn = bridge.container_spawn.clone();
    let working_dir = bridge.working_dir.clone();

    // Build owned futures, then use buffer_unordered(8) to limit concurrent
    // subprocess spawns. Collected into a Vec so the iterator is 'static.
    let futs: Vec<_> = items
        .iter()
        .enumerate()
        .map(|(i, item)| {
            let import_id = item
                .get("import_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let command = pfin_command.clone();
            let env = pfin_env.clone();
            let cs = container_spawn.clone();
            let wd = working_dir.clone();
            let item_clone = item.clone();

            async move {
                let ctx = SubprocessExecContext {
                    command: &command,
                    env: &env,
                    working_dir: &wd,
                    container_spawn: cs.as_ref(),
                };
                let result = brenn_pfin::fetch_import_details(&import_id, &ctx).await;
                (i, import_id, item_clone, result)
            }
        })
        .collect();

    let mut stream = futures::stream::iter(futs).buffer_unordered(8);

    while let Some((idx, import_id, item_val, result)) = stream.next().await {
        match result {
            Ok(details) => {
                enriched.push(brenn_pfin::batch::EnrichedBatchItem {
                    original_index: idx,
                    item: item_val,
                    pending_import: details,
                });
            }
            Err(e) => {
                warn!(index = idx, import_id = %import_id, error = %e, "batch enrichment failed");
                failures.push((idx, import_id, e));
            }
        }
    }

    // Sort enriched items by original index to preserve order.
    enriched.sort_by_key(|e| e.original_index);

    (enriched, failures)
}

#[cfg(test)]
mod tests {
    use brenn_cc::protocol::incoming::SubagentFields;
    use brenn_cc::session::{
        ApprovalDecision as CcApprovalDecision, ApprovalKind, ApprovalRequest, SessionEvent,
    };
    use brenn_ws_types::{CcState, ToolResponseDecision, ViewportClass, WsServerMessage};
    use tokio::sync::oneshot;

    use super::super::super::mcp_constants::{
        MCP_BATCH_ASSIGN_TOOL, MCP_BATCH_RECONCILE_TOOL, MCP_PROPOSE_RECONCILIATION_TOOL,
    };
    use super::super::super::test_fixtures::{TestBridgeConfig, pfin_test_integrations};
    use super::super::super::test_support::{
        await_fence, drain_broadcast, event_fence, post_tool_use_req_with_id, recv_broadcast,
        test_bridge, test_bridge_with_config, tool_result_msg,
    };
    use super::super::super::tool_summary::{CardState, HandleBrennToolResult};
    use super::super::handle_brenn_tools;
    use super::render_pending_tool_request;

    // -----------------------------------------------------------------------
    // Dispatcher guard — pfin integration absent
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn pfin_absent_returns_none_for_pfin_tool_name() {
        // If the pfin integration is not in the bridge's integrations map,
        // handle() must return None (fall-through) even for a pfin tool name.
        // Without this guard, the subsequent pfin_config().expect(...) would
        // panic instead of falling through.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: std::collections::HashMap::new(), // no pfin
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let (resp_tx, _) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_pfin_absent".into(),
            kind: ApprovalKind::PreToolUse {
                callback_id: "brenn_pre_tool_0".into(),
                tool_name: MCP_PROPOSE_RECONCILIATION_TOOL.into(),
                tool_input: serde_json::json!({"import_id": "imp-1"}),
                tool_use_id: "t_pfin_absent".into(),
            },
            response_tx: resp_tx,
        };

        let result = handle_brenn_tools(&bridge, &req).await;
        assert!(
            result.is_none(),
            "pfin tool on pfin-less bridge should fall through (None), got {result:?}"
        );
    }

    async fn pfin_bridge() -> (
        std::sync::Arc<super::super::super::ActiveBridge>,
        tokio::sync::mpsc::Sender<SessionEvent>,
        tokio::sync::broadcast::Receiver<WsServerMessage>,
        super::super::super::ActiveBridges,
    ) {
        test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await
    }

    /// A non-pfin tool on a pfin-enabled bridge, driven through the event
    /// loop: tool_use, PostToolUse, ToolResult. The ToolResult path emits its
    /// one card, with the recorded approval outcome in its detail, persists
    /// one row, and consumes the outcome.
    async fn non_pfin_tool_gets_its_card(tool_name: &str, tool_input: serde_json::Value) {
        use brenn_cc::protocol::incoming::{AssistantContent, AssistantMessage, ContentBlock};
        let (bridge, event_tx, mut broadcast_rx, _ab) = pfin_bridge().await;
        let tool_use_id = "tu_non_pfin";

        let fence = event_fence(&bridge);
        event_tx
            .send(SessionEvent::AssistantMessage(AssistantMessage {
                uuid: "ast_non_pfin".into(),
                message: AssistantContent {
                    role: "assistant".into(),
                    content: vec![ContentBlock::ToolUse {
                        id: tool_use_id.into(),
                        name: tool_name.into(),
                        input: tool_input.clone(),
                    }],
                    model: None,
                    usage: None,
                },
                attribution: SubagentFields::default(),
            }))
            .await
            .unwrap();
        await_fence(fence).await;

        let (resp_tx, resp_rx) = oneshot::channel();
        event_tx
            .send(SessionEvent::ApprovalRequired(ApprovalRequest {
                request_id: "req_non_pfin".into(),
                kind: ApprovalKind::PostToolUse {
                    callback_id: "hook_post_0".into(),
                    tool_name: tool_name.into(),
                    tool_input: tool_input.clone(),
                    tool_response: serde_json::json!("ok"),
                    tool_use_id: tool_use_id.into(),
                },
                response_tx: resp_tx,
            }))
            .await
            .unwrap();
        match resp_rx.await.unwrap() {
            CcApprovalDecision::Continue {
                updated_output: None,
            } => {}
            other => panic!("{tool_name}: expected a bare Continue, got {other:?}"),
        }
        drain_broadcast(&mut broadcast_rx);

        // As a Permission decision by a config rule would have recorded it.
        bridge.approval_outcomes.lock().await.insert(
            tool_use_id.into(),
            super::super::super::tool_summary::ApprovalOutcome {
                approval_match: brenn_approval_rules::ApprovalMatch::ConfigRule {
                    pattern: "rule_for_test".into(),
                },
            },
        );

        let fence = event_fence(&bridge);
        event_tx
            .send(SessionEvent::ToolResult(tool_result_msg(
                serde_json::json!({
                    "type": "tool_result",
                    "tool_use_id": tool_use_id,
                    "content": "ok"
                }),
            )))
            .await
            .unwrap();
        await_fence(fence).await;

        let cards: Vec<(String, Option<String>)> = drain_broadcast(&mut broadcast_rx)
            .into_iter()
            .filter_map(|m| match m {
                WsServerMessage::ToolUseSummary {
                    tool_name,
                    detail_html,
                    ..
                } => Some((tool_name, detail_html)),
                _ => None,
            })
            .collect();
        assert_eq!(cards.len(), 1, "{tool_name}: {cards:?}");
        let (card_tool, detail) = &cards[0];
        assert_eq!(card_tool, tool_name);
        let detail = detail.as_deref().unwrap();
        assert!(
            detail.contains("Auto-approved:</span> config rule <code>rule_for_test</code>"),
            "{tool_name}: {detail}"
        );
        assert!(bridge.approval_outcomes.lock().await.is_empty());
        let rows = {
            let conn = bridge.db.lock().await;
            brenn_db::conversation::get_messages(&conn, bridge.conversation_id)
                .into_iter()
                .filter(|m| m.msg_type == "tool_summary")
                .count()
        };
        assert_eq!(rows, 1, "{tool_name}: one tool_summary row");
        assert!(bridge.handled_tool_uses.lock().await.is_empty());
        assert!(bridge.pending_tool_uses.lock().await.is_empty());
    }

    #[tokio::test]
    async fn built_in_tool_in_a_pfin_app_gets_its_card() {
        non_pfin_tool_gets_its_card(
            "Edit",
            serde_json::json!({"file_path": "/tmp/x", "old_string": "a", "new_string": "b"}),
        )
        .await;
    }

    #[tokio::test]
    async fn other_mcp_tool_in_a_pfin_app_gets_its_card() {
        non_pfin_tool_gets_its_card(
            "mcp__graf__graf_todo_done",
            serde_json::json!({"path": "todo/x.md"}),
        )
        .await;
    }

    #[tokio::test]
    async fn pfin_handle_leaves_non_pfin_tools_unmarked() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = pfin_bridge().await;
        for (i, tool_name) in [
            "Bash",
            "mcp__pfin__email_search",
            "mcp__brenn__SetUserTimezone",
        ]
        .into_iter()
        .enumerate()
        {
            let tool_use_id = format!("tu_{i}");
            let req = post_tool_use_req_with_id(tool_name, serde_json::json!({}), &tool_use_id);
            let result = super::handle(&bridge, &req).await;
            assert!(result.is_none(), "{tool_name}: got {result:?}");
            assert!(
                !bridge
                    .handled_tool_uses
                    .lock()
                    .await
                    .contains_key(&tool_use_id),
                "{tool_name} must not be marked"
            );
        }
    }

    #[tokio::test]
    async fn rejected_set_user_timezone_in_a_pfin_app_stays_unmarked() {
        use super::super::super::mcp_constants::MCP_SET_USER_TIMEZONE_TOOL;
        use super::super::super::test_support::create_test_device_for_user;
        let (bridge, _event_tx, _broadcast_rx, _ab) = pfin_bridge().await;
        let device_id =
            create_test_device_for_user(&bridge.db, bridge.user_id, "Mozilla/5.0 Chrome/125").await;
        let req = post_tool_use_req_with_id(
            MCP_SET_USER_TIMEZONE_TOOL,
            serde_json::json!({
                "device": device_id.to_string(),
                "timezone": "Not/AValidZone"
            }),
            "tu_tz",
        );
        match handle_brenn_tools(&bridge, &req).await {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Continue {
                updated_output: Some(output),
            })) => assert!(output.contains("invalid_timezone"), "{output}"),
            other => panic!("expected the timezone error, got {other:?}"),
        }
        assert!(!bridge.handled_tool_uses.lock().await.contains_key("tu_tz"));
    }

    /// Asserts the answer is pfin's error JSON, the call is marked with its
    /// card emitted, and exactly one error card was broadcast. Returns the
    /// error JSON.
    async fn assert_error_answer(
        bridge: &super::super::super::ActiveBridge,
        broadcast_rx: &mut tokio::sync::broadcast::Receiver<WsServerMessage>,
        result: Option<HandleBrennToolResult>,
        tool_use_id: &str,
    ) -> serde_json::Value {
        let output = match result {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Continue {
                updated_output: Some(output),
            })) => serde_json::from_str::<serde_json::Value>(&output).unwrap(),
            other => panic!("expected Continue with error, got {other:?}"),
        };
        assert_eq!(output["status"], "error", "{output}");
        assert_eq!(
            bridge.handled_tool_uses.lock().await[tool_use_id].card,
            CardState::Emitted
        );
        let cards: Vec<String> = drain_broadcast(broadcast_rx)
            .into_iter()
            .filter_map(|m| match m {
                WsServerMessage::ToolUseSummary {
                    rendered_summary, ..
                } => Some(rendered_summary),
                _ => None,
            })
            .collect();
        assert_eq!(cards.len(), 1, "{cards:?}");
        assert!(cards[0].contains("ts-denied"), "{}", cards[0]);
        output
    }

    #[tokio::test]
    async fn pfin_missing_items_shows_an_error_card() {
        // Admission refuses a missing `items` before the family runs, so this
        // calls the family directly.
        let (bridge, _event_tx, mut broadcast_rx, _ab) = pfin_bridge().await;
        let req = post_tool_use_req_with_id(
            MCP_BATCH_RECONCILE_TOOL,
            serde_json::json!({}),
            "tu_no_items",
        );
        let result = super::handle(&bridge, &req).await;
        let output = assert_error_answer(&bridge, &mut broadcast_rx, result, "tu_no_items").await;
        assert_eq!(
            output["error"], "missing items array in tool input",
            "{output}"
        );
    }

    // -----------------------------------------------------------------------
    // ProposeReconciliation interception
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn propose_pre_tool_use_allows() {
        // PreToolUse for ProposeReconciliation should return Allow to grant
        // hook-level permission so CC skips the Permission prompt.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let (resp_tx, _) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_propose_pre".into(),
            kind: ApprovalKind::PreToolUse {
                callback_id: "brenn_pre_tool_0".into(),
                tool_name: MCP_PROPOSE_RECONCILIATION_TOOL.into(),
                tool_input: serde_json::json!({
                    "import_id": "imp-123",
                    "proposals": [{"label": "X", "transaction": {}}]
                }),
                tool_use_id: "t_propose_pre".into(),
            },
            response_tx: resp_tx,
        };

        let result = handle_brenn_tools(&bridge, &req).await;
        match result {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Allow { .. })) => {}
            other => panic!("PreToolUse for ProposeReconciliation should Allow, got {other:?}"),
        }
    }

    /// A card raised from a subagent's PostToolUse carries the label of the
    /// assistant message that issued the call, live and in the stored row.
    #[tokio::test]
    async fn propose_post_tool_use_from_a_subagent_is_labelled() {
        let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;
        let label = brenn_ws_types::SubagentRef {
            parent_tool_use_id: "toolu_agent".into(),
            agent_id: Some("a1b2".into()),
            subagent_type: Some("general-purpose".into()),
            description: Some("Reconcile".into()),
        };
        let tool_input = serde_json::json!({"import_id": "imp-1", "proposals": []});
        let issuing = brenn_cc::protocol::incoming::AssistantMessage {
            uuid: "m-sub".into(),
            message: brenn_cc::protocol::incoming::AssistantContent {
                role: "assistant".into(),
                content: vec![brenn_cc::protocol::incoming::ContentBlock::ToolUse {
                    id: "t_sub_propose".into(),
                    name: MCP_PROPOSE_RECONCILIATION_TOOL.into(),
                    input: tool_input.clone(),
                }],
                model: None,
                usage: None,
            },
            attribution: SubagentFields {
                parent_tool_use_id: Some(label.parent_tool_use_id.clone()),
                agent_id: label.agent_id.clone(),
                subagent_type: label.subagent_type.clone(),
                task_description: label.description.clone(),
            },
        };
        let (resp_tx, _resp_rx) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_sub_propose".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "brenn_post_tool_0".into(),
                tool_name: MCP_PROPOSE_RECONCILIATION_TOOL.into(),
                tool_input,
                tool_response: serde_json::json!("__NOOP__"),
                tool_use_id: "t_sub_propose".into(),
            },
            response_tx: resp_tx,
        };
        let fence = event_fence(&bridge);
        event_tx
            .send(SessionEvent::AssistantMessage(issuing))
            .await
            .unwrap();
        event_tx
            .send(SessionEvent::ApprovalRequired(req))
            .await
            .unwrap();
        await_fence(fence).await;

        let cards: Vec<_> = drain_broadcast(&mut broadcast_rx)
            .into_iter()
            .filter_map(|m| match m {
                WsServerMessage::ToolCardRequest { subagent, .. } => Some(subagent),
                _ => None,
            })
            .collect();
        assert_eq!(cards, vec![Some(label.clone())]);

        let conn = bridge.db.lock().await;
        let row = brenn_db::get_pending_tool_request(&conn, "req_sub_propose")
            .expect("the card is persisted");
        let stored: brenn_ws_types::SubagentRef =
            serde_json::from_str(row.subagent.as_deref().expect("the row stores the label"))
                .unwrap();
        assert_eq!(stored, label);
    }

    #[tokio::test]
    async fn propose_post_tool_use_persists_and_broadcasts() {
        // PostToolUse for ProposeReconciliation should persist to DB
        // and broadcast an ApprovalRequest to the browser.
        let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        // The test environment has no `pf`, so the import-details fetch fails
        // and the card renders without the import header.
        let tool_input = serde_json::json!({
            "import_id": "imp-456",
            "proposals": [
                {
                    "label": "Groceries",
                    "transaction": {
                        "date": "2025-03-28",
                        "description": "Store",
                        "splits": [
                            { "account": "Expenses:Food", "amount": "-50.00" },
                            { "account": "Assets:Checking", "amount": "50.00" }
                        ]
                    }
                }
            ]
        });

        let (resp_tx, resp_rx) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_propose_post".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "brenn_post_tool_0".into(),
                tool_name: MCP_PROPOSE_RECONCILIATION_TOOL.into(),
                tool_input: tool_input.clone(),
                tool_response: serde_json::json!("__NOOP__"),
                tool_use_id: "t_propose_post".into(),
            },
            response_tx: resp_tx,
        };
        event_tx
            .send(SessionEvent::ApprovalRequired(req))
            .await
            .unwrap();

        // Should broadcast ToolUseSummary (from emit_tool_summary).
        let msg = recv_broadcast(&mut broadcast_rx).await;
        assert!(
            matches!(&msg, WsServerMessage::ToolUseSummary { .. }),
            "expected ToolUseSummary, got {msg:?}"
        );

        // Should broadcast ToolCardRequest with proposal UI.
        let msg = recv_broadcast(&mut broadcast_rx).await;
        match &msg {
            WsServerMessage::ToolCardRequest {
                request_id,
                tool_name,
                tool_input: broadcast_tool_input,
                formatted_display,
                subagent: None,
            } => {
                assert_eq!(request_id, "req_propose_post");
                assert_eq!(tool_name, MCP_PROPOSE_RECONCILIATION_TOOL);
                // tool_input should be the real value, not Null.
                assert_eq!(
                    broadcast_tool_input["import_id"], "imp-456",
                    "broadcast should include real tool_input"
                );
                // formatted_display should contain the proposal HTML.
                // Since the test bridge has no tool_registry entries, it
                // falls back to the generic JSON display.
                assert!(!formatted_display.is_empty());
            }
            other => panic!("expected ApprovalRequest, got {other:?}"),
        }

        // Should broadcast AwaitingApproval status.
        let msg = recv_broadcast(&mut broadcast_rx).await;
        assert!(
            matches!(
                &msg,
                WsServerMessage::Status {
                    state: CcState::AwaitingApproval
                }
            ),
            "expected AwaitingApproval, got {msg:?}"
        );

        // CC should get an immediate Continue with compact request_id JSON.
        let decision = resp_rx.await.unwrap();
        match decision {
            CcApprovalDecision::Continue { updated_output } => {
                let output = updated_output.expect("should have updated_output");
                let parsed: serde_json::Value =
                    serde_json::from_str(&output).expect("should be valid JSON");
                assert_eq!(
                    parsed["request_id"], "req_propose_post",
                    "should include request_id: {output}"
                );
            }
            other => panic!("expected Continue with request_id, got {other:?}"),
        }

        // Should be persisted in DB, not in-memory pending_permissions.
        {
            let permissions = bridge.pending_permissions.lock().await;
            assert!(
                !permissions.contains_key("req_propose_post"),
                "should NOT be in pending_permissions (async tools go to DB)"
            );
        }
        {
            let conn = bridge.db.lock().await;
            let req = brenn_db::get_pending_tool_request(&conn, "req_propose_post");
            assert!(req.is_some(), "should be in pending_tool_requests DB table");
            let req = req.unwrap();
            assert_eq!(req.status, "pending");
            assert_eq!(req.tool_name, MCP_PROPOSE_RECONCILIATION_TOOL);
            assert_eq!(req.subagent, None, "a primary-agent card stores no label");
        }

        // Now simulate user denying the proposal.
        bridge
            .handle_tool_card_response(
                "req_propose_post",
                ToolResponseDecision::Deny {
                    reason: Some("wrong category".into()),
                },
            )
            .await;

        // Should broadcast ToolCardResolved.
        let msg = recv_broadcast(&mut broadcast_rx).await;
        assert!(
            matches!(&msg, WsServerMessage::ToolCardResolved { .. }),
            "expected ToolCardResolved, got {msg:?}"
        );

        // DB should show denied.
        {
            let conn = bridge.db.lock().await;
            let req = brenn_db::get_pending_tool_request(&conn, "req_propose_post")
                .expect("request should exist");
            assert_eq!(req.status, "denied");
            let result: serde_json::Value =
                serde_json::from_str(req.result.as_deref().unwrap()).unwrap();
            assert_eq!(result["status"], "denied");
            assert!(
                result["reason"]
                    .as_str()
                    .unwrap()
                    .contains("wrong category"),
                "should include reason"
            );
        }
    }

    // NOTE: propose_allow_without_pfin_config is no longer tested — missing
    // pfin config is now an invariant violation (panic/unreachable).

    #[tokio::test]
    async fn propose_allow_without_selected_index_returns_error() {
        // Allow without { selected: N } should return a graceful error.
        let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let (resp_tx, _resp_rx) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_propose_no_idx".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "brenn_post_tool_0".into(),
                tool_name: MCP_PROPOSE_RECONCILIATION_TOOL.into(),
                tool_input: serde_json::json!({
                    "import_id": "imp-abc",
                    "proposals": [{"label": "X", "transaction": {}}]
                }),
                tool_response: serde_json::json!("__NOOP__"),
                tool_use_id: "t_propose_no_idx".into(),
            },
            response_tx: resp_tx,
        };
        event_tx
            .send(SessionEvent::ApprovalRequired(req))
            .await
            .unwrap();

        // Drain broadcasts (ToolUseSummary, ApprovalRequest, AwaitingApproval).
        let _ = recv_broadcast(&mut broadcast_rx).await;
        let _ = recv_broadcast(&mut broadcast_rx).await;
        let _ = recv_broadcast(&mut broadcast_rx).await;

        // Allow without selected field.
        bridge
            .handle_tool_card_response(
                "req_propose_no_idx",
                ToolResponseDecision::Allow {
                    updated_input: None,
                },
            )
            .await;

        // Drain the ToolCardResolved.
        let _ = recv_broadcast(&mut broadcast_rx).await;

        // DB result should indicate error about missing selection.
        let req = {
            let conn = bridge.db.lock().await;
            brenn_db::get_pending_tool_request(&conn, "req_propose_no_idx")
        };
        let req = req.expect("request should exist");
        let result: serde_json::Value =
            serde_json::from_str(req.result.as_deref().unwrap()).unwrap();
        assert!(
            result["error"]
                .as_str()
                .unwrap()
                .contains("no proposal was selected"),
            "should mention missing selection: {result}"
        );
    }

    // ---- BatchReconcile tests ----

    #[tokio::test]
    async fn batch_pre_tool_use_allows() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let (resp_tx, _) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_batch_pre".into(),
            kind: ApprovalKind::PreToolUse {
                callback_id: "brenn_pre_tool_0".into(),
                tool_name: MCP_BATCH_RECONCILE_TOOL.into(),
                tool_input: serde_json::json!({
                    "items": [{"import_id": "imp-1", "transaction": {}}]
                }),
                tool_use_id: "t_batch_pre".into(),
            },
            response_tx: resp_tx,
        };

        let result = handle_brenn_tools(&bridge, &req).await;
        match result {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Allow { .. })) => {}
            other => panic!("PreToolUse for BatchReconcile should Allow, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn batch_post_tool_use_rejects_too_many_items() {
        // More than MAX_BATCH_ITEMS should return an immediate error.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let items: Vec<serde_json::Value> = (0..51)
            .map(|i| {
                serde_json::json!({
                    "import_id": format!("imp-{i}"),
                    "transaction": { "splits": [] }
                })
            })
            .collect();

        let (resp_tx, _) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_batch_too_many".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "brenn_post_tool_0".into(),
                tool_name: MCP_BATCH_RECONCILE_TOOL.into(),
                tool_input: serde_json::json!({ "items": items }),
                tool_response: serde_json::json!("__NOOP__"),
                tool_use_id: "t_batch_post".into(),
            },
            response_tx: resp_tx,
        };

        let result = handle_brenn_tools(&bridge, &req).await;
        match result {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Continue {
                updated_output: Some(output),
            })) => {
                assert!(output.contains("too many items"), "got: {output}");
            }
            other => panic!("expected Continue with error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn batch_post_tool_use_rejects_missing_items() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let (resp_tx, _) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_batch_no_items".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "brenn_post_tool_0".into(),
                tool_name: MCP_BATCH_RECONCILE_TOOL.into(),
                tool_input: serde_json::json!({}),
                tool_response: serde_json::json!("__NOOP__"),
                tool_use_id: "t_batch_post".into(),
            },
            response_tx: resp_tx,
        };

        let result = handle_brenn_tools(&bridge, &req).await;
        match result {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Continue {
                updated_output: Some(output),
            })) => {
                // A schema violation, refused at admission.
                assert!(
                    output.contains("invalid_args") && output.contains(r#"[\"items\"]"#),
                    "should refuse the missing items: {output}"
                );
            }
            other => panic!("expected Continue with error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn batch_post_tool_use_all_enrichment_fails_returns_error() {
        // When all items fail enrichment (the test environment has no `pf`),
        // pfin answers an immediate error without stashing, and shows an
        // error card.
        let (bridge, _event_tx, mut broadcast_rx, _ab) = pfin_bridge().await;
        let req = post_tool_use_req_with_id(
            MCP_BATCH_RECONCILE_TOOL,
            serde_json::json!({
                "items": [
                    { "import_id": "imp-1", "transaction": { "splits": [] } },
                    { "import_id": "imp-2", "transaction": { "splits": [] } },
                ]
            }),
            "t_batch_post",
        );

        let result = handle_brenn_tools(&bridge, &req).await;
        let output = assert_error_answer(&bridge, &mut broadcast_rx, result, "t_batch_post").await;
        assert_eq!(output["error"], "all items failed enrichment", "{output}");
        assert!(
            output.to_string().contains("enrichment_failed"),
            "should include per-item failures: {output}"
        );
    }

    #[tokio::test]
    async fn batch_deny_via_db_resolves_and_broadcasts() {
        // Simulate a batch request persisted to DB, then denied by the user.
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        // Insert a pending tool request directly into the DB.
        let tool_input = serde_json::json!({
            "items": [
                { "import_id": "imp-1", "transaction": { "splits": [] } },
            ]
        });
        {
            let conn = bridge.db.lock().await;
            brenn_db::insert_pending_tool_request(
                &conn,
                "req_batch_deny",
                bridge.conversation_id,
                MCP_BATCH_RECONCILE_TOOL,
                &serde_json::to_string(&tool_input).unwrap(),
                None,
                None,
            );
        }

        bridge
            .handle_tool_card_response(
                "req_batch_deny",
                ToolResponseDecision::Deny {
                    reason: Some("not now".into()),
                },
            )
            .await;

        // Should broadcast ToolCardResolved.
        let msg = recv_broadcast(&mut broadcast_rx).await;
        assert!(
            matches!(msg, WsServerMessage::ToolCardResolved { .. }),
            "expected ToolCardResolved, got {msg:?}"
        );

        // Check DB: status should be 'denied'.
        let req = {
            let conn = bridge.db.lock().await;
            brenn_db::get_pending_tool_request(&conn, "req_batch_deny")
        };
        let req = req.expect("request should exist in DB");
        assert_eq!(req.status, "denied");
        let result: serde_json::Value =
            serde_json::from_str(req.result.as_deref().unwrap()).unwrap();
        assert_eq!(result["status"], "denied");
        assert!(
            result["reason"].as_str().unwrap().contains("not now"),
            "should include reason: {result}"
        );
    }

    #[tokio::test]
    async fn batch_allow_without_decisions_via_db() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        let tool_input = serde_json::json!({
            "items": [
                { "import_id": "imp-1", "transaction": { "splits": [] } },
            ]
        });
        {
            let conn = bridge.db.lock().await;
            brenn_db::insert_pending_tool_request(
                &conn,
                "req_batch_no_decisions",
                bridge.conversation_id,
                MCP_BATCH_RECONCILE_TOOL,
                &serde_json::to_string(&tool_input).unwrap(),
                None,
                None,
            );
        }

        bridge
            .handle_tool_card_response(
                "req_batch_no_decisions",
                ToolResponseDecision::Allow {
                    updated_input: None,
                },
            )
            .await;

        // Drain the ApprovalResolved broadcast.
        let _msg = recv_broadcast(&mut broadcast_rx).await;

        // Check DB result.
        let req = {
            let conn = bridge.db.lock().await;
            brenn_db::get_pending_tool_request(&conn, "req_batch_no_decisions")
        };
        let req = req.expect("request should exist in DB");
        assert_eq!(req.status, "completed");
        let result: serde_json::Value =
            serde_json::from_str(req.result.as_deref().unwrap()).unwrap();
        assert!(
            result["error"].as_str().unwrap().contains("no decisions"),
            "should mention missing decisions: {result}"
        );
    }

    #[tokio::test]
    async fn batch_deny_with_enrichment_failures_via_db() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        let extra = serde_json::json!({
            "enrichment_failures": [
                { "index": 3, "import_id": "imp-bad", "error": "pf show failed" }
            ]
        });
        {
            let conn = bridge.db.lock().await;
            brenn_db::insert_pending_tool_request(
                &conn,
                "req_batch_deny_enrich",
                bridge.conversation_id,
                MCP_BATCH_RECONCILE_TOOL,
                &serde_json::json!({ "items": [] }).to_string(),
                Some(&extra.to_string()),
                None,
            );
        }

        bridge
            .handle_tool_card_response(
                "req_batch_deny_enrich",
                ToolResponseDecision::Deny { reason: None },
            )
            .await;

        let _msg = recv_broadcast(&mut broadcast_rx).await;

        // Check DB result.
        let req = {
            let conn = bridge.db.lock().await;
            brenn_db::get_pending_tool_request(&conn, "req_batch_deny_enrich")
        };
        let req = req.expect("request should exist in DB");
        assert_eq!(req.status, "denied");
    }

    // --- render_pending_tool_request tests ---

    #[test]
    fn render_dispatch_propose_uses_tool_registry() {
        // ProposeReconciliation renders via the tool registry (format_tool_display).
        // With no registry entries, falls back to generic JSON display.
        let registry = std::collections::HashMap::new();
        let tool_input = serde_json::json!({
            "import_id": "imp-1",
            "proposals": [{
                "label": "Test",
                "transaction": {
                    "description": "Test txn",
                    "splits": [{"account": "A", "amount": "1.00"}]
                }
            }]
        });
        let html = render_pending_tool_request(
            &registry,
            MCP_PROPOSE_RECONCILIATION_TOOL,
            &tool_input,
            None,
            ViewportClass::Wide,
        );
        // Should produce non-empty HTML (fallback renders JSON).
        assert!(!html.is_empty());
    }

    #[test]
    fn render_dispatch_batch_wide_vs_compact() {
        let registry = std::collections::HashMap::new();
        let tool_input = serde_json::json!({"items": []});
        let extra = serde_json::json!({
            "enriched_items": [{
                "original_index": 0,
                "item": {"import_id": "imp-1", "transaction": {
                    "description": "Coffee",
                    "splits": [
                        {"account": "Expenses:Food", "amount": "-5.00"},
                        {"account": "Assets:Checking", "amount": "5.00"}
                    ]
                }},
                "pending_import": {"amount": "-5.00", "payee": "CAFE"}
            }]
        });
        let extra_str = extra.to_string();

        let wide = render_pending_tool_request(
            &registry,
            MCP_BATCH_RECONCILE_TOOL,
            &tool_input,
            Some(&extra_str),
            ViewportClass::Wide,
        );
        let compact = render_pending_tool_request(
            &registry,
            MCP_BATCH_RECONCILE_TOOL,
            &tool_input,
            Some(&extra_str),
            ViewportClass::Compact,
        );

        // Wide renders a table, compact renders swipe cards.
        assert!(
            wide.contains("brenn-pfin-batch-table"),
            "wide should render table: {wide}"
        );
        assert!(
            compact.contains("brenn-pfin-batch-swipe"),
            "compact should render swipe: {compact}"
        );
    }

    #[test]
    fn render_dispatch_batch_no_extra_falls_back() {
        // BatchReconcile with no extra (None) should fall back to generic display.
        let registry = std::collections::HashMap::new();
        let tool_input = serde_json::json!({"items": []});

        let html = render_pending_tool_request(
            &registry,
            MCP_BATCH_RECONCILE_TOOL,
            &tool_input,
            None,
            ViewportClass::Wide,
        );
        // Falls back to generic display (no enriched items → empty batch → fallback).
        assert!(!html.is_empty());
    }

    #[test]
    fn render_dispatch_unknown_tool_falls_back() {
        let registry = std::collections::HashMap::new();
        let tool_input = serde_json::json!({"foo": "bar"});

        let html = render_pending_tool_request(
            &registry,
            "mcp__brenn__SomeUnknownTool",
            &tool_input,
            None,
            ViewportClass::Wide,
        );
        // Should produce fallback HTML (JSON dump in brenn-tool-approve).
        assert!(!html.is_empty());
    }

    #[test]
    fn batch_extra_round_trip() {
        // Verify that enriched items stored in extra can be reconstructed.
        let enriched = [
            brenn_pfin::batch::EnrichedBatchItem {
                original_index: 0,
                item: serde_json::json!({"import_id": "imp-1"}),
                pending_import: serde_json::json!({"amount": "10.00", "payee": "SHOP"}),
            },
            brenn_pfin::batch::EnrichedBatchItem {
                original_index: 2,
                item: serde_json::json!({"import_id": "imp-3"}),
                pending_import: serde_json::json!({"amount": "20.00", "payee": "STORE"}),
            },
        ];

        // Serialize as the PostToolUse handler does.
        let enriched_json: Vec<_> = enriched
            .iter()
            .map(|e| {
                serde_json::json!({
                    "original_index": e.original_index,
                    "item": e.item,
                    "pending_import": e.pending_import,
                })
            })
            .collect();
        let extra = serde_json::json!({
            "enriched_items": enriched_json,
        });
        let extra_str = extra.to_string();

        // Deserialize as render_pending_tool_request does.
        let parsed: serde_json::Value = serde_json::from_str(&extra_str).unwrap();
        let items = parsed["enriched_items"].as_array().unwrap();
        assert_eq!(items.len(), 2);

        let item0 = &items[0];
        assert_eq!(item0["original_index"], 0);
        assert_eq!(item0["item"]["import_id"], "imp-1");
        assert_eq!(item0["pending_import"]["payee"], "SHOP");

        let item1 = &items[1];
        assert_eq!(item1["original_index"], 2);
        assert_eq!(item1["item"]["import_id"], "imp-3");
        assert_eq!(item1["pending_import"]["payee"], "STORE");
    }

    // ---- BatchAssign tests ----

    #[tokio::test]
    async fn batch_assign_pre_tool_use_allows() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let (resp_tx, _) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_assign_pre".into(),
            kind: ApprovalKind::PreToolUse {
                callback_id: "brenn_pre_tool_0".into(),
                tool_name: MCP_BATCH_ASSIGN_TOOL.into(),
                tool_input: serde_json::json!({
                    "user": "wonder",
                    "items": [{"import_id": "imp-1"}]
                }),
                tool_use_id: "t_assign_pre".into(),
            },
            response_tx: resp_tx,
        };

        let result = handle_brenn_tools(&bridge, &req).await;
        match result {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Allow { .. })) => {}
            other => panic!("PreToolUse for BatchAssign should Allow, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn batch_assign_post_tool_use_rejects_too_many_items() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let items: Vec<serde_json::Value> = (0..51)
            .map(|i| serde_json::json!({ "import_id": format!("imp-{i}") }))
            .collect();

        let (resp_tx, _) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_assign_too_many".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "brenn_post_tool_0".into(),
                tool_name: MCP_BATCH_ASSIGN_TOOL.into(),
                tool_input: serde_json::json!({ "user": "wonder", "items": items }),
                tool_response: serde_json::json!("__NOOP__"),
                tool_use_id: "t_assign_post".into(),
            },
            response_tx: resp_tx,
        };

        let result = handle_brenn_tools(&bridge, &req).await;
        match result {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Continue {
                updated_output: Some(output),
            })) => {
                assert!(output.contains("too many items"), "got: {output}");
            }
            other => panic!("expected Continue with error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn batch_assign_post_tool_use_rejects_missing_items() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let (resp_tx, _) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_assign_no_items".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "brenn_post_tool_0".into(),
                tool_name: MCP_BATCH_ASSIGN_TOOL.into(),
                tool_input: serde_json::json!({ "user": "wonder" }),
                tool_response: serde_json::json!("__NOOP__"),
                tool_use_id: "t_assign_post".into(),
            },
            response_tx: resp_tx,
        };

        let result = handle_brenn_tools(&bridge, &req).await;
        match result {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Continue {
                updated_output: Some(output),
            })) => {
                // A schema violation, refused at admission.
                assert!(
                    output.contains("invalid_args") && output.contains(r#"[\"items\"]"#),
                    "should refuse the missing items: {output}"
                );
            }
            other => panic!("expected Continue with error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn batch_assign_post_tool_use_rejects_missing_user() {
        // A missing user is refused at admission, before the pfin handler
        // and its enrichment run.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: pfin_test_integrations(),
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        let (resp_tx, _) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_assign_no_user".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "brenn_post_tool_0".into(),
                tool_name: MCP_BATCH_ASSIGN_TOOL.into(),
                tool_input: serde_json::json!({
                    "items": [{"import_id": "imp-1"}, {"import_id": "imp-2"}]
                }),
                tool_response: serde_json::json!("__NOOP__"),
                tool_use_id: "t_assign_post".into(),
            },
            response_tx: resp_tx,
        };

        let result = handle_brenn_tools(&bridge, &req).await;
        match result {
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Continue {
                updated_output: Some(output),
            })) => {
                // A schema violation, refused at admission.
                assert!(
                    output.contains("invalid_args") && output.contains(r#"[\"user\"]"#),
                    "should refuse the missing user: {output}"
                );
                assert!(
                    !output.contains("enrichment"),
                    "must short-circuit before enrichment: {output}"
                );
            }
            other => panic!("expected Continue with error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn batch_assign_post_tool_use_rejects_empty_user() {
        // pfin's own Reject: the schema admits an empty string.
        let (bridge, _event_tx, mut broadcast_rx, _ab) = pfin_bridge().await;
        let req = post_tool_use_req_with_id(
            MCP_BATCH_ASSIGN_TOOL,
            serde_json::json!({
                "user": "",
                "items": [{"import_id": "imp-1"}, {"import_id": "imp-2"}]
            }),
            "t_assign_post",
        );

        let result = handle_brenn_tools(&bridge, &req).await;
        let output = assert_error_answer(&bridge, &mut broadcast_rx, result, "t_assign_post").await;
        let output = output.to_string();
        assert!(
            output.contains("non-empty"),
            "should mention non-empty user requirement: {output}"
        );
        assert!(
            !output.contains("enrichment"),
            "must short-circuit before enrichment: {output}"
        );
    }

    #[tokio::test]
    async fn batch_assign_post_tool_use_all_enrichment_fails_returns_error() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = pfin_bridge().await;
        let req = post_tool_use_req_with_id(
            MCP_BATCH_ASSIGN_TOOL,
            serde_json::json!({
                "user": "wonder",
                "items": [
                    { "import_id": "imp-1" },
                    { "import_id": "imp-2" },
                ]
            }),
            "t_assign_post",
        );

        let result = handle_brenn_tools(&bridge, &req).await;
        let output = assert_error_answer(&bridge, &mut broadcast_rx, result, "t_assign_post").await;
        assert_eq!(output["error"], "all items failed enrichment", "{output}");
        assert!(
            output.to_string().contains("enrichment_failed"),
            "should include per-item failures: {output}"
        );
    }

    #[tokio::test]
    async fn batch_assign_deny_via_db_resolves_and_broadcasts() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        let tool_input = serde_json::json!({
            "user": "wonder",
            "items": [{ "import_id": "imp-1" }]
        });
        {
            let conn = bridge.db.lock().await;
            brenn_db::insert_pending_tool_request(
                &conn,
                "req_assign_deny",
                bridge.conversation_id,
                MCP_BATCH_ASSIGN_TOOL,
                &serde_json::to_string(&tool_input).unwrap(),
                None,
                None,
            );
        }

        bridge
            .handle_tool_card_response(
                "req_assign_deny",
                ToolResponseDecision::Deny {
                    reason: Some("not now".into()),
                },
            )
            .await;

        let msg = recv_broadcast(&mut broadcast_rx).await;
        assert!(
            matches!(msg, WsServerMessage::ToolCardResolved { .. }),
            "expected ToolCardResolved, got {msg:?}"
        );

        let req = {
            let conn = bridge.db.lock().await;
            brenn_db::get_pending_tool_request(&conn, "req_assign_deny")
        };
        let req = req.expect("request should exist in DB");
        assert_eq!(req.status, "denied");
        let result: serde_json::Value =
            serde_json::from_str(req.result.as_deref().unwrap()).unwrap();
        assert_eq!(result["status"], "denied");
        assert!(
            result["reason"].as_str().unwrap().contains("not now"),
            "should include reason: {result}"
        );
    }

    #[tokio::test]
    async fn batch_assign_allow_without_decisions_via_db() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        let tool_input = serde_json::json!({
            "user": "wonder",
            "items": [{ "import_id": "imp-1" }]
        });
        {
            let conn = bridge.db.lock().await;
            brenn_db::insert_pending_tool_request(
                &conn,
                "req_assign_no_decisions",
                bridge.conversation_id,
                MCP_BATCH_ASSIGN_TOOL,
                &serde_json::to_string(&tool_input).unwrap(),
                None,
                None,
            );
        }

        bridge
            .handle_tool_card_response(
                "req_assign_no_decisions",
                ToolResponseDecision::Allow {
                    updated_input: None,
                },
            )
            .await;

        let _msg = recv_broadcast(&mut broadcast_rx).await;

        let req = {
            let conn = bridge.db.lock().await;
            brenn_db::get_pending_tool_request(&conn, "req_assign_no_decisions")
        };
        let req = req.expect("request should exist in DB");
        assert_eq!(req.status, "completed");
        let result: serde_json::Value =
            serde_json::from_str(req.result.as_deref().unwrap()).unwrap();
        assert!(
            result["error"].as_str().unwrap().contains("no decisions"),
            "should mention missing decisions: {result}"
        );
    }

    #[tokio::test]
    async fn batch_assign_deny_with_enrichment_failures_via_db() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        let extra = serde_json::json!({
            "enrichment_failures": [
                { "index": 3, "import_id": "imp-bad", "error": "pf show failed" }
            ]
        });
        {
            let conn = bridge.db.lock().await;
            brenn_db::insert_pending_tool_request(
                &conn,
                "req_assign_deny_enrich",
                bridge.conversation_id,
                MCP_BATCH_ASSIGN_TOOL,
                &serde_json::json!({ "user": "wonder", "items": [] }).to_string(),
                Some(&extra.to_string()),
                None,
            );
        }

        bridge
            .handle_tool_card_response(
                "req_assign_deny_enrich",
                ToolResponseDecision::Deny { reason: None },
            )
            .await;

        let _msg = recv_broadcast(&mut broadcast_rx).await;

        let req = {
            let conn = bridge.db.lock().await;
            brenn_db::get_pending_tool_request(&conn, "req_assign_deny_enrich")
        };
        let req = req.expect("request should exist in DB");
        assert_eq!(req.status, "denied");
    }

    #[test]
    fn render_dispatch_batch_assign_wide_vs_compact() {
        let registry = std::collections::HashMap::new();
        // tool_input must include `user` so the renderer has the assignee.
        let tool_input = serde_json::json!({"user": "wonder", "items": []});
        let extra = serde_json::json!({
            "enriched_items": [{
                "original_index": 0,
                "item": {"import_id": "imp-1"},
                "pending_import": {"amount": "-5.00", "payee": "CAFE", "account": "Assets:Checking"}
            }]
        });
        let extra_str = extra.to_string();

        let wide = render_pending_tool_request(
            &registry,
            MCP_BATCH_ASSIGN_TOOL,
            &tool_input,
            Some(&extra_str),
            ViewportClass::Wide,
        );
        let compact = render_pending_tool_request(
            &registry,
            MCP_BATCH_ASSIGN_TOOL,
            &tool_input,
            Some(&extra_str),
            ViewportClass::Compact,
        );

        assert!(
            wide.contains("brenn-pfin-batch-assign-table"),
            "wide should render assign table: {wide}"
        );
        assert!(
            wide.contains("@wonder"),
            "wide should show assignee: {wide}"
        );
        assert!(
            compact.contains("brenn-pfin-batch-assign-swipe"),
            "compact should render assign swipe: {compact}"
        );
        assert!(
            compact.contains("@wonder"),
            "compact should show assignee: {compact}"
        );
    }

    #[test]
    fn render_dispatch_batch_assign_no_extra_falls_back() {
        let registry = std::collections::HashMap::new();
        let tool_input = serde_json::json!({"user": "wonder", "items": []});

        let html = render_pending_tool_request(
            &registry,
            MCP_BATCH_ASSIGN_TOOL,
            &tool_input,
            None,
            ViewportClass::Wide,
        );
        // No enriched items → renderer returns None → fallback engages.
        assert!(!html.is_empty());
    }

    #[test]
    fn batch_assign_extra_round_trip() {
        // Same shape as batch_extra_round_trip — verify enriched items can be
        // round-tripped via the extra JSON.
        let enriched = [
            brenn_pfin::batch::EnrichedBatchItem {
                original_index: 0,
                item: serde_json::json!({"import_id": "imp-1", "notes": "from John"}),
                pending_import: serde_json::json!({"amount": "10.00", "payee": "SHOP"}),
            },
            brenn_pfin::batch::EnrichedBatchItem {
                original_index: 2,
                item: serde_json::json!({"import_id": "imp-3"}),
                pending_import: serde_json::json!({"amount": "20.00", "payee": "STORE"}),
            },
        ];

        let enriched_json: Vec<_> = enriched
            .iter()
            .map(|e| {
                serde_json::json!({
                    "original_index": e.original_index,
                    "item": e.item,
                    "pending_import": e.pending_import,
                })
            })
            .collect();
        let extra = serde_json::json!({
            "enriched_items": enriched_json,
        });
        let extra_str = extra.to_string();

        let parsed: serde_json::Value = serde_json::from_str(&extra_str).unwrap();
        let items = parsed["enriched_items"].as_array().unwrap();
        assert_eq!(items.len(), 2);

        let item0 = &items[0];
        assert_eq!(item0["original_index"], 0);
        assert_eq!(item0["item"]["import_id"], "imp-1");
        assert_eq!(item0["item"]["notes"], "from John");
        assert_eq!(item0["pending_import"]["payee"], "SHOP");

        let item1 = &items[1];
        assert_eq!(item1["original_index"], 2);
        assert_eq!(item1["item"]["import_id"], "imp-3");
        assert_eq!(item1["pending_import"]["payee"], "STORE");
    }

    // -----------------------------------------------------------------------
    // enrich_with_import_details invariant — panics when pfin not enabled
    // -----------------------------------------------------------------------

    #[tokio::test]
    #[should_panic(expected = "pfin enabled ⇒ config present")]
    async fn enrich_with_import_details_panics_without_pfin_integration() {
        // The new invariant: enrich_with_import_details panics when pfin is not
        // in bridge.integrations (previously it silently skipped enrichment).
        // This test documents that the panic is intentional and catches any
        // future refactor that silently re-introduces the graceful-skip path.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_config(
            TestBridgeConfig {
                integrations: std::collections::HashMap::new(), // no pfin
                ..Default::default()
            },
            brenn_obs::alerting::noop_alert_dispatcher().0,
        )
        .await;

        // A tool_input with import_id but no _pending_import hits the pfin_config()
        // path and panics because pfin is not enabled on this bridge.
        let _ = bridge
            .enrich_with_import_details(serde_json::json!({"import_id": "imp-1"}))
            .await;
    }
}
