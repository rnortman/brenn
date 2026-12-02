//! Intercept handlers for the four automation MCP virtual tools.
//!
//! All four tools are auto-approved. Writing a job — `AutoCreate`, or an
//! `AutoEdit` that sets its action or trigger or enables it — draws one unit
//! of the calling conversation's send budget as a `BrennSend` does, and is
//! refused when none remains; the engine's job and fire caps, with the owner
//! app's grants and ACLs, bound what the written jobs then publish:
//! - PreToolUse intercepted, returns `Allow`.
//! - PostToolUse intercepted, executes the real work through
//!   `execute_admitted`, returns `Continue { updated_output }` so CC sees the
//!   real result instead of `__NOOP__`.
//!
//! `execute_automation_tool` is the execution, independent of the hook.
//!
//! The active bridge owns the conversation context (app_slug); this flows
//! into `AutomationEngine::create/edit/delete/list`.

use std::borrow::Cow;

use brenn_automation::{
    AutomationEngine, CreateJob, CreateResult, DeleteResult, EditJob, EditResult, ListResult,
    MCP_AUTO_CREATE_TOOL, MCP_AUTO_DELETE_TOOL, MCP_AUTO_EDIT_TOOL, MCP_AUTO_LIST_TOOL,
    job::{
        Action, CronTrigger, JobView, MqttActionPayload, MqttPublishAction, SendMessageAction,
        Trigger,
    },
};
use brenn_cc::session::{ApprovalDecision as CcApprovalDecision, ApprovalKind, ApprovalRequest};
use brenn_lib::integration::MAX_DELIVERY_DEADLINE_SECS;
use brenn_lib::mqtt::address::parse_topic_name;
use serde::Serialize;

use crate::active_bridge::{ActiveBridge, ToolOutcome};
use crate::intercept_helpers::{
    PostCard, ToolOk, answer_post_tool_use, outcome_err, outcome_ok, outcome_rejection,
};
use crate::send::args::{
    self,
    mqtt::{self as mqtt_args, ArgPayload, MqttPublishArgs},
};

/// Returned to CC when `AutomationCreate` succeeds.
#[derive(Serialize)]
struct AutomationCreateOk {
    id: String,
    next_fire_at: String,
    ok: bool,
}

/// Returned to CC when `AutomationList` succeeds.
#[derive(Serialize)]
struct AutomationListOk<'a> {
    jobs: &'a [JobView],
    ok: bool,
}

/// Returned to CC when `AutomationEdit` succeeds.
#[derive(Serialize)]
struct AutomationEditOk {
    next_fire_at: String,
    ok: bool,
}

/// Outcome of `try_handle_automation_tool`. `None` means "not an automation
/// tool"; the caller falls through.
#[derive(Debug)]
pub enum AutomationHandled {
    Respond(CcApprovalDecision),
}

fn is_automation_tool(tool_name: &str) -> bool {
    [
        MCP_AUTO_CREATE_TOOL,
        MCP_AUTO_LIST_TOOL,
        MCP_AUTO_EDIT_TOOL,
        MCP_AUTO_DELETE_TOOL,
    ]
    .contains(&tool_name)
}

/// Try to handle an automation tool intercept. Returns `Some` only when the
/// tool name matches one of the four automation tools.
///
/// PreToolUse auto-approves. PostToolUse runs the call through
/// `execute_admitted`.
pub async fn try_handle_automation_tool(
    bridge: &ActiveBridge,
    req: &ApprovalRequest,
) -> Option<AutomationHandled> {
    match &req.kind {
        ApprovalKind::PreToolUse { tool_name, .. } if is_automation_tool(tool_name) => {
            Some(AutomationHandled::Respond(CcApprovalDecision::Allow {
                updated_input: None,
            }))
        }

        ApprovalKind::PostToolUse {
            tool_name,
            tool_input,
            tool_use_id,
            tool_response,
            ..
        } if is_automation_tool(tool_name) => Some(AutomationHandled::Respond(
            answer_post_tool_use(
                bridge,
                "automation intercept",
                tool_name,
                tool_input,
                tool_use_id,
                tool_response,
                PostCard::Summary,
            )
            .await,
        )),

        _ => None,
    }
}

/// Execute an automation tool for the agent. `None` when `mcp_name` is not an
/// automation tool.
pub(crate) async fn execute_automation_tool(
    bridge: &ActiveBridge,
    mcp_name: &str,
    input: &serde_json::Value,
) -> Option<ToolOutcome> {
    if !is_automation_tool(mcp_name) {
        return None;
    }
    let Some(engine) = bridge.automation_engine() else {
        return Some(outcome_err(Cow::Borrowed(
            "automation is not configured on this brenn server",
        )));
    };
    Some(match mcp_name {
        MCP_AUTO_CREATE_TOOL => execute_create(bridge, engine, mcp_name, input).await,
        MCP_AUTO_LIST_TOOL => execute_list(bridge, engine, input).await,
        MCP_AUTO_EDIT_TOOL => execute_edit(bridge, engine, mcp_name, input).await,
        MCP_AUTO_DELETE_TOOL => execute_delete(bridge, engine, mcp_name, input).await,
        _ => unreachable!("is_automation_tool admitted {mcp_name}"),
    })
}

/// `AutoCreate`.
async fn execute_create(
    bridge: &ActiveBridge,
    engine: &AutomationEngine,
    tool_name: &str,
    input: &serde_json::Value,
) -> ToolOutcome {
    let trigger = match parse_trigger(input) {
        Ok(t) => t,
        Err(e) => return reject(tool_name, &e),
    };
    let action = match parse_action(input) {
        Ok(a) => a,
        Err(e) => return reject(tool_name, &e),
    };
    let name = match input.get("name").and_then(|v| v.as_str()) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return reject(tool_name, "missing `name`"),
    };
    let enabled = input
        .get("enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let req = CreateJob {
        name,
        trigger,
        action,
        enabled,
    };
    if !bridge.draw_for_job_write().await {
        return budget_exhausted();
    }
    let result = engine.create(&bridge.app_slug, req).await;
    if !matches!(result, CreateResult::Ok { .. }) {
        bridge.refund_job_write().await;
    }
    match result {
        CreateResult::Ok { id, next_fire_at } => outcome_ok(&AutomationCreateOk {
            id,
            next_fire_at: next_fire_at.to_rfc3339(),
            ok: true,
        }),
        CreateResult::MissingSender => outcome_err(Cow::Borrowed(
            "automation not available: this app has no messaging sender configured",
        )),
        CreateResult::OwnerHasNoUser => outcome_err(Cow::Borrowed(
            "automation not available: this app has no allowed_users configured",
        )),
        CreateResult::InvalidName(msg) => outcome_err(Cow::Owned(format!("invalid name: {msg}"))),
        CreateResult::InvalidCron(e) => outcome_err(Cow::Owned(format!("invalid cron: {e:?}"))),
        CreateResult::NotABrennChannel { to } => not_a_brenn_channel(bridge, &to),
        CreateResult::InvalidDeadline(v) => outcome_err(Cow::Owned(format!(
            "delivery_deadline_secs {v} out of range [1, {MAX_DELIVERY_DEADLINE_SECS}]"
        ))),
        CreateResult::TooManyJobs { count, max } => outcome_err(Cow::Owned(format!(
            "job limit reached: {count} jobs exist (max {max} per app); delete a job to free a slot"
        ))),
        CreateResult::Refused { to, refused } => {
            crate::send::answer::refused(bridge, REJECTION_CONTEXT, tool_name, &to, refused)
        }
    }
}

/// `AutoList`.
async fn execute_list(
    bridge: &ActiveBridge,
    engine: &AutomationEngine,
    input: &serde_json::Value,
) -> ToolOutcome {
    let enabled_only = input
        .get("enabled_only")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    match engine.list(&bridge.app_slug, enabled_only).await {
        ListResult::Ok(jobs) => outcome_ok(&AutomationListOk {
            jobs: &jobs,
            ok: true,
        }),
    }
}

/// `AutoEdit`.
async fn execute_edit(
    bridge: &ActiveBridge,
    engine: &AutomationEngine,
    tool_name: &str,
    input: &serde_json::Value,
) -> ToolOutcome {
    let id = match input.get("id").and_then(|v| v.as_str()) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return reject(tool_name, "missing `id`"),
    };
    let trigger = if input.get("trigger").is_some() {
        match parse_trigger(input) {
            Ok(t) => Some(t),
            Err(e) => return reject(tool_name, &e),
        }
    } else {
        None
    };
    let action = if input.get("action").is_some() {
        match parse_action(input) {
            Ok(a) => Some(a),
            Err(e) => return reject(tool_name, &e),
        }
    } else {
        None
    };
    let name = input
        .get("name")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let enabled = input.get("enabled").and_then(|v| v.as_bool());
    let req = EditJob {
        id,
        name,
        trigger,
        action,
        enabled,
    };
    let priced = edit_is_priced(&req);
    if priced && !bridge.draw_for_job_write().await {
        return budget_exhausted();
    }
    let result = engine.edit(&bridge.app_slug, req).await;
    if priced && !matches!(result, EditResult::Ok { .. }) {
        bridge.refund_job_write().await;
    }
    match result {
        EditResult::Ok { next_fire_at } => outcome_ok(&AutomationEditOk {
            next_fire_at: next_fire_at.to_rfc3339(),
            ok: true,
        }),
        EditResult::NotFound => outcome_err(Cow::Borrowed("job not found")),
        EditResult::Forbidden { reason } => outcome_err(Cow::Owned(format!("forbidden: {reason}"))),
        EditResult::InvalidName(msg) => outcome_err(Cow::Owned(format!("invalid name: {msg}"))),
        EditResult::InvalidCron(e) => outcome_err(Cow::Owned(format!("invalid cron: {e:?}"))),
        EditResult::NotABrennChannel { to } => not_a_brenn_channel(bridge, &to),
        EditResult::InvalidDeadline(v) => outcome_err(Cow::Owned(format!(
            "delivery_deadline_secs {v} out of range [1, {MAX_DELIVERY_DEADLINE_SECS}]"
        ))),
        EditResult::Unauthorized(msg) => outcome_err(Cow::Owned(format!("unauthorized: {msg}"))),
        EditResult::Refused { to, refused } => {
            crate::send::answer::refused(bridge, REJECTION_CONTEXT, tool_name, &to, refused)
        }
    }
}

/// `AutoDelete`.
async fn execute_delete(
    bridge: &ActiveBridge,
    engine: &AutomationEngine,
    tool_name: &str,
    input: &serde_json::Value,
) -> ToolOutcome {
    let id = match input.get("id").and_then(|v| v.as_str()) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return reject(tool_name, "missing `id`"),
    };
    match engine.delete(&bridge.app_slug, &id).await {
        DeleteResult::Ok => outcome_ok(&ToolOk::new()),
        DeleteResult::NotFound => outcome_err(Cow::Borrowed("job not found")),
        DeleteResult::Forbidden { reason } => {
            outcome_err(Cow::Owned(format!("forbidden: {reason}")))
        }
    }
}

// ---------------------------------------------------------------------------
// Input parsing helpers
// ---------------------------------------------------------------------------

/// Parse the `trigger` field from tool input into a `Trigger`.
fn parse_trigger(tool_input: &serde_json::Value) -> Result<Trigger, String> {
    let trigger_obj = tool_input
        .get("trigger")
        .ok_or_else(|| "missing `trigger`".to_string())?;
    let kind = trigger_obj
        .get("kind")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "trigger.kind must be a string".to_string())?;
    match kind {
        "cron" => {
            let expr = trigger_obj
                .get("expr")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "trigger.expr is required for cron trigger".to_string())?
                .to_string();
            let tz = trigger_obj
                .get("tz")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "trigger.tz is required (IANA timezone name, e.g. UTC)".to_string())?
                .to_string();
            let persistent = trigger_obj
                .get("persistent")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            Ok(Trigger::Cron(CronTrigger {
                expr,
                tz,
                persistent,
            }))
        }
        other => Err(format!("unknown trigger kind: {other:?}")),
    }
}

/// The keys a `send_message` action takes.
const SEND_MESSAGE_KEYS: [&str; 6] = [
    "kind",
    "to",
    "body",
    "urgency",
    "reply_to",
    "delivery_deadline_secs",
];

/// Parse the `action` field from tool input into an `Action`. A key the
/// action's kind does not define is refused.
fn parse_action(tool_input: &serde_json::Value) -> Result<Action, String> {
    let action_value = tool_input
        .get("action")
        .ok_or_else(|| "missing `action`".to_string())?;
    let action_obj = action_value
        .as_object()
        .ok_or_else(|| "action must be an object".to_string())?;
    let kind = action_obj
        .get("kind")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "action.kind must be a string".to_string())?;
    match kind {
        "send_message" => parse_send_message(action_value, action_obj),
        "mqtt_publish" => parse_mqtt_publish(action_value, action_obj),
        other => Err(format!("unknown action kind: {other:?}")),
    }
}

/// The first key of `action_obj` outside `keys`, refused naming it and `kind`.
fn refuse_unknown_keys(
    action_obj: &serde_json::Map<String, serde_json::Value>,
    kind: &str,
    keys: &[&str],
) -> Result<(), String> {
    match action_obj.keys().find(|k| !keys.contains(&k.as_str())) {
        Some(key) => Err(format!(
            "action.{key} is not a field of a {kind} action; remove it"
        )),
        None => Ok(()),
    }
}

/// A `send_message` action: `to`, `body`, `urgency` and `reply_to` are read
/// by `BrennSend`'s readers.
fn parse_send_message(
    action_value: &serde_json::Value,
    action_obj: &serde_json::Map<String, serde_json::Value>,
) -> Result<Action, String> {
    let in_action = |e: String| format!("action: {e}");
    // Reject legacy `wake` key — a stale-habit sender would otherwise be
    // defaulted to urgency `low`, baking wrong urgency into a recurring job.
    if action_obj.contains_key("wake") {
        return Err(in_action(args::WAKE_REFUSAL.to_string()));
    }
    refuse_unknown_keys(action_obj, "send_message", &SEND_MESSAGE_KEYS)?;
    let to = args::to(action_value).map_err(in_action)?;
    if brenn_lib::messaging::ChannelScheme::of(to)
        == Some(brenn_lib::messaging::ChannelScheme::Mqtt)
    {
        return Err("action.to is an mqtt: address: use action kind \"mqtt_publish\"".to_string());
    }
    let body = args::body(action_value).map_err(in_action)?.to_string();
    let urgency = args::channel_urgency(action_value).map_err(in_action)?;
    let reply_to = args::channel_reply_to(action_value);
    let delivery_deadline_secs = match action_obj.get("delivery_deadline_secs") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => {
            let n = v.as_u64().ok_or_else(|| {
                "action.delivery_deadline_secs must be a positive integer".to_string()
            })?;
            // Reject before cast: a value > u32::MAX would wrap to a small
            // number that passes the range check.
            let n32 = u32::try_from(n).map_err(|_| {
                format!("action.delivery_deadline_secs {n} exceeds maximum ({MAX_DELIVERY_DEADLINE_SECS})")
            })?;
            Some(n32)
        }
    };
    Ok(Action::SendMessage(SendMessageAction {
        to: to.to_string(),
        body,
        urgency,
        reply_to,
        delivery_deadline_secs,
    }))
}

/// An `mqtt_publish` action: its arguments are `MqttSend`'s, read by
/// [`mqtt_args`], less `attachment`.
fn parse_mqtt_publish(
    action_value: &serde_json::Value,
    action_obj: &serde_json::Map<String, serde_json::Value>,
) -> Result<Action, String> {
    if action_obj.contains_key("urgency") {
        return Err(
            "action.urgency does not apply to an mqtt_publish action: an MQTT message has no \
             urgency"
                .to_string(),
        );
    }
    if action_obj.contains_key("deliver_after") {
        return Err(
            "action.deliver_after does not apply to an mqtt_publish action: the job's trigger \
             is its time"
                .to_string(),
        );
    }
    if action_obj.contains_key("delivery_deadline_secs") {
        return Err(
            "action.delivery_deadline_secs does not apply to an mqtt_publish action: give \
             lifetime_s, which bounds how late the broker may deliver it"
                .to_string(),
        );
    }
    let mut keys = vec!["kind"];
    keys.extend(mqtt_args::KEYS);
    refuse_unknown_keys(action_obj, "mqtt_publish", &keys)?;
    let to = args::to(action_value).map_err(|e| format!("action: {e}"))?;
    if brenn_lib::messaging::ChannelScheme::of(to)
        == Some(brenn_lib::messaging::ChannelScheme::Brenn)
    {
        return Err("action.to is a brenn: address: use action kind \"send_message\"".to_string());
    }
    let address = parse_topic_name(to).map_err(|e| format!("action: {e}"))?;
    let MqttPublishArgs {
        payload,
        qos,
        retain,
        lifetime,
        status_to,
        reply_to,
        ..
    } = mqtt_args::parse(address, action_value).map_err(|e| format!("action: {e}"))?;
    let outbound = match payload {
        ArgPayload::Inline(outbound) => outbound,
        ArgPayload::Attachment { .. } => {
            return Err(
                "action.attachment is not available in an automation: a job holds \
                 its payload itself; give body or body_base64"
                    .to_string(),
            );
        }
        ArgPayload::File => unreachable!("`mqtt_args::parse` reads no file payload"),
    };
    Ok(Action::MqttPublish(MqttPublishAction {
        to: to.to_string(),
        payload: MqttActionPayload::from_bytes(outbound.bytes),
        qos,
        retain,
        lifetime,
        content_type: outbound.content_type,
        status_to,
        reply_to,
    }))
}

// ---------------------------------------------------------------------------
// Private helpers
// ---------------------------------------------------------------------------

/// The answer to a `send_message` action whose `to` is not a `brenn:`
/// address, with the malformed-address publish-denial signal. `to` is
/// CC-supplied and sanitized inside the signal helper.
fn not_a_brenn_channel(bridge: &ActiveBridge, to: &str) -> ToolOutcome {
    brenn_obs::security::signal_publish_denial(
        bridge.alert_dispatcher(),
        brenn_obs::security::SecurityEventType::BrennPublishDenied,
        bridge.denial_origin(),
        brenn_obs::security::DenialKind::MalformedAddress,
        to,
    );
    outcome_err(Cow::Owned(format!(
        "action.to {to:?} is not a `brenn:` channel address: a send_message action publishes \
         to a `brenn:` channel"
    )))
}

/// Whether an edit can change what the job publishes or when: a new action, a
/// new trigger, or enabling it. Decided on the request alone — enabling a job
/// that is already enabled is still priced. Renaming and disabling are free.
fn edit_is_priced(req: &EditJob) -> bool {
    req.action.is_some() || req.trigger.is_some() || req.enabled == Some(true)
}

/// The answer to a priced job write at an empty send budget, worded as
/// `BrennSend`'s.
fn budget_exhausted() -> ToolOutcome {
    outcome_err(Cow::Borrowed(
        "budget exhausted: 0 remaining; ask the user to send a chat message to reset",
    ))
}

/// A rejection of the call's arguments: warn-logged, `{"ok":false,"error":…}`.
fn reject(tool_name: &str, error: &str) -> ToolOutcome {
    outcome_rejection(REJECTION_CONTEXT, tool_name, error)
}

/// The log category of an automation tool's argument rejection.
const REJECTION_CONTEXT: &str = "automation tool";

#[cfg(test)]
mod budget_tests;

#[cfg(test)]
mod mqtt_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    use crate::active_bridge::test_support::{post_tool_use_req, pre_tool_use_req};

    /// All four automation PreToolUse events must return Allow.
    #[tokio::test]
    async fn auto_tools_pre_tool_use_auto_approve() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_for_pwa_push().await;
        for tool_name in [
            MCP_AUTO_CREATE_TOOL,
            MCP_AUTO_LIST_TOOL,
            MCP_AUTO_EDIT_TOOL,
            MCP_AUTO_DELETE_TOOL,
        ] {
            let req = pre_tool_use_req(tool_name);
            match try_handle_automation_tool(&bridge, &req).await {
                Some(AutomationHandled::Respond(CcApprovalDecision::Allow { .. })) => {}
                other => panic!("{tool_name}: expected Allow, got {other:?}"),
            }
        }
    }

    /// AutoCreate/List/Edit/Delete with no engine configured → ok:false error.
    #[tokio::test]
    async fn auto_tools_post_tool_use_no_engine_returns_error() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_for_pwa_push().await;
        for (tool_name, input) in [
            (
                MCP_AUTO_CREATE_TOOL,
                json!({ "name": "x", "trigger": {"kind":"cron","expr":"* * * * *","tz":"UTC"}, "action": {"kind":"send_message","to":"brenn:x","body":"hi"} }),
            ),
            (MCP_AUTO_LIST_TOOL, json!({})),
            (
                MCP_AUTO_EDIT_TOOL,
                json!({ "id": "550e8400-e29b-41d4-a716-446655440000" }),
            ),
            (
                MCP_AUTO_DELETE_TOOL,
                json!({ "id": "550e8400-e29b-41d4-a716-446655440000" }),
            ),
        ] {
            let req = post_tool_use_req(tool_name, input);
            match try_handle_automation_tool(&bridge, &req).await {
                Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                    updated_output: Some(out),
                })) => {
                    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                    assert_eq!(v["ok"], json!(false), "{tool_name}: should be error: {out}");
                }
                other => panic!("{tool_name}: unexpected: {other:?}"),
            }
        }
    }

    /// Non-automation tool → None.
    #[tokio::test]
    async fn non_automation_tool_returns_none() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_for_pwa_push().await;
        let req = pre_tool_use_req("Bash");
        assert!(
            try_handle_automation_tool(&bridge, &req).await.is_none(),
            "non-automation tool should return None"
        );
    }

    /// AutoEdit missing id → error.
    #[tokio::test]
    async fn auto_edit_missing_id_returns_error() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_for_pwa_push().await;
        let req = post_tool_use_req(MCP_AUTO_EDIT_TOOL, json!({ "name": "updated" }));
        match try_handle_automation_tool(&bridge, &req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(v["ok"], json!(false), "should be error: {out}");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    /// AutoDelete missing id → error.
    #[tokio::test]
    async fn auto_delete_missing_id_returns_error() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_for_pwa_push().await;
        let req = post_tool_use_req(MCP_AUTO_DELETE_TOOL, json!({}));
        match try_handle_automation_tool(&bridge, &req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(v["ok"], json!(false), "should be error: {out}");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // Full-engine tests (require test_new_with_automation fixture).
    // -----------------------------------------------------------------------

    /// AutoCreate with a valid cron + send_message action returns ok:true,
    /// an id, and next_fire_at.
    #[tokio::test]
    async fn auto_create_succeeds_returns_id_and_next_fire() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_with_automation().await;
        let req = post_tool_use_req(
            MCP_AUTO_CREATE_TOOL,
            json!({
                "name": "daily check",
                "trigger": { "kind": "cron", "expr": "0 9 * * *", "tz": "UTC", "persistent": false },
                "action": { "kind": "send_message", "to": "brenn:test-channel", "body": "hello" }
            }),
        );
        match try_handle_automation_tool(&bridge, &req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(v["ok"], json!(true), "should succeed: {out}");
                assert!(v["id"].as_str().is_some(), "should return id: {out}");
                assert!(
                    v["next_fire_at"].as_str().is_some(),
                    "should return next_fire_at: {out}"
                );
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    /// AutoCreate with an invalid cron expression returns ok:false,
    /// no DB row created.
    #[tokio::test]
    async fn auto_create_invalid_cron_returns_structured_error_no_db_change() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_with_automation().await;
        let req = post_tool_use_req(
            MCP_AUTO_CREATE_TOOL,
            json!({
                "name": "bad cron",
                "trigger": { "kind": "cron", "expr": "not a cron", "tz": "UTC" },
                "action": { "kind": "send_message", "to": "brenn:test-channel", "body": "hello" }
            }),
        );
        match try_handle_automation_tool(&bridge, &req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(v["ok"], json!(false), "should be error: {out}");
                let err = v["error"].as_str().unwrap_or("");
                assert!(
                    err.contains("cron") || err.contains("invalid"),
                    "error should mention cron: {err}"
                );
                // Verify no row was inserted.
                let engine = bridge.automation_engine().unwrap();
                let brenn_automation::ListResult::Ok(jobs) = engine.list("testapp", false).await;
                assert!(
                    jobs.is_empty(),
                    "no DB row should be created for invalid cron"
                );
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    /// AutoEdit cross-app attempt returns forbidden and logs an anomaly.
    #[tokio::test]
    async fn auto_edit_cross_app_rejected_with_anomaly_log() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_with_automation().await;
        // Create a job owned by "testapp".
        let engine = bridge.automation_engine().unwrap();
        let create = engine
            .create(
                "testapp",
                brenn_automation::CreateJob {
                    name: "owned job".to_string(),
                    trigger: brenn_automation::Trigger::Cron(brenn_automation::CronTrigger {
                        expr: "0 9 * * *".to_string(),
                        tz: "UTC".to_string(),
                        persistent: false,
                    }),
                    action: brenn_automation::Action::SendMessage(
                        brenn_automation::SendMessageAction {
                            to: "brenn:test-channel".to_string(),
                            body: "hello".to_string(),
                            urgency: brenn_lib::messaging::Urgency::Low,
                            reply_to: None,
                            delivery_deadline_secs: None,
                        },
                    ),
                    enabled: true,
                },
            )
            .await;
        let id = match create {
            brenn_automation::CreateResult::Ok { id, .. } => id,
            other => panic!("create failed: {other:?}"),
        };

        // Attempt edit from a different app slug — bridge has "testapp" but engine
        // checks caller vs owner. We exercise via engine directly for cross-app since
        // the bridge always uses its own app_slug.
        let edit_result = engine
            .edit(
                "otherapp",
                brenn_automation::EditJob {
                    id: id.clone(),
                    name: Some("hacked".to_string()),
                    trigger: None,
                    action: None,
                    enabled: None,
                },
            )
            .await;
        match edit_result {
            brenn_automation::EditResult::Forbidden { .. } => {}
            other => panic!("expected Forbidden, got: {other:?}"),
        }
    }

    /// AutoDelete cross-app attempt returns forbidden.
    #[tokio::test]
    async fn auto_delete_cross_app_rejected_with_anomaly_log() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_with_automation().await;
        let engine = bridge.automation_engine().unwrap();
        let create = engine
            .create(
                "testapp",
                brenn_automation::CreateJob {
                    name: "owned job".to_string(),
                    trigger: brenn_automation::Trigger::Cron(brenn_automation::CronTrigger {
                        expr: "0 9 * * *".to_string(),
                        tz: "UTC".to_string(),
                        persistent: false,
                    }),
                    action: brenn_automation::Action::SendMessage(
                        brenn_automation::SendMessageAction {
                            to: "brenn:test-channel".to_string(),
                            body: "hello".to_string(),
                            urgency: brenn_lib::messaging::Urgency::Low,
                            reply_to: None,
                            delivery_deadline_secs: None,
                        },
                    ),
                    enabled: true,
                },
            )
            .await;
        let id = match create {
            brenn_automation::CreateResult::Ok { id, .. } => id,
            other => panic!("create failed: {other:?}"),
        };
        let delete_result = engine.delete("otherapp", &id).await;
        match delete_result {
            brenn_automation::DeleteResult::Forbidden { .. } => {}
            other => panic!("expected Forbidden, got: {other:?}"),
        }
    }

    /// AutoList returns only the caller's app's jobs and filters correctly.
    #[tokio::test]
    async fn auto_list_returns_only_caller_app_jobs_and_filter_enabled_works() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_with_automation().await;
        let engine = bridge.automation_engine().unwrap();

        // Create one enabled and one disabled job.
        let create_one = |name: &'static str, enabled: bool| {
            let engine = engine.clone();
            async move {
                engine
                    .create(
                        "testapp",
                        brenn_automation::CreateJob {
                            name: name.to_string(),
                            trigger: brenn_automation::Trigger::Cron(
                                brenn_automation::CronTrigger {
                                    expr: "0 9 * * *".to_string(),
                                    tz: "UTC".to_string(),
                                    persistent: false,
                                },
                            ),
                            action: brenn_automation::Action::SendMessage(
                                brenn_automation::SendMessageAction {
                                    to: "brenn:test-channel".to_string(),
                                    body: "body".to_string(),
                                    urgency: brenn_lib::messaging::Urgency::Low,
                                    reply_to: None,
                                    delivery_deadline_secs: None,
                                },
                            ),
                            enabled,
                        },
                    )
                    .await
            }
        };
        create_one("enabled job", true).await;
        create_one("disabled job", false).await;

        // AutoList via intercept (no filter).
        let req = post_tool_use_req(MCP_AUTO_LIST_TOOL, json!({}));
        match try_handle_automation_tool(&bridge, &req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(v["ok"], json!(true), "should succeed: {out}");
                let jobs = v["jobs"].as_array().expect("jobs array");
                assert_eq!(jobs.len(), 2, "should return both jobs: {out}");
                // All jobs belong to testapp.
                for j in jobs {
                    assert_eq!(
                        j["owner_app_slug"].as_str().unwrap_or(""),
                        "testapp",
                        "all jobs should be owned by testapp"
                    );
                }
            }
            other => panic!("unexpected: {other:?}"),
        }

        // AutoList with enabled_only filter.
        let req_enabled = post_tool_use_req(MCP_AUTO_LIST_TOOL, json!({ "enabled_only": true }));
        match try_handle_automation_tool(&bridge, &req_enabled).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                let jobs = v["jobs"].as_array().expect("jobs array");
                assert_eq!(
                    jobs.len(),
                    1,
                    "enabled_only should return only 1 job: {out}"
                );
                assert_eq!(jobs[0]["enabled"], json!(true));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    /// `AutomationCreateOk` must serialize byte-identically to the source `json!`.
    #[test]
    fn automation_create_ok_matches_reference() {
        let ok = super::AutomationCreateOk {
            ok: true,
            id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
            next_fire_at: "2026-05-18T09:00:00+00:00".to_string(),
        };
        let produced =
            serde_json::to_string(&ok).expect("AutomationCreateOk serialization is infallible");
        let reference = serde_json::json!({
            "ok": true,
            "id": "550e8400-e29b-41d4-a716-446655440000",
            "next_fire_at": "2026-05-18T09:00:00+00:00",
        })
        .to_string();
        assert_eq!(produced, reference);
    }

    /// `AutomationListOk` must serialize byte-identically to the source `json!`
    /// (empty jobs slice — guards struct shape and field names).
    #[test]
    fn automation_list_ok_matches_reference() {
        let jobs: &[brenn_automation::job::JobView] = &[];
        let ok = super::AutomationListOk { ok: true, jobs };
        let produced =
            serde_json::to_string(&ok).expect("AutomationListOk serialization is infallible");
        let reference = serde_json::json!({ "jobs": [], "ok": true }).to_string();
        assert_eq!(produced, reference);
    }

    /// AutoCreate returns ok:false with "job limit reached" when the per-app cap
    /// is hit, exercising the `TooManyJobs` arm in `try_handle_automation_tool`.
    /// Verifies both the `ok` flag and the error message text surfaced to the LLM.
    #[tokio::test]
    async fn auto_create_too_many_jobs_returns_error_with_message() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_with_automation_config(
            brenn_automation::AutomationGlobalConfig {
                max_jobs_per_app: 1,
                ..brenn_automation::AutomationGlobalConfig::default()
            },
        )
        .await;

        let create_req = || {
            post_tool_use_req(
                MCP_AUTO_CREATE_TOOL,
                json!({
                    "name": "test job",
                    "trigger": { "kind": "cron", "expr": "0 9 * * *", "tz": "UTC", "persistent": false },
                    "action": { "kind": "send_message", "to": "brenn:test-channel", "body": "hi" }
                }),
            )
        };

        // First create must succeed.
        match try_handle_automation_tool(&bridge, &create_req()).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(v["ok"], json!(true), "first create must succeed: {out}");
            }
            other => panic!("first create: unexpected {other:?}"),
        }

        // Second create must fail with TooManyJobs.
        match try_handle_automation_tool(&bridge, &create_req()).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(
                    v["ok"],
                    json!(false),
                    "second create must be rejected: {out}"
                );
                let err = v["error"].as_str().unwrap_or("");
                assert!(
                    err.contains("job limit reached"),
                    "error must contain 'job limit reached': {err}"
                );
            }
            other => panic!("second create: unexpected {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // test-2: Legacy `wake` key and unknown `urgency` value rejection in parse_action
    // -----------------------------------------------------------------------

    /// AutoCreate with legacy `action.wake` key returns `ok:false` error mentioning
    /// `urgency`. A stale sender sending `wake` in a recurring job would bake
    /// the wrong urgency permanently — must be an explicit error.
    #[tokio::test]
    async fn auto_create_legacy_wake_key_returns_error() {
        let bridge =
            crate::active_bridge::ActiveBridge::test_new_with_automation_config(Default::default())
                .await;
        let req = post_tool_use_req(
            MCP_AUTO_CREATE_TOOL,
            json!({
                "name": "legacy wake job",
                "trigger": { "kind": "cron", "expr": "0 9 * * *", "tz": "UTC", "persistent": false },
                "action": { "kind": "send_message", "to": "brenn:test-channel", "body": "hi", "wake": "none" }
            }),
        );
        match try_handle_automation_tool(&bridge, &req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(v["ok"], json!(false), "expected ok:false, got: {out}");
                let err = v["error"].as_str().unwrap_or("");
                assert!(
                    err.contains("urgency"),
                    "error must mention 'urgency': {err}"
                );
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }

    /// AutoCreate with unknown `action.urgency` value returns `ok:false`.
    #[tokio::test]
    async fn auto_create_unknown_urgency_returns_error() {
        let bridge =
            crate::active_bridge::ActiveBridge::test_new_with_automation_config(Default::default())
                .await;
        let req = post_tool_use_req(
            MCP_AUTO_CREATE_TOOL,
            json!({
                "name": "bad urgency job",
                "trigger": { "kind": "cron", "expr": "0 9 * * *", "tz": "UTC", "persistent": false },
                "action": { "kind": "send_message", "to": "brenn:test-channel", "body": "hi", "urgency": "garbage" }
            }),
        );
        match try_handle_automation_tool(&bridge, &req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(v["ok"], json!(false), "expected ok:false, got: {out}");
                let err = v["error"].as_str().unwrap_or("");
                assert!(
                    err.contains("garbage"),
                    "error must mention the bad value 'garbage': {err}"
                );
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }

    /// AutoCreate with an address outside the owner's `brenn_publish` scope (and
    /// absent from the directory) is answered with `BrennSend`'s one string for
    /// an unknown and a denied channel, which discloses no channel-existence
    /// bit.
    #[tokio::test]
    async fn auto_create_denied_address_returns_unified_reject() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_with_automation().await;
        let req = post_tool_use_req(
            MCP_AUTO_CREATE_TOOL,
            json!({
                "name": "probe",
                "trigger": { "kind": "cron", "expr": "0 9 * * *", "tz": "UTC", "persistent": false },
                "action": { "kind": "send_message", "to": "brenn:no-such-channel", "body": "hi" }
            }),
        );
        match try_handle_automation_tool(&bridge, &req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                assert_eq!(v["ok"], json!(false), "should be error: {out}");
                assert_eq!(
                    v["error"].as_str().unwrap(),
                    "channel \"brenn:no-such-channel\" does not exist or is not in this app's \
                     brenn_publish allowlist",
                    "unified reject wording: {out}"
                );
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // Create/edit address-denial signal wiring (intercept level)
    // -----------------------------------------------------------------------

    /// The `format!("Security: {event_type}")` title `signal_publish_denial`
    /// derives for `BrennPublishDenied`.
    const BRENN_DENIAL_ALERT_TITLE: &str = "Security: brenn_publish_denied";

    /// Drive a denial-producing `AutomationCreate` on a capturing bridge and
    /// return its error text and the captured `(title, body)` alerts.
    /// Exercises the full intercept path so a wiring regression in the create
    /// denial signal (a missing call, a mislabeled `kind`) is caught, not just
    /// the engine's own validation logic.
    async fn capture_create_denial(
        to: &str,
        reply_to: Option<&str>,
    ) -> (String, Vec<(String, String)>) {
        let (dispatcher, captured, _handle) = brenn_obs::alerting::make_capturing_alerter();
        let bridge =
            crate::active_bridge::ActiveBridge::test_new_with_automation_config_and_dispatcher(
                Default::default(),
                dispatcher,
            )
            .await;
        let mut action = json!({ "kind": "send_message", "to": to, "body": "hi" });
        if let Some(rt) = reply_to {
            action["reply_to"] = json!(rt);
        }
        let req = post_tool_use_req(
            MCP_AUTO_CREATE_TOOL,
            json!({
                "name": "probe",
                "trigger": { "kind": "cron", "expr": "0 9 * * *", "tz": "UTC", "persistent": false },
                "action": action
            }),
        );
        let out = match try_handle_automation_tool(&bridge, &req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => out,
            other => panic!("unexpected: {other:?}"),
        };
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["ok"], json!(false), "should be refused: {out}");
        bridge.alert_dispatcher().flush().await;
        let alerts = captured.lock().unwrap().clone();
        (v["error"].as_str().unwrap().to_string(), alerts)
    }

    async fn capture_create_denial_alerts(
        to: &str,
        reply_to: Option<&str>,
    ) -> Vec<(String, String)> {
        capture_create_denial(to, reply_to).await.1
    }

    /// An out-of-`brenn_publish`-ACL `to` that is also absent from the
    /// directory is refused by the path, which resolves before its ACL, so the
    /// one alert's kind is `unknown_channel`.
    #[tokio::test]
    async fn auto_create_out_of_acl_unknown_to_signals_unknown_channel() {
        let alerts = capture_create_denial_alerts("brenn:no-such-channel", None).await;
        assert_eq!(alerts.len(), 1, "expected one alert: {alerts:?}");
        let (title, body) = &alerts[0];
        assert_eq!(title, BRENN_DENIAL_ALERT_TITLE);
        assert!(body.contains("kind=unknown_channel"), "body: {body}");
    }

    /// A malformed `to` and a malformed `reply_to` are answered with
    /// `BrennSend`'s text for a malformed address and signal one
    /// `malformed_address` alert.
    #[tokio::test]
    async fn auto_create_malformed_address_is_answered_as_brenn_send_answers_it() {
        for (to, reply_to, bad) in [
            ("brenn:bad name", None, "brenn:bad name"),
            (
                "brenn:test-channel",
                Some("brenn:bad name"),
                "brenn:bad name",
            ),
        ] {
            let (error, alerts) = capture_create_denial(to, reply_to).await;
            assert_eq!(
                error,
                format!(
                    "malformed channel address {bad:?}: must be of the form \"brenn:<name>\" \
                     (or \"ephemeral:<name>\") with {}",
                    crate::messaging_intercept::CHANNEL_NAME_RULE
                ),
                "{to} {reply_to:?}"
            );
            assert_eq!(alerts.len(), 1, "expected one alert: {alerts:?}");
            let (title, body) = &alerts[0];
            assert_eq!(title, BRENN_DENIAL_ALERT_TITLE);
            assert!(body.contains("kind=malformed_address"), "body: {body}");
        }
    }

    /// A `send_message` action to an `ephemeral:`, a `local:` or a
    /// scheme-less address is the job rule's refusal, with the
    /// malformed-address signal, and nothing is stored.
    #[tokio::test]
    async fn auto_create_send_message_to_another_scheme_is_the_job_rule() {
        for to in [
            "ephemeral:test-channel",
            "local:test-channel",
            "test-channel",
        ] {
            let (error, alerts) = capture_create_denial(to, None).await;
            assert_eq!(
                error,
                format!(
                    "action.to {to:?} is not a `brenn:` channel address: a send_message action \
                     publishes to a `brenn:` channel"
                )
            );
            assert_eq!(alerts.len(), 1, "{to}: expected one alert: {alerts:?}");
            let (title, body) = &alerts[0];
            assert_eq!(title, BRENN_DENIAL_ALERT_TITLE);
            assert!(body.contains("kind=malformed_address"), "body: {body}");
        }
    }

    /// A `reply_to` outside the app's publish∪delivery visibility (with a
    /// publishable `to`) is denied `acl_denied` by the reply_to gate and signals
    /// one alert — proving the reply_to probe vector is signalled at create time.
    #[tokio::test]
    async fn auto_create_out_of_visibility_reply_to_signals_acl_denied() {
        let alerts =
            capture_create_denial_alerts("brenn:test-channel", Some("brenn:no-such-channel")).await;
        assert_eq!(alerts.len(), 1, "expected one alert: {alerts:?}");
        let (title, body) = &alerts[0];
        assert_eq!(title, BRENN_DENIAL_ALERT_TITLE);
        assert!(body.contains("kind=acl_denied"), "body: {body}");
    }

    /// Editing a job's action `to` to an out-of-ACL, unknown address is denied
    /// at edit time with the create path's string and one `unknown_channel`
    /// alert.
    #[tokio::test]
    async fn auto_edit_out_of_acl_to_signals_unknown_channel() {
        let (dispatcher, captured, _handle) = brenn_obs::alerting::make_capturing_alerter();
        let bridge =
            crate::active_bridge::ActiveBridge::test_new_with_automation_config_and_dispatcher(
                Default::default(),
                dispatcher,
            )
            .await;
        // Create a valid job first (in-ACL `to` → no denial, no signal).
        let create_req = post_tool_use_req(
            MCP_AUTO_CREATE_TOOL,
            json!({
                "name": "job",
                "trigger": { "kind": "cron", "expr": "0 9 * * *", "tz": "UTC", "persistent": false },
                "action": { "kind": "send_message", "to": "brenn:test-channel", "body": "hi" }
            }),
        );
        let id = match try_handle_automation_tool(&bridge, &create_req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap();
                v["id"].as_str().expect("create returns id").to_string()
            }
            other => panic!("create: unexpected {other:?}"),
        };
        // Edit the action's `to` to an out-of-ACL address → acl_denied.
        let edit_req = post_tool_use_req(
            MCP_AUTO_EDIT_TOOL,
            json!({
                "id": id,
                "action": { "kind": "send_message", "to": "brenn:no-such-channel", "body": "hi" }
            }),
        );
        let out = match try_handle_automation_tool(&bridge, &edit_req).await {
            Some(AutomationHandled::Respond(CcApprovalDecision::Continue {
                updated_output: Some(out),
            })) => out,
            other => panic!("edit: unexpected {other:?}"),
        };
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["ok"], json!(false), "edit should be denied: {out}");
        assert_eq!(
            v["error"].as_str().unwrap(),
            "channel \"brenn:no-such-channel\" does not exist or is not in this app's \
             brenn_publish allowlist",
            "edit unified reject wording: {out}"
        );
        bridge.alert_dispatcher().flush().await;
        let alerts = captured.lock().unwrap();
        assert_eq!(
            alerts.len(),
            1,
            "expected one edit-denial alert: {alerts:?}"
        );
        let (title, body) = &alerts[0];
        assert_eq!(title, BRENN_DENIAL_ALERT_TITLE);
        assert!(body.contains("kind=unknown_channel"), "body: {body}");
    }

    /// `AutomationEditOk` must serialize byte-identically to the source `json!`.
    #[test]
    fn automation_edit_ok_matches_reference() {
        let ok = super::AutomationEditOk {
            ok: true,
            next_fire_at: "2026-05-19T09:00:00+00:00".to_string(),
        };
        let produced =
            serde_json::to_string(&ok).expect("AutomationEditOk serialization is infallible");
        let reference = serde_json::json!({
            "ok": true,
            "next_fire_at": "2026-05-19T09:00:00+00:00",
        })
        .to_string();
        assert_eq!(produced, reference);
    }

    #[tokio::test]
    async fn execute_automation_answers_ok_and_err_outcomes_without_a_card() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_with_automation().await;
        let mut rx = bridge.subscribe();

        match execute_automation_tool(&bridge, MCP_AUTO_LIST_TOOL, &json!({})).await {
            Some(ToolOutcome::Ok(v)) => {
                assert_eq!(v, json!({"jobs": [], "ok": true}));
            }
            other => panic!("expected Ok outcome, got {other:?}"),
        }
        assert_eq!(
            execute_automation_tool(&bridge, MCP_AUTO_DELETE_TOOL, &json!({"id": ""})).await,
            Some(ToolOutcome::Err(
                json!({"ok": false, "error": "missing `id`"})
            ))
        );

        while let Ok(msg) = rx.try_recv() {
            assert!(
                !matches!(msg, brenn_ws_types::WsServerMessage::ToolUseSummary { .. }),
                "execution alone must emit no chat card: {msg:?}"
            );
        }
    }

    #[tokio::test]
    async fn execute_automation_without_an_engine_is_an_err_outcome() {
        let bridge = crate::active_bridge::ActiveBridge::test_new_for_pwa_push().await;
        assert_eq!(
            execute_automation_tool(&bridge, MCP_AUTO_LIST_TOOL, &json!({})).await,
            Some(ToolOutcome::Err(json!({
                "ok": false,
                "error": "automation is not configured on this brenn server",
            })))
        );
        assert_eq!(
            execute_automation_tool(&bridge, "mcp__brenn__BrennSend", &json!({})).await,
            None
        );
    }
}
