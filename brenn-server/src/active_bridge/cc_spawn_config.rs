//! Build CC subprocess spawn config + MCP server config + allowed-tools list.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use brenn_cc::protocol::outgoing::{HookMatcher, HooksConfig};
use brenn_cc::session::CcSessionConfig;
use brenn_lib::config::{CLAUDE_CODE_ENTRYPOINT_VAR, OUTRANKING_CREDENTIAL_VARS};
use brenn_obs::alerting::AlertDispatcher;
use brenn_obs::transcript::TranscriptWriter;
use tracing::info;

use super::mcp_constants::MCP_BRENN_PREFIX;

/// The MCP server name used in the noop MCP config.
#[cfg_attr(test, allow(dead_code))]
pub(super) const MCP_SERVER_NAME: &str = "brenn";

/// Container-side path where noop_mcp.py is bind-mounted.
pub(super) const CONTAINER_MCP_SCRIPT_PATH: &str = "/opt/brenn/noop_mcp.py";

/// Container-side interpreter the noop MCP stub runs on. A fixed path, so a
/// `python3` in the agent's home cannot stand in for it. An image without it
/// still starts Claude Code, but the `brenn` MCP server does not start and the
/// agent has none of Brenn's MCP tools.
const CONTAINER_PYTHON: &str = "/usr/bin/python3";

/// Container-side path where the `brenn-tool` binary is bind-mounted: on the
/// default `PATH` of any image.
pub(super) const CONTAINER_TOOL_CLI_PATH: &str = "/usr/local/bin/brenn-tool";

/// The podman container name a conversation's CC process runs under, as a
/// suffix of `brenn-<app slug>-`. One spelling of the rule: the reaper matches
/// the names this produces, so a second spelling would create containers it
/// does not recognise.
pub(crate) fn conversation_container_suffix(conversation_id: i64) -> String {
    format!("conv{conversation_id}")
}

/// The context a CC spawn begins with: a session to resume, or an empty one.
///
/// The session id reaches [`build_cc_session_config`] only inside this value,
/// and its one constructor, [`SessionStart::begin`], clears the read record of
/// the conversation it is given when the context is empty. A spawn path that
/// does not call `begin` cannot build its config.
#[derive(Clone)]
pub(crate) struct SessionStart {
    resume_session_id: Option<String>,
}

impl SessionStart {
    /// Decide the spawn's starting context. With no session to resume, the
    /// conversation's CC context starts empty, so its read record on
    /// `messenger` is cleared; with no `Messenger` there is no record.
    pub(crate) fn begin(
        messenger: Option<&brenn_messaging::Messenger>,
        conversation_id: i64,
        resume_session_id: Option<String>,
    ) -> Self {
        if resume_session_id.is_none()
            && let Some(messenger) = messenger
        {
            messenger.forget_conversation_reads(conversation_id);
        }
        Self { resume_session_id }
    }

    /// Whether the spawn resumes a stored CC session.
    pub(crate) fn is_resume(&self) -> bool {
        self.resume_session_id.is_some()
    }
}

/// Everything a CC spawn needs that is not already on the app's config.
///
/// A struct rather than an argument list because there are two spawn paths —
/// the initial one and the profile swap's respawn — and a new field must be a
/// compile error at both rather than a value that silently differs.
pub(crate) struct CcSpawnInputs<'a> {
    pub app_config: &'a brenn_lib::config::AppConfig,
    pub mcp_script_path: &'a Path,
    /// The conversation's tool socket directory on the host.
    pub tool_socket_dir: &'a Path,
    /// Host path of the `brenn-tool` binary; read only for a container.
    pub tool_cli_path: &'a Path,
    /// The model CC starts on. The first send re-asserts it, so this is what
    /// runs until then.
    pub model: String,
    pub container_name_suffix: String,
    pub session_start: SessionStart,
    pub transcript: Arc<TranscriptWriter>,
    pub alert_dispatcher: AlertDispatcher,
    /// Becomes `GRAF_USER_TZ` in CC's environment so graf MCP calls compute
    /// "today" in the user's zone.
    pub user_tz: chrono_tz::Tz,
    pub server_shutting_down: Arc<std::sync::atomic::AtomicBool>,
    /// The Claude account this spawn runs under, or `None` for an app that
    /// declared no `claude_profiles`.
    pub cc_profile: Option<brenn_cc_profile::ResolvedProfile>,
}

/// Build the `CcSessionConfig` used to spawn the CC subprocess from
/// `ActiveBridge::spawn_new()` and from the profile swap's respawn.
/// Keeps hooks, MCP config, container mounts, and allowed tools in one place.
pub(crate) fn build_cc_session_config(inputs: CcSpawnInputs<'_>) -> CcSessionConfig {
    let CcSpawnInputs {
        app_config,
        mcp_script_path,
        tool_socket_dir,
        tool_cli_path,
        model,
        container_name_suffix,
        session_start,
        transcript,
        alert_dispatcher,
        user_tz,
        server_shutting_down,
        cc_profile,
    } = inputs;
    let SessionStart { resume_session_id } = session_start;
    // Register hooks for ALL tools (matcher = None = wildcard).
    //
    // PreToolUse: intercept brenn noop tools (DisplayFile, ProposeReconciliation),
    //   pass through everything else with Continue (no permission opinion).
    // PostToolUse: intercept brenn noop tools (__NOOP__ replacement + summary),
    //   Continue for everything else. Generic tool summaries are emitted from
    //   the ToolResult handler, not here — CC skips PostToolUse on tool errors.
    //
    // Tool-use logging is decoupled from permissions. Hooks observe; permissions gate.
    let hooks = HooksConfig {
        pre_tool_use: Some(vec![HookMatcher {
            hook_callback_ids: vec!["brenn_pre_tool_0".into()],
            timeout: 30,
            matcher: None,
        }]),
        post_tool_use: Some(vec![HookMatcher {
            hook_callback_ids: vec!["brenn_post_tool_0".into()],
            timeout: 300,
            matcher: None,
        }]),
    };

    let mut spawn_env_vars: Vec<(String, String)> = Vec::new();
    for (name, integration) in &app_config.integrations {
        for (key, value) in integration.env_vars(app_config) {
            assert!(
                integration.env_var_names().contains(&key.as_str()),
                "BUG: integration {name:?} emitted env var {key:?} for app {:?} without \
                 declaring it in env_var_names(); the resolve-time collision check \
                 could not have seen it",
                app_config.slug,
            );
            spawn_env_vars.push((key, value));
        }
    }

    // `GRAF_USER_TZ` is session-level, not static-per-app — threaded
    // through `spawn_new` from the spawning WsConnection's `self.timezone`
    // (or UTC fallback for autonomous wakes). Merge it into the same
    // env slice as the static integration env vars. graf integration
    // doesn't emit this itself because Integration::env_vars() only has
    // AppConfig in scope; the live browser TZ isn't there.
    //
    // Harmless if graf isn't enabled — graf binaries won't read it, but
    // setting an unused env var on CC's process doesn't cost anything.
    //
    // Push BEFORE the duplicate-key assertion so the assertion covers this
    // key too — a future integration emitting `GRAF_USER_TZ` would be
    // caught here rather than silently overriding it.
    spawn_env_vars.push(brenn_graf::graf_user_tz_env(user_tz));

    // Where `brenn-tool` finds the conversation's socket: the container-side
    // mount point, or the host path for a bare app. Reserved against the
    // agent's `env` at resolve time; pushed before the duplicate-key assertion
    // so it is covered here too.
    let tool_socket_for_cc = if app_config.container_spawn.is_some() {
        super::tool_socket::container_socket_path()
    } else {
        brenn_lib::runtime_dir::tool_socket_in(tool_socket_dir)
    };
    spawn_env_vars.push((
        brenn_tool_proto::SOCKET_ENV.to_string(),
        tool_socket_for_cc.display().to_string(),
    ));

    // The agent's own environment joins the same slice so the duplicate-key
    // and outranking assertions below cover it. A collision with an
    // integration's key was refused at resolve time; here it is a BUG.
    spawn_env_vars.extend(
        app_config
            .env
            .iter()
            .map(|(key, value)| (key.clone(), value.clone())),
    );

    // Panic on a duplicate env var key. Three sources share this slice —
    // integrations, `GRAF_USER_TZ`, the agent's `env` — and a repeat would be
    // silent last-write-wins in both `command.envs()` and podman `-e`. Every
    // operator-reachable repeat is refused at resolve time; a repeat here is a
    // BUG in the pipeline.
    {
        let mut seen = std::collections::HashSet::new();
        for (key, _) in &spawn_env_vars {
            assert!(
                seen.insert(key.as_str()),
                "BUG: env var key {key:?} is supplied twice to the Claude Code process for \
                 app {:?} (integrations, GRAF_USER_TZ, BRENN_TOOL_SOCKET and the agent's env \
                 share one slice); one would silently override the other",
                app_config.slug,
            );
            // Each of these could win over the profile's credential in Claude
            // Code's precedence, or sit beside it as a second credential, so
            // one of them in the environment could silently bill a different
            // account than the profile names and every per-profile figure
            // would be a lie.
            assert!(
                cc_profile.is_none() || !OUTRANKING_CREDENTIAL_VARS.contains(&key.as_str()),
                "BUG: env var {key:?} is a credential variable that could override the \
                 profile's credential, and app {:?} runs under a claude_profile — the \
                 profile would name one account while CC used another",
                app_config.slug,
            );
            // The entrypoint is set from the profile's kind below; a value
            // from anywhere else could be the one the kind forbids.
            assert!(
                cc_profile.is_none() || key != CLAUDE_CODE_ENTRYPOINT_VAR,
                "BUG: env var {key:?} is set from the profile's kind, and app {:?} runs \
                 under a claude_profile — an integration emitted it, or the agent's env \
                 carried it past the lowering refusal",
                app_config.slug,
            );
        }
    }

    // Pushed after the assertions above, which refuse this variable from any
    // other source.
    let mut unset_env_vars = Vec::new();
    if let Some(p) = &cc_profile {
        match p.credential.entrypoint() {
            Some(value) => {
                spawn_env_vars.push((CLAUDE_CODE_ENTRYPOINT_VAR.to_string(), value.to_string()));
            }
            None => unset_env_vars.push(CLAUDE_CODE_ENTRYPOINT_VAR.to_string()),
        }
    }

    // When containerized, the host-side noop_mcp.py must be bind-mounted in
    // and the MCP config must reference the container-side path. The tool
    // socket directory and the `brenn-tool` binary are mounted into this
    // per-spawn clone only, so hook and auto-pull containers get neither.
    let (mcp_script_for_config, container) = if let Some(ref spawn) = app_config.container_spawn {
        let mut spawn = spawn.clone();
        spawn.extra_mounts.push(format!(
            "{}:{}:ro,z",
            mcp_script_path.display(),
            CONTAINER_MCP_SCRIPT_PATH,
        ));
        spawn
            .extra_mounts
            .push(super::tool_socket::container_mount(tool_socket_dir));
        spawn.extra_mounts.push(format!(
            "{}:{CONTAINER_TOOL_CLI_PATH}:ro,z",
            tool_cli_path.display(),
        ));
        for (key, val) in &spawn_env_vars {
            spawn.extra_args.push("-e".into());
            spawn.extra_args.push(format!("{key}={val}"));
        }
        (Path::new(CONTAINER_MCP_SCRIPT_PATH), Some(spawn))
    } else {
        (mcp_script_path, None)
    };

    // Containerized apps need the CC-visible path; bare apps use the host path.
    let virtual_tools_host = app_config.virtual_tools_path();
    let virtual_tools_for_config = if container.is_some() {
        app_config
            .path_mapper
            .to_container(&virtual_tools_host)
            .unwrap_or_else(|| {
                panic!(
                    "BUG: virtual tools path {} is not under home_dir \
                     — PathMapper construction is inconsistent",
                    virtual_tools_host.display(),
                )
            })
    } else {
        virtual_tools_host
    };

    let containerized = container.is_some();
    let mcp_config = build_mcp_config(
        mcp_script_for_config,
        &virtual_tools_for_config,
        app_config,
        containerized,
    );
    let allowed_tools = compute_allowed_tools(&app_config.disabled_tools);

    // `--add-dir` for every mount. Including the working-dir mount is
    // redundant (it's already cwd) but keeps this list mechanically equal
    // to `app_config.mounts`.
    let add_dirs: Vec<PathBuf> = app_config
        .mounts
        .iter()
        .map(|m| m.visible_path(containerized).to_path_buf())
        .collect();

    CcSessionConfig {
        model,
        cwd: app_config.working_dir.clone(),
        hooks: Some(hooks),
        mcp_config: Some(mcp_config),
        allowed_tools,
        resume_session_id,
        transcript,
        alert_dispatcher,
        container,
        app_slug: app_config.slug.clone(),
        container_name_suffix,
        add_dirs,
        cc_extra_args: app_config.cc_extra_args.clone(),
        // Containerized apps already received these as podman -e flags above.
        env_vars: if app_config.container_spawn.is_none() {
            spawn_env_vars
        } else {
            vec![]
        },
        secret_env_vars: cc_profile
            .into_iter()
            .map(|p| {
                (
                    p.credential.env_var().to_string(),
                    p.credential.secret().clone(),
                )
            })
            .collect(),
        unset_env_vars,
        shutting_down: None,
        server_shutting_down: Some(server_shutting_down),
    }
}

/// Project each registry tool the app is granted into a `VirtualToolDef` (MCP
/// declaration). One declaration source for registry tools — the three-place
/// name lockstep ends for every migrated tool. The short name is the
/// descriptor's `mcp_name` with the `mcp__brenn__` prefix stripped (the noop
/// MCP server declares short names; CC re-prefixes them).
fn registry_virtual_tools(
    policy: &brenn_lib::access::AppPolicy,
    registry: &brenn_tool_registry::ToolRegistry,
) -> Vec<brenn_lib::integration::VirtualToolDef> {
    let mut out = Vec::new();
    for tool_name in policy.tool_grants.keys() {
        let tool = registry.get(tool_name).unwrap_or_else(|| {
            // A grant naming a tool the registry doesn't hold is a config bug
            // `validate_config` panics on at startup. Reaching here means that
            // check was bypassed (e.g. an ordering regression) — fail loudly
            // rather than silently drop the app's granted tool, matching the
            // `strip_prefix` panic below.
            panic!("tool_grant names unregistered tool {tool_name:?} (validate_config bypassed)")
        });
        let desc = tool.descriptor();
        let short = desc
            .mcp_name
            .strip_prefix(MCP_BRENN_PREFIX)
            .unwrap_or_else(|| {
                panic!(
                    "tool {:?} mcp_name {:?} does not start with {MCP_BRENN_PREFIX:?}",
                    desc.name, desc.mcp_name,
                )
            });
        let (description, input_schema) = if desc.accepts_attachments {
            (
                format!("{}{ACCEPTS_ATTACHMENTS_SENTENCE}", desc.description),
                with_attachments_argument(desc.name, &desc.input_schema),
            )
        } else {
            (desc.description.to_string(), desc.input_schema.clone())
        };
        out.push(brenn_lib::integration::VirtualToolDef {
            name: short.to_string(),
            description,
            input_schema,
            // A tool the hook path would prompt for has no approval leg as a
            // command.
            cli: if desc.auto_approve {
                brenn_lib::integration::CliAccess::Available
            } else {
                brenn_lib::integration::CliAccess::RequiresApproval
            },
        });
    }
    out
}

/// The sentence appended to the description of a registry tool that accepts
/// attachments.
const ACCEPTS_ATTACHMENTS_SENTENCE: &str = "\n\nThis tool takes attachments: name them in \
     `attachments` as in BrennSend, each key the name the tool sees and each value \
     {\"message_id\": …, \"name\": …} naming an attachment of a message this conversation was \
     shown.";

/// The description of the reserved `attachments` argument.
const ATTACHMENTS_ARGUMENT_DESCRIPTION: &str = "Optional. Attachments to hand the tool by \
     reference, at most 32: each key is the name the tool sees, each value {\"message_id\": \
     \"<uuid>\", \"name\": \"<attachment name>\"} naming an attachment of a message this \
     conversation was shown.";

/// `schema` with the reserved `attachments` argument added to its top-level
/// `properties`, which is created when the schema has none.
///
/// Panics if the schema already declares the property: registration refuses
/// such a tool, so reaching here with one is that check bypassed.
fn with_attachments_argument(tool: &str, schema: &serde_json::Value) -> serde_json::Value {
    use brenn_envelope::tool_schema::ATTACHMENTS_ARGUMENT;

    let mut schema = schema.clone();
    let fields = schema
        .as_object_mut()
        .unwrap_or_else(|| panic!("tool {tool:?}: an input schema is a JSON object"));
    let properties = fields
        .entry("properties")
        .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()))
        .as_object_mut()
        .unwrap_or_else(|| panic!("tool {tool:?}: `properties` of an input schema is an object"));
    let previous = properties.insert(
        ATTACHMENTS_ARGUMENT.to_string(),
        serde_json::json!({
            "type": "object",
            "description": ATTACHMENTS_ARGUMENT_DESCRIPTION,
        }),
    );
    assert!(
        previous.is_none(),
        "tool {tool:?} accepts attachments and its schema declares {ATTACHMENTS_ARGUMENT:?} \
         (registration refuses such a tool)"
    );
    schema
}

/// Every virtual tool one agent is offered: core virtual tools + granted
/// registry tools + integration-contributed virtual tools. The noop MCP
/// server's declaration file and `brenn-tool`'s catalog are both this list.
///
/// Panics if two sources offer the same name: lookup by name would pick one
/// tool while dispatch runs another. Panics if a tool's schema is not of the
/// shape `brenn_envelope::tool_schema::check_input_schema` admits: every call
/// is validated against it, and validation reads that shape.
pub fn virtual_tools(
    app_config: &brenn_lib::config::AppConfig,
    registry: &brenn_tool_registry::ToolRegistry,
) -> Vec<brenn_lib::integration::VirtualToolDef> {
    use brenn_lib::integration::{core_virtual_tools, repo_virtual_tools};

    let tools: Vec<_> = core_virtual_tools(app_config)
        .into_iter()
        .chain(repo_virtual_tools(&app_config.mounts))
        .chain(registry_virtual_tools(&app_config.policy, registry))
        .chain(
            app_config
                .integrations
                .values()
                .flat_map(|i| i.virtual_tools()),
        )
        .collect();
    assert_unique_tool_names(&app_config.slug, &tools);
    assert_checked_schemas(&app_config.slug, &tools);
    tools
}

fn assert_checked_schemas(app_slug: &str, tools: &[brenn_lib::integration::VirtualToolDef]) {
    for def in tools {
        if let Err(error) = brenn_envelope::tool_schema::check_input_schema(&def.input_schema) {
            panic!(
                "BUG: agent {app_slug:?} is offered virtual tool {:?} whose input_schema is not \
                 of the checked shape: {error}",
                def.name
            );
        }
    }
}

fn assert_unique_tool_names(app_slug: &str, tools: &[brenn_lib::integration::VirtualToolDef]) {
    let mut seen = std::collections::HashSet::new();
    for def in tools {
        assert!(
            seen.insert(def.name.as_str()),
            "BUG: agent {app_slug:?} is offered two virtual tools named {:?}",
            def.name
        );
    }
}

/// The entry of [`virtual_tools`] named `short_name` (the `mcp__brenn__`-less
/// name), if the agent is offered that tool.
pub fn find_virtual_tool(
    app_config: &brenn_lib::config::AppConfig,
    registry: &brenn_tool_registry::ToolRegistry,
    short_name: &str,
) -> Option<brenn_lib::integration::VirtualToolDef> {
    virtual_tools(app_config, registry)
        .into_iter()
        .find(|def| def.name == short_name)
}

/// The virtual tools JSON the noop MCP server reads for one agent: the
/// [`virtual_tools`] list in its MCP projection.
///
/// Split from the write because a reload compares the two documents' renderings
/// to decide whether a live session's tool list went stale — `noop_mcp.py` reads
/// this file once at its start, so a difference is a process to retire rather
/// than a table to swap.
pub fn render_virtual_tools(
    app_config: &brenn_lib::config::AppConfig,
    registry: &brenn_tool_registry::ToolRegistry,
) -> String {
    serde_json::to_string_pretty(&virtual_tools(app_config, registry))
        .expect("virtual tools serialization should not fail")
}

/// Write the virtual tools JSON file for the noop MCP server.
///
/// Writes [`render_virtual_tools`] to `<state_dir>/virtual-tools.json`. The
/// state_dir is guaranteed to exist (created at config-resolve time).
///
/// Called once per app at startup (not per CC spawn).
// TODO(security-host-paths-follow-agent-symlinks): std::fs::write
// follows a symlink planted at `virtual-tools.json` and overwrites its target at startup.
// TODO(quality-virtual-tools-final-symlink-left-open-though-local-fix-exists): a
// `create_new` temp file renamed onto the path would replace that symlink, not follow it.
pub fn write_virtual_tools_file(
    app_config: &brenn_lib::config::AppConfig,
    registry: &brenn_tool_registry::ToolRegistry,
) -> PathBuf {
    let path = app_config.virtual_tools_path();
    let json = render_virtual_tools(app_config, registry);
    std::fs::write(&path, json)
        .unwrap_or_else(|e| panic!("failed to write virtual tools file {}: {e}", path.display()));

    info!(
        app = %app_config.slug,
        path = %path.display(),
        "wrote virtual tools file for noop MCP server",
    );

    path
}

pub(super) fn build_mcp_config(
    mcp_script_path: &Path,
    virtual_tools_path: &Path,
    app_config: &brenn_lib::config::AppConfig,
    containerized: bool,
) -> serde_json::Value {
    let mcp_script = mcp_script_path.to_string_lossy();
    let tools_path = virtual_tools_path.to_string_lossy();
    // The stub runs directly on an interpreter, never under `uv run`: a `uv`
    // parent holds a shared lock on the agent's uv cache for the whole session,
    // so the agent's own `uv cache prune` would block until the session ends.
    let python = if containerized {
        CONTAINER_PYTHON
    } else {
        "python3"
    };
    let mut mcp_servers = serde_json::Map::new();
    mcp_servers.insert(
        MCP_SERVER_NAME.to_string(),
        serde_json::json!({
            "command": python,
            "args": [&*mcp_script, "--tools", &*tools_path]
        }),
    );

    // Explicit MCP servers + integration-contributed MCP servers.
    // Collisions are validated at startup in validate_and_resolve.
    let explicit = app_config
        .mcp_servers
        .iter()
        .map(|(n, s)| (n.clone(), s.clone()));
    let from_integrations = app_config
        .integrations
        .values()
        .flat_map(|i| i.mcp_servers());
    for (name, server) in explicit.chain(from_integrations) {
        let mut entry = serde_json::json!({
            "command": server.command,
            "args": server.args,
        });
        if !server.env.is_empty() {
            entry["env"] = serde_json::json!(server.env);
        }
        mcp_servers.insert(name, entry);
    }

    serde_json::json!({ "mcpServers": mcp_servers })
}

/// Compute the `--tools` whitelist from `disabled_tools`.
/// Returns `None` if no tools are disabled (CC uses its full default set).
pub(super) fn compute_allowed_tools(disabled_tools: &[String]) -> Option<Vec<String>> {
    if disabled_tools.is_empty() {
        None
    } else {
        let allowed: Vec<String> = brenn_lib::config::CC_KNOWN_TOOLS
            .iter()
            .filter(|t| !disabled_tools.iter().any(|d| d == *t))
            .map(|t| t.to_string())
            .collect();
        Some(allowed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brenn_lib::config::PathMapper;
    use std::collections::HashMap;

    fn tool_def(name: &str) -> brenn_lib::integration::VirtualToolDef {
        brenn_lib::integration::VirtualToolDef {
            name: name.into(),
            description: String::new(),
            input_schema: serde_json::json!({"type": "object"}),
            cli: brenn_lib::integration::CliAccess::Available,
        }
    }

    #[test]
    #[should_panic(expected = "two virtual tools named \"BrennSend\"")]
    fn a_name_offered_twice_is_a_bug() {
        assert_unique_tool_names(
            "test",
            &[
                tool_def("BrennSend"),
                tool_def("Other"),
                tool_def("BrennSend"),
            ],
        );
    }

    #[test]
    fn distinct_names_pass() {
        assert_unique_tool_names("test", &[tool_def("A"), tool_def("B")]);
    }

    // -----------------------------------------------------------------------
    // build_mcp_config
    // -----------------------------------------------------------------------

    /// Minimal AppConfig for tests in this module. Callers mutate the fields
    /// they care about (mcp_servers, mounts, container_spawn, ...); everything
    /// else stays at these defaults.
    fn minimal_test_app_config() -> brenn_lib::config::AppConfig {
        brenn_lib::config::AppConfig {
            name: "Test".into(),
            working_dir: PathBuf::from("/tmp"),
            model: "sonnet".into(),
            ..brenn_lib::config::test_app_config("test")
        }
    }

    #[test]
    fn build_mcp_config_base_only() {
        let app = minimal_test_app_config();
        let config = build_mcp_config(
            Path::new("/opt/brenn/noop_mcp.py"),
            Path::new("/tmp/.brenn/virtual-tools-test.json"),
            &app,
            false,
        );
        let servers = config["mcpServers"].as_object().unwrap();
        assert_eq!(servers.len(), 1);
        assert_eq!(servers["brenn"]["command"], "python3");
        assert_eq!(servers["brenn"]["args"][0], "/opt/brenn/noop_mcp.py");
        assert_eq!(servers["brenn"]["args"][1], "--tools");
        assert_eq!(
            servers["brenn"]["args"][2],
            "/tmp/.brenn/virtual-tools-test.json"
        );
    }

    #[test]
    fn build_mcp_config_with_custom_servers() {
        use brenn_lib::config::McpServerConfig;
        let mut app_servers = HashMap::new();
        app_servers.insert(
            "custom".to_string(),
            McpServerConfig {
                command: "node".to_string(),
                args: vec!["server.js".to_string()],
                env: HashMap::new(),
            },
        );
        app_servers.insert(
            "with-env".to_string(),
            McpServerConfig {
                command: "python3".to_string(),
                args: vec!["tool.py".to_string()],
                env: HashMap::from([("API_KEY".to_string(), "secret".to_string())]),
            },
        );

        let mut app = minimal_test_app_config();
        app.mcp_servers = app_servers;
        let config = build_mcp_config(
            Path::new("/opt/noop.py"),
            Path::new("/tmp/tools.json"),
            &app,
            false,
        );
        let servers = config["mcpServers"].as_object().unwrap();
        // Base + 2 custom = 3.
        assert_eq!(servers.len(), 3);

        // Base server present.
        assert_eq!(servers["brenn"]["command"], "python3");

        // Custom server without env — no env key.
        assert_eq!(servers["custom"]["command"], "node");
        assert_eq!(servers["custom"]["args"][0], "server.js");
        assert!(servers["custom"].get("env").is_none());

        // Custom server with env.
        assert_eq!(servers["with-env"]["env"]["API_KEY"], "secret");
    }

    // -----------------------------------------------------------------------
    // build_cc_session_config: add_dirs population from mounts
    // -----------------------------------------------------------------------

    /// Helper: build a `ResolvedMount` for tests.
    fn test_mount(
        slug: &str,
        host_path: &str,
        container_path: Option<&str>,
        is_working_dir: bool,
    ) -> brenn_lib::config::ResolvedMount {
        brenn_lib::config::ResolvedMount {
            slug: slug.into(),
            host_path: PathBuf::from(host_path),
            container_path: container_path.map(PathBuf::from),
            access: brenn_lib::config::AccessLevel::ReadWrite,
            auto_pull: false,
            is_working_dir,
            primary: false,
        }
    }

    /// Helper: `ContainerSpawnConfig` with all the uninteresting defaults.
    fn test_container(
        host_wd: &str,
        container_wd: &str,
    ) -> brenn_lib::config::ContainerSpawnConfig {
        brenn_lib::config::ContainerSpawnConfig {
            image: "brenn-cc:latest".into(),
            home_dir: PathBuf::from("/host/home/test"),
            container_home: PathBuf::from("/home/user"),
            host_working_dir: PathBuf::from(host_wd),
            container_working_dir: PathBuf::from(container_wd),
            working_dir_is_repo: true,
            repo_mounts: vec![],
            extra_mounts: vec![],
            extra_args: vec![],
            tool_socket_selinux_context: None,
        }
    }

    /// The host tool socket directory every test spawn is handed.
    const TEST_TOOL_SOCKET_DIR: &str = "/run/user/1000/brenn-tool-sockets/test-conv-test";

    /// A containerized spawn mounts the socket directory read-only at
    /// `/run/brenn` and the binary on the container's `PATH`, and points
    /// `BRENN_TOOL_SOCKET` at the container-side socket.
    #[tokio::test]
    async fn a_container_spawn_carries_the_tool_socket_and_binary() {
        let mut app = minimal_test_app_config();
        app.container_spawn = Some(test_container("/host/repos/life", "/home/user/repos/life"));
        let cfg = run_build_cc_session_config(&app);
        let container = cfg.container.expect("containerized");
        assert!(
            container
                .extra_mounts
                .contains(&format!("{TEST_TOOL_SOCKET_DIR}:/run/brenn:ro,z")),
            "{:?}",
            container.extra_mounts,
        );
        assert!(
            container
                .extra_mounts
                .contains(&"/opt/brenn/brenn-tool:/usr/local/bin/brenn-tool:ro,z".to_string()),
            "{:?}",
            container.extra_mounts,
        );
        let env_pos = container
            .extra_args
            .iter()
            .position(|a| a == "BRENN_TOOL_SOCKET=/run/brenn/tool.sock")
            .expect("BRENN_TOOL_SOCKET is passed to the container");
        assert_eq!(container.extra_args[env_pos - 1], "-e");
        assert!(cfg.env_vars.is_empty());
        // The app's own spawn config, which hook containers clone, gains nothing.
        let own = app.container_spawn.as_ref().unwrap();
        assert!(own.extra_mounts.iter().all(|m| !m.contains("/run/brenn")));
        assert!(
            own.extra_args
                .iter()
                .all(|a| !a.contains("BRENN_TOOL_SOCKET"))
        );
    }

    /// A bare spawn gets the host socket path in its environment and no `PATH`
    /// of Brenn's composing.
    #[tokio::test]
    async fn a_bare_spawn_carries_the_host_socket_path_and_no_path() {
        let cfg = run_build_cc_session_config(&minimal_test_app_config());
        assert!(cfg.container.is_none());
        assert!(cfg.env_vars.contains(&(
            "BRENN_TOOL_SOCKET".to_string(),
            format!("{TEST_TOOL_SOCKET_DIR}/tool.sock"),
        )));
        assert!(cfg.env_vars.iter().all(|(k, _)| k != "PATH"));
    }

    /// The agent's `env` naming the socket variable is refused at resolve; one
    /// reaching the spawn anyway is a BUG.
    #[tokio::test]
    #[should_panic(expected = "BUG: env var key \"BRENN_TOOL_SOCKET\" is supplied twice")]
    async fn an_agent_env_naming_the_socket_variable_is_a_bug_at_spawn() {
        let mut app = minimal_test_app_config();
        app.env
            .insert("BRENN_TOOL_SOCKET".to_string(), "/elsewhere".to_string());
        run_build_cc_session_config(&app);
    }

    /// Host path of the noop MCP script in these tests; distinct from
    /// `CONTAINER_MCP_SCRIPT_PATH` so a test can tell which one a config used.
    const TEST_HOST_MCP_SCRIPT: &str = "/srv/brenn/noop_mcp.py";

    /// Helper: invoke `build_cc_session_config` with test-grade defaults.
    fn run_build_cc_session_config(app_config: &brenn_lib::config::AppConfig) -> CcSessionConfig {
        run_build_cc_session_config_with_tz(app_config, chrono_tz::UTC)
    }

    fn run_build_cc_session_config_with_profile(
        app_config: &brenn_lib::config::AppConfig,
        profile: &str,
        token: &str,
    ) -> CcSessionConfig {
        run_build_cc_session_config_with_credential(
            app_config,
            profile,
            brenn_lib::config::ClaudeCredential::OauthToken(brenn_lib::config::SecretString::new(
                token.to_string(),
            )),
        )
    }

    fn run_build_cc_session_config_with_key(
        app_config: &brenn_lib::config::AppConfig,
        profile: &str,
        key: &str,
    ) -> CcSessionConfig {
        run_build_cc_session_config_with_credential(
            app_config,
            profile,
            brenn_lib::config::ClaudeCredential::ApiKey {
                secret: brenn_lib::config::SecretString::new(key.to_string()),
                settings: brenn_lib::config::KeyProfileSettings {
                    budget_usd: None,
                    reset_tz: chrono_tz::UTC,
                    exhausted_markers: vec!["credit balance is too low".to_string()],
                },
            },
        )
    }

    fn run_build_cc_session_config_with_credential(
        app_config: &brenn_lib::config::AppConfig,
        profile: &str,
        credential: brenn_lib::config::ClaudeCredential,
    ) -> CcSessionConfig {
        run_build_cc_session_config_inner(
            app_config,
            chrono_tz::UTC,
            Some(brenn_cc_profile::ResolvedProfile {
                name: profile.to_string(),
                credential,
            }),
        )
    }

    /// Variant that takes an explicit `user_tz` for tests that assert
    /// `GRAF_USER_TZ` wiring.
    fn run_build_cc_session_config_with_tz(
        app_config: &brenn_lib::config::AppConfig,
        user_tz: chrono_tz::Tz,
    ) -> CcSessionConfig {
        run_build_cc_session_config_inner(app_config, user_tz, None)
    }

    fn run_build_cc_session_config_inner(
        app_config: &brenn_lib::config::AppConfig,
        user_tz: chrono_tz::Tz,
        cc_profile: Option<brenn_cc_profile::ResolvedProfile>,
    ) -> CcSessionConfig {
        run_build_cc_session_config_from(
            app_config,
            user_tz,
            cc_profile,
            SessionStart::begin(None, 7, None),
        )
    }

    fn run_build_cc_session_config_from(
        app_config: &brenn_lib::config::AppConfig,
        user_tz: chrono_tz::Tz,
        cc_profile: Option<brenn_cc_profile::ResolvedProfile>,
        session_start: SessionStart,
    ) -> CcSessionConfig {
        let dir = tempfile::tempdir().unwrap();
        let transcript =
            Arc::new(brenn_obs::transcript::TranscriptWriter::new(dir.path(), "test.log").unwrap());
        let (alert_dispatcher, _handle) = brenn_obs::alerting::noop_alert_dispatcher();
        build_cc_session_config(CcSpawnInputs {
            app_config,
            mcp_script_path: Path::new(TEST_HOST_MCP_SCRIPT),
            tool_socket_dir: Path::new(TEST_TOOL_SOCKET_DIR),
            tool_cli_path: Path::new("/opt/brenn/brenn-tool"),
            model: "sonnet".to_string(),
            container_name_suffix: "conv-test".to_string(),
            session_start,
            transcript,
            alert_dispatcher,
            user_tz,
            server_shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            cc_profile,
        })
    }

    /// The session must get a fresh per-session shutdown flag and the shared
    /// server flag separately.
    #[tokio::test]
    async fn build_cc_session_config_separates_session_and_server_flags() {
        let cfg = run_build_cc_session_config(&minimal_test_app_config());
        assert!(
            cfg.shutting_down.is_none(),
            "per-session flag must be created fresh by spawn()"
        );
        assert!(
            cfg.server_shutting_down.is_some(),
            "the process-wide flag must be passed through read-only"
        );
    }

    #[tokio::test]
    async fn build_cc_session_config_bare_uses_host_paths_for_add_dirs() {
        let mut app = minimal_test_app_config();
        app.mounts = vec![
            test_mount("life", "/repos/life", None, true),
            test_mount("docs", "/repos/docs", None, false),
        ];

        let cfg = run_build_cc_session_config(&app);

        // Bare app: add_dirs are host paths. Includes working-dir mount (by design).
        assert_eq!(
            cfg.add_dirs,
            vec![PathBuf::from("/repos/life"), PathBuf::from("/repos/docs")],
        );
    }

    #[tokio::test]
    async fn build_cc_session_config_containerized_uses_container_paths_for_add_dirs() {
        let mut app = minimal_test_app_config();
        app.mounts = vec![
            test_mount(
                "life",
                "/host/repos/life",
                Some("/home/user/repos/life"),
                true,
            ),
            test_mount(
                "docs",
                "/host/repos/docs",
                Some("/home/user/repos/docs"),
                false,
            ),
        ];
        app.container_spawn = Some(test_container("/host/repos/life", "/home/user/repos/life"));

        let cfg = run_build_cc_session_config(&app);

        // Containerized: add_dirs are container-side paths, not host paths.
        assert_eq!(
            cfg.add_dirs,
            vec![
                PathBuf::from("/home/user/repos/life"),
                PathBuf::from("/home/user/repos/docs"),
            ],
        );
    }

    #[tokio::test]
    async fn build_cc_session_config_no_mounts_empty_add_dirs() {
        let app = minimal_test_app_config();
        let cfg = run_build_cc_session_config(&app);
        assert!(cfg.add_dirs.is_empty());
    }

    // Note: `ResolvedMount::visible_path` has its own `#[should_panic]` test
    // in `brenn-lib` covering the "containerized app with missing
    // container_path" invariant, so we don't duplicate it here.

    /// The `command` and `args` of the noop MCP server in a rendered
    /// `CcSessionConfig`. Panics if missing — test helper.
    fn brenn_mcp_server(cfg: &CcSessionConfig) -> (String, Vec<String>) {
        let mcp_cfg = cfg.mcp_config.as_ref().expect("mcp_config must be set");
        let server = &mcp_cfg["mcpServers"][MCP_SERVER_NAME];
        let command = server["command"]
            .as_str()
            .expect("brenn MCP server command must be a string")
            .to_string();
        let args = server["args"]
            .as_array()
            .expect("brenn MCP server args must be an array")
            .iter()
            .map(|a| a.as_str().expect("args must be strings").to_string())
            .collect();
        (command, args)
    }

    /// Bare app: the stub runs on `python3` from the server's PATH, with the
    /// host script and the host-side state_dir path verbatim, with no
    /// PathMapper translation.
    #[tokio::test]
    async fn build_cc_session_config_bare_runs_mcp_stub_on_host_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let mut app = minimal_test_app_config();
        app.state_dir = tmp.path().to_path_buf();

        let cfg = run_build_cc_session_config(&app);

        assert_eq!(
            brenn_mcp_server(&cfg),
            (
                "python3".to_string(),
                vec![
                    TEST_HOST_MCP_SCRIPT.to_string(),
                    "--tools".to_string(),
                    app.virtual_tools_path().display().to_string(),
                ]
            ),
        );
    }

    /// Containerized app: the stub runs directly on `/usr/bin/python3` (never
    /// `uv run`, which would hold a lock on the agent's uv cache for the whole
    /// session), with the container-side script and the container-visible
    /// tools path (PathMapper::to_container applied to the host state_dir),
    /// because it runs inside the container and only sees container paths.
    #[tokio::test]
    async fn build_cc_session_config_containerized_runs_mcp_stub_on_container_python() {
        let host_home = PathBuf::from("/host/home/test");
        let container_home = PathBuf::from("/home/user");
        let mut app = minimal_test_app_config();
        // state_dir must sit under home_dir so the catch-all mapping covers it.
        app.state_dir = host_home.join(".config").join("brenn").join("test");
        app.path_mapper = PathMapper::container(vec![brenn_lib::config::PathMapping {
            host_root: host_home.clone(),
            container_root: container_home.clone(),
        }]);
        app.container_spawn = Some(test_container("/host/repos/wd", "/home/user/wd"));

        let cfg = run_build_cc_session_config(&app);

        assert_eq!(
            brenn_mcp_server(&cfg),
            (
                "/usr/bin/python3".to_string(),
                vec![
                    CONTAINER_MCP_SCRIPT_PATH.to_string(),
                    "--tools".to_string(),
                    "/home/user/.config/brenn/test/virtual-tools.json".to_string(),
                ]
            ),
        );
    }

    // -----------------------------------------------------------------------
    // GRAF_USER_TZ plumbing (graf-user-tz.md)
    // -----------------------------------------------------------------------

    /// Bare-app CC spawn puts `GRAF_USER_TZ=<spawn-tz>` into
    /// `env_vars` regardless of whether graf is enabled. (Integration
    /// env vars go directly to the subprocess env on bare apps.)
    #[tokio::test]
    async fn build_cc_session_config_bare_propagates_user_tz_to_env_vars() {
        let app = minimal_test_app_config();
        let cfg = run_build_cc_session_config_with_tz(&app, chrono_tz::America::New_York);

        let pair = cfg
            .env_vars
            .iter()
            .find(|(k, _)| k == "GRAF_USER_TZ")
            .expect("GRAF_USER_TZ must be set in CC env on bare spawn");
        assert_eq!(
            pair.1, "America/New_York",
            "GRAF_USER_TZ must match the spawn-tz argument",
        );
    }

    /// Containerized CC spawn threads `GRAF_USER_TZ` through as a
    /// podman `-e KEY=VAL` flag in `extra_args`, not through
    /// `env_vars` (which is empty for containerized apps).
    #[tokio::test]
    async fn build_cc_session_config_containerized_propagates_user_tz_as_podman_flag() {
        let host_home = PathBuf::from("/host/home/test");
        let container_home = PathBuf::from("/home/user");
        let mut app = minimal_test_app_config();
        app.state_dir = host_home.join(".config").join("brenn").join("test");
        app.path_mapper = PathMapper::container(vec![brenn_lib::config::PathMapping {
            host_root: host_home.clone(),
            container_root: container_home.clone(),
        }]);
        app.container_spawn = Some(test_container("/host/repos/wd", "/home/user/wd"));

        let cfg = run_build_cc_session_config_with_tz(&app, chrono_tz::Asia::Tokyo);

        // Containerized: env_vars must be empty; the var rides on extra_args.
        assert!(
            cfg.env_vars.is_empty(),
            "containerized spawn must not use env_vars: {:?}",
            cfg.env_vars,
        );
        let container = cfg
            .container
            .as_ref()
            .expect("containerized spawn must have container config");
        let flags = &container.extra_args;
        // Find `-e GRAF_USER_TZ=Asia/Tokyo` as an adjacent pair.
        let mut found = false;
        for i in 0..flags.len().saturating_sub(1) {
            if flags[i] == "-e" && flags[i + 1] == "GRAF_USER_TZ=Asia/Tokyo" {
                found = true;
                break;
            }
        }
        assert!(
            found,
            "expected `-e GRAF_USER_TZ=Asia/Tokyo` in podman extra_args: {flags:?}",
        );
    }

    // -----------------------------------------------------------------------
    // the agent's own `env`
    // -----------------------------------------------------------------------

    /// A bare spawn carries the agent's `env` in `env_vars`, beside the
    /// session timezone.
    #[tokio::test]
    async fn build_cc_session_config_bare_carries_agent_env_in_env_vars() {
        let mut app = minimal_test_app_config();
        app.env = std::collections::BTreeMap::from([(
            "LLM_URL".to_string(),
            "http://llm.example.com:8080".to_string(),
        )]);

        let cfg = run_build_cc_session_config(&app);

        assert!(
            cfg.env_vars.contains(&(
                "LLM_URL".to_string(),
                "http://llm.example.com:8080".to_string()
            )),
            "the agent's env must reach env_vars: {:?}",
            cfg.env_vars,
        );
        assert!(
            cfg.env_vars.iter().any(|(k, _)| k == "GRAF_USER_TZ"),
            "GRAF_USER_TZ must still be set: {:?}",
            cfg.env_vars,
        );
    }

    /// A containerized spawn carries the agent's `env` as podman `-e` flags
    /// and leaves `env_vars` empty.
    #[tokio::test]
    async fn build_cc_session_config_containerized_carries_agent_env_as_podman_flags() {
        let host_home = PathBuf::from("/host/home/test");
        let container_home = PathBuf::from("/home/user");
        let mut app = minimal_test_app_config();
        app.state_dir = host_home.join(".config").join("brenn").join("test");
        app.path_mapper = PathMapper::container(vec![brenn_lib::config::PathMapping {
            host_root: host_home.clone(),
            container_root: container_home.clone(),
        }]);
        app.container_spawn = Some(test_container("/host/repos/wd", "/home/user/wd"));
        app.env = std::collections::BTreeMap::from([(
            "LLM_URL".to_string(),
            "http://llm.example.com:8080".to_string(),
        )]);

        let cfg = run_build_cc_session_config(&app);

        assert!(
            cfg.env_vars.is_empty(),
            "containerized spawn must not use env_vars: {:?}",
            cfg.env_vars,
        );
        let flags = &cfg
            .container
            .as_ref()
            .expect("containerized spawn must have container config")
            .extra_args;
        let found = flags
            .windows(2)
            .any(|pair| pair[0] == "-e" && pair[1] == "LLM_URL=http://llm.example.com:8080");
        assert!(
            found,
            "expected `-e LLM_URL=http://llm.example.com:8080` in podman extra_args: {flags:?}",
        );
    }

    // -----------------------------------------------------------------------
    // write_virtual_tools_file
    // -----------------------------------------------------------------------

    #[test]
    fn write_virtual_tools_file_writes_to_state_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let mut app = minimal_test_app_config();
        app.state_dir = tmp.path().to_path_buf();

        let registry = brenn_tool_registry::ToolRegistry::new(vec![]);
        let path = write_virtual_tools_file(&app, &registry);

        // File path is state_dir/virtual-tools.json (no per-slug suffix —
        // the directory is already per-slug).
        assert_eq!(path, tmp.path().join("virtual-tools.json"));
        assert_eq!(path, app.virtual_tools_path());
        assert!(path.is_file(), "virtual tools file must exist after write");

        // Content parses as the expected JSON shape (array of tool defs with
        // the core virtual tools present).
        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let arr = json.as_array().expect("top-level JSON must be an array");
        let names: Vec<&str> = arr
            .iter()
            .filter_map(|t| t.get("name").and_then(|n| n.as_str()))
            .collect();
        assert!(
            names.contains(&"DisplayFile"),
            "core virtual tool DisplayFile must be present; got {names:?}",
        );
    }

    #[test]
    fn write_virtual_tools_file_projects_granted_registry_tool() {
        use std::collections::BTreeMap;

        use brenn_lib::tools::{AclClause, ResolvedToolGrant};

        let tmp = tempfile::tempdir().unwrap();
        let mut app = minimal_test_app_config();
        app.state_dir = tmp.path().to_path_buf();
        // Grant the app git-repo-pull so `registry_virtual_tools` projects it.
        app.policy_mut().tool_grants = BTreeMap::from([(
            "git-repo-pull".to_string(),
            ResolvedToolGrant {
                acl: vec![AclClause::new(BTreeMap::from([(
                    "repo".to_string(),
                    "brenn".to_string(),
                )]))],
                rate_limit: None,
            },
        )]);

        let registry = brenn_tool_registry::testutil::git_repo_pull_only();
        let path = write_virtual_tools_file(&app, &registry);

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let arr = json.as_array().expect("top-level JSON must be an array");
        let names: Vec<&str> = arr
            .iter()
            .filter_map(|t| t.get("name").and_then(|n| n.as_str()))
            .collect();
        assert!(
            names.contains(&"GitRepoPull"),
            "granted registry tool must project into virtual-tools.json; got {names:?}",
        );
    }

    /// A tool that accepts attachments is declared with the reserved
    /// `attachments` argument and the sentence saying so; one that does not
    /// is declared exactly as its descriptor states.
    #[test]
    fn only_an_accepting_tool_is_declared_with_the_attachments_argument() {
        use brenn_lib::tools::ResolvedToolGrant;
        use brenn_tool_registry::testutil::{ATTACHMENT_ECHO, AttachmentEchoTool};
        use brenn_tool_registry::{RegisteredTool, ToolRegistry};

        let pull = brenn_tool_registry::testutil::git_repo_pull_only();
        let (pull_schema, pull_description) = {
            let desc = pull.get("git-repo-pull").unwrap().descriptor();
            (desc.input_schema.clone(), desc.description)
        };
        let mut tools: Vec<RegisteredTool> = vec![RegisteredTool::Async(std::sync::Arc::new(
            AttachmentEchoTool::new(),
        ))];
        tools.push(pull.get("git-repo-pull").expect("the pull tool").clone());
        let registry = ToolRegistry::new(tools);
        let mut policy = brenn_lib::access::AppPolicy::default();
        for name in [ATTACHMENT_ECHO, "git-repo-pull"] {
            policy.tool_grants.insert(
                name.to_string(),
                ResolvedToolGrant {
                    acl: vec![],
                    rate_limit: None,
                },
            );
        }
        let declared = registry_virtual_tools(&policy, &registry);
        let echo = declared
            .iter()
            .find(|t| t.name == "AttachmentEcho")
            .expect("the echo is declared");
        assert_eq!(
            echo.input_schema,
            serde_json::json!({
                "type": "object",
                "properties": {
                    "attachments": {
                        "type": "object",
                        "description": ATTACHMENTS_ARGUMENT_DESCRIPTION,
                    },
                },
            })
        );
        assert_eq!(
            echo.description,
            format!("Echo the attachments handed to it.{ACCEPTS_ATTACHMENTS_SENTENCE}")
        );
        assert_eq!(
            brenn_envelope::tool_schema::check_input_schema(&echo.input_schema),
            Ok(())
        );

        let pull = declared
            .iter()
            .find(|t| t.name == "GitRepoPull")
            .expect("the pull is declared");
        assert_eq!(pull.input_schema, pull_schema);
        assert_eq!(pull.description, pull_description);
        assert!(
            brenn_lib::tool_input::validate_tool_input(
                "GitRepoPull",
                &pull.input_schema,
                &serde_json::json!({ "repos": [], "attachments": {} }),
            )
            .unwrap_err()
            .starts_with("unknown argument(s): [\"attachments\"]")
        );
    }

    /// The argument joins a schema's existing properties.
    #[test]
    fn the_attachments_argument_joins_existing_properties() {
        let schema = with_attachments_argument(
            "t",
            &serde_json::json!({
                "type": "object",
                "properties": { "q": { "type": "string" } },
                "required": ["q"],
            }),
        );
        assert_eq!(
            schema["properties"]["q"],
            serde_json::json!({ "type": "string" })
        );
        assert_eq!(schema["properties"]["attachments"]["type"], "object");
        assert_eq!(schema["required"], serde_json::json!(["q"]));
    }

    // -----------------------------------------------------------------------
    // compute_allowed_tools
    // -----------------------------------------------------------------------

    #[test]
    fn compute_allowed_tools_empty_disabled_returns_none() {
        assert!(compute_allowed_tools(&[]).is_none());
    }

    #[test]
    fn compute_allowed_tools_subtracts_disabled() {
        let disabled = vec!["Edit".to_string(), "Write".to_string()];
        let allowed = compute_allowed_tools(&disabled).unwrap();

        // Disabled tools should not be in the result.
        assert!(!allowed.contains(&"Edit".to_string()));
        assert!(!allowed.contains(&"Write".to_string()));

        // Other known tools should be present.
        assert!(allowed.contains(&"Read".to_string()));
        assert!(allowed.contains(&"Bash".to_string()));
        assert!(allowed.contains(&"Grep".to_string()));

        // Result should be CC_KNOWN_TOOLS minus the 2 disabled.
        assert_eq!(allowed.len(), brenn_lib::config::CC_KNOWN_TOOLS.len() - 2);
    }

    #[test]
    fn compute_allowed_tools_unknown_disabled_tool_ignored() {
        // A typo in disabled_tools shouldn't cause problems — it just
        // doesn't match anything in CC_KNOWN_TOOLS.
        let disabled = vec!["NonexistentTool".to_string()];
        let allowed = compute_allowed_tools(&disabled).unwrap();
        // All known tools still present (nothing subtracted).
        assert_eq!(allowed.len(), brenn_lib::config::CC_KNOWN_TOOLS.len());
    }

    // -----------------------------------------------------------------------
    // duplicate env var guard
    // -----------------------------------------------------------------------

    /// Test-only integration stub that always emits, and declares, a fixed
    /// env var key.
    struct ConstEnvIntegration {
        name: &'static str,
        key: &'static str,
        value: &'static str,
    }

    impl brenn_lib::integration::Integration for ConstEnvIntegration {
        fn name(&self) -> &str {
            self.name
        }

        fn env_var_names(&self) -> &[&'static str] {
            std::slice::from_ref(&self.key)
        }

        fn env_vars(&self, _app_config: &brenn_lib::config::AppConfig) -> Vec<(String, String)> {
            vec![(self.key.to_string(), self.value.to_string())]
        }
    }

    /// Test-only integration stub that emits a fixed env var key without
    /// declaring it.
    struct UndeclaredEnvIntegration {
        name: &'static str,
        key: &'static str,
        value: &'static str,
    }

    impl brenn_lib::integration::Integration for UndeclaredEnvIntegration {
        fn name(&self) -> &str {
            self.name
        }

        fn env_vars(&self, _app_config: &brenn_lib::config::AppConfig) -> Vec<(String, String)> {
            vec![(self.key.to_string(), self.value.to_string())]
        }
    }

    /// Test-only integration stub that contributes one virtual tool whose
    /// schema has no root `type`.
    struct UntypedSchemaIntegration;

    impl brenn_lib::integration::Integration for UntypedSchemaIntegration {
        fn name(&self) -> &str {
            "untyped"
        }

        fn virtual_tools(&self) -> Vec<brenn_lib::integration::VirtualToolDef> {
            vec![brenn_lib::integration::VirtualToolDef {
                input_schema: serde_json::json!({"properties": {}}),
                ..tool_def("Untyped")
            }]
        }
    }

    /// Every schema an agent is offered is held to the shape validation
    /// reads, whichever source contributed it.
    #[test]
    #[should_panic(
        expected = "BUG: agent \"test\" is offered virtual tool \"Untyped\" whose \
                               input_schema is not of the checked shape: the root has no \
                               `\"type\": \"object\"`"
    )]
    fn virtual_tools_panics_on_a_schema_of_the_wrong_shape() {
        let mut app = minimal_test_app_config();
        app.integrations.insert(
            "untyped".to_string(),
            std::sync::Arc::new(UntypedSchemaIntegration),
        );
        virtual_tools(&app, &brenn_tool_registry::ToolRegistry::new(vec![]));
    }

    /// An emitted key missing from `env_var_names` is one the resolve-time
    /// collision check could not see; the spawn refuses it as a BUG.
    #[tokio::test]
    #[should_panic(expected = "without declaring it in env_var_names")]
    async fn build_cc_session_config_panics_when_an_integration_emits_an_undeclared_env_key() {
        use std::sync::Arc;
        let mut app = minimal_test_app_config();
        app.integrations.insert(
            "alpha".to_string(),
            Arc::new(UndeclaredEnvIntegration {
                name: "alpha",
                key: "ROGUE_KEY",
                value: "rogue",
            }),
        );
        run_build_cc_session_config(&app);
    }

    /// Two integrations both emitting the same env key must panic before
    /// a silent last-write-wins clobber reaches the CC subprocess.
    #[tokio::test]
    #[should_panic(expected = "is supplied twice to the Claude Code process")]
    async fn build_cc_session_config_panics_on_duplicate_integration_env_key() {
        use std::sync::Arc;
        let mut app = minimal_test_app_config();
        app.integrations.insert(
            "alpha".to_string(),
            Arc::new(ConstEnvIntegration {
                name: "alpha",
                key: "MY_SHARED_KEY",
                value: "from-alpha",
            }),
        );
        app.integrations.insert(
            "beta".to_string(),
            Arc::new(ConstEnvIntegration {
                name: "beta",
                key: "MY_SHARED_KEY",
                value: "from-beta",
            }),
        );
        run_build_cc_session_config(&app);
    }

    /// An integration emitting a credential variable that outranks the token
    /// would silently bill a different account than the profile names.
    #[tokio::test]
    #[should_panic(expected = "could override the profile's credential")]
    async fn build_cc_session_config_panics_on_outranking_integration_env_key() {
        use std::sync::Arc;
        let mut app = minimal_test_app_config();
        app.integrations.insert(
            "alpha".to_string(),
            Arc::new(ConstEnvIntegration {
                name: "alpha",
                key: "ANTHROPIC_API_KEY",
                value: "sk-ant-api-whatever",
            }),
        );
        run_build_cc_session_config_with_profile(&app, "main", "sk-ant-oat-token");
    }

    /// An agent `env` key that repeats an integration's is refused at resolve
    /// time; a config that bypassed resolve still trips the spawn backstop.
    #[tokio::test]
    #[should_panic(expected = "is supplied twice to the Claude Code process")]
    async fn build_cc_session_config_panics_when_agent_env_repeats_an_integration_key() {
        use std::sync::Arc;
        let mut app = minimal_test_app_config();
        app.integrations.insert(
            "alpha".to_string(),
            Arc::new(ConstEnvIntegration {
                name: "alpha",
                key: "MY_KEY",
                value: "from-alpha",
            }),
        );
        app.env =
            std::collections::BTreeMap::from([("MY_KEY".to_string(), "from-env".to_string())]);
        run_build_cc_session_config(&app);
    }

    /// An agent `env` carrying an outranking credential on a profiled agent is
    /// refused at lowering; the spawn backstop covers it too.
    #[tokio::test]
    #[should_panic(expected = "could override the profile's credential")]
    async fn build_cc_session_config_panics_when_agent_env_outranks_the_profile() {
        let mut app = minimal_test_app_config();
        app.env = std::collections::BTreeMap::from([(
            "ANTHROPIC_API_KEY".to_string(),
            "sk-ant-api-whatever".to_string(),
        )]);
        run_build_cc_session_config_with_profile(&app, "main", "sk-ant-oat-token");
    }

    /// The same key on an app without profiles is the operator's business:
    /// nothing claims which account that app runs under.
    #[tokio::test]
    async fn build_cc_session_config_allows_outranking_env_key_without_a_profile() {
        use std::sync::Arc;
        let mut app = minimal_test_app_config();
        app.integrations.insert(
            "alpha".to_string(),
            Arc::new(ConstEnvIntegration {
                name: "alpha",
                key: "ANTHROPIC_API_KEY",
                value: "sk-ant-api-whatever",
            }),
        );
        let cfg = run_build_cc_session_config(&app);
        assert!(cfg.secret_env_vars.is_empty());
    }

    #[tokio::test]
    async fn build_cc_session_config_puts_the_profile_token_in_secret_env_vars() {
        let cfg = run_build_cc_session_config_with_profile(
            &minimal_test_app_config(),
            "main",
            "sk-ant-oat-token",
        );
        assert_eq!(cfg.secret_env_vars.len(), 1);
        assert_eq!(cfg.secret_env_vars[0].0, "CLAUDE_CODE_OAUTH_TOKEN");
        assert_eq!(cfg.secret_env_vars[0].1.expose(), "sk-ant-oat-token");
        assert!(
            !cfg.env_vars
                .iter()
                .any(|(k, _)| k == "CLAUDE_CODE_OAUTH_TOKEN"),
            "the token must not travel the plain env-var path, which podman renders as \
             `-e KEY=VALUE` on a world-readable command line"
        );
    }

    #[tokio::test]
    async fn build_cc_session_config_without_a_profile_carries_no_secret_env_vars() {
        let cfg = run_build_cc_session_config(&minimal_test_app_config());
        assert!(cfg.secret_env_vars.is_empty());
    }

    /// A containerized app's plain integration env vars still go on the podman
    /// command line; only the credential is kept off it.
    #[tokio::test]
    async fn build_cc_session_config_containerized_keeps_the_token_off_the_podman_args() {
        let mut app = minimal_test_app_config();
        app.container_spawn = Some(test_container("/host/wd", "/home/user/wd"));
        let cfg = run_build_cc_session_config_with_profile(&app, "main", "sk-ant-oat-token");
        let spawn = cfg.container.as_ref().expect("containerized");
        assert!(
            !spawn
                .extra_args
                .iter()
                .any(|a| a.contains("sk-ant-oat-token")),
            "no podman argument may carry the token bytes: {:?}",
            spawn.extra_args
        );
        assert_eq!(cfg.secret_env_vars.len(), 1);
    }

    /// A key profile hands Claude Code exactly its key, under the key's own
    /// variable, on the secret path and nowhere else.
    #[tokio::test]
    async fn build_cc_session_config_puts_the_profile_key_in_secret_env_vars() {
        let cfg = run_build_cc_session_config_with_key(
            &minimal_test_app_config(),
            "work-key",
            "sk-ant-api03-key",
        );
        assert_eq!(cfg.secret_env_vars.len(), 1);
        assert_eq!(cfg.secret_env_vars[0].0, "ANTHROPIC_API_KEY");
        assert_eq!(cfg.secret_env_vars[0].1.expose(), "sk-ant-api03-key");
        assert!(
            !cfg.env_vars
                .iter()
                .any(|(k, v)| k == "ANTHROPIC_API_KEY" || v.contains("sk-ant-api03-key")),
            "the key must not travel the plain env-var path"
        );
    }

    #[tokio::test]
    async fn build_cc_session_config_containerized_keeps_the_key_off_the_podman_args() {
        let mut app = minimal_test_app_config();
        app.container_spawn = Some(test_container("/host/wd", "/home/user/wd"));
        let cfg = run_build_cc_session_config_with_key(&app, "work-key", "sk-ant-api03-key");
        let spawn = cfg.container.as_ref().expect("containerized");
        assert!(
            !spawn
                .extra_args
                .iter()
                .any(|a| a.contains("sk-ant-api03-key")),
            "no podman argument may carry the key bytes: {:?}",
            spawn.extra_args
        );
        assert_eq!(cfg.secret_env_vars.len(), 1);
    }

    /// The guard is uniform across kinds: every one of the six credential
    /// variables is refused beside a key profile, `ANTHROPIC_API_KEY` itself
    /// included, so the agent's environment holds the profile's key and no
    /// other credential.
    #[test]
    fn every_credential_variable_panics_beside_a_key_profile() {
        for var in OUTRANKING_CREDENTIAL_VARS {
            let outcome = std::panic::catch_unwind(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(async {
                    let mut app = minimal_test_app_config();
                    app.env =
                        std::collections::BTreeMap::from([(var.to_string(), "x".to_string())]);
                    run_build_cc_session_config_with_key(&app, "work-key", "sk-ant-api03-key");
                });
            });
            let payload = outcome.expect_err(var);
            let message = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or_default();
            assert!(
                message.contains("could override the profile's credential"),
                "{var}: {message}"
            );
        }
    }

    fn containerized_test_app() -> brenn_lib::config::AppConfig {
        let mut app = minimal_test_app_config();
        app.container_spawn = Some(test_container("/host/wd", "/home/user/wd"));
        app
    }

    fn entrypoint_flags(cfg: &CcSessionConfig) -> Vec<String> {
        let spawn = cfg.container.as_ref().expect("containerized");
        spawn
            .extra_args
            .windows(2)
            .filter(|pair| pair[0] == "-e" && pair[1].starts_with("CLAUDE_CODE_ENTRYPOINT"))
            .map(|pair| pair[1].clone())
            .collect()
    }

    #[tokio::test]
    async fn a_bare_token_spawn_sets_the_brenn_entrypoint() {
        let cfg = run_build_cc_session_config_with_profile(
            &minimal_test_app_config(),
            "main",
            "sk-ant-oat-token",
        );
        assert!(
            cfg.env_vars
                .contains(&("CLAUDE_CODE_ENTRYPOINT".to_string(), "brenn".to_string())),
            "{:?}",
            cfg.env_vars,
        );
        assert!(cfg.unset_env_vars.is_empty());
    }

    #[tokio::test]
    async fn a_containerized_token_spawn_sets_the_brenn_entrypoint_as_a_podman_flag() {
        let cfg = run_build_cc_session_config_with_profile(
            &containerized_test_app(),
            "main",
            "sk-ant-oat-token",
        );
        assert_eq!(entrypoint_flags(&cfg), vec!["CLAUDE_CODE_ENTRYPOINT=brenn"]);
        assert!(cfg.env_vars.is_empty(), "{:?}", cfg.env_vars);
        assert!(cfg.unset_env_vars.is_empty());
    }

    #[tokio::test]
    async fn a_key_spawn_removes_the_entrypoint_in_either_mode() {
        let bare = run_build_cc_session_config_with_key(
            &minimal_test_app_config(),
            "work-key",
            "sk-ant-api03-key",
        );
        assert!(
            !bare
                .env_vars
                .iter()
                .any(|(k, _)| k == "CLAUDE_CODE_ENTRYPOINT"),
            "{:?}",
            bare.env_vars,
        );
        assert_eq!(bare.unset_env_vars, vec!["CLAUDE_CODE_ENTRYPOINT"]);

        let contained = run_build_cc_session_config_with_key(
            &containerized_test_app(),
            "work-key",
            "sk-ant-api03-key",
        );
        assert!(entrypoint_flags(&contained).is_empty());
        assert_eq!(contained.unset_env_vars, vec!["CLAUDE_CODE_ENTRYPOINT"]);
    }

    /// Without profiles Brenn cannot tell which kind of login the home holds,
    /// so the agent's own value passes through and nothing is removed.
    #[tokio::test]
    async fn an_unprofiled_spawn_passes_the_agents_entrypoint_through() {
        let mut app = minimal_test_app_config();
        app.env = std::collections::BTreeMap::from([(
            "CLAUDE_CODE_ENTRYPOINT".to_string(),
            "custom".to_string(),
        )]);
        let cfg = run_build_cc_session_config(&app);
        assert!(
            cfg.env_vars
                .contains(&("CLAUDE_CODE_ENTRYPOINT".to_string(), "custom".to_string())),
            "{:?}",
            cfg.env_vars,
        );
        assert!(cfg.unset_env_vars.is_empty());
    }

    #[tokio::test]
    #[should_panic(expected = "is set from the profile's kind")]
    async fn an_integration_emitting_the_entrypoint_beside_a_token_profile_is_a_bug() {
        let mut app = minimal_test_app_config();
        app.integrations.insert(
            "alpha".to_string(),
            Arc::new(ConstEnvIntegration {
                name: "alpha",
                key: "CLAUDE_CODE_ENTRYPOINT",
                value: "alpha",
            }),
        );
        run_build_cc_session_config_with_profile(&app, "main", "sk-ant-oat-token");
    }

    #[tokio::test]
    #[should_panic(expected = "is set from the profile's kind")]
    async fn an_integration_emitting_the_entrypoint_beside_a_key_profile_is_a_bug() {
        let mut app = minimal_test_app_config();
        app.integrations.insert(
            "alpha".to_string(),
            Arc::new(ConstEnvIntegration {
                name: "alpha",
                key: "CLAUDE_CODE_ENTRYPOINT",
                value: "alpha",
            }),
        );
        run_build_cc_session_config_with_key(&app, "work-key", "sk-ant-api03-key");
    }

    /// Refused at lowering; the spawn backstop catches a lowering regression.
    #[tokio::test]
    #[should_panic(expected = "is set from the profile's kind")]
    async fn an_agent_env_carrying_the_entrypoint_beside_a_profile_is_a_bug() {
        let mut app = minimal_test_app_config();
        app.env = std::collections::BTreeMap::from([(
            "CLAUDE_CODE_ENTRYPOINT".to_string(),
            "brenn".to_string(),
        )]);
        run_build_cc_session_config_with_profile(&app, "main", "sk-ant-oat-token");
    }

    /// A messenger whose read record holds one message for each of
    /// conversations 7 and 8, with the two message ids.
    fn messenger_with_reads() -> (Arc<brenn_messaging::Messenger>, uuid::Uuid, uuid::Uuid) {
        let messenger = brenn_messaging::testutils::empty_directory_messenger("brenn-test");
        let (mine, other) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        messenger.note_conversation_sent(7, mine, "brenn:src");
        messenger.note_conversation_sent(8, other, "brenn:src");
        (messenger, mine, other)
    }

    #[test]
    fn beginning_an_empty_context_clears_that_conversations_reads_only() {
        let (messenger, mine, other) = messenger_with_reads();
        let start = SessionStart::begin(Some(&*messenger), 7, None);
        assert!(!start.is_resume());
        assert!(!messenger.conversation_has_read(7, mine));
        assert!(messenger.conversation_has_read(8, other));
    }

    #[test]
    fn beginning_a_resume_keeps_the_reads() {
        let (messenger, mine, other) = messenger_with_reads();
        let start = SessionStart::begin(Some(&*messenger), 7, Some("sess-1".to_string()));
        assert!(start.is_resume());
        assert!(messenger.conversation_has_read(7, mine));
        assert!(messenger.conversation_has_read(8, other));
    }

    #[test]
    fn beginning_without_a_messenger_only_decides_the_context() {
        assert!(!SessionStart::begin(None, 7, None).is_resume());
        assert!(SessionStart::begin(None, 7, Some("sess-1".to_string())).is_resume());
    }

    #[tokio::test]
    async fn the_config_carries_the_begun_session_id() {
        let app = minimal_test_app_config();
        let resumed = run_build_cc_session_config_from(
            &app,
            chrono_tz::UTC,
            None,
            SessionStart::begin(None, 7, Some("sess-1".to_string())),
        );
        assert_eq!(resumed.resume_session_id.as_deref(), Some("sess-1"));
        let fresh = run_build_cc_session_config_from(
            &app,
            chrono_tz::UTC,
            None,
            SessionStart::begin(None, 7, None),
        );
        assert_eq!(fresh.resume_session_id, None);
    }
}
