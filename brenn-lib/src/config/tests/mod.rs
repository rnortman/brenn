use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use crate::config::*;

/// Every field of a struct, as strings, with a compile-time proof the list is
/// complete: the never-called function destructures with no `..`, and the same
/// identifiers produce the strings, so a rename cannot pass silently either.
///
/// Declared before the parity-gate modules because `macro_rules!` scoping is
/// declaration-order.
macro_rules! field_names {
    ($ty:ident { $($field:ident),+ $(,)? }) => {{
        #[allow(dead_code)]
        fn exhaustive(v: $ty) {
            let $ty { $($field),+ } = v;
            $(let _ = $field;)+
        }
        [$(stringify!($field)),+]
    }};
}

mod access_mount;
mod acl_family_parity;
mod alerting;
mod app_parse;
mod attachment;
mod config_files;
mod container;
mod context_handoff;
mod dsl_fetch_bytes;
mod dsl_key_parity;
mod dsl_lower;
mod dsl_non_text;
mod dsl_tail_parity;
mod events;
mod integrations;
mod invariants;
mod load_config;
mod mcp_servers;
mod mounts;
mod path_mapper;
mod podman_args;
mod primary;
mod repo_mount;
mod resolve;
mod resolve_apps;
mod resolved_config;
mod server;
mod webhook;

// -----------------------------------------------------------------------
// Shared test helpers
// -----------------------------------------------------------------------

/// Return a validated `PathBuf` suitable as the `runtime_dir` argument to
/// `validate_and_resolve` for tests that include at least one bare app.
///
/// Creates a 0700-owned tempdir exactly once per test binary invocation (via
/// `OnceLock`) and validates it through `crate::runtime_dir::validate_runtime_dir`
/// so the returned value is the same kind of validated path that production
/// `resolve_validated_xdg_runtime_dir` would produce. The `TempDir` is leaked
/// so the path remains alive for the full binary lifetime.
///
/// No environment variable is read or written. Tests call this once, borrow
/// the path as `Some(&validated)`, and pass that into `validate_and_resolve`.
pub(super) fn test_runtime_dir() -> &'static PathBuf {
    crate::runtime_dir::test_runtime_dir_once()
}

/// A `ServerConfig` carrying the `public_url` every config must set.
///
/// `validate_and_resolve` refuses a config without one before it reaches
/// anything else, so a test that means to exercise some *other* validation has
/// to satisfy this one first.
#[allow(dead_code)]
pub(super) fn test_server_config() -> ServerConfig {
    ServerConfig {
        public_url: Some("https://brenn.example.com".to_string()),
        ..Default::default()
    }
}

#[allow(dead_code)]
fn raw_with_token_thresholds(
    dir: &std::path::Path,
    reminder_tokens: Option<u64>,
    soft_tokens: Option<u64>,
    red_tokens: Option<u64>,
    hard_tokens: Option<u64>,
) -> AppConfigRaw {
    AppConfigRaw {
        slug: "pa".to_string(),
        working_dir: Some(dir.to_path_buf()),
        singleton: true,
        compact_reminder_tokens: reminder_tokens,
        compact_soft_tokens: soft_tokens,
        compact_red_tokens: red_tokens,
        compact_hard_tokens: hard_tokens,
        ..Default::default()
    }
}

/// Build a minimal `AppConfig` for `messaging_send_budget` tests.
#[allow(dead_code)]
fn minimal_app_config_for_budget_test(
    messaging: Option<crate::messaging::config::ResolvedMessagingConfig>,
    global_default: u32,
) -> AppConfig {
    AppConfig {
        slug: "test".to_string(),
        name: "test".to_string(),
        description: String::new(),
        icon: String::new(),
        working_dir: PathBuf::from("/tmp"),
        model: "sonnet".to_string(),
        models: None,
        single_instance: false,
        singleton: false,
        persistent: false,
        idle_timeout: None,
        compaction: None,
        idle_hook_secs: 0,
        allowed_users: vec![],
        disabled_tools: vec![],
        mcp_servers: HashMap::new(),
        multiuser: false,
        prefix_username: false,
        prefix_timestamp: false,
        prefix_device: true,
        path_mapper: PathMapper::Identity,
        container_spawn: None,
        start_hooks: StartHooksConfig::default(),
        post_pull_hooks: PostPullHooksConfig::default(),
        startup_hooks: StartupHooksConfig::default(),
        cc_extra_args: vec![],
        env: BTreeMap::new(),
        claude_profiles: None,
        conversation_epoch: None,
        context_handoff: None,
        approval_rules: vec![],
        attachment_targets: vec![],
        integrations: HashMap::new(),
        mounts: vec![],
        history_replay_limit: 2000,
        frontmatter: FrontmatterRenderConfig::default(),
        state_dir: PathBuf::from("/tmp/.brenn/test-state"),
        tool_socket_root: PathBuf::from("/tmp/.brenn/brenn-tool-sockets"),
        messaging,
        messaging_default_send_budget: global_default,
        policy: std::sync::Arc::new(crate::access::AppPolicy::default()),
        pwa_push: None,
        webhook_subscriptions: vec![],
        chat_harness_policy: std::sync::Arc::new(crate::access::AppPolicy::default()),
    }
}

#[allow(dead_code)]
fn app_raw_with_targets(dir: &std::path::Path, targets: Vec<AttachmentTargetRaw>) -> AppConfigRaw {
    AppConfigRaw {
        slug: "test".to_string(),
        working_dir: Some(dir.to_path_buf()),
        attachment_targets: targets,
        ..Default::default()
    }
}

#[allow(dead_code)]
fn make_import_target(name: &str) -> AttachmentTargetRaw {
    AttachmentTargetRaw {
        name: name.to_string(),
        label: "Test target".to_string(),
        accept: vec![".ofx".to_string()],
        multi: false,
        handler: AttachmentHandlerConfig::Command {
            program: "echo".to_string(),
            args: vec!["{ofx}".to_string()],
            file_roles: HashMap::from([("ofx".to_string(), vec![".ofx".to_string()])]),
            timeout_secs: 60,
            cc_instructions: None,
        },
    }
}

#[allow(dead_code)]
fn mount_test_config(
    dir: &std::path::Path,
    repos: Vec<RepoDeclRaw>,
    mounts: Vec<MountConfigRaw>,
    working_dir: Option<PathBuf>,
    container_working_dir: Option<PathBuf>,
) -> BrennConfig {
    BrennConfig {
        server: test_server_config(),
        repo_sync: repo_sync_at(dir),
        repos,
        apps: vec![AppConfigRaw {
            slug: "test".to_string(),
            working_dir,
            container_working_dir,
            mounts,
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[allow(dead_code)]
fn two_app_mount_config(
    dir: &std::path::Path,
    repos: Vec<RepoDeclRaw>,
    app_a_mounts: Vec<MountConfigRaw>,
    app_b_mounts: Vec<MountConfigRaw>,
) -> BrennConfig {
    let app_a_dir = dir.join("app-a");
    let app_b_dir = dir.join("app-b");
    std::fs::create_dir_all(&app_a_dir).unwrap();
    std::fs::create_dir_all(&app_b_dir).unwrap();
    let make_app = |slug: &str, wd: PathBuf, mounts: Vec<MountConfigRaw>| AppConfigRaw {
        slug: slug.to_string(),
        working_dir: Some(wd),
        mounts,
        ..Default::default()
    };
    BrennConfig {
        server: test_server_config(),
        repo_sync: repo_sync_at(dir),
        repos,
        apps: vec![
            make_app("app-a", app_a_dir, app_a_mounts),
            make_app("app-b", app_b_dir, app_b_mounts),
        ],
        ..Default::default()
    }
}

#[allow(dead_code)]
fn write_secret(dir: &Path, name: &str, contents: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, contents).unwrap();
    path
}
