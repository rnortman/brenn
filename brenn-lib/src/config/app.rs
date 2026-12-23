use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::integration::Integration;

use super::attachment::{AttachmentTarget, AttachmentTargetRaw};
use super::claude_profile::AppClaudeProfiles;
use super::container::ContainerSpawnConfig;
use super::context_handoff::{ContextHandoff, ContextHandoffRaw};
use super::frontmatter::FrontmatterRenderConfig;
use super::hooks::{PostPullHooksConfig, StartHooksConfig, StartupHooksConfig};
use super::mcp::McpServerConfig;
use super::path_mapper::PathMapper;
use super::repo::{MountConfigRaw, ResolvedMount};

/// Raw per-app config, one per `agent` instantiation.
/// Validated and resolved into `AppConfig` by `validate_and_resolve`.
#[derive(Clone, Debug, PartialEq)]
pub struct AppConfigRaw {
    /// URL-safe identifier (e.g. "pfin"). Must match `[a-z0-9][a-z0-9-]*`.
    pub slug: String,
    /// Human-readable display name. Defaults to slug if omitted.
    pub name: Option<String>,
    /// Short description shown on the app selector landing page.
    pub description: Option<String>,
    /// Icon shown on the app selector card (emoji or short string).
    pub icon: Option<String>,
    /// CC subprocess working directory / repo root (host path).
    /// Optional when a mount has `working_dir = true`.
    pub working_dir: Option<PathBuf>,
    /// CC model override. If omitted, uses `claude_defaults.model`.
    pub model: Option<String>,
    /// Allow-list of CC model aliases offered/accepted for this app.
    /// `None` = unrestricted. A one-element list locks the picker.
    pub models: Option<Vec<String>>,
    /// Enforce at most one active CC session for this app (globally).
    pub single_instance: bool,
    /// Singleton mode: one conversation per user, no conversation list.
    /// Mutually exclusive with `multiuser`.
    pub singleton: bool,
    /// Persistent mode: CC survives browser tab closes and shuts down
    /// after an idle timeout instead of immediately.
    pub persistent: bool,
    /// Idle timeout in seconds before killing CC when no subscribers are
    /// connected. Only meaningful when `persistent = true`. Default: 1800 (30 min).
    pub idle_timeout_secs: Option<u64>,
    /// Context usage percentage for the LLM nudge reminder. Default: 60.
    /// Setting any `compact_*` attribute switches compaction on, or handoffs
    /// with `context_handoff`.
    pub compact_reminder_pct: Option<u8>,
    /// Context usage percentage to trigger soft compaction (idle + high context).
    /// Default: 75.
    pub compact_soft_pct: Option<u8>,
    /// Context usage percentage for the UI red indicator.
    /// Default: 80.
    pub compact_red_pct: Option<u8>,
    /// Context usage percentage to trigger hard (immediate) compaction.
    /// Default: 95.
    pub compact_hard_pct: Option<u8>,
    /// Absolute context-token threshold for the LLM nudge reminder. Optional
    /// alternative to `compact_reminder_pct`; whichever fires first wins.
    /// No cross-validation against the percentage threshold — the validator
    /// does not know the model's `max_tokens`, so the deployer is responsible
    /// for setting sensible values for both knobs.
    pub compact_reminder_tokens: Option<u64>,
    /// Absolute context-token threshold for soft compaction (idle + high
    /// context). Optional alternative to `compact_soft_pct`; whichever fires
    /// first wins.
    pub compact_soft_tokens: Option<u64>,
    /// Absolute context-token threshold for the UI red indicator. Optional
    /// alternative to `compact_red_pct`; whichever fires first wins.
    pub compact_red_tokens: Option<u64>,
    /// Absolute context-token threshold for hard (immediate) compaction.
    /// Optional alternative to `compact_hard_pct`; whichever fires first
    /// wins.
    pub compact_hard_tokens: Option<u64>,
    /// Minimum idle seconds before soft compaction triggers.
    /// Default: 270 (4m30s) — kept just under the 5-minute prompt-cache TTL
    /// so soft compaction fires before the cache window closes.
    pub compact_idle_secs: Option<u64>,
    /// Idle hook timer in seconds: idle hooks fire when both CC and the UI
    /// have been quiet for at least this long. `0` disables idle hooks.
    /// Default: 2700 (45 min).
    pub idle_hook_secs: Option<u64>,
    /// Usernames with access. Empty = all users have access.
    pub allowed_users: Vec<String>,
    /// CC built-in tools to disable (blacklist).
    pub disabled_tools: Vec<String>,
    /// Additional MCP servers for this app (merged with the base Brenn MCP server).
    pub mcp_servers: HashMap<String, McpServerConfig>,
    /// Enable multiuser mode: shared conversations, cross-user participation.
    pub multiuser: bool,
    /// Prepend `[username ...]` to messages sent to CC. Defaults to `multiuser` value.
    ///
    /// Governs the legacy websocket door, and whether the chat that a new session
    /// of an agent with `context_handoff` is given names who typed each message.
    /// Input arriving over the bus always carries the publishing participant's
    /// id — which peer is speaking is not optional context on a channel several
    /// peers can drive.
    pub prefix_username: Option<bool>,
    /// Prepend timestamp (with timezone) to messages sent to CC. Defaults to `multiuser` value.
    ///
    /// Governs the legacy websocket door only. Input arriving over the bus
    /// always carries a UTC timestamp: a bus peer has no timezone to render in.
    pub prefix_timestamp: Option<bool>,
    /// Prepend device slug to messages sent to CC. Defaults to `true`.
    ///
    /// Governs the legacy websocket door only. A bus peer has no device, so
    /// bus-originated input never carries a device prefix whatever this says.
    pub prefix_device: Option<bool>,
    /// Name of a `container` declaration. If absent, CC runs as a bare process.
    pub container: Option<String>,
    /// CC's working directory inside the container. Optional — derived from
    /// convention when working dir comes from a repo mount.
    pub container_working_dir: Option<PathBuf>,
    /// Custom scripts to run before CC spawns on new conversations.
    pub start_hooks: Option<StartHooksConfig>,
    /// Hook scripts that run after a successful repo pull advances HEAD.
    pub post_pull_hooks: Option<PostPullHooksConfig>,
    /// Hook scripts that run once at server startup after all startup pulls succeed.
    pub startup_hooks: Option<StartupHooksConfig>,
    /// Extra CLI arguments passed verbatim to the `claude` command.
    pub cc_extra_args: Vec<String>,
    /// Extra environment for the `claude` process, applied over what it
    /// would otherwise have. Ordered so the podman argv and the reload
    /// comparison are deterministic. Plaintext, per-agent, not for secrets.
    pub env: BTreeMap<String, String>,
    /// Which Claude accounts this app may run under, and where its goal comes
    /// from. `None` for an app that declares no profiles.
    pub claude_profiles: Option<AppClaudeProfiles>,
    /// Canonical address of the channel whose latest message is this singleton
    /// agent's conversation epoch. `None` for an agent that names none.
    pub conversation_epoch: Option<String>,
    /// How this agent's context facts are kept. `None` for an agent without the
    /// block, which has none.
    pub context_handoff: Option<ContextHandoffRaw>,
    /// Static auto-approval rules (pattern-based). Checked before DB rules.
    pub approval_rules: Vec<brenn_approval_rules::ApprovalRuleConfig>,
    /// App-defined attachment targets (e.g. "Import bank export").
    pub attachment_targets: Vec<AttachmentTargetRaw>,
    /// Integrations to enable for this app (by name, using global defaults).
    pub integrations: Vec<String>,
    /// Per-app integration config overrides. Keys are integration names;
    /// values override/extend the global `integration` declaration of that name.
    /// Listing a name here implicitly enables it (no need to also list in
    /// `integrations`).
    pub integration_config: HashMap<String, toml::Value>,
    /// Repo mounts for this app. Each mount references a top-level `repo`
    /// declaration by slug, with optional access level and working-dir designation.
    pub mounts: Vec<MountConfigRaw>,
    /// Extra bind mounts injected only into this app's container, in
    /// addition to the container-level `extra_mounts`. Same
    /// `host:container[:opts]` format. Only valid for containerized apps;
    /// validation panics if a bare app sets it. Same path-translation
    /// caveat as the container-level field: host paths inside these
    /// mounts are opaque to brenn's `PathMapper`.
    pub extra_mounts: Vec<String>,
    /// Maximum number of messages to replay at full fidelity on connect.
    /// History beyond this limit is available via simplified backward pagination.
    /// Default: 2000.
    pub history_replay_limit: Option<usize>,
    /// Optional per-app rendering rules for YAML frontmatter blocks at
    /// the top of markdown files. See `FrontmatterRenderConfig`.
    pub frontmatter: FrontmatterRenderConfig,
    /// Messaging participation. Absent → app cannot publish or subscribe.
    /// See `crate::messaging::config::MessagingConfigRaw`.
    pub messaging: Option<crate::messaging::config::MessagingConfigRaw>,
    /// PWA push participation. Absent or `enabled = false` → app cannot
    /// publish push notifications and clients must not register subscriptions.
    /// See `crate::pwa_push::config::AppPwaPushBlock`.
    pub pwa_push: Option<crate::pwa_push::config::AppPwaPushBlock>,
    /// Webhook subscriptions for this app. Each entry references a `webhook`
    /// declaration by slug.
    /// See `crate::webhook::config::AppWebhookSubscriptionRaw`.
    pub webhook_subscriptions: Vec<crate::webhook::config::AppWebhookSubscriptionRaw>,
    /// Layer-1 capability grants for this app (deny-by-default). Absent ⇒ no
    /// grants. Resolved into the app's `AppPolicy` by
    /// `resolve_access_policies` in `config/resolve.rs`.
    ///
    /// The legacy implicit-capability *authorization booleans*
    /// (`messaging.enabled`, `pwa_push.enabled`) were removed. No vocabulary
    /// admits either word, so a stale config naming one is refused at that word,
    /// forcing the operator to migrate to this explicit `grants` surface (tests
    /// in `config/tests/app_parse.rs`). An agent that states neither `grants`
    /// nor `acl` is deny-everything.
    pub grants: Vec<brenn_envelope::grants::AppCapability>,
    /// Layer-2 ACLs, from the agent's `acl` statements. Absent ⇒ all matcher lists empty.
    /// Resolved into the app's `AppPolicy` by `resolve_access_policies` in
    /// `config/resolve.rs`.
    pub acl: crate::access::raw::AppAclRaw,
    /// Tool grants for this app. Each authorizes
    /// addressing a registry tool, optionally narrowed by an `acl` and throttled
    /// by `rate_limit`. Absent ⇒ no explicit grants (an app with git mounts still
    /// earns an implicit `git-repo-pull` grant during resolution). Resolved into
    /// the app's `AppPolicy::tool_grants` by the `resolve_access_policies` phase.
    pub tool_grants: Vec<crate::tools::config::ToolGrantRaw>,
}

impl AppConfigRaw {
    pub(super) fn has_compact_settings(&self) -> bool {
        self.compact_reminder_pct.is_some()
            || self.compact_soft_pct.is_some()
            || self.compact_red_pct.is_some()
            || self.compact_hard_pct.is_some()
            || self.compact_reminder_tokens.is_some()
            || self.compact_soft_tokens.is_some()
            || self.compact_red_tokens.is_some()
            || self.compact_hard_tokens.is_some()
            || self.compact_idle_secs.is_some()
    }
}

/// Resolved per-app configuration with defaults applied.
#[derive(Clone)]
pub struct AppConfig {
    pub slug: String,
    pub name: String,
    /// Short description shown on the app selector landing page.
    pub description: String,
    /// Icon shown on the app selector card (emoji or short string).
    pub icon: String,
    /// Host-side working directory. Chat attachments are stored under its
    /// `attachments/` subdirectory ([`AppConfig::attachments_dir`]); secret
    /// attachments are not (see [`AppConfig::secrets_dir`]).
    pub working_dir: PathBuf,
    pub model: String,
    /// Allow-list of CC model aliases offered/accepted for this app.
    /// `None` = unrestricted. A one-element list locks the picker.
    /// Validated non-empty, duplicate-free, and containing `model`.
    pub models: Option<Vec<String>>,
    pub single_instance: bool,
    /// Singleton mode: one conversation per user, no conversation list.
    pub singleton: bool,
    /// Persistent mode: CC survives browser tab closes and shuts down
    /// after an idle timeout instead of immediately.
    pub persistent: bool,
    /// Idle timeout for persistent apps. `None` when `persistent` is false.
    /// Default: 30 minutes when `persistent` is true and no override given.
    pub idle_timeout: Option<std::time::Duration>,
    /// When conversations are compacted or handed off. `None` without any
    /// `compact_*` setting.
    pub compaction: Option<CompactionConfig>,
    /// Idle hook delay in seconds. `0` = disabled (no idle hooks fire).
    /// See `IdleHook` in `brenn/src/idle_hooks.rs` for the full lifecycle.
    pub idle_hook_secs: u64,
    pub allowed_users: Vec<String>,
    pub disabled_tools: Vec<String>,
    pub mcp_servers: HashMap<String, McpServerConfig>,
    /// Multiuser mode: conversations default to shared, cross-user participation allowed.
    pub multiuser: bool,
    /// Prepend `[username ...]` to messages sent to CC.
    ///
    /// Read by the legacy websocket door, and for the chat that a new session of
    /// an agent with `context_handoff` is given. Bus-originated commands are
    /// prefixed with the publishing participant's id and a UTC timestamp
    /// regardless of this flag and the next two, and never with a device.
    pub prefix_username: bool,
    /// Prepend timestamp (with timezone) to messages sent to CC.
    ///
    /// Read by the legacy websocket door only; on bus-originated commands see
    /// `prefix_username`.
    pub prefix_timestamp: bool,
    /// Prepend device slug to messages sent to CC. Default: true.
    ///
    /// Read by the legacy websocket door only; on bus-originated commands see
    /// `prefix_username`.
    pub prefix_device: bool,
    /// Path mapper for translating between host and CC-visible paths.
    pub path_mapper: PathMapper,
    /// Container spawn config. None for bare-process apps.
    pub container_spawn: Option<ContainerSpawnConfig>,
    /// Start hooks to run before CC spawns on new conversations.
    pub start_hooks: StartHooksConfig,
    /// Hook scripts that run after a successful repo pull advances HEAD.
    pub post_pull_hooks: PostPullHooksConfig,
    /// Hook scripts that run once at server startup after all startup pulls succeed.
    pub startup_hooks: StartupHooksConfig,
    /// Extra CLI arguments passed verbatim to the `claude` command.
    pub cc_extra_args: Vec<String>,
    /// Extra environment for the `claude` process, applied over what it
    /// would otherwise have. Ordered so the podman argv and the reload
    /// comparison are deterministic. Plaintext, per-agent, not for secrets: in
    /// container mode the values are on the host's world-readable podman
    /// command line, exactly as integration env vars and `mcp_server` `env`
    /// are; in bare mode they override inherited server-environment keys and
    /// cannot unset one.
    pub env: BTreeMap<String, String>,
    /// Which Claude accounts this app may run under, and where its goal comes
    /// from. `None` for an app that declares no profiles: it gets no token at
    /// spawn and authenticates with whatever `/login` left in its home.
    pub claude_profiles: Option<AppClaudeProfiles>,
    /// Canonical address of this singleton agent's conversation-epoch channel:
    /// a declared, durable, `retain_depth = 1` channel whose latest message is
    /// the epoch the agent's current conversation must carry. `None` for an agent
    /// that names none. Read at boot only.
    pub conversation_epoch: Option<String>,
    /// How this agent's context facts are kept. `None` for an agent without the
    /// block, which has none.
    pub context_handoff: Option<ContextHandoff>,
    /// Static auto-approval rules from the config document.
    pub approval_rules: Vec<brenn_approval_rules::ApprovalRuleConfig>,
    /// App-defined attachment targets.
    pub attachment_targets: Vec<AttachmentTarget>,
    /// Enabled integrations for this app, keyed by integration name.
    pub integrations: HashMap<String, Arc<dyn Integration>>,
    /// Resolved repo mounts for this app, for auto-pull, LLM tools, and
    /// container bind mount generation.
    pub mounts: Vec<ResolvedMount>,
    /// Maximum number of messages to replay at full fidelity on connect.
    /// History beyond this limit is available via simplified backward pagination.
    pub history_replay_limit: usize,
    /// Per-app rendering rules for YAML frontmatter blocks at the top
    /// of markdown files (DisplayFile / `/file/` route). See
    /// `FrontmatterRenderConfig`.
    pub frontmatter: FrontmatterRenderConfig,
    /// Host-side per-app runtime state directory.
    ///
    /// Writes here are per-app and, for containerized apps, automatically
    /// visible inside the container via the existing `home_dir → container_home`
    /// mount — no new bind mounts required.
    ///
    /// **Containerized apps**: `<container_spawn.home_dir>/.config/brenn/<slug>/`
    /// (the CC-visible path resolves via `path_mapper.to_container`).
    ///
    /// **Bare apps**: `$XDG_RUNTIME_DIR/brenn/<slug>/` (per-uid, pruned at
    /// logout by systemd).
    ///
    /// **Invariant: must not be trusted to be empty.** Across restarts (bare: same
    /// uid restart reuses the dir; containerized: home_dir persists) a prior
    /// process may have left files here. All writers must overwrite unconditionally
    /// or namespace their filenames; no writer may assume emptiness.
    ///
    /// Created unconditionally at config-resolve time; panics on failure (Brenn
    /// robustness principle: startup FS failure is a config/permission bug, not
    /// transient).
    ///
    /// Its `secrets/` subdirectory ([`AppConfig::secrets_dir`]) receives chat
    /// attachments flagged secret: outside every repo mount, 0700, one 0600
    /// file per upload.
    pub state_dir: PathBuf,
    /// Root of the per-conversation tool socket directories:
    /// `$XDG_RUNTIME_DIR/brenn-tool-sockets`. A sibling of the per-slug
    /// `$XDG_RUNTIME_DIR/brenn/` namespace, so no slug can name it. The same
    /// path on every app; each conversation's socket lives in
    /// `<root>/<slug>-conv<id>/`.
    pub tool_socket_root: PathBuf,
    /// Resolved per-app messaging config. `None` when the app states no
    /// subscriptions and no send budget. See
    /// `crate::messaging::config::ResolvedMessagingConfig`.
    pub messaging: Option<crate::messaging::config::ResolvedMessagingConfig>,
    /// Resolved global `default_send_budget`. Stamped on every `AppConfig`
    /// regardless of whether the app participates in messaging — needed by
    /// `messaging_send_budget()` so apps with no messaging config of their own
    /// still see the operator's configured default.
    pub messaging_default_send_budget: u32,
    /// Per-app pwa_push config block. `None` when the app states no pwa_push
    /// settings. See `crate::pwa_push::config::AppPwaPushBlock`.
    pub pwa_push: Option<crate::pwa_push::config::AppPwaPushBlock>,
    /// Resolved webhook subscriptions for this app. Empty vec when the app
    /// subscribes to no webhook endpoint.
    pub webhook_subscriptions: Vec<crate::webhook::config::ResolvedWebhookSubscription>,
    /// Resolved access-control policy (grants + ACLs) for this app. Built from
    /// the operator's explicit `grant`/`acl` statements. `Default` (empty,
    /// deny-everything) until populated by the access-policy resolution phase.
    /// See `crate::access::AppPolicy`.
    pub policy: std::sync::Arc<crate::access::AppPolicy>,
    /// Authority for the server-side chat harness of this app's conversations:
    /// the adapter that publishes a conversation's record and token stream and
    /// reads its command channel.
    ///
    /// **Derived, never authored.** Built by `LlmChatConfig::harness_policy`;
    /// no operator config contributes to it and nothing merges it into `policy`,
    /// so the app's own LLM, which acts under `policy`, gains nothing from it.
    ///
    /// `Default` (empty, deny-everything) until the access-policy resolution
    /// phase stamps it.
    pub chat_harness_policy: std::sync::Arc<crate::access::AppPolicy>,
}

/// The fields of an [`AppConfig`] that decide what the agent is allowed to do,
/// borrowed for comparison.
///
/// Two agents with equal `AppAuthority`s are the same agent as far as every
/// bus gate is concerned: the publish ladder, the delivery and query gates,
/// the listing filter, dynamic subscribe, MQTT ingress, automation fire and
/// PWA push all decide from these fields and nothing else. What is *not* here
/// is per-call display settings and everything a Claude Code process is
/// spawned with; those move an agent for other reasons and are compared
/// elsewhere.
#[derive(Debug, PartialEq, Eq)]
pub struct AppAuthority<'a> {
    /// Layer-1 grants, layer-2 ACLs and tool grants.
    pub policy: &'a Arc<crate::access::AppPolicy>,
    /// The derived authority of the conversation's chat harness.
    pub chat_harness: &'a Arc<crate::access::AppPolicy>,
    /// Static subscriptions and the agent's own send budget.
    pub messaging: Option<&'a crate::messaging::config::ResolvedMessagingConfig>,
    /// The global default budget stamped on every agent, which
    /// `messaging_send_budget()` falls back to.
    pub messaging_default_send_budget: u32,
}

/// The fields of an [`AppConfig`] that a Claude Code process is spawned with,
/// borrowed for comparison and for rendering.
///
/// A live process is the snapshot unit for these: they are read at spawn, or
/// copied onto the bridge at construction, and never refreshed under a running
/// process. A reload brings a changed one to the agent by retiring the process
/// at its next idle moment and letting the wake path spawn its successor from
/// the current map.
///
/// Built by [`AppConfig::class_views`], whose destructuring is exhaustive, so a
/// new `AppConfig` field cannot be left out of both this view and
/// [`AppPerCall`] without a compile error.
#[derive(Debug)]
pub struct AppSpawn<'a> {
    pub slug: &'a str,
    pub model: &'a str,
    /// Ordered, unlike the `HashMap` it comes from: a `Debug` of this view is
    /// compared across two processes, and a `HashMap`'s iteration order is
    /// per-instance.
    pub mcp_servers: std::collections::BTreeMap<&'a str, &'a McpServerConfig>,
    pub disabled_tools: &'a [String],
    pub cc_extra_args: &'a [String],
    pub env: &'a BTreeMap<String, String>,
    pub working_dir: &'a Path,
    pub container_spawn: Option<&'a ContainerSpawnConfig>,
    pub approval_rules: &'a [brenn_approval_rules::ApprovalRuleConfig],
    pub persistent: bool,
    pub idle_timeout: Option<std::time::Duration>,
    pub idle_hook_secs: u64,
    pub compaction: Option<&'a CompactionConfig>,
    pub context_handoff: Option<&'a ContextHandoff>,
    pub frontmatter: &'a FrontmatterRenderConfig,
    pub singleton: bool,
}

/// The fields of an [`AppConfig`] that a route, a door or a delivery gate reads
/// off the map per request, borrowed for comparison and for rendering.
///
/// Nothing holds these beyond one operation, so a reload converges them by
/// swapping the map and doing nothing else. Built by
/// [`AppConfig::class_views`]; see [`AppSpawn`] for what the exhaustive
/// destructuring buys.
#[derive(Debug)]
pub struct AppPerCall<'a> {
    pub slug: &'a str,
    pub name: &'a str,
    pub description: &'a str,
    pub icon: &'a str,
    pub models: Option<&'a [String]>,
    pub multiuser: bool,
    pub single_instance: bool,
    pub history_replay_limit: usize,
    pub prefix_username: bool,
    pub prefix_timestamp: bool,
    pub prefix_device: bool,
    pub attachment_targets: &'a [AttachmentTarget],
    pub allowed_users: &'a [String],
    pub pwa_push: Option<&'a crate::pwa_push::config::AppPwaPushBlock>,
    pub start_hooks: &'a StartHooksConfig,
    pub post_pull_hooks: &'a PostPullHooksConfig,
}

/// Whether `alias` is permitted by a model allow-list.
///
/// `None` = unrestricted.
pub fn model_allowed(allow: Option<&[String]>, alias: &str) -> bool {
    allow.is_none_or(|list| list.iter().any(|a| a == alias))
}

impl AppConfig {
    /// The `context_handoff` block for one conversation of this agent, with the
    /// path of its own list.
    pub fn context_handoff_for(&self, conversation_id: i64) -> Option<ContextHandoff> {
        self.context_handoff
            .as_ref()
            .map(|handoff| handoff.for_conversation(conversation_id))
    }

    /// Copy-on-write access to the resolved policy.
    ///
    /// Clones the inner `Arc` when shared, so the mutation is never visible to
    /// another holder of the same map snapshot.
    pub fn policy_mut(&mut self) -> &mut crate::access::AppPolicy {
        std::sync::Arc::make_mut(&mut self.policy)
    }

    /// Copy-on-write access to the derived chat-harness policy. Same contract
    /// as [`Self::policy_mut`].
    pub fn chat_harness_policy_mut(&mut self) -> &mut crate::access::AppPolicy {
        std::sync::Arc::make_mut(&mut self.chat_harness_policy)
    }

    /// The authority half of this agent, as a comparable borrow.
    ///
    /// Every gate that decides what an agent may do reads one of these fields
    /// per call, so two configs whose `AppAuthority`s are equal are
    /// indistinguishable to every gate. A reload compares the two maps through
    /// this view to decide whether an agent's authority moved; `AppConfig`
    /// itself has no `PartialEq` because it holds resolved integrations behind
    /// trait objects.
    pub fn authority(&self) -> AppAuthority<'_> {
        AppAuthority {
            policy: &self.policy,
            chat_harness: &self.chat_harness_policy,
            messaging: self.messaging.as_ref(),
            messaging_default_send_budget: self.messaging_default_send_budget,
        }
    }

    /// The per-process and per-call halves of this agent, as comparable
    /// borrows.
    ///
    /// The two classes a reload treats differently: the per-call half converges
    /// at the map swap, the per-process half at the next spawn. They are built
    /// together out of one exhaustive destructuring, so a field added to
    /// `AppConfig` has to be placed in one of them — or explicitly in neither,
    /// beside the authority fields and the boot-shaped ones — before this
    /// compiles. `AppConfig` itself has no `Debug`: it holds resolved
    /// integrations behind trait objects.
    pub fn class_views(&self) -> (AppSpawn<'_>, AppPerCall<'_>) {
        let AppConfig {
            slug,
            name,
            description,
            icon,
            working_dir,
            model,
            models,
            single_instance,
            singleton,
            persistent,
            idle_timeout,
            compaction,
            context_handoff,
            idle_hook_secs,
            allowed_users,
            disabled_tools,
            mcp_servers,
            multiuser,
            prefix_username,
            prefix_timestamp,
            prefix_device,
            container_spawn,
            start_hooks,
            post_pull_hooks,
            cc_extra_args,
            env,
            approval_rules,
            attachment_targets,
            history_replay_limit,
            frontmatter,
            pwa_push,
            // Derived placements, not authored fields.
            path_mapper: _,
            state_dir: _,
            tool_socket_root: _,
            // Boot-shaped: refused at reload, each for its own reason.
            startup_hooks: _,
            claude_profiles: _,
            conversation_epoch: _,
            integrations: _,
            mounts: _,
            webhook_subscriptions: _,
            // Authority: compared through `AppAuthority`.
            messaging: _,
            messaging_default_send_budget: _,
            policy: _,
            chat_harness_policy: _,
        } = self;
        (
            AppSpawn {
                slug,
                model,
                mcp_servers: mcp_servers
                    .iter()
                    .map(|(name, server)| (name.as_str(), server))
                    .collect(),
                disabled_tools,
                cc_extra_args,
                env,
                working_dir,
                container_spawn: container_spawn.as_ref(),
                approval_rules,
                persistent: *persistent,
                idle_timeout: *idle_timeout,
                idle_hook_secs: *idle_hook_secs,
                compaction: compaction.as_ref(),
                context_handoff: context_handoff.as_ref(),
                frontmatter,
                singleton: *singleton,
            },
            AppPerCall {
                slug,
                name,
                description,
                icon,
                models: models.as_deref(),
                multiuser: *multiuser,
                single_instance: *single_instance,
                history_replay_limit: *history_replay_limit,
                prefix_username: *prefix_username,
                prefix_timestamp: *prefix_timestamp,
                prefix_device: *prefix_device,
                attachment_targets,
                allowed_users,
                pwa_push: pwa_push.as_ref(),
                start_hooks,
                post_pull_hooks,
            },
        )
    }

    /// Host-side path to the virtual tools JSON consumed by noop_mcp.
    /// Callers that need the CC-visible path for a containerized app must run
    /// the returned path through `self.path_mapper.to_container`.
    pub fn virtual_tools_path(&self) -> PathBuf {
        self.state_dir.join("virtual-tools.json")
    }

    /// Host-side directory for chat and target attachments: `attachments/`
    /// under `working_dir`, so CC sees each file at the relative path
    /// `attachments/<upload_id>_<name>`. Secret attachments are never written
    /// here ([`AppConfig::secrets_dir`]).
    pub fn attachments_dir(&self) -> PathBuf {
        self.working_dir.join("attachments")
    }

    /// Host-side inbox for secret chat attachments. Brenn writes one file per
    /// upload as `<upload_id>_<name>` and sweeps only unreferenced files of
    /// that shape; the agent is told to move each file out. Callers that need
    /// the CC-visible path for a containerized app must run a file path
    /// through `self.path_mapper.to_container`.
    pub fn secrets_dir(&self) -> PathBuf {
        self.state_dir.join("secrets")
    }

    /// Check if a username has access to this app.
    /// Empty `allowed_users` means all users have access.
    pub fn user_has_access(&self, username: &str) -> bool {
        self.allowed_users.is_empty() || self.allowed_users.iter().any(|u| u == username)
    }

    /// Whether a CC model alias may be used for this app.
    ///
    /// `models` unset means unrestricted, so every alias is allowed. This is
    /// the single spelling of the allow-list policy; all enforcement goes
    /// through it.
    pub fn model_allowed(&self, alias: &str) -> bool {
        model_allowed(self.models.as_deref(), alias)
    }

    /// Whether messaging is enabled for this app.
    ///
    /// Returns `true` if the app is authorized to participate in messaging —
    /// i.e. its resolved policy grants `MessagingPublish` **or**
    /// `MessagingSubscribe`. The per-app messaging config is retained only for
    /// delivery settings (`send_budget`, read via
    /// `messaging_send_budget()`); it does not grant authorization. Gates
    /// `messaging::publish` layer-2 denial and the publisher identity-uniqueness
    /// check in `Messenger::new`. (It does **not** gate `BrennSend` tool
    /// visibility — see the closing paragraph.)
    ///
    /// **Deliberately a participation flag, not a publish gate.** The `OR`
    /// reproduces the old single-boolean `messaging.enabled` semantics,
    /// which this Phase-0 re-expression is required to keep
    /// authorization-equivalent. The publish/subscribe
    /// split (Phase 2) gates the publish *enforcement* path on
    /// `MessagingPublish` directly — `publish/mod.rs` (Seam A), the automation
    /// fire-time re-check (Seam B), and the `AutomationEngine::create` / `edit`
    /// grant pre-checks — so a `messaging_subscribe`-only
    /// app can no longer publish, fire, or author SendMessage jobs. This `OR`
    /// is retained only for participation-wide concerns: the identity-uniqueness
    /// assertion in `Messenger::new`, the `resolve_sender` read/management path,
    /// and the subsystem-boot gate. `resolve_sender` additionally admits an app
    /// holding only `MqttPublish`, on its own condition and not through this
    /// method.
    ///
    /// `BrennSend` tool *visibility* gates on the
    /// `MessagingPublish` grant directly (`integration.rs`,
    /// `messaging_virtual_tools`), **not** on this `OR` — a subscribe-only app
    /// is no longer offered the publish tool. Both halves of the
    /// publish/subscribe split (enforcement, Phase 2; visibility, Phase 4) are
    /// now done; this method is no longer on either side of that split.
    pub fn messaging_enabled(&self) -> bool {
        self.policy
            .has_grant(brenn_envelope::grants::AppCapability::MessagingPublish)
            || self
                .policy
                .has_grant(brenn_envelope::grants::AppCapability::MessagingSubscribe)
    }

    /// Whether PWA push is enabled for this app.
    ///
    /// Returns `true` if the app's resolved policy grants `PwaPush`. `PwaPush`
    /// is scope-less (a pure grant, no ACL), so the grant alone is the gate.
    /// The per-app pwa_push block is retained only for delivery settings
    /// (e.g. `default_title`); it does not grant authorization. Gates WS
    /// subscription messages, `PushSend` / `PushListTargets` tool execution,
    /// and `MessageListChannels` pwa_push enumeration.
    pub fn pwa_push_enabled(&self) -> bool {
        self.policy
            .has_grant(brenn_envelope::grants::AppCapability::PwaPush)
    }

    /// Whether this app may use device location: it holds a grant for the
    /// `device-location` registry tool (`brenn_device_location::NAME`, a crate
    /// above this one). The tool is the only reader of a stored fix, so an app
    /// that cannot call it has no use for one. Gates the PWA's location menu
    /// item and the WS location messages.
    pub fn device_location_enabled(&self) -> bool {
        self.policy.tool_grant("device-location").is_some()
    }

    /// Resolved messaging send budget for this app: the agent's own
    /// `send_budget` → the `messaging` section's `default_send_budget` → 100.
    ///
    /// Apps with no messaging config of their own return the global default
    /// unchanged. The reset path uses this to avoid silently ignoring
    /// the configured global default when an operator sets it.
    pub fn messaging_send_budget(&self) -> u32 {
        self.messaging
            .as_ref()
            .map(|m| m.send_budget)
            .unwrap_or(self.messaging_default_send_budget)
    }
}

impl std::fmt::Debug for AppConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppConfig")
            .field("slug", &self.slug)
            .field("name", &self.name)
            .field("singleton", &self.singleton)
            .field("persistent", &self.persistent)
            .field(
                "integrations",
                &self.integrations.keys().collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

/// When an agent's conversations are compacted or, with `context_handoff`,
/// handed off.
#[derive(Debug, Clone)]
pub struct CompactionConfig {
    /// Context usage percentage for the LLM nudge reminder ("consider compacting").
    pub reminder_pct: u8,
    /// Context usage percentage to trigger soft compaction (idle + high context).
    pub soft_pct: u8,
    /// Context usage percentage for the UI red indicator (user urgency signal).
    pub red_pct: u8,
    /// Context usage percentage to trigger hard (immediate) compaction.
    pub hard_pct: u8,
    /// Absolute reminder threshold in tokens. `None` = percentage-only.
    pub reminder_tokens: Option<u64>,
    /// Absolute soft threshold in tokens. `None` = percentage-only.
    pub soft_tokens: Option<u64>,
    /// Absolute red threshold in tokens. `None` = percentage-only.
    pub red_tokens: Option<u64>,
    /// Absolute hard threshold in tokens. `None` = percentage-only.
    pub hard_tokens: Option<u64>,
    /// Minimum idle duration before soft compaction triggers.
    pub idle_duration: std::time::Duration,
}

/// Test-only Default for `AppConfigRaw`. Provides empty/false/None values for all
/// fields. Tests that need a specific slug or other non-empty fields should override
/// via struct update syntax: `AppConfigRaw { slug: "myapp".into(), ..Default::default() }`.
///
/// Manual impl rather than `#[derive(Default)]` because `slug: String` derives as `""`
/// which is not a valid slug — keeping it behind the test gate prevents production
/// code from accidentally constructing an invalid raw config via
/// `Default::default()`.
#[cfg(any(test, feature = "testutils"))]
impl Default for AppConfigRaw {
    fn default() -> Self {
        Self {
            slug: String::new(),
            name: None,
            description: None,
            icon: None,
            working_dir: None,
            model: None,
            models: None,
            single_instance: false,
            singleton: false,
            persistent: false,
            idle_timeout_secs: None,
            compact_reminder_pct: None,
            compact_soft_pct: None,
            compact_red_pct: None,
            compact_hard_pct: None,
            compact_reminder_tokens: None,
            compact_soft_tokens: None,
            compact_red_tokens: None,
            compact_hard_tokens: None,
            compact_idle_secs: None,
            idle_hook_secs: None,
            allowed_users: vec![],
            disabled_tools: vec![],
            mcp_servers: std::collections::HashMap::new(),
            multiuser: false,
            prefix_username: None,
            prefix_timestamp: None,
            prefix_device: None,
            container: None,
            container_working_dir: None,
            start_hooks: None,
            post_pull_hooks: None,
            startup_hooks: None,
            cc_extra_args: vec![],
            env: BTreeMap::new(),
            claude_profiles: None,
            conversation_epoch: None,
            context_handoff: None,
            approval_rules: vec![],
            attachment_targets: vec![],
            integrations: vec![],
            integration_config: std::collections::HashMap::new(),
            mounts: vec![],
            extra_mounts: vec![],
            history_replay_limit: None,
            frontmatter: super::frontmatter::FrontmatterRenderConfig::default(),
            messaging: None,
            pwa_push: None,
            webhook_subscriptions: vec![],
            grants: vec![],
            acl: crate::access::raw::AppAclRaw::default(),
            tool_grants: vec![],
        }
    }
}

impl CompactionConfig {
    pub(super) const DEFAULT_REMINDER_PCT: u8 = 60;
    pub(super) const DEFAULT_SOFT_PCT: u8 = 75;
    pub(super) const DEFAULT_RED_PCT: u8 = 80;
    pub(super) const DEFAULT_HARD_PCT: u8 = 95;
    pub(super) const DEFAULT_IDLE_SECS: u64 = 270;
}
