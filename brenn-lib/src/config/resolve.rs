use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use indexmap::IndexMap;

use crate::integration::IntegrationRegistry;

use super::*;

/// Default limit for full-fidelity history replay on WebSocket connect.
/// History beyond this is available via simplified backward pagination.
const DEFAULT_HISTORY_REPLAY_LIMIT: usize = 2000;

/// Shallow-merge two integration-config value trees.
///
/// Both values must be tables. Per-app keys override global keys at the
/// top level — no deep merge.
pub(crate) fn shallow_merge_toml(
    global: &toml::Value,
    per_app: &toml::Value,
    app_slug: &str,
    int_name: &str,
) -> toml::Value {
    let global_table = global.as_table().unwrap_or_else(|| {
        panic!(
            "global integration config for {} must be a table, got {:?}",
            int_name, global,
        )
    });
    let per_app_table = per_app.as_table().unwrap_or_else(|| {
        panic!(
            "app {}: integration_config.{} must be a table, got {:?}",
            app_slug, int_name, per_app,
        )
    });

    let mut merged = global_table.clone();
    for (key, value) in per_app_table {
        merged.insert(key.clone(), value.clone());
    }
    toml::Value::Table(merged)
}

/// Output of [`validate_and_resolve`]: the resolved app registry plus resolved
/// subsystem configs that are threaded directly to the bootstrap layer so each
/// secret file is read exactly once during startup.
pub struct ResolvedConfig {
    /// Final app registry, keyed by slug. `Arc`-wrapped so callers that need
    /// a shared handle (e.g. `AppState`, background tasks) can clone cheaply.
    pub apps: Arc<IndexMap<String, AppConfig>>,
    /// Resolved webhook transport endpoints, keyed by slug. Empty when no
    /// `[[webhook_endpoint]]` blocks are declared.
    pub webhook_endpoints: IndexMap<String, Arc<crate::webhook::ResolvedWebhookEndpoint>>,
    /// Resolved `[[mqtt_client]]` map, keyed by slug, with secret files
    /// (`password_file`/`ca_file`) read exactly once during startup. Threaded to
    /// the bootstrap layer so the ingress-supervisor wiring (`build_mqtt`) looks
    /// up each client's config here instead of re-resolving (which would
    /// re-read every secret from disk a second time). Empty when no
    /// `[[mqtt_client]]` is declared.
    pub mqtt_clients: IndexMap<String, crate::mqtt::config::MqttClientConfig>,
    /// Resolved PWA push config. `Some` iff `[pwa_push]` is declared; an agent
    /// granted `PwaPush` without the section is refused in `resolve_apps`.
    pub pwa_push: Option<crate::pwa_push::config::ResolvedPwaPushConfig>,
    /// Declared Claude accounts, keyed by profile name, with each token file
    /// read exactly once during startup.
    pub claude_profiles: std::collections::BTreeMap<String, super::ClaudeProfile>,
    /// The credential vault and every OAuth provider, each client file read
    /// once. `Some` iff an `oauth_provider` is declared.
    pub oauth: Option<super::ResolvedOAuth>,
    /// Every API-key provider, each key file read at boot and at every
    /// reload; empty when none is declared.
    pub api_key_providers: std::collections::BTreeMap<String, super::ApiKeyProviderConfig>,
}

/// Validate raw config and resolve defaults, producing the final app registry
/// plus pre-resolved subsystem configs.
///
/// `integration_registry` provides the compiled-in integration factories.
/// Each app's enabled integrations are resolved against this registry:
/// global config is merged with per-app overrides, and the factory creates
/// a configured instance.
///
/// `runtime_dir` is the validated `XDG_RUNTIME_DIR`. Every config needs it:
/// bare apps keep their state under it, and every app's conversations bind
/// their tool sockets under it. The caller resolves and validates it exactly
/// once at startup (see `crate::runtime_dir`).
///
/// # Panics
///
/// Panics if:
/// - No apps are defined
/// - Duplicate app or repo slugs
/// - Invalid slug format
/// - `repo_sync.repo_dir` not set when `[[repo]]` entries exist
/// - Mount references a nonexistent `[[repo]]` slug
/// - Working directory rules violated (must have exactly one source)
/// - `working_dir` does not exist or is not a directory
/// - App references a nonexistent container
/// - Container `home_dir` does not exist or is not a directory
/// - App enables an integration not in the registry
/// - Integration-contributed MCP server name collides with explicit `mcp_servers`
/// - An app slug is too long for its tool socket path to fit `sun_path`
/// - `watchdog.sweep_interval_secs` is zero
/// - The credential vault or an `oauth_provider` is refused (`resolve_oauth`)
/// - An `api_key_provider` is refused (`resolve_api_key_providers`)
pub fn validate_and_resolve(
    config: &BrennConfig,
    integration_registry: &IntegrationRegistry,
    runtime_dir: &std::path::Path,
) -> ResolvedConfig {
    assert!(
        !config.apps.is_empty(),
        "at least one [[app]] must be defined in config"
    );

    // Validate container home_dir paths upfront.
    for (name, container) in &config.container {
        assert!(
            container.home_dir.is_dir(),
            "container {:?} home_dir {:?} does not exist or is not a directory",
            name,
            container.home_dir,
        );
    }

    // Validate server.public_url format before any downstream consumer reads it.
    validate_public_url(&config.server);

    // The watchdog sweep interval is a divisor in `grace_sweeps()` and the tick
    // period; a zero is a config error, not something to silently clamp.
    assert!(
        config.watchdog.sweep_interval_secs >= 1,
        "watchdog.sweep_interval_secs must be >= 1"
    );

    // Validate server.trusted_proxy_hops before the router consumes it. Over-counting
    // hops selects an X-Forwarded-For token left of the outermost trusted proxy — back
    // into attacker-controlled territory — re-enabling the very client-IP spoof this
    // setting exists to prevent. No real self-hosted topology has 8+ trusted proxies,
    // so cap the value and fail fast on absurd configs.
    validate_trusted_proxy_hops(&config.server);

    // The chat prefix roots channel addresses minted per conversation at
    // runtime; a malformed one produces names no publish gate would accept, so
    // it is refused before anything derives from it.
    config.llm_chat.validate();

    let slug_re = regex::Regex::new(r"^[a-z0-9][a-z0-9-]*$").unwrap();

    // Validate top-level repo declarations.
    if !config.repos.is_empty() {
        assert!(
            config.repo_sync.repo_dir.is_some(),
            "`repo_sync.repo_dir` must be set when [[repo]] entries are defined",
        );
    }
    {
        let mut repo_slugs = std::collections::HashSet::new();
        for repo in &config.repos {
            assert!(
                slug_re.is_match(&repo.slug),
                "repo slug {:?} must match [a-z0-9][a-z0-9-]*",
                repo.slug,
            );
            assert!(repo.slug != "all", "repo slug \"all\" is reserved",);
            assert!(
                repo_slugs.insert(repo.slug.clone()),
                "duplicate repo slug {:?}",
                repo.slug,
            );
        }
    }

    // The two subsystems `resolve_apps` reads rather than derives resolve
    // first: it is the single body boot and reload share, and it takes the MQTT
    // client identities and the webhook subscription stamps as inputs.
    let resolved_clients = crate::mqtt::config::resolve_clients(&config.mqtt_clients);
    let client_identities = crate::mqtt::config::client_identities(&resolved_clients);

    let (webhook_identities, webhook_subscriptions) =
        crate::webhook::config::resolve_webhook_identities(
            &config.webhook_endpoints,
            &config.apps,
            &config.wasm_consumers,
            &config.wasm,
            &config.messaging,
        );
    let webhook_endpoints = crate::webhook::config::resolve_webhook_endpoints(&webhook_identities);

    let apps = resolve_apps(
        config,
        integration_registry,
        runtime_dir,
        &client_identities,
        &webhook_subscriptions,
    );

    let pwa_push = crate::pwa_push::config::resolve_pwa_push_layer(&config.pwa_push);

    // Read once here, like every other secret the bootstrap layer is handed:
    // a declared profile whose token file is missing, empty, or readable by
    // another local account is a misconfiguration and stops the process.
    let claude_profiles = super::load_claude_profiles(&config.claude_profiles);

    // After `resolve_apps`: the vault is checked against the paths it settled.
    let oauth = super::resolve_oauth(config, &apps);
    let api_key_providers = super::resolve_api_key_providers(config);

    ResolvedConfig {
        apps: Arc::new(apps),
        webhook_endpoints,
        mqtt_clients: resolved_clients,
        pwa_push,
        claude_profiles,
        oauth,
        api_key_providers,
    }
}

/// Resolve the app map from `config`. Boot and reload both call this, so a
/// document reload accepts is a document boot would have accepted, resolved to
/// the same map.
///
/// # Side effects
///
/// Reads `working_dir` and container `home_dir` stats; calls `create_dir_all`
/// for each app's state directory; creates the tool socket root at 0700 if it
/// is absent.
///
/// # Panics
///
/// On any app-level config error (see `validate_and_resolve`).
pub fn resolve_apps(
    config: &BrennConfig,
    integration_registry: &IntegrationRegistry,
    runtime_dir: &std::path::Path,
    mqtt_clients: &IndexMap<String, crate::mqtt::config::MqttClientIdentity>,
    webhook_subscriptions: &BTreeMap<
        String,
        Vec<crate::webhook::config::ResolvedWebhookSubscription>,
    >,
) -> IndexMap<String, AppConfig> {
    let slug_re = regex::Regex::new(r"^[a-z0-9][a-z0-9-]*$").unwrap();
    let tool_socket_root = crate::runtime_dir::tool_socket_root(runtime_dir);
    // Conversations bind their socket directories under the root. Creating it
    // never touches what is already there: another server under this uid may
    // hold live sockets in it.
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&tool_socket_root)
            .unwrap_or_else(|e| {
                panic!(
                    "failed to create the tool socket root {}: {e}",
                    tool_socket_root.display(),
                )
            });
    }

    if let Some(refusal) = missing_compaction_settings(config) {
        panic!("{refusal}");
    }

    let mut apps = IndexMap::new();

    for raw in &config.apps {
        assert!(
            slug_re.is_match(&raw.slug),
            "invalid app slug {:?}: must match [a-z0-9][a-z0-9-]*",
            raw.slug,
        );

        // Each conversation binds a unix socket under the runtime dir, named
        // after the slug; a slug that cannot fit `sun_path` would fail every
        // spawn of the app.
        let longest = crate::runtime_dir::longest_tool_socket_path(&tool_socket_root, &raw.slug);
        assert!(
            longest <= crate::runtime_dir::MAX_SOCKET_PATH_BYTES,
            "app {:?}: slug is too long for its tool socket path: \
             {}/{}-conv<id>/{} is up to {longest} bytes, over the {}-byte unix socket path \
             limit; shorten the slug",
            raw.slug,
            tool_socket_root.display(),
            raw.slug,
            crate::runtime_dir::TOOL_SOCKET_FILE_NAME,
            crate::runtime_dir::MAX_SOCKET_PATH_BYTES,
        );

        if let Some(ref wd) = raw.working_dir {
            assert!(
                wd.is_dir(),
                "app {:?} working_dir {:?} does not exist or is not a directory",
                raw.slug,
                wd,
            );
        }

        // Validate MCP server names don't collide with the built-in Brenn server.
        assert!(
            !raw.mcp_servers.contains_key("brenn"),
            "app {:?} has an MCP server named \"brenn\" — this name is reserved for the built-in DisplayFile server",
            raw.slug,
        );

        // Warn on unrecognized disabled_tools entries (likely typos).
        for tool in &raw.disabled_tools {
            if !CC_KNOWN_TOOLS.contains(&tool.as_str()) {
                tracing::warn!(
                    app_slug = %raw.slug,
                    tool = %tool,
                    "disabled_tools entry not in CC_KNOWN_TOOLS — possible typo or new CC tool",
                );
            }
        }

        // Validate start_hooks: container hooks require a container.
        if let Some(ref hooks) = raw.start_hooks
            && !hooks.container.is_empty()
        {
            assert!(
                raw.container.is_some(),
                "app {:?}: `start_hooks.container` requires a `container` definition",
                raw.slug,
            );
        }

        // Validate post_pull_hooks: container hooks require a container.
        if let Some(ref hooks) = raw.post_pull_hooks
            && !hooks.container.is_empty()
        {
            assert!(
                raw.container.is_some(),
                "app {:?}: `post_pull_hooks.container` requires a `container` definition",
                raw.slug,
            );
        }

        // Validate startup_hooks: container hooks require a container.
        if let Some(ref hooks) = raw.startup_hooks
            && !hooks.container.is_empty()
        {
            assert!(
                raw.container.is_some(),
                "app {:?}: `startup_hooks.container` requires a `container` definition",
                raw.slug,
            );
        }

        // Singleton and multiuser are mutually exclusive.
        assert!(
            !(raw.singleton && raw.multiuser),
            "app {:?}: `singleton` and `multiuser` cannot both be true",
            raw.slug,
        );

        // Multiuser apps must declare allowed_users. On a shared bridge (any
        // participant's conversation toggled to shared), device tools accept an
        // explicit `username` argument. Without an allowed_users list, any participant
        // could provide an arbitrary username and enumerate or mutate another user's
        // device records. Requiring non-empty allowed_users ensures the existing
        // runtime guard (username must be in allowed_users) closes this path.
        assert!(
            !raw.multiuser || !raw.allowed_users.is_empty(),
            "app {:?}: `multiuser = true` requires a non-empty `allowed_users` list \
             (device tools accept an explicit `username` arg on shared bridges; \
             without allowed_users any participant can enumerate other users' devices)",
            raw.slug,
        );

        // idle_timeout_secs without persistent is a config error.
        assert!(
            raw.idle_timeout_secs.is_none() || raw.persistent,
            "app {:?}: `idle_timeout_secs` requires `persistent = true`",
            raw.slug,
        );

        // The model allow-list, if present, must be usable: non-empty,
        // duplicate-free, and containing the model this app actually runs.
        // Alias spellings are CC-defined and cannot be checked until spawn.
        let app_model = raw
            .model
            .clone()
            .unwrap_or_else(|| config.claude_defaults.model.clone());
        if let Some(models) = &raw.models {
            assert!(
                !models.is_empty(),
                "app {:?}: empty `models` list — omit the attribute to allow all models",
                raw.slug,
            );
            let mut seen = std::collections::HashSet::new();
            for m in models {
                assert!(
                    seen.insert(m.as_str()),
                    "app {:?}: duplicate entry {m:?} in `models`",
                    raw.slug,
                );
            }
            assert!(
                crate::config::model_allowed(Some(models), &app_model),
                "app {:?}: resolved model {app_model:?} is not in `models` {models:?} (the app's default model must itself be allowed)",
                raw.slug,
            );
        }

        let has_compact_settings = raw.has_compact_settings();

        assert!(
            raw.conversation_epoch.is_none() || raw.singleton,
            "BUG: app {:?} names a conversation_epoch without `singleton = true` \
             (config lowering should have refused this document)",
            raw.slug,
        );
        assert!(
            raw.conversation_epoch.is_none() || raw.allowed_users.len() == 1,
            "BUG: app {:?} names a conversation_epoch with {} allowed_users entries, not \
             exactly one (config lowering should have refused this document)",
            raw.slug,
            raw.allowed_users.len(),
        );

        // Validate compaction thresholds when compaction is enabled.
        // Ordering: reminder_pct < soft_pct <= red_pct < hard_pct.
        if has_compact_settings {
            let reminder = raw
                .compact_reminder_pct
                .unwrap_or(CompactionConfig::DEFAULT_REMINDER_PCT);
            let soft = raw
                .compact_soft_pct
                .unwrap_or(CompactionConfig::DEFAULT_SOFT_PCT);
            let red = raw
                .compact_red_pct
                .unwrap_or(CompactionConfig::DEFAULT_RED_PCT);
            let hard = raw
                .compact_hard_pct
                .unwrap_or(CompactionConfig::DEFAULT_HARD_PCT);
            for (name, val) in [
                ("compact_reminder_pct", reminder),
                ("compact_soft_pct", soft),
                ("compact_red_pct", red),
                ("compact_hard_pct", hard),
            ] {
                assert!(
                    val > 0 && val <= 100,
                    "app {:?}: `{name}` ({val}) must be in 1..=100",
                    raw.slug,
                );
            }
            assert!(
                reminder < soft,
                "app {:?}: `compact_reminder_pct` ({reminder}) must be less than `compact_soft_pct` ({soft})",
                raw.slug,
            );
            assert!(
                soft <= red,
                "app {:?}: `compact_soft_pct` ({soft}) must be <= `compact_red_pct` ({red})",
                raw.slug,
            );
            assert!(
                red < hard,
                "app {:?}: `compact_red_pct` ({red}) must be less than `compact_hard_pct` ({hard})",
                raw.slug,
            );

            // Absolute token thresholds: each must be >= 1000 (anything below
            // is almost certainly a typo: `200` instead of `200000`).
            for (name, val) in [
                ("compact_reminder_tokens", raw.compact_reminder_tokens),
                ("compact_soft_tokens", raw.compact_soft_tokens),
                ("compact_red_tokens", raw.compact_red_tokens),
                ("compact_hard_tokens", raw.compact_hard_tokens),
            ] {
                if let Some(v) = val {
                    assert!(
                        v >= 1000,
                        "app {:?}: `{name}` ({v}) must be >= 1000",
                        raw.slug,
                    );
                }
            }

            // Absolute token thresholds: ordering invariant when both sides
            // are set. Same shape as the percentage ordering checks above.
            // No cross-validation between % and tokens — runtime semantics
            // ("whichever fires first") handle disagreement gracefully.
            if let (Some(reminder_t), Some(soft_t)) =
                (raw.compact_reminder_tokens, raw.compact_soft_tokens)
            {
                assert!(
                    reminder_t < soft_t,
                    "app {:?}: `compact_reminder_tokens` ({reminder_t}) must be less than `compact_soft_tokens` ({soft_t})",
                    raw.slug,
                );
            }
            if let (Some(soft_t), Some(red_t)) = (raw.compact_soft_tokens, raw.compact_red_tokens) {
                assert!(
                    soft_t <= red_t,
                    "app {:?}: `compact_soft_tokens` ({soft_t}) must be <= `compact_red_tokens` ({red_t})",
                    raw.slug,
                );
            }
            if let (Some(red_t), Some(hard_t)) = (raw.compact_red_tokens, raw.compact_hard_tokens) {
                assert!(
                    red_t < hard_t,
                    "app {:?}: `compact_red_tokens` ({red_t}) must be less than `compact_hard_tokens` ({hard_t})",
                    raw.slug,
                );
            }
        }

        // --- Resolve mounts from [[repo]] + [[app.mount]] ---
        let repo_dir = config.repo_sync.repo_dir.as_deref();
        let is_containerized = raw.container.is_some();

        // Look up container config early — needed for mount resolution.
        let container_cfg = raw.container.as_ref().map(|container_name| {
            config.container.get(container_name).unwrap_or_else(|| {
                panic!(
                    "app {:?} references container {:?} which is not defined in [container]",
                    raw.slug, container_name,
                )
            })
        });

        // Validate mount references and build resolved mounts.
        let mut mount_slugs = std::collections::HashSet::new();
        let mut working_dir_from_mount: Option<(std::path::PathBuf, Option<std::path::PathBuf>)> =
            None;
        let resolved_mounts: Vec<ResolvedMount> = raw
            .mounts
            .iter()
            .map(|m| {
                let repo_dir = repo_dir.unwrap_or_else(|| {
                    panic!(
                        "app {:?}: mount {:?} requires `repo_sync.repo_dir` to be set",
                        raw.slug, m.repo,
                    )
                });

                // Look up the top-level [[repo]] declaration.
                let repo_decl = config
                    .repos
                    .iter()
                    .find(|r| r.slug == m.repo)
                    .unwrap_or_else(|| {
                        panic!(
                            "app {:?}: mount references repo {:?} which is not defined in [[repo]]",
                            raw.slug, m.repo,
                        )
                    });

                assert!(
                    mount_slugs.insert(m.repo.clone()),
                    "app {:?}: duplicate mount for repo {:?}",
                    raw.slug,
                    m.repo,
                );

                let host_path = repo_dir.join(&m.repo);
                let container_path =
                    container_cfg.map(|c| c.container_home.join("repos").join(&m.repo));

                // Effective auto_pull: mount override → repo default.
                let auto_pull = m.auto_pull.unwrap_or(repo_decl.auto_pull);

                if m.working_dir {
                    assert!(
                        working_dir_from_mount.is_none(),
                        "app {:?}: multiple mounts have `working_dir = true`",
                        raw.slug,
                    );
                    working_dir_from_mount = Some((host_path.clone(), container_path.clone()));
                }

                ResolvedMount {
                    slug: m.repo.clone(),
                    host_path,
                    container_path,
                    access: m.access,
                    auto_pull,
                    is_working_dir: m.working_dir,
                    // Raw declaration; validate_and_resolve's post-pass may
                    // upgrade this to implicit-primary or panic on ambiguity.
                    primary: m.primary,
                }
            })
            .collect();

        // --- Resolve working directory ---
        // Exactly one of: mount with working_dir=true, or explicit working_dir on app.
        let (working_dir, container_working_dir, working_dir_is_repo) = match (
            &raw.working_dir,
            &working_dir_from_mount,
        ) {
            (Some(_), Some(_)) => panic!(
                "app {:?}: cannot have both explicit `working_dir` and a mount with `working_dir = true`",
                raw.slug,
            ),
            (None, None) => panic!(
                "app {:?}: must have either explicit `working_dir` or a mount with `working_dir = true`",
                raw.slug,
            ),
            (Some(wd), None) => {
                // Explicit working_dir — container_working_dir required if containerized.
                let cwd = if is_containerized {
                    let cwd = raw.container_working_dir.as_ref().unwrap_or_else(|| {
                            panic!(
                                "app {:?}: containerized app with explicit `working_dir` requires `container_working_dir`",
                                raw.slug,
                            )
                        });
                    assert!(
                        cwd.is_absolute(),
                        "app {:?} container_working_dir {:?} must be an absolute path",
                        raw.slug,
                        cwd,
                    );
                    Some(cwd.clone())
                } else {
                    None
                };
                (wd.clone(), cwd, false)
            }
            (None, Some((host_wd, container_wd))) => {
                // Working dir from mount — container_working_dir must be absent.
                assert!(
                    raw.container_working_dir.is_none(),
                    "app {:?}: cannot have `container_working_dir` when working dir comes from a mount",
                    raw.slug,
                );
                (host_wd.clone(), container_wd.clone(), true)
            }
        };

        // Validate working_dir exists (it might be a repo_dir/<slug> that auto-clone created).
        assert!(
            working_dir.is_dir(),
            "app {:?} working_dir {:?} does not exist or is not a directory",
            raw.slug,
            working_dir,
        );

        let context_handoff = raw.context_handoff.as_ref().map(|handoff| {
            resolve_context_handoff(
                raw,
                handoff,
                &resolved_mounts,
                &working_dir,
                container_working_dir.as_deref(),
            )
        });

        // --- Resolve container configuration ---
        let (path_mapper, container_spawn) = if let Some(container) = container_cfg {
            let container_working_dir = container_working_dir.unwrap_or_else(|| {
                panic!(
                    "app {:?}: containerized app must have a container working directory",
                    raw.slug,
                )
            });

            // Build path mappings: repo mounts (most-specific) first, then home dir.
            let mut mappings: Vec<PathMapping> = resolved_mounts
                .iter()
                .filter_map(|m| {
                    m.container_path.as_ref().map(|cp| PathMapping {
                        host_root: m.host_path.clone(),
                        container_root: cp.clone(),
                    })
                })
                .collect();
            // Home dir mapping (least-specific, catches everything else).
            mappings.push(PathMapping {
                host_root: container.home_dir.clone(),
                container_root: container.container_home.clone(),
            });

            let mapper = PathMapper::container(mappings);

            // Build repo bind mounts for podman.
            let repo_bind_mounts: Vec<RepoBindMount> = resolved_mounts
                .iter()
                .map(|m| RepoBindMount {
                    host_path: m.host_path.clone(),
                    container_path: m
                        .container_path
                        .clone()
                        .expect("containerized app mounts must have container_path"),
                    read_only: m.access == AccessLevel::ReadOnly,
                })
                .collect();

            // Combine container-level and app-level extra_mounts. Order doesn't
            // matter for podman, but keeping container-level first makes diffs
            // easy to read.
            let mut extra_mounts = container.extra_mounts.clone();
            extra_mounts.extend(raw.extra_mounts.iter().cloned());

            let spawn = ContainerSpawnConfig {
                image: container.image.clone(),
                home_dir: container.home_dir.clone(),
                container_home: container.container_home.clone(),
                host_working_dir: working_dir.clone(),
                container_working_dir: container_working_dir.clone(),
                working_dir_is_repo,
                repo_mounts: repo_bind_mounts,
                extra_mounts,
                extra_args: container.extra_args.clone(),
                tool_socket_selinux_context: container.tool_socket_selinux_context.clone(),
            };

            (mapper, Some(spawn))
        } else {
            assert!(
                raw.extra_mounts.is_empty(),
                "app {:?}: `extra_mounts` is only valid for containerized apps",
                raw.slug,
            );
            (PathMapper::Identity, None)
        };

        // Validate and resolve attachment targets.
        let mut target_names = std::collections::HashSet::new();
        let attachment_targets: Vec<AttachmentTarget> = raw
            .attachment_targets
            .iter()
            .map(|t| {
                assert!(
                    !t.name.is_empty(),
                    "app {:?}: attachment target name must not be empty",
                    raw.slug
                );
                assert!(
                    target_names.insert(t.name.clone()),
                    "app {:?}: duplicate attachment target {:?}",
                    raw.slug,
                    t.name
                );
                assert!(
                    t.name != "chat",
                    "app {:?}: 'chat' is a reserved attachment target name",
                    raw.slug
                );
                assert!(
                    !t.accept.is_empty(),
                    "app {:?}: attachment target {:?} must accept at least one extension",
                    raw.slug,
                    t.name
                );
                for ext in &t.accept {
                    assert!(
                        ext.starts_with('.'),
                        "app {:?}: attachment target {:?}: extension {:?} must start with '.'",
                        raw.slug,
                        t.name,
                        ext
                    );
                }
                AttachmentTarget {
                    name: t.name.clone(),
                    label: t.label.clone(),
                    accept: t.accept.clone(),
                    multi: t.multi,
                    handler: t.handler.clone(),
                }
            })
            .collect();

        // Resolve integrations: collect names from both `integrations` list and
        // `integration_config` keys, merge global + per-app config, create instances.
        let mut resolved_integrations = HashMap::new();
        let mut integration_names: Vec<String> = raw.integrations.clone();
        for name in raw.integration_config.keys() {
            if !integration_names.contains(name) {
                integration_names.push(name.clone());
            }
        }
        for int_name in &integration_names {
            let factory = integration_registry.get(int_name).unwrap_or_else(|| {
                panic!(
                    "app {:?}: integration {:?} is not registered",
                    raw.slug, int_name,
                )
            });

            // Shallow merge: start with global, override with per-app keys.
            let merged_config = match (
                config.integrations.get(int_name),
                raw.integration_config.get(int_name),
            ) {
                (None, None) => None,
                (Some(global), None) => Some(global.clone()),
                (None, Some(per_app)) => Some(per_app.clone()),
                (Some(global), Some(per_app)) => {
                    Some(shallow_merge_toml(global, per_app, &raw.slug, int_name))
                }
            };

            let instance = factory.create(merged_config.as_ref());

            // Validate: integration-contributed MCP servers don't collide
            // with explicit mcp_servers or the reserved "brenn" name.
            for (server_name, _) in instance.mcp_servers() {
                assert!(
                    server_name != "brenn",
                    "app {:?}: integration {:?} contributes MCP server \"brenn\" \
                     which is reserved for the built-in noop MCP server",
                    raw.slug,
                    int_name,
                );
                assert!(
                    !raw.mcp_servers.contains_key(&server_name),
                    "app {:?}: integration {:?} contributes MCP server {:?} which \
                     collides with an explicit [app.mcp_servers.{}] entry",
                    raw.slug,
                    int_name,
                    server_name,
                    server_name,
                );
            }

            resolved_integrations.insert(int_name.clone(), instance);
        }

        // Validate: no two integrations contribute MCP servers with the same name.
        {
            let mut seen_int_servers: HashMap<String, &str> = HashMap::new();
            for (int_name, integration) in &resolved_integrations {
                for (server_name, _) in integration.mcp_servers() {
                    if let Some(first) = seen_int_servers.get(&server_name) {
                        panic!(
                            "app {:?}: integrations {:?} and {:?} both contribute \
                             MCP server {:?}",
                            raw.slug, first, int_name, server_name,
                        );
                    }
                    seen_int_servers.insert(server_name, int_name);
                }
            }
        }

        // --- Resolve per-app state directory ---
        // Must come after container_spawn is built (we need its home_dir).
        // Containerized: piggyback on the existing home_dir mount so the state
        // dir is automatically visible inside the container via path_mapper.
        // Bare: $XDG_RUNTIME_DIR/brenn/<slug>; per-uid via XDG_RUNTIME_DIR
        //   semantics on systemd hosts; pruned at logout.
        let state_dir = if let Some(ref spawn) = container_spawn {
            spawn.home_dir.join(".config").join("brenn").join(&raw.slug)
        } else {
            runtime_dir.join("brenn").join(&raw.slug)
        };
        // TODO(security-host-paths-follow-agent-symlinks): create_dir_all follows a
        // symlinked ancestor and creates directories at its target; the check below
        // catches only a target inside the working directory or a repo mount.
        std::fs::create_dir_all(&state_dir).unwrap_or_else(|e| {
            panic!(
                "app {:?}: failed to create state_dir {}: {e}",
                raw.slug,
                state_dir.display(),
            )
        });
        tracing::info!(
            app = %raw.slug,
            dir = %state_dir.display(),
            "resolved per-app state_dir",
        );
        assert_state_dir_outside_trees(&raw.slug, &state_dir, &working_dir, &resolved_mounts);

        let resolved = AppConfig {
            slug: raw.slug.clone(),
            name: raw.name.clone().unwrap_or_else(|| raw.slug.clone()),
            description: raw.description.clone().unwrap_or_default(),
            icon: raw.icon.clone().unwrap_or_default(),
            working_dir: working_dir.clone(),
            model: app_model,
            models: raw.models.clone(),
            single_instance: raw.single_instance,
            singleton: raw.singleton,
            persistent: raw.persistent,
            idle_timeout: if raw.persistent {
                Some(std::time::Duration::from_secs(
                    raw.idle_timeout_secs.unwrap_or(1800),
                ))
            } else {
                None
            },
            compaction: if has_compact_settings {
                Some(CompactionConfig {
                    reminder_pct: raw
                        .compact_reminder_pct
                        .unwrap_or(CompactionConfig::DEFAULT_REMINDER_PCT),
                    soft_pct: raw
                        .compact_soft_pct
                        .unwrap_or(CompactionConfig::DEFAULT_SOFT_PCT),
                    red_pct: raw
                        .compact_red_pct
                        .unwrap_or(CompactionConfig::DEFAULT_RED_PCT),
                    hard_pct: raw
                        .compact_hard_pct
                        .unwrap_or(CompactionConfig::DEFAULT_HARD_PCT),
                    reminder_tokens: raw.compact_reminder_tokens,
                    soft_tokens: raw.compact_soft_tokens,
                    red_tokens: raw.compact_red_tokens,
                    hard_tokens: raw.compact_hard_tokens,
                    idle_duration: std::time::Duration::from_secs(
                        raw.compact_idle_secs
                            .unwrap_or(CompactionConfig::DEFAULT_IDLE_SECS),
                    ),
                })
            } else {
                None
            },
            idle_hook_secs: raw.idle_hook_secs.unwrap_or(270),
            allowed_users: raw.allowed_users.clone(),
            disabled_tools: raw.disabled_tools.clone(),
            mcp_servers: raw.mcp_servers.clone(),
            multiuser: raw.multiuser,
            prefix_username: raw.prefix_username.unwrap_or(raw.multiuser),
            prefix_timestamp: raw.prefix_timestamp.unwrap_or(raw.multiuser),
            prefix_device: raw.prefix_device.unwrap_or(true),
            path_mapper,
            container_spawn,
            start_hooks: raw.start_hooks.clone().unwrap_or_default(),
            post_pull_hooks: raw.post_pull_hooks.clone().unwrap_or_default(),
            startup_hooks: raw.startup_hooks.clone().unwrap_or_default(),
            cc_extra_args: raw.cc_extra_args.clone(),
            env: raw.env.clone(),
            claude_profiles: raw.claude_profiles.clone(),
            conversation_epoch: raw.conversation_epoch.clone(),
            context_handoff,
            approval_rules: raw.approval_rules.clone(),
            attachment_targets,
            integrations: resolved_integrations,
            mounts: resolved_mounts,
            history_replay_limit: raw
                .history_replay_limit
                .unwrap_or(DEFAULT_HISTORY_REPLAY_LIMIT),
            frontmatter: raw.frontmatter.clone(),
            state_dir,
            tool_socket_root: tool_socket_root.clone(),
            // Per-app `[app.messaging]` is resolved in a follow-up pass below
            // (after the directory of channels is built). Default to None
            // here so the field stays compatible with apps that don't enable
            // messaging.
            messaging: None,
            // Stamp the global `[messaging].default_send_budget` on every
            // app so `AppConfig::messaging_send_budget()` returns the
            // operator's configured default for apps without a
            // per-app override (or any messaging block at all).
            messaging_default_send_budget: config.messaging.default_send_budget,
            // Access policy is built in the `resolve_access_policies` follow-up
            // phase (after all other phases). Default (empty, deny-everything)
            // here; populated from explicit `grants`/`[app.acl.*]` later.
            policy: std::sync::Arc::new(crate::access::AppPolicy::default()),
            // Derived in the same follow-up phase, from the app slug and the
            // `[llm_chat]` prefix. Default (deny-everything) here.
            chat_harness_policy: std::sync::Arc::new(crate::access::AppPolicy::default()),
            // Per-app pwa_push block: carry through as-is; validation happens
            // in `resolve_pwa_push_layer`.
            pwa_push: raw.pwa_push.clone(),
            webhook_subscriptions: vec![],
        };

        // Refuse an agent `env` key that Brenn or any integration may emit.
        // Uses `env_var_names` (declared keys), not `env_vars` (currently
        // emitted keys), because an integration may emit nothing yet at
        // resolve time.
        if !resolved.env.is_empty() {
            let mut emitted: BTreeMap<String, String> = resolved
                .integrations
                .iter()
                .flat_map(|(name, i)| {
                    i.env_var_names()
                        .iter()
                        .map(move |key| (key.to_string(), format!("integration `{name}`")))
                })
                .collect();
            emitted.insert(
                crate::integration::GRAF_USER_TZ_VAR.to_string(),
                "the per-session timezone Brenn sets for every agent".to_string(),
            );
            emitted.insert(
                brenn_tool_proto::SOCKET_ENV.to_string(),
                "the tool socket Brenn binds for every conversation".to_string(),
            );
            for (key, source) in &emitted {
                assert!(
                    !resolved.env.contains_key(key),
                    "app {:?}: `env` sets {key:?}, which {source} already supplies to the \
                     Claude Code process; drop it from `env`",
                    raw.slug,
                );
            }
        }

        let prev = apps.insert(raw.slug.clone(), resolved);
        assert!(prev.is_none(), "duplicate app slug {:?}", raw.slug,);
    }
    // --- Per-clone validation (primary ownership, webhook prereqs) ---
    //
    // Primary ownership is scoped to a clone (a slug), which can be mounted
    // by multiple apps. We have to wait until all apps are resolved to see
    // every mount of a given slug and apply the rules:
    //
    //   0 RW mounts         → no primary; any `primary = true` declaration
    //                         is a config error (you can't be primary on a
    //                         clone that nobody can write). Conflicts on
    //                         RO-only clones surface via AlertDispatcher at
    //                         runtime.
    //   1 RW mount          → implicit primary; we set `primary = true` on
    //                         that mount whether or not it declared so.
    //   >=2 RW mounts       → exactly one must declare `primary = true`.
    //                         Zero or >1 declarations → panic.
    //
    // Non-RW (ReadOnly) mounts are never primary.
    validate_primary_ownership(&mut apps);

    // --- Messaging ---
    //
    // Validate channels / per-app `messaging` blocks and stash the
    // resolved messaging config on each `AppConfig`. The directory itself
    // (with subscribers populated) is rebuilt from the same source by
    // `build_messaging_directory` at server startup; the apps' resolved
    // configs carry every fact a hot path needs.
    //
    // The tuning is local to this pass, and deliberately not returned: it is a
    // pure function of the document, and every mint site derives it from the
    // document it is minting for rather than from a boot-time snapshot.
    let system_channel_tuning =
        crate::messaging::config::build_system_channel_tuning(&config.channels, &config.messaging);
    resolve_messaging_layer(
        &config.channels,
        &config.messaging,
        &system_channel_tuning,
        mqtt_clients,
        &config.apps,
        &mut apps,
    );

    // WASM-consumer / app slug disjointness is a namespace invariant that
    // directory-keyed WASM resources rely on: identities and other per-owner
    // resources are addressed by the raw, unprefixed owner slug (no `wasm:`/`app:`
    // prefix), so a shared slug would let one owner's resource resolve against the
    // other's. Refuse to start on a collision.
    for consumer in &config.wasm_consumers {
        assert!(
            !apps.contains_key(&consumer.slug),
            "config: [[wasm_consumer]] slug {:?} collides with an [[app]] slug — per-owner \
             resources are keyed by the raw owner slug with no namespace prefix, so a shared \
             slug would let one owner resolve against the other's; rename the WASM consumer or \
             the app so their slugs are disjoint",
            consumer.slug,
        );
    }

    for (app_slug, subs) in webhook_subscriptions {
        if let Some(app) = apps.get_mut(app_slug) {
            app.webhook_subscriptions = subs.clone();
        }
    }

    // Runs after the other phases so MQTT client slugs in ACL matchers can be
    // cross-checked against the resolved client set.
    resolve_access_policies(config, &mut apps, mqtt_clients);

    if let Some(refusal) = pwa_push_grant_without_section(config) {
        panic!("{refusal}");
    }
    // The document-level predicate above checks the raw grant list; this
    // checks the resolved map. Both must agree: a resolved PwaPush grant
    // without a [pwa_push] section panics at runtime in the push dispatch
    // handler, and any future grant source the raw list does not name would
    // slip past the predicate above.
    if config.pwa_push.subject.is_none() {
        for app in apps.values() {
            assert!(
                !app.pwa_push_enabled(),
                "app {:?} resolves to a PwaPush grant but no [pwa_push] section is declared — \
                 declare [pwa_push] with a subject and keypair_file, or drop the grant",
                app.slug,
            );
        }
    }

    apps
}

/// The refusal earned by an agent that needs `compact_*` settings and has none,
/// or `None` when there is no such agent. A singleton's one conversation would
/// grow without bound, and it has no button for a new one. An agent with
/// `context_handoff` would never be asked to hand off.
///
/// Reads only the document, never the environment. Returns the first offending
/// agent in document order.
pub fn missing_compaction_settings(config: &BrennConfig) -> Option<String> {
    let raw = config.apps.iter().find(|raw| {
        (raw.singleton || raw.context_handoff.is_some()) && !raw.has_compact_settings()
    })?;
    let (who, why) = if raw.singleton {
        (
            "singleton apps require",
            "the conversation never ends, and they decide when it is compacted or, with \
             `context_handoff`, handed off",
        )
    } else {
        (
            "`context_handoff` requires",
            "a handoff needs a threshold to start",
        )
    };
    Some(format!(
        "app {:?}: {who} compaction settings (at minimum, set `compact_soft_pct`): {why}",
        raw.slug,
    ))
}

/// The refusal an agent whose `grants` name `PwaPush` earns while no
/// `[pwa_push]` section is declared, or `None` when the pairing holds.
///
/// The push layer exists for the life of the process iff `[pwa_push]` is
/// declared, so a grant that converges at reload must not be what decides
/// whether the layer is present.
///
/// A predicate over the document rather than over the resolved map, so the
/// question is askable where no map exists — `config-check` runs no resolver
/// and reads no environment.
///
/// Returns the first offending agent in document order.
pub fn pwa_push_grant_without_section(config: &BrennConfig) -> Option<String> {
    if config.pwa_push.subject.is_some() {
        return None;
    }
    let slug = config
        .apps
        .iter()
        .find(|raw| {
            raw.grants
                .contains(&brenn_envelope::grants::AppCapability::PwaPush)
        })
        .map(|raw| raw.slug.clone())?;
    Some(format!(
        "app {slug:?} has the PwaPush policy grant but no [pwa_push] section is declared — \
         declare [pwa_push] with a subject and keypair_file, or drop the grant",
    ))
}

/// Validate top-level `[[channel]]` and per-app `[app.messaging]` blocks,
/// populating `AppConfig::messaging` on each app that participates in
/// messaging. Panics on any validation failure (see
/// `crate::messaging::config` for the rules).
///
/// The directory the subscriptions resolve against holds the declared
/// channels plus one `mqtt:` ingress channel per distinct address an agent
/// subscribes to: such a channel has no declaring block, and a subscription
/// naming it is what brings it into being.
fn resolve_messaging_layer(
    channels: &[crate::messaging::config::ChannelConfigRaw],
    defaults: &crate::messaging::config::MessagingGlobalConfig,
    tuning: &crate::messaging::config::SystemChannelTuning,
    mqtt_clients: &IndexMap<String, crate::mqtt::config::MqttClientIdentity>,
    raw_apps: &[AppConfigRaw],
    apps: &mut IndexMap<String, AppConfig>,
) {
    let mut entries = crate::messaging::config::build_channel_entries(channels, defaults);
    let minted = crate::mqtt::config::resolve_mqtt_ingress_channels(
        crate::mqtt::config::app_mqtt_subscription_addresses(raw_apps),
        mqtt_clients,
    );
    entries.extend(minted.iter().map(|channel| {
        crate::messaging::config::mqtt_ingress_channel_entry(
            &channel.address.channel_address,
            channel.address.channel_uuid,
            tuning,
            defaults,
        )
    }));
    let directory = crate::messaging::MessagingDirectory::with_entries(entries);

    for raw in raw_apps {
        let Some(raw_msg) = raw.messaging.as_ref() else {
            continue;
        };
        let resolved =
            crate::messaging::config::resolve_app_messaging(raw, raw_msg, defaults, &directory);
        if let Some(app) = apps.get_mut(&raw.slug) {
            app.messaging = Some(resolved);
        }
    }
}

/// Build each LLM app's resolved `AppPolicy` from its explicit `grants` +
/// `[app.acl.*]` config and stamp it onto the app's `AppConfig::policy`. Runs
/// as the last resolution phase.
///
/// The policy is built solely from the operator's explicit `grants`/`acl`.
/// `build_app_policy` panics on a duplicate grant or an invalid matcher
/// (operator-authored config, fail-fast), including an
/// `mqtt_subscribe`/`mqtt_publish` matcher naming a client absent from
/// the MQTT client identity map.
///
/// The app's derived chat-harness policy is stamped beside the authored one, on
/// its own field: the harness's chat-tree authority never enters `policy`, so
/// the app's LLM sees only what the operator wrote.
fn resolve_access_policies(
    config: &BrennConfig,
    apps: &mut IndexMap<String, AppConfig>,
    mqtt_clients: &IndexMap<String, crate::mqtt::config::MqttClientIdentity>,
) {
    for raw in &config.apps {
        let Some(app) = apps.get_mut(&raw.slug) else {
            continue;
        };
        let mut policy = crate::access::resolve::build_app_policy(
            &raw.slug,
            &raw.grants,
            &raw.acl,
            mqtt_clients,
        );
        // Resolve tool grants into the same policy: explicit `[[app.tool_grant]]`
        // tables plus an implicit `git-repo-pull` grant derived from the app's
        // git mounts (mounted ⇒ pullable). Mounts are resolved in an earlier
        // phase, so `app.mounts` is fully populated here.
        let owner = format!("app {:?}", raw.slug);
        let mount_slugs: Vec<String> = app.mounts.iter().map(|m| m.slug.clone()).collect();
        policy.tool_grants =
            crate::tools::config::resolve_app_tool_grants(&owner, &raw.tool_grants, &mount_slugs);
        crate::config::assert_api_request_clauses(config, &owner, &policy.tool_grants);
        warn_granted_publish_no_matcher(&raw.slug, &policy);
        app.policy = std::sync::Arc::new(policy);
        app.chat_harness_policy = std::sync::Arc::new(config.llm_chat.harness_policy(&raw.slug));
    }
}

/// Resolution-time startup warning for the deny-by-default publish hole: an
/// app that holds a *publish*
/// grant but authored **no** corresponding publish matcher resolves to a
/// deny-all publish policy — every publish it attempts is silently denied at the
/// action site. This is a legitimate intermediate state (a deferred/empty ACL),
/// so it is a non-fatal warning, **not** a panic. Mirrors the subscribe side's
/// existing posture and the granted-but-no-matcher mitigation the design names.
fn warn_granted_publish_no_matcher(app_slug: &str, policy: &crate::access::AppPolicy) {
    use brenn_envelope::grants::AppCapability;

    // `grant_token` (config `grants` spelling) and `acl_table` (`[[app.acl.*]]`
    // block name) differ only for `MessagingPublish`, whose ACL is `brenn_publish`.
    // The ACL lists have different matcher types, so emptiness is precomputed here
    // (a boot-time, per-app check — cost is irrelevant).
    let checks: [(AppCapability, bool, &str, &str); 3] = [
        (
            AppCapability::MessagingPublish,
            policy.acls.brenn_publish.is_empty(),
            "messaging_publish",
            "brenn_publish",
        ),
        (
            AppCapability::MqttPublish,
            policy.acls.mqtt_publish.is_empty(),
            "mqtt_publish",
            "mqtt_publish",
        ),
        (
            AppCapability::EphemeralPublish,
            policy.acls.ephemeral_publish.is_empty(),
            "ephemeral_publish",
            "ephemeral_publish",
        ),
    ];

    for (grant, acl_empty, grant_token, acl_table) in checks {
        if policy.has_grant(grant) && acl_empty {
            tracing::warn!(
                app_slug = %app_slug,
                "app holds the {grant_token} grant but has no `{acl_table}` ACL matcher \
                 — it resolves to a deny-all publish policy; author an \
                 [[app.acl.{acl_table}]] matcher",
            );
        }
    }
}

/// Panic if `state_dir` lies inside the working directory or a repo mount. The
/// state directory holds the app's secrets inbox; the file route serves the
/// working directory, and every repo tree can be staged and pushed.
fn assert_state_dir_outside_trees(
    slug: &str,
    state_dir: &std::path::Path,
    working_dir: &std::path::Path,
    mounts: &[ResolvedMount],
) {
    let state = canonical_with_missing_tail(state_dir);
    let roots = std::iter::once(working_dir).chain(mounts.iter().map(|m| m.host_path.as_path()));
    for root in roots {
        let canonical_root = canonical_with_missing_tail(root);
        assert!(
            !state.starts_with(&canonical_root),
            "app {slug:?}: state_dir {} ({}) is inside {} ({}); the secrets directory \
             under it would be served and could be committed",
            state_dir.display(),
            state.display(),
            root.display(),
            canonical_root.display(),
        );
    }
}

/// Canonicalize the longest existing ancestor of `path` and append the
/// components below it unchanged. A repo mount may not be cloned yet at
/// resolution, so its own path need not exist.
pub(crate) fn canonical_with_missing_tail(path: &std::path::Path) -> std::path::PathBuf {
    let mut existing = path;
    let mut tail: Vec<&std::ffi::OsStr> = Vec::new();
    loop {
        let probe = if existing.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            existing
        };
        match std::fs::canonicalize(probe) {
            Ok(mut out) => {
                out.extend(tail.iter().rev());
                return out;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let name = existing
                    .file_name()
                    .unwrap_or_else(|| panic!("cannot canonicalize {}: {e}", path.display()));
                tail.push(name);
                existing = existing
                    .parent()
                    .unwrap_or_else(|| panic!("cannot canonicalize {}: {e}", path.display()));
            }
            Err(e) => panic!("cannot canonicalize {}: {e}", path.display()),
        }
    }
}

/// Per-clone primary-ownership validation.
/// Runs after all apps have been resolved. Panics on ambiguity. Promotes
/// the single RW mount on a one-RW clone to implicit primary in place.
fn validate_primary_ownership(apps: &mut IndexMap<String, AppConfig>) {
    // Group every mount by slug, retaining enough info to (a) validate rules
    // and (b) mutate the mount later (via (app_slug, mount_index)).
    let mut groups: HashMap<String, Vec<(String, usize)>> = HashMap::new();
    for app in apps.values() {
        for (idx, mount) in app.mounts.iter().enumerate() {
            groups
                .entry(mount.slug.clone())
                .or_default()
                .push((app.slug.clone(), idx));
        }
    }

    // Two-phase: collect promotions (and panic on any ambiguity) while
    // holding only immutable refs, then apply mutations in a second pass.
    // Promotion is the only non-panic action; `Option` encodes it directly.
    let mut to_promote: Vec<(String, usize)> = Vec::new();

    for (slug, mounts) in &groups {
        let rw: Vec<&(String, usize)> = mounts
            .iter()
            .filter(|(app_slug, idx)| {
                let app = apps.get(app_slug).expect("app must exist");
                app.mounts[*idx].access == AccessLevel::ReadWrite
            })
            .collect();

        // RO-only: no primary allowed, anywhere on this clone.
        if rw.is_empty() {
            for (app_slug, idx) in mounts {
                let app = apps.get(app_slug).expect("app must exist");
                assert!(
                    !app.mounts[*idx].primary,
                    "repo {slug:?}: app {app_slug:?} declares `primary = true` \
                     on a clone with no read-write mounts. Primary ownership \
                     is meaningless without at least one writer.",
                );
            }
            continue;
        }

        // Any `primary = true` declaration on a non-RW mount is invalid.
        for (app_slug, idx) in mounts {
            let app = apps.get(app_slug).expect("app must exist");
            let mount = &app.mounts[*idx];
            if mount.access != AccessLevel::ReadWrite && mount.primary {
                panic!(
                    "repo {slug:?}: app {app_slug:?} declares `primary = true` \
                     on a read-only mount. Only read-write mounts may be primary.",
                );
            }
        }

        // Count explicit primary declarations among the RW mounts.
        let declared: Vec<&(String, usize)> = rw
            .iter()
            .copied()
            .filter(|(app_slug, idx)| {
                apps.get(app_slug).expect("app must exist").mounts[*idx].primary
            })
            .collect();

        match (rw.len(), declared.len()) {
            (1, 0) => {
                // Single-RW-mount clone: promote to implicit-primary.
                to_promote.push((rw[0].0.clone(), rw[0].1));
            }
            (1, 1) => {} // already primary=true; fine.
            (_, 1) => {} // >=2 RW, exactly one declared; fine.
            (_, 0) => {
                let candidates: Vec<String> = rw.iter().map(|(app, _)| app.clone()).collect();
                panic!(
                    "repo {slug:?}: has {n} read-write mounts but no mount declares \
                     `primary = true`. Exactly one of these must set `primary = true`: {candidates:?}.",
                    n = rw.len(),
                );
            }
            (_, _) => {
                let conflicting: Vec<String> =
                    declared.iter().map(|(app, _)| app.clone()).collect();
                panic!(
                    "repo {slug:?}: multiple mounts declare `primary = true` ({conflicting:?}). \
                     Exactly one primary per clone.",
                );
            }
        }
    }

    for (app_slug, idx) in to_promote {
        let app = apps.get_mut(&app_slug).expect("app must exist");
        app.mounts[idx].primary = true;
    }
}

/// Validate `server.public_url` at config load time.
///
/// The field is **required**. It is the message source identifier stamped on
/// every published message, and messaging is configured in every real
/// deployment — a Brenn with no apps, no channels and no surfaces has nothing to
/// serve. Absence is a config error, refused here before any subsystem starts.
///
/// Rejects:
/// - A missing or empty value.
/// - Raw bytes that are control characters (`b < 0x20` or `b == 0x7F`), which
///   URL parsers would silently percent-encode rather than reject.
/// - Values that are not syntactically valid URLs per the `url` crate.
///
/// # Panics
///
/// Panics with a message identifying the offending byte or parse error so the
/// operator can fix the config without reading source.
fn validate_public_url(server: &ServerConfig) {
    let url_str = server.public_url.as_deref().unwrap_or_else(|| {
        panic!(
            "config: server.public_url is required — it is the externally-visible \
             URL Brenn stamps as the source of every published message and mentions \
             in runbooks and alerts. Set it to the public HTTPS URL in front of the \
             reverse proxy (e.g. \"https://brenn.example.com\", no trailing slash). \
             Refusing to start (fail-fast on invalid config)."
        )
    });
    assert!(
        !url_str.is_empty(),
        "config: server.public_url is set but empty — it is required and must be a \
         well-formed URL. Refusing to start (fail-fast on invalid config).",
    );

    // Check for control characters before URL parsing: url::Url would
    // percent-encode these rather than reject them.
    for (i, b) in url_str.bytes().enumerate() {
        if b < 0x20 || b == 0x7F {
            panic!(
                "config: server.public_url contains a control character at byte \
                 position {i} (value 0x{b:02X}): {:?}",
                url_str,
            );
        }
    }

    if let Err(e) = url::Url::parse(url_str) {
        panic!(
            "config: server.public_url is not a valid URL: {e}\n  value: {:?}",
            url_str,
        );
    }
}

/// Maximum accepted value for `server.trusted_proxy_hops`.
///
/// A hard cap (not itself configurable) on the trusted-proxy chain depth. No
/// real self-hosted topology places 8+ trusted proxies in front of an app, and
/// an over-count is a security regression (selects an attacker-controlled
/// `X-Forwarded-For` token), so a fat-fingered large value must be a startup
/// panic rather than a silent spoof.
const MAX_TRUSTED_PROXY_HOPS: u8 = 8;

/// Validate `server.trusted_proxy_hops` at config load time.
///
/// # Panics
///
/// Panics when the value exceeds [`MAX_TRUSTED_PROXY_HOPS`], so an absurd
/// trusted-chain depth fails fast at startup instead of re-opening client-IP
/// spoofing at runtime.
fn validate_trusted_proxy_hops(server: &ServerConfig) {
    if server.trusted_proxy_hops > MAX_TRUSTED_PROXY_HOPS {
        panic!(
            "config: server.trusted_proxy_hops = {} exceeds the maximum of {}; \
             this must equal the number of trusted proxies appending to \
             X-Forwarded-For, and no supported topology has that many",
            server.trusted_proxy_hops, MAX_TRUSTED_PROXY_HOPS,
        );
    }
}

/// Place an agent's facts file. Panics on a block that config lowering should
/// have refused.
fn resolve_context_handoff(
    app: &AppConfigRaw,
    handoff: &ContextHandoffRaw,
    mounts: &[ResolvedMount],
    working_dir: &std::path::Path,
    container_working_dir: Option<&std::path::Path>,
) -> ContextHandoff {
    let slug = &app.slug;
    let store = match (&handoff.file, &handoff.mount) {
        (None, None) => FactsStore::Brenn,
        (None, Some(mount)) => {
            panic!("BUG: app {slug:?}: context_handoff names mount {mount:?} but no file")
        }
        (Some(file), mount) => {
            assert!(
                context_handoff::is_plain_relative(file),
                "BUG: app {slug:?}: context_handoff file {file:?} is not a plain relative path"
            );
            assert!(
                !context_handoff::has_stray_brace(file),
                "BUG: app {slug:?}: context_handoff file {file:?} has a stray brace"
            );
            assert!(
                app.singleton || context_handoff::has_conversation_placeholder(file),
                "BUG: app {slug:?}: context_handoff file {file:?} is shared by the \
                 conversations of an app that is not a singleton"
            );
            let (host_root, visible_root, mount) = match mount {
                Some(mount) => {
                    let mount = mounts
                        .iter()
                        .find(|resolved| resolved.slug == *mount)
                        .unwrap_or_else(|| {
                            panic!("BUG: app {slug:?}: context_handoff names no mount of the app: {mount:?}")
                        });
                    (
                        mount.host_path.as_path(),
                        mount.visible_path(app.container.is_some()),
                        Some(mount),
                    )
                }
                None => (
                    working_dir,
                    container_working_dir.unwrap_or(working_dir),
                    mounts.iter().find(|resolved| resolved.is_working_dir),
                ),
            };
            FactsStore::AgentFile {
                host_root: host_root.to_path_buf(),
                relative: file.clone(),
                agent_path: visible_root.join(file),
                read_only: mount.is_some_and(|mount| mount.access == AccessLevel::ReadOnly),
            }
        }
    };
    let defaults = ContextHandoff::with_defaults(store);
    ContextHandoff {
        target_chars: handoff.target_chars.unwrap_or(defaults.target_chars),
        chat_history_chars: handoff
            .chat_history_chars
            .unwrap_or(defaults.chat_history_chars),
        bus_message_chars: handoff
            .bus_message_chars
            .unwrap_or(defaults.bus_message_chars),
        store: defaults.store,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::AppPolicy;
    use crate::access::acl::ChannelMatcher;
    use brenn_envelope::grants::AppCapability;
    use tracing_test::traced_test;

    #[traced_test]
    #[test]
    fn ephemeral_publish_grant_without_matcher_warns() {
        let policy = AppPolicy::with_grants(&[AppCapability::EphemeralPublish]);
        warn_granted_publish_no_matcher("demo-app", &policy);
        assert!(logs_contain(
            "app holds the ephemeral_publish grant but has no `ephemeral_publish` ACL"
        ));
        assert!(logs_contain("demo-app"));
    }

    #[traced_test]
    #[test]
    fn ephemeral_publish_grant_with_matcher_does_not_warn() {
        let mut policy = AppPolicy::with_grants(&[AppCapability::EphemeralPublish]);
        policy
            .acls
            .ephemeral_publish
            .push(ChannelMatcher::Exact("protobar-demo".to_string()));
        warn_granted_publish_no_matcher("demo-app", &policy);
        assert!(!logs_contain("ephemeral_publish grant but has no"));
    }
}
