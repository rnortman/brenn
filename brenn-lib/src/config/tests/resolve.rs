use super::*;
use crate::config::ResolvedConfig;
use crate::config::test_app_config;
use crate::integration::IntegrationRegistry;

// -----------------------------------------------------------------------
// validate_and_resolve
// -----------------------------------------------------------------------

#[test]
fn validate_resolves_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        claude_defaults: ClaudeDefaultsConfig {
            model: "sonnet".to_string(),
            ..Default::default()
        },
        apps: vec![AppConfigRaw {
            slug: "pfin".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
    assert_eq!(apps.len(), 1);
    let app = &apps["pfin"];
    assert_eq!(app.name, "pfin"); // defaults to slug
    assert_eq!(app.model, "sonnet"); // from claude_defaults
}

/// Resolution creates the tool socket root at 0700 and leaves what is already
/// under the runtime dir alone: another server under this uid may hold live
/// sockets there.
#[test]
fn validate_creates_the_tool_socket_root_without_clearing_it() {
    use std::os::unix::fs::PermissionsExt;

    let work = tempfile::tempdir().unwrap();
    let runtime = tempfile::tempdir().unwrap();
    std::fs::set_permissions(runtime.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let runtime_dir = crate::runtime_dir::validate_runtime_dir(runtime.path().to_path_buf());
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pfin".to_string(),
            working_dir: Some(work.path().to_path_buf()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let resolve = || {
        validate_and_resolve(&config, &IntegrationRegistry::new(vec![]), &runtime_dir);
    };

    resolve();
    let root = crate::runtime_dir::tool_socket_root(&runtime_dir);
    let mode = std::fs::metadata(&root).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o700);

    let other = crate::runtime_dir::tool_socket_dir(&root, "e2e", 1);
    std::fs::create_dir(&other).unwrap();
    std::fs::write(crate::runtime_dir::tool_socket_in(&other), b"").unwrap();
    let state = runtime_dir.join("brenn").join("pfin");
    std::fs::write(state.join("keep"), b"x").unwrap();

    resolve();
    assert!(crate::runtime_dir::tool_socket_in(&other).exists());
    assert!(state.join("keep").is_file());
}

#[test]
fn validate_per_app_model_override() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        claude_defaults: ClaudeDefaultsConfig {
            model: "sonnet".to_string(),
            ..Default::default()
        },
        apps: vec![AppConfigRaw {
            slug: "pfin".to_string(),
            name: Some("Personal Finance".to_string()),
            working_dir: Some(dir.path().to_path_buf()),
            model: Some("opus".to_string()),
            single_instance: true,
            allowed_users: vec!["alice".to_string()],
            disabled_tools: vec!["Bash".to_string()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
    let app = &apps["pfin"];
    assert_eq!(app.name, "Personal Finance");
    assert_eq!(app.model, "opus"); // per-app override
    assert!(app.single_instance);
    assert_eq!(app.allowed_users, vec!["alice"]);
    assert_eq!(app.disabled_tools, vec!["Bash"]);
}

// -----------------------------------------------------------------------
// models allow-list
// -----------------------------------------------------------------------

/// One app carrying the given allow-list, on a `sonnet` global default.
fn models_config(
    dir: &std::path::Path,
    model: Option<&str>,
    models: Option<Vec<&str>>,
) -> BrennConfig {
    BrennConfig {
        server: super::test_server_config(),
        claude_defaults: ClaudeDefaultsConfig {
            model: "sonnet".to_string(),
            ..Default::default()
        },
        apps: vec![AppConfigRaw {
            slug: "pfin".to_string(),
            working_dir: Some(dir.to_path_buf()),
            model: model.map(str::to_string),
            models: models.map(|m| m.into_iter().map(str::to_string).collect()),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn resolve_models_config(config: &BrennConfig) -> ResolvedConfig {
    validate_and_resolve(
        config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    )
}

#[test]
fn models_absent_resolves_to_none() {
    let dir = tempfile::tempdir().unwrap();
    let config = models_config(dir.path(), None, None);
    let ResolvedConfig { apps, .. } = resolve_models_config(&config);
    assert_eq!(apps["pfin"].models, None);
}

#[test]
fn models_present_with_member_default_preserves_list() {
    let dir = tempfile::tempdir().unwrap();
    let config = models_config(
        dir.path(),
        Some("opus[1m]"),
        Some(vec!["opus[1m]", "sonnet"]),
    );
    let ResolvedConfig { apps, .. } = resolve_models_config(&config);
    let app = &apps["pfin"];
    assert_eq!(app.model, "opus[1m]");
    assert_eq!(
        app.models.as_deref(),
        Some(["opus[1m]".to_string(), "sonnet".to_string()].as_slice()),
    );
}

#[test]
fn models_falls_back_to_claude_default_when_model_unset() {
    let dir = tempfile::tempdir().unwrap();
    let config = models_config(dir.path(), None, Some(vec!["sonnet"]));
    let ResolvedConfig { apps, .. } = resolve_models_config(&config);
    assert_eq!(apps["pfin"].model, "sonnet");
}

#[test]
#[should_panic(expected = "empty `models` list")]
fn models_empty_list_is_a_config_error() {
    let dir = tempfile::tempdir().unwrap();
    let config = models_config(dir.path(), None, Some(vec![]));
    resolve_models_config(&config);
}

#[test]
#[should_panic(expected = "duplicate entry")]
fn models_duplicate_entry_is_a_config_error() {
    let dir = tempfile::tempdir().unwrap();
    let config = models_config(dir.path(), Some("sonnet"), Some(vec!["sonnet", "sonnet"]));
    resolve_models_config(&config);
}

#[test]
#[should_panic(expected = "is not in `models`")]
fn models_excluding_per_app_model_is_a_config_error() {
    let dir = tempfile::tempdir().unwrap();
    let config = models_config(dir.path(), Some("opus[1m]"), Some(vec!["sonnet"]));
    resolve_models_config(&config);
}

#[test]
#[should_panic(expected = "is not in `models`")]
fn models_excluding_claude_defaults_fallback_is_a_config_error() {
    let dir = tempfile::tempdir().unwrap();
    let config = models_config(dir.path(), None, Some(vec!["opus[1m]"]));
    resolve_models_config(&config);
}

#[test]
#[should_panic(expected = "at least one [[app]] must be defined")]
fn validate_no_apps_panics() {
    let config = BrennConfig::default();
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "invalid app slug")]
fn validate_invalid_slug_uppercase_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "PFin".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "invalid app slug")]
fn validate_invalid_slug_leading_hyphen_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "-pfin".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "invalid app slug")]
fn validate_invalid_slug_special_chars_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "my_app".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "duplicate app slug")]
fn validate_duplicate_slugs_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![
            AppConfigRaw {
                slug: "pfin".to_string(),
                working_dir: Some(dir.path().to_path_buf()),
                ..Default::default()
            },
            AppConfigRaw {
                slug: "pfin".to_string(),
                working_dir: Some(dir.path().to_path_buf()),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
}

#[test]
#[should_panic(expected = "does not exist or is not a directory")]
fn validate_nonexistent_working_dir_panics() {
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pfin".to_string(),
            working_dir: Some(PathBuf::from("/nonexistent/path")),
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "singleton")]
fn validate_singleton_multiuser_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pa".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            singleton: true,
            compact_reminder_pct: Some(60),
            multiuser: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "requires a non-empty `allowed_users` list")]
fn validate_multiuser_without_allowed_users_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "collab".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            multiuser: true,
            allowed_users: vec![], // empty — must panic
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "singleton apps require compaction")]
fn validate_singleton_requires_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pa".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            singleton: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
fn an_agent_that_is_not_a_singleton_can_have_thresholds() {
    let dir = tempfile::tempdir().unwrap();
    for context_handoff in [None, Some(ContextHandoffRaw::default())] {
        let config = BrennConfig {
            server: super::test_server_config(),
            apps: vec![AppConfigRaw {
                slug: "dev".to_string(),
                working_dir: Some(dir.path().to_path_buf()),
                compact_soft_pct: Some(75),
                context_handoff: context_handoff.clone(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let resolved = validate_and_resolve(
            &config,
            &IntegrationRegistry::new(vec![]),
            crate::runtime_dir::test_runtime_dir_once(),
        );
        let app = &resolved.apps["dev"];
        assert!(app.compaction.is_some());
        assert_eq!(app.context_handoff.is_some(), context_handoff.is_some());
    }
}

#[test]
#[should_panic(expected = "a handoff needs a threshold to start")]
fn a_handoff_block_requires_compaction_settings() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "dev".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            context_handoff: Some(ContextHandoffRaw::default()),
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "compact_soft_pct")]
fn validate_compaction_soft_exceeds_hard_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pa".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            singleton: true,
            compact_reminder_pct: Some(50),
            compact_soft_pct: Some(90),
            compact_hard_pct: Some(80),
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "compact_soft_pct")]
fn validate_compaction_soft_exceeds_default_hard_panics() {
    // Setting soft=90 without setting hard should fail because
    // the default hard is 95 and soft must be <= red (default 80).
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pa".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            singleton: true,
            compact_reminder_pct: Some(50),
            compact_soft_pct: Some(90),
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "compact_reminder_pct")]
fn validate_compaction_reminder_exceeds_soft_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pa".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            singleton: true,
            compact_reminder_pct: Some(80), // > soft_pct (75 default)
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "compact_red_pct")]
fn validate_compaction_red_exceeds_hard_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pa".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            singleton: true,
            compact_reminder_pct: Some(50),
            compact_soft_pct: Some(60),
            compact_red_pct: Some(96), // > hard_pct (95 default)
            ..Default::default()
        }],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

/// Build a minimal singleton `AppConfigRaw` with the given
/// `compact_*_tokens` thresholds and a tempdir working directory.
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

#[test]
#[should_panic(expected = "compact_reminder_tokens")]
fn validate_compaction_reminder_tokens_exceeds_soft_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![raw_with_token_thresholds(
            dir.path(),
            Some(200_000),
            Some(150_000), // soft < reminder — invalid.
            None,
            None,
        )],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "compact_soft_tokens")]
fn validate_compaction_soft_tokens_exceeds_red_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![raw_with_token_thresholds(
            dir.path(),
            None,
            Some(300_000),
            Some(200_000), // red < soft — invalid.
            None,
        )],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "compact_red_tokens")]
fn validate_compaction_red_tokens_exceeds_hard_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![raw_with_token_thresholds(
            dir.path(),
            None,
            None,
            Some(400_000),
            Some(300_000), // hard < red — invalid.
        )],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
#[should_panic(expected = "must be >= 1000")]
fn validate_compaction_reminder_tokens_below_1000_panics() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![raw_with_token_thresholds(
            dir.path(),
            Some(200), // Almost certainly meant 200_000.
            None,
            None,
            None,
        )],
        ..Default::default()
    };
    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        crate::runtime_dir::test_runtime_dir_once(),
    );
}

#[test]
fn validate_compaction_soft_tokens_only_succeeds() {
    // Setting only `compact_soft_tokens` (no other compaction fields)
    // should resolve to a CompactionConfig with percentage defaults
    // plus the soft_tokens populated.
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![raw_with_token_thresholds(
            dir.path(),
            None,
            Some(200_000),
            None,
            None,
        )],
        ..Default::default()
    };
    let ResolvedConfig { apps: resolved, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
    let app = resolved.values().next().expect("one app resolved");
    let comp = app.compaction.as_ref().expect("compaction populated");
    assert_eq!(comp.reminder_pct, CompactionConfig::DEFAULT_REMINDER_PCT);
    assert_eq!(comp.soft_pct, CompactionConfig::DEFAULT_SOFT_PCT);
    assert_eq!(comp.red_pct, CompactionConfig::DEFAULT_RED_PCT);
    assert_eq!(comp.hard_pct, CompactionConfig::DEFAULT_HARD_PCT);
    assert_eq!(comp.reminder_tokens, None);
    assert_eq!(comp.soft_tokens, Some(200_000));
    assert_eq!(comp.red_tokens, None);
    assert_eq!(comp.hard_tokens, None);
}

#[test]
fn validate_compaction_mixed_pct_and_tokens_succeeds() {
    // Mixed: percentages for some stages, absolute tokens for others.
    // Each stage's threshold is independent — no cross-validation.
    let dir = tempfile::tempdir().unwrap();
    let mut raw = raw_with_token_thresholds(
        dir.path(),
        None,
        Some(200_000), // soft via tokens
        None,
        Some(500_000), // hard via tokens
    );
    raw.compact_reminder_pct = Some(50); // reminder via pct
    raw.compact_red_pct = Some(78); // red via pct
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![raw],
        ..Default::default()
    };
    let ResolvedConfig { apps: resolved, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
    let app = resolved.values().next().expect("one app resolved");
    let comp = app.compaction.as_ref().expect("compaction populated");
    assert_eq!(comp.reminder_pct, 50);
    assert_eq!(comp.red_pct, 78);
    assert_eq!(comp.soft_tokens, Some(200_000));
    assert_eq!(comp.hard_tokens, Some(500_000));
    assert_eq!(comp.reminder_tokens, None);
    assert_eq!(comp.red_tokens, None);
}

#[test]
fn validate_compaction_idle_default_is_270() {
    // Setting any compaction field with `compact_idle_secs` unset
    // should produce idle_duration = 270s (the prompt-cache TTL margin).
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![raw_with_token_thresholds(
            dir.path(),
            None,
            Some(200_000),
            None,
            None,
        )],
        ..Default::default()
    };
    let ResolvedConfig { apps: resolved, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
    let app = resolved.values().next().expect("one app resolved");
    let comp = app.compaction.as_ref().expect("compaction populated");
    assert_eq!(comp.idle_duration, std::time::Duration::from_secs(270));
}

#[test]
fn user_has_access_empty_allows_all() {
    let app = test_app_config("pfin");
    assert!(app.user_has_access("anyone"));
}

#[test]
fn user_has_access_restricted() {
    let app = AppConfig {
        allowed_users: vec!["alice".to_string()],
        ..test_app_config("pfin")
    };
    assert!(app.user_has_access("alice"));
    assert!(!app.user_has_access("bob"));
}

/// Build a minimal `AppConfig` for `messaging_send_budget` tests.
fn minimal_app_config_for_budget_test(
    messaging: Option<crate::messaging::config::ResolvedMessagingConfig>,
    global_default: u32,
) -> AppConfig {
    AppConfig {
        messaging,
        messaging_default_send_budget: global_default,
        ..test_app_config("test")
    }
}

/// `messaging_send_budget` returns the per-app override when present.
#[test]
fn messaging_send_budget_uses_per_app_override() {
    let messaging = crate::messaging::config::ResolvedMessagingConfig {
        send_budget: 42,
        subscriptions: vec![],
    };
    let app = minimal_app_config_for_budget_test(Some(messaging), 100);
    assert_eq!(app.messaging_send_budget(), 42);
}

/// With no per-app messaging block, `messaging_send_budget` falls
/// back to the global default.
#[test]
fn messaging_send_budget_falls_back_to_global_default() {
    let app = minimal_app_config_for_budget_test(None, 50);
    assert_eq!(app.messaging_send_budget(), 50);
}

/// `messaging_default_send_budget` is hand-set on every `AppConfig`
/// from the global `[messaging].default_send_budget`. The default
/// for `MessagingGlobalConfig` is 100, so an app constructed with
/// that value returns 100.
#[test]
fn messaging_send_budget_default_is_one_hundred() {
    let default = crate::messaging::config::MessagingGlobalConfig::default();
    let app = minimal_app_config_for_budget_test(None, default.default_send_budget);
    assert_eq!(app.messaging_send_budget(), 100);
}

/// `messaging_enabled()` is sourced from the `MessagingPublish`/
/// `MessagingSubscribe` *policy grants*, not from `[app.messaging]` section
/// presence/`enabled`. These tests pin the
/// decoupling so a future re-coupling (re-reading the section) is caught here,
/// not only by incidental downstream coverage.
#[test]
fn messaging_enabled_reads_grant_not_section_present_block_without_grant() {
    // Raw `[app.messaging]` block present and enabled, but no messaging grant on
    // the policy → `messaging_enabled()` is `false` (the section no longer
    // authorizes).
    let messaging = crate::messaging::config::ResolvedMessagingConfig {
        send_budget: 10,
        subscriptions: vec![],
    };
    let app = minimal_app_config_for_budget_test(Some(messaging), 100);
    assert!(
        !app.policy
            .has_grant(brenn_envelope::grants::AppCapability::MessagingPublish)
    );
    assert!(
        !app.policy
            .has_grant(brenn_envelope::grants::AppCapability::MessagingSubscribe)
    );
    assert!(!app.messaging_enabled());
}

#[test]
fn messaging_enabled_reads_grant_not_section_grant_without_block() {
    // No `[app.messaging]` block at all, but a messaging grant is on the policy →
    // `messaging_enabled()` is `true` (the grant is the sole authority). Either
    // grant (publish or subscribe) suffices — both arms of the `||` are pinned
    // so an accidental `&&`, or a dropped arm, regresses a test.
    //
    // Subscribe arm.
    let mut app = minimal_app_config_for_budget_test(None, 100);
    assert!(app.messaging.is_none());
    std::sync::Arc::make_mut(&mut app.policy)
        .grants
        .insert(brenn_envelope::grants::AppCapability::MessagingSubscribe);
    assert!(app.messaging_enabled());

    // Publish arm (a distinct app holding only `MessagingPublish`).
    let mut publish_only = minimal_app_config_for_budget_test(None, 100);
    assert!(publish_only.messaging.is_none());
    std::sync::Arc::make_mut(&mut publish_only.policy)
        .grants
        .insert(brenn_envelope::grants::AppCapability::MessagingPublish);
    assert!(
        !publish_only
            .policy
            .has_grant(brenn_envelope::grants::AppCapability::MessagingSubscribe)
    );
    assert!(publish_only.messaging_enabled());
}

/// `pwa_push_enabled()` is sourced from the `PwaPush` *policy grant*, not from
/// `[app.pwa_push].enabled` section presence. These two tests directly pin the
/// decoupling so a future
/// re-coupling (e.g. re-reading the section as a fallback) is caught by a
/// single-method test, not only by incidental downstream coverage.
#[test]
fn pwa_push_enabled_reads_grant_not_section_present_block_without_grant() {
    // Raw `[app.pwa_push]` block present and enabled, but no PwaPush grant on the
    // policy → `pwa_push_enabled()` is `false` (the section no longer authorizes).
    let mut app = minimal_app_config_for_budget_test(None, 100);
    app.pwa_push = Some(crate::pwa_push::config::AppPwaPushBlock {
        default_title: None,
    });
    assert!(
        !app.policy
            .has_grant(brenn_envelope::grants::AppCapability::PwaPush)
    );
    assert!(!app.pwa_push_enabled());
}

#[test]
fn pwa_push_enabled_reads_grant_not_section_grant_without_block() {
    // No `[app.pwa_push]` block at all, but the PwaPush grant is on the policy →
    // `pwa_push_enabled()` is `true` (the grant is the sole authority).
    let mut app = minimal_app_config_for_budget_test(None, 100);
    assert!(app.pwa_push.is_none());
    std::sync::Arc::make_mut(&mut app.policy)
        .grants
        .insert(brenn_envelope::grants::AppCapability::PwaPush);
    assert!(app.pwa_push_enabled());
}

// --- an agent's static `mqtt:` subscription, through `validate_and_resolve` ---

use crate::messaging::config::{Depth, MessagingConfigRaw, MessagingSubscriptionRaw};

/// A subscription to `channel` with both depths stated (pull-only, so the
/// agent need not be a singleton).
fn mqtt_sub(channel: &str) -> MessagingSubscriptionRaw {
    MessagingSubscriptionRaw {
        channel: channel.to_string(),
        push_depth: Some(Depth::Bounded(0)),
        retain_depth: Some(Depth::Bounded(4)),
        noise: None,
        wake_min: None,
    }
}

/// An agent `slug` whose `messaging` block holds only `subs`.
fn agent_subscribing(
    dir: &std::path::Path,
    slug: &str,
    subs: Vec<MessagingSubscriptionRaw>,
) -> AppConfigRaw {
    AppConfigRaw {
        slug: slug.to_string(),
        working_dir: Some(dir.to_path_buf()),
        messaging: Some(MessagingConfigRaw {
            subscribe: subs,
            send_budget: None,
        }),
        ..Default::default()
    }
}

/// A push-enabled singleton agent with one allowed user.
fn singleton_agent_subscribing(
    dir: &std::path::Path,
    slug: &str,
    subs: Vec<MessagingSubscriptionRaw>,
) -> AppConfigRaw {
    AppConfigRaw {
        singleton: true,
        compact_reminder_pct: Some(60),
        allowed_users: vec!["alice".to_string()],
        ..agent_subscribing(dir, slug, subs)
    }
}

/// Resolve a document of `apps` with the one declared client `ha`.
fn resolve_with_ha(
    apps: Vec<AppConfigRaw>,
) -> std::sync::Arc<indexmap::IndexMap<String, AppConfig>> {
    let config = BrennConfig {
        server: super::test_server_config(),
        apps,
        mqtt_clients: vec![ingress_test_broker("ha")],
        ..Default::default()
    };
    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
    apps
}

/// An agent whose only subscription is `mqtt:` resolves a messaging block
/// with the default send budget, carrying the canonical address and the
/// address's deterministic uuid.
#[test]
fn an_mqtt_only_agent_resolves_a_messaging_subscription() {
    let dir = tempfile::tempdir().unwrap();
    let apps = resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![mqtt_sub("mqtt:ha:home/+/state")],
    )]);
    let app = &apps["pa"];
    let messaging = app
        .messaging
        .as_ref()
        .expect("an mqtt: subscription is messaging");
    assert_eq!(
        messaging.send_budget,
        crate::messaging::config::MessagingGlobalConfig::default().default_send_budget
    );
    assert_eq!(messaging.subscriptions.len(), 1);
    let sub = &messaging.subscriptions[0];
    assert_eq!(sub.channel_address, "mqtt:ha:home/+/state");
    assert_eq!(
        sub.channel_uuid,
        crate::messaging::mqtt_channel_uuid_from_address("mqtt:ha:home/+/state")
    );
    assert_eq!(sub.push_depth, Depth::Bounded(0));
    assert_eq!(sub.retain_depth, Depth::Bounded(4));
}

/// The subscription's own `wake_min` and depths win over the channel rung;
/// `noise` inherits it.
#[test]
fn an_mqtt_subscription_keeps_its_stated_params() {
    let dir = tempfile::tempdir().unwrap();
    let mut sub = mqtt_sub("mqtt:ha:home/+/state");
    sub.push_depth = Some(Depth::Bounded(8));
    sub.retain_depth = Some(Depth::Bounded(1));
    sub.wake_min = Some(crate::messaging::WakeMin::High);
    let apps = resolve_with_ha(vec![singleton_agent_subscribing(
        dir.path(),
        "pa",
        vec![sub],
    )]);
    let resolved = &apps["pa"].messaging.as_ref().unwrap().subscriptions[0];
    assert_eq!(resolved.push_depth, Depth::Bounded(8));
    assert_eq!(resolved.retain_depth, Depth::Bounded(1));
    assert_eq!(resolved.wake_min, crate::messaging::WakeMin::High);
}

/// Two agents on one filter resolve against the one channel.
#[test]
fn two_agents_on_one_filter_resolve_one_channel() {
    let dir = tempfile::tempdir().unwrap();
    let apps = resolve_with_ha(vec![
        agent_subscribing(dir.path(), "pa", vec![mqtt_sub("mqtt:ha:home/+/state")]),
        agent_subscribing(dir.path(), "pb", vec![mqtt_sub("mqtt:ha:home/+/state")]),
    ]);
    let uuid_of = |slug: &str| apps[slug].messaging.as_ref().unwrap().subscriptions[0].channel_uuid;
    assert_eq!(uuid_of("pa"), uuid_of("pb"));
}

/// A `brenn:` subscription that omits both depths still inherits them from
/// its channel: the both-depths rule is the ingress family's alone.
#[test]
fn a_brenn_subscription_omitting_depths_still_inherits() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        channels: vec![crate::messaging::config::ChannelConfigRaw {
            send_rate: None,
            uuid: Some("1f6c6e3a-1d6e-4f7c-9b6a-12cb7e4a8d32".to_string()),
            address: Some("brenn:notes".to_string()),
            address_prefix: None,
            description: None,
            push_depth: Some(Depth::Bounded(0)),
            retain_depth: Some(Depth::Bounded(7)),
            standing_retain_depth: Some(Depth::Bounded(7)),
            noise: None,
            sink: None,
            wake_min: None,
            non_text: false,
            untyped_content_type: None,
        }],
        apps: vec![agent_subscribing(
            dir.path(),
            "pa",
            vec![MessagingSubscriptionRaw {
                push_depth: None,
                retain_depth: None,
                ..mqtt_sub("brenn:notes")
            }],
        )],
        ..Default::default()
    };
    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
    let sub = &apps["pa"].messaging.as_ref().unwrap().subscriptions[0];
    assert_eq!(sub.retain_depth, Depth::Bounded(7));
}

#[test]
#[should_panic(expected = "duplicate messaging.subscribe entry for \"mqtt:ha:home/+/state\"")]
fn the_same_filter_twice_in_one_agent_panics() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![
            mqtt_sub("mqtt:ha:home/+/state"),
            mqtt_sub("mqtt:ha:home/+/state"),
        ],
    )]);
}

#[test]
#[should_panic(expected = "not declared in any [[mqtt_client]] block")]
fn an_mqtt_subscription_to_an_undeclared_client_panics() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![mqtt_sub("mqtt:nonexistent:home/+/state")],
    )]);
}

#[test]
#[should_panic(
    expected = "agent \"pa\": subscribe: mqtt subscription channel \"mqtt:home/x\" is not a valid \
                mqtt:<client>:<topic-filter> address: invalid mqtt address 'mqtt:home/x': \
                missing separator"
)]
fn an_mqtt_subscription_missing_its_client_segment_panics() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![mqtt_sub("mqtt:home/x")],
    )]);
}

#[test]
#[should_panic(
    expected = "is not a valid mqtt:<client>:<topic-filter> address: topic filter \
                \"home/#/extra\" is invalid"
)]
fn an_mqtt_subscription_with_an_invalid_filter_panics() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![mqtt_sub("mqtt:ha:home/#/extra")],
    )]);
}

/// With both an undeclared client and an invalid filter, the filter is what
/// is reported.
#[test]
#[should_panic(expected = "topic filter \"home/#/extra\" is invalid")]
fn an_invalid_filter_on_an_undeclared_client_panics_on_the_filter() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![mqtt_sub("mqtt:nonexistent:home/#/extra")],
    )]);
}

#[test]
#[should_panic(expected = "requires both push_depth and retain_depth")]
fn an_mqtt_subscription_without_push_depth_panics() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![MessagingSubscriptionRaw {
            push_depth: None,
            ..mqtt_sub("mqtt:ha:home/+/state")
        }],
    )]);
}

#[test]
#[should_panic(expected = "requires both push_depth and retain_depth")]
fn an_mqtt_subscription_without_retain_depth_panics() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![MessagingSubscriptionRaw {
            retain_depth: None,
            ..mqtt_sub("mqtt:ha:home/+/state")
        }],
    )]);
}

#[test]
#[should_panic(expected = "has noise configured but push_depth = 0")]
fn noise_on_a_pull_only_mqtt_subscription_panics() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![MessagingSubscriptionRaw {
            noise: Some(crate::messaging::config::NoiseLevel::Alarm),
            ..mqtt_sub("mqtt:ha:home/+/state")
        }],
    )]);
}

#[test]
#[should_panic(expected = "has wake_min configured but push_depth = 0")]
fn wake_min_on_a_pull_only_mqtt_subscription_panics() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![MessagingSubscriptionRaw {
            wake_min: Some(crate::messaging::WakeMin::High),
            ..mqtt_sub("mqtt:ha:home/+/state")
        }],
    )]);
}

#[test]
#[should_panic(expected = "requires `singleton = true`")]
fn a_push_enabled_mqtt_subscription_on_a_non_singleton_panics() {
    let dir = tempfile::tempdir().unwrap();
    resolve_with_ha(vec![agent_subscribing(
        dir.path(),
        "pa",
        vec![MessagingSubscriptionRaw {
            push_depth: Some(Depth::Bounded(4)),
            ..mqtt_sub("mqtt:ha:home/+/state")
        }],
    )]);
}

/// A multi-user agent may subscribe pull-only.
#[test]
fn a_multi_user_agent_may_subscribe_pull_only() {
    let dir = tempfile::tempdir().unwrap();
    let apps = resolve_with_ha(vec![AppConfigRaw {
        multiuser: true,
        allowed_users: vec!["alice".to_string(), "bob".to_string()],
        ..agent_subscribing(dir.path(), "pa", vec![mqtt_sub("mqtt:ha:home/+/state")])
    }]);
    let sub = &apps["pa"].messaging.as_ref().unwrap().subscriptions[0];
    assert_eq!(sub.push_depth, Depth::Bounded(0));
}

/// WASM-consumer / app slug disjointness: a `[[wasm_consumer]]` must not share its
/// slug with an `[[app]]`. Per-owner resources are keyed by the raw, unprefixed
/// owner slug (no `wasm:`/`app:` prefix), so a collision would let one owner resolve
/// against the other's resources. `validate_and_resolve` must refuse such a config
/// at boot.
///
/// Placement note: the check lives in `validate_and_resolve` (the config-resolution
/// layer) and is tested here. `validate_and_resolve` is called exactly once, upstream
/// of `build_messaging` and every other bootstrap step (`bootstrap/mod.rs`), so there
/// is no production path by which a later layer could observe a config the
/// disjointness check did not already reject.
#[test]
#[should_panic(expected = "collides with an [[app]] slug")]
fn validate_wasm_consumer_slug_colliding_with_app_panics() {
    use crate::access::raw::MqttMatcherRaw;
    use crate::messaging::ComponentGrant;
    use crate::messaging::config::WasmConsumerConfigRaw;

    let dir = tempfile::tempdir().unwrap();
    // WASM consumer whose slug equals the app slug below ("pa").
    let colliding = WasmConsumerConfigRaw {
        grants: vec![ComponentGrant::Mqtt],
        mqtt_publish_acl: vec![MqttMatcherRaw {
            client: "ha".to_string(),
            topic_filter: "#".to_string(),
        }],
        ..WasmConsumerConfigRaw::minimal("pa", "colliding", &[])
    };

    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pa".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        }],
        wasm_consumers: vec![colliding],
        mqtt_clients: vec![ingress_test_broker("ha")],
        ..Default::default()
    };

    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
}

/// A document whose `mqtt_client` subscribes at QoS 2 does not load: the
/// lowered block is refused at resolution with the reason.
#[test]
#[should_panic(
    expected = "config: [[mqtt_client]] \"broker\" qos must be 0 or 1; got 2. Brenn does not \
                subscribe at QoS 2"
)]
fn validate_mqtt_client_qos_2_panics() {
    let lowered = crate::config::config_from_dsl(
        "mqtt_client broker { url = \"mqtts://broker.example.com:8883\"; qos = 2; }",
    );
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pa".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        }],
        mqtt_clients: lowered.mqtt_clients,
        ..Default::default()
    };

    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
}

/// Build a single `[[mqtt_client]]` raw with the given slug.
#[cfg(test)]
fn ingress_test_broker(slug: &str) -> crate::mqtt::config::MqttClientConfigRaw {
    crate::mqtt::config::MqttClientConfigRaw {
        slug: slug.to_string(),
        url: "mqtts://broker.example.com:8883".to_string(),
        username: None,
        password_file: None,
        ca_file: None,
        tls_version_min: "1.2".to_string(),
        keepalive_secs: None,
        inbound_payload_cap_bytes: 4 * 1024 * 1024,
        outbound_payload_cap_bytes: 4 * 1024 * 1024,
        last_will: None,
        reconnect_backoff_initial_secs: 1,
        reconnect_backoff_max_secs: 60,
        qos: 1,
        urgency: crate::messaging::Urgency::Normal,
        session_expiry_secs: 0,
        stop_wait_secs: 0,
    }
}

// -----------------------------------------------------------------------
// Access policy resolution
// -----------------------------------------------------------------------

/// An app authored with explicit `grants` + `[app.acl.*]` resolves to an
/// `AppPolicy` whose grants and matchers match the authored config exactly.
#[test]
fn validate_resolves_explicit_grants_and_acl_into_policy() {
    use crate::access::acl::{ChannelMatcher, MqttMatcher, WebhookMatcher};
    use crate::access::raw::{AppAclRaw, ChannelMatcherRaw, MqttMatcherRaw, WebhookMatcherRaw};
    use brenn_envelope::grants::AppCapability;

    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        // Both ACL-referenced MQTT clients must be configured (resolution
        // cross-checks each matcher's client against `[[mqtt_client]]`).
        mqtt_clients: vec![ingress_test_broker("home"), ingress_test_broker("office")],
        apps: vec![AppConfigRaw {
            slug: "home".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            grants: vec![
                AppCapability::DynamicSubscribe,
                AppCapability::MqttSubscribe,
                AppCapability::MqttPublish,
                AppCapability::MessagingSubscribe,
                AppCapability::Webhook,
            ],
            acl: AppAclRaw {
                mqtt_subscribe: vec![MqttMatcherRaw {
                    client: "home".to_string(),
                    topic_filter: "sensors/+/temp".to_string(),
                }],
                // mqtt_publish + brenn_publish authored so the integration path
                // exercises those lists too (guards against a list-swap or silent
                // drop in `resolve_access_policies`).
                mqtt_publish: vec![MqttMatcherRaw {
                    client: "office".to_string(),
                    topic_filter: "#".to_string(),
                }],
                brenn_subscribe: vec![ChannelMatcherRaw::Prefix("alerts.".to_string())],
                brenn_publish: vec![ChannelMatcherRaw::Exact("outbox".to_string())],
                ephemeral_publish: vec![],
                ephemeral_subscribe: vec![],
                local_publish: vec![],
                webhook: vec![WebhookMatcherRaw {
                    endpoint: "github".to_string(),
                }],
            },
            ..Default::default()
        }],
        ..Default::default()
    };

    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );

    let policy = &apps["home"].policy;
    assert!(policy.has_grant(AppCapability::DynamicSubscribe));
    assert!(policy.has_grant(AppCapability::MqttSubscribe));
    assert!(policy.has_grant(AppCapability::MqttPublish));
    assert!(policy.has_grant(AppCapability::MessagingSubscribe));
    assert!(policy.has_grant(AppCapability::Webhook));
    assert!(!policy.has_grant(AppCapability::PwaPush));

    assert_eq!(
        policy.acls.mqtt_subscribe,
        vec![MqttMatcher {
            client: "home".to_string(),
            topic_filter: "sensors/+/temp".to_string(),
        }]
    );
    assert_eq!(
        policy.acls.mqtt_publish,
        vec![MqttMatcher {
            client: "office".to_string(),
            topic_filter: "#".to_string(),
        }]
    );
    // Authored entries and nothing else: the chat tree lives on the app's
    // separate harness policy and never enters the policy its LLM acts under.
    assert_eq!(
        policy.acls.brenn_subscribe,
        vec![ChannelMatcher::Prefix("alerts.".to_string())]
    );
    assert_eq!(
        policy.acls.brenn_publish,
        vec![ChannelMatcher::Exact("outbox".to_string())]
    );
    assert_eq!(
        policy.acls.webhook,
        vec![WebhookMatcher {
            endpoint: "github".to_string(),
        }]
    );
    // The app authored no publish grants, so it holds none.
    assert!(!policy.has_grant(AppCapability::MessagingPublish));
    assert!(!policy.has_grant(AppCapability::EphemeralPublish));
    assert!(!policy.has_grant(AppCapability::EphemeralSubscribe));

    // One matcher per durable leaf, not one app-wide prefix: the app's roster
    // channel sits in the leaf position and belongs to a system writer.
    let harness = &apps["home"].chat_harness_policy;
    let durable_leaves: Vec<ChannelMatcher> = ["in", "out", "approvals"]
        .into_iter()
        .map(|leaf| ChannelMatcher::Prefix(format!("chat.app.home.{leaf}.")))
        .collect();
    assert_eq!(harness.acls.brenn_publish, durable_leaves);
    assert_eq!(harness.acls.brenn_subscribe, durable_leaves);
    assert!(harness.has_grant(AppCapability::MessagingPublish));
    assert!(harness.acls.mqtt_publish.is_empty());
}

/// An app with no `grants`/`acl` resolves to the default (empty, deny-everything)
/// policy — deny-by-default end to end.
#[test]
fn validate_app_without_grants_resolves_default_deny_policy() {
    use brenn_envelope::grants::AppCapability;

    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "home".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        }],
        ..Default::default()
    };

    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );

    let policy = &apps["home"].policy;
    assert!(!policy.has_grant(AppCapability::DynamicSubscribe));
    assert!(policy.acls.mqtt_subscribe.is_empty());
    assert!(!policy.allows_dynamic_subscribe("mqtt:home:sensors/temp"));
}

/// Every LLM app leaves resolution with a harness policy carrying authority over
/// its own chat subtree, whether or not it authored messaging config — and with
/// an authored policy that gained nothing from the derivation.
#[test]
fn validate_derives_chat_tree_authority_for_every_app() {
    use brenn_envelope::chat::{ChatLeaf, chat_bare_name};
    use brenn_envelope::grants::AppCapability;

    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![
            AppConfigRaw {
                slug: "home".to_string(),
                working_dir: Some(dir.path().to_path_buf()),
                ..Default::default()
            },
            AppConfigRaw {
                slug: "office".to_string(),
                working_dir: Some(dir.path().to_path_buf()),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );

    let harness = &apps["home"].chat_harness_policy;
    for grant in [
        AppCapability::MessagingPublish,
        AppCapability::MessagingSubscribe,
        AppCapability::EphemeralPublish,
        AppCapability::EphemeralSubscribe,
    ] {
        assert!(harness.has_grant(grant), "{grant:?} must be derived");
    }

    assert!(harness.allows_brenn_publish(&chat_bare_name("chat", "home", ChatLeaf::Out, 7)));
    assert!(harness.allows_brenn_delivery(&chat_bare_name("chat", "home", ChatLeaf::In, 7)));
    assert!(harness.allows_ephemeral_publish(&chat_bare_name("chat", "home", ChatLeaf::Stream, 7)));
    assert!(harness.allows_ephemeral_delivery(&chat_bare_name("chat", "home", ChatLeaf::Wake, 7)));

    // Cross-app isolation is untouched by the derivation.
    assert!(!harness.allows_brenn_publish(&chat_bare_name("chat", "office", ChatLeaf::Out, 7)));
    assert!(
        !apps["office"]
            .chat_harness_policy
            .allows_brenn_publish(&chat_bare_name("chat", "home", ChatLeaf::Out, 7))
    );

    // The app authored nothing, so its own policy stays deny-everything: no
    // transport grants, no chat matchers, and no bus participation.
    let authored = &apps["home"].policy;
    for grant in [
        AppCapability::MessagingPublish,
        AppCapability::MessagingSubscribe,
        AppCapability::EphemeralPublish,
        AppCapability::EphemeralSubscribe,
    ] {
        assert!(!authored.has_grant(grant), "{grant:?} must not be authored");
    }
    assert!(authored.acls.brenn_publish.is_empty());
    assert!(authored.acls.brenn_subscribe.is_empty());
    assert!(!authored.allows_brenn_publish(&chat_bare_name("chat", "home", ChatLeaf::In, 7)));
    assert!(!authored.allows_brenn_delivery(&chat_bare_name("chat", "home", ChatLeaf::Out, 7)));
    assert!(!apps["home"].messaging_enabled());
}

/// An app that authored no publish grant is offered no bus send tool. Tool
/// visibility reads the authored policy, and the chat tree's transport grants
/// live on the harness policy, so they cannot put `BrennSend` in a prompt.
#[test]
fn validate_app_without_authored_grants_gets_no_bus_send_tool() {
    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "home".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        }],
        ..Default::default()
    };

    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );

    let names: Vec<String> = crate::integration::core_virtual_tools(&apps["home"])
        .into_iter()
        .map(|t| t.name)
        .collect();
    assert!(
        !names.iter().any(|n| n == "BrennSend"),
        "an app that authored nothing must not be offered BrennSend, got {names:?}"
    );
}

/// `DynamicSubscribe` alone does not reach the chat tree: the covering-matcher
/// conjunct reads the authored ACLs, which no longer carry a chat matcher.
#[test]
fn validate_dynamic_subscribe_does_not_reach_the_chat_tree() {
    use crate::access::raw::{AppAclRaw, ChannelMatcherRaw};
    use brenn_envelope::chat::{ChatLeaf, chat_bare_name};
    use brenn_envelope::grants::AppCapability;

    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "home".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            grants: vec![
                AppCapability::DynamicSubscribe,
                AppCapability::MessagingSubscribe,
            ],
            acl: AppAclRaw {
                brenn_subscribe: vec![ChannelMatcherRaw::Prefix("alerts.".to_string())],
                ..Default::default()
            },
            ..Default::default()
        }],
        ..Default::default()
    };

    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );

    let policy = &apps["home"].policy;
    assert!(policy.allows_dynamic_subscribe("brenn:alerts.high"));
    for leaf in [ChatLeaf::In, ChatLeaf::Out] {
        let name = chat_bare_name("chat", "home", leaf, 7);
        assert!(
            !policy.allows_dynamic_subscribe(&format!("brenn:{name}")),
            "{name} must be out of dynamic-subscribe reach"
        );
    }
}

/// A publishing app (`MessagingPublish` grant) that authors **no**
/// `brenn_publish` matcher resolves — without panicking — to a deny-all publish
/// policy: the grant is present but `allows_brenn_publish` denies every channel.
/// The granted-but-no-matcher state is a legitimate intermediate (a deferred
/// ACL), so resolution emits a non-fatal warning rather than failing fast.
#[test]
fn validate_publish_grant_without_matcher_resolves_deny_all_no_panic() {
    use brenn_envelope::grants::AppCapability;

    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "home".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            // Holds the publish grant but authors no `brenn_publish` matcher.
            grants: vec![AppCapability::MessagingPublish],
            ..Default::default()
        }],
        ..Default::default()
    };

    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );

    let policy = &apps["home"].policy;
    // Layer-1 grant resolved; layer 2 is empty, so every channel is denied.
    assert!(policy.has_grant(AppCapability::MessagingPublish));
    assert!(policy.acls.brenn_publish.is_empty());
    assert!(!policy.allows_brenn_publish("anything"));
    assert!(!policy.allows_brenn_publish("outbox"));
}

/// A publishing app that authors explicit `[[app.acl.brenn_publish]]` matchers
/// (the prod deployment shape, scoping each app to its own outbound channels)
/// resolves to a policy whose `allows_brenn_publish` *covers* exactly the listed
/// channels and denies the rest.
#[test]
fn validate_publish_grant_with_matchers_resolves_covering_policy() {
    use crate::access::raw::{AppAclRaw, ChannelMatcherRaw};
    use brenn_envelope::grants::AppCapability;

    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "pa-alice".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            grants: vec![AppCapability::MessagingPublish],
            // Mirrors the prod shape: each PA may publish to both PA inboxes.
            acl: AppAclRaw {
                brenn_publish: vec![
                    ChannelMatcherRaw::Exact("pa-alice".to_string()),
                    ChannelMatcherRaw::Exact("pa-bob".to_string()),
                ],
                ..Default::default()
            },
            ..Default::default()
        }],
        ..Default::default()
    };

    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );

    let policy = &apps["pa-alice"].policy;
    assert!(policy.has_grant(AppCapability::MessagingPublish));
    // The two authored channels are covered; an unlisted one is denied.
    assert!(policy.allows_brenn_publish("pa-alice"));
    assert!(policy.allows_brenn_publish("pa-bob"));
    assert!(!policy.allows_brenn_publish("some-other-channel"));
}

/// The `MqttPublish` branch of `warn_granted_publish_no_matcher`: an app holding
/// the `mqtt_publish` grant but authoring no `mqtt_publish` matcher resolves
/// without panicking (the legitimate intermediate state), keeps the layer-1
/// grant, and `allows_mqtt_publish` is deny-all.
/// Mirrors `validate_publish_grant_without_matcher_resolves_deny_all_no_panic` for
/// the other publish capability so both warning branches are pinned.
#[test]
fn validate_mqtt_publish_grant_without_matcher_resolves_deny_all_no_panic() {
    use brenn_envelope::grants::AppCapability;

    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        apps: vec![AppConfigRaw {
            slug: "home".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            // Holds the mqtt_publish grant but authors no `mqtt_publish` matcher.
            grants: vec![AppCapability::MqttPublish],
            ..Default::default()
        }],
        ..Default::default()
    };

    let ResolvedConfig { apps, .. } = validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );

    let policy = &apps["home"].policy;
    // Layer-1 grant resolved, layer-2 list empty ⇒ deny-all mqtt publish.
    assert!(policy.has_grant(AppCapability::MqttPublish));
    assert!(policy.acls.mqtt_publish.is_empty());
    assert!(!policy.allows_mqtt_publish("any-client", "a/b"));
}

/// A malformed `[app.acl.mqtt_subscribe]` topic filter panics at resolution
/// (operator-authored config — fail-fast).
#[test]
#[should_panic(expected = "invalid topic filter")]
fn validate_malformed_mqtt_subscribe_filter_panics() {
    use crate::access::raw::{AppAclRaw, MqttMatcherRaw};

    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        // The matcher's client must be configured so the client cross-check
        // passes and the *topic-filter* validation is what fails.
        mqtt_clients: vec![ingress_test_broker("home")],
        apps: vec![AppConfigRaw {
            slug: "home".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            acl: AppAclRaw {
                mqtt_subscribe: vec![MqttMatcherRaw {
                    client: "home".to_string(),
                    // `#` must be terminal.
                    topic_filter: "sensors/#/extra".to_string(),
                }],
                ..Default::default()
            },
            ..Default::default()
        }],
        ..Default::default()
    };

    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
}

/// An `[app.acl.mqtt_subscribe]` matcher naming a client with no matching
/// `[[mqtt_client]]` panics at resolution — a silent never-match (deny where the
/// operator intended allow) is turned into a fail-fast startup error.
#[test]
#[should_panic(expected = "unconfigured MQTT client")]
fn validate_acl_unconfigured_mqtt_client_panics() {
    use crate::access::raw::{AppAclRaw, MqttMatcherRaw};

    let dir = tempfile::tempdir().unwrap();
    let config = BrennConfig {
        server: super::test_server_config(),
        // Only `home` is configured; the matcher names `typo`.
        mqtt_clients: vec![ingress_test_broker("home")],
        apps: vec![AppConfigRaw {
            slug: "home".to_string(),
            working_dir: Some(dir.path().to_path_buf()),
            acl: AppAclRaw {
                mqtt_subscribe: vec![MqttMatcherRaw {
                    client: "typo".to_string(),
                    topic_filter: "sensors/#".to_string(),
                }],
                ..Default::default()
            },
            ..Default::default()
        }],
        ..Default::default()
    };

    validate_and_resolve(
        &config,
        &IntegrationRegistry::new(vec![]),
        super::test_runtime_dir(),
    );
}

// -----------------------------------------------------------------------
// WASM-consumer MQTT ingress-channel derivation
// -----------------------------------------------------------------------
