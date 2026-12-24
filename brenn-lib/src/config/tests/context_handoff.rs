use std::path::Path;

use super::*;

/// A document whose one agent has `body`, a read-write mount `notes` and a
/// read-only mount `docs`.
fn document(body: &str) -> String {
    format!(
        r#"
repo_sync {{ repo_dir = "/srv/repos"; }}
repo notes {{ remote = "https://example.com/notes.git"; }}
repo docs {{ remote = "https://example.com/docs.git"; }}

agent Assistant() {{
    mount notes {{}}
    mount docs {{ access = read-only; }}
    {body}
}}

new alice: Assistant();
"#
    )
}

fn lowered(block: &str) -> ContextHandoffRaw {
    let mut config = config_from_dsl(&document(&format!("singleton = true; {block}")));
    config.apps[0].context_handoff.take().expect("a block")
}

fn assert_refused(body: &str, expected: &str) {
    let refusal = sole_refusal(&document(body));
    assert!(refusal.message.contains(expected), "{}", refusal.render());
}

#[test]
fn an_empty_block_is_carried() {
    assert_eq!(lowered("context_handoff {}"), ContextHandoffRaw::default());
}

#[test]
fn every_key_is_carried() {
    assert_eq!(
        lowered(
            r#"context_handoff { file = "pa/context.facts"; mount = "notes"; target_chars = 5000; chat_history_chars = 0; bus_message_chars = 1; }"#
        ),
        ContextHandoffRaw {
            file: Some(PathBuf::from("pa/context.facts")),
            mount: Some("notes".to_string()),
            target_chars: Some(5000),
            chat_history_chars: Some(0),
            bus_message_chars: Some(1),
        }
    );
}

#[test]
fn a_file_is_for_one_conversation_unless_the_agent_is_a_singleton() {
    for (singleton, file, refusal) in [
        ("", "a.facts", Some("must contain `{conversation}`")),
        ("", "context/{conversation}.facts", None),
        ("singleton = true;", "a.facts", None),
        ("singleton = true;", "context/{conversation}.facts", None),
        (
            "",
            "{conversaton}.facts",
            Some("not part of `{conversation}`"),
        ),
        (
            "singleton = true;",
            "{conversation}/a{.facts",
            Some("not part of `{conversation}`"),
        ),
        (
            "singleton = true;",
            "{{conversation}}.facts",
            Some("not part of `{conversation}`"),
        ),
    ] {
        let body = format!(r#"{singleton} context_handoff {{ file = "{file}"; }}"#);
        match refusal {
            Some(expected) => assert_refused(&body, expected),
            None => {
                let mut config = config_from_dsl(&document(&body));
                let handoff = config.apps[0].context_handoff.take().expect("a block");
                assert_eq!(handoff.file, Some(PathBuf::from(file)));
            }
        }
    }
}

#[test]
fn an_agent_with_many_conversations_can_have_a_list_that_brenn_keeps() {
    let mut config = config_from_dsl(&document("context_handoff {}"));
    assert_eq!(
        config.apps[0].context_handoff.take(),
        Some(ContextHandoffRaw::default())
    );
}

#[test]
fn a_conversations_id_replaces_every_placeholder_in_its_file() {
    let handoff = |relative: &str| {
        ContextHandoff::with_defaults(FactsStore::AgentFile {
            host_root: PathBuf::from("/srv/{conversation}"),
            relative: relative.into(),
            agent_path: Path::new("/ws/{conversation}").join(relative),
            read_only: true,
        })
    };
    for (file, filled) in [
        ("a.facts", "a.facts"),
        ("{conversation}/a.facts", "42/a.facts"),
        ("{conversation}/of-{conversation}.md", "42/of-42.md"),
    ] {
        let whole = handoff(file).for_conversation(42);
        assert_eq!(whole, handoff(filled), "{file}");
        assert_eq!(whole.store.is_markdown(), filled.ends_with(".md"));
        assert_eq!(
            whole.store.recorded_as(),
            format!("/ws/{{conversation}}/{filled} at /srv/{{conversation}}/{filled}")
        );
    }
    let kept = ContextHandoff::with_defaults(FactsStore::Brenn);
    assert_eq!(kept.for_conversation(42), kept);
}

#[test]
fn a_mount_without_a_file_is_refused() {
    assert_refused(
        r#"singleton = true; context_handoff { mount = "notes"; }"#,
        "names no `file`",
    );
}

#[test]
fn a_mount_the_agent_does_not_have_is_refused() {
    assert_refused(
        r#"singleton = true; context_handoff { file = "a.facts"; mount = "other"; }"#,
        "no mount \"other\"",
    );
}

#[test]
fn a_file_that_could_leave_its_directory_is_refused() {
    for file in ["/etc/a.facts", "../a.facts", "a/../b.facts", ""] {
        assert_refused(
            &format!(r#"singleton = true; context_handoff {{ file = "{file}"; }}"#),
            "must be a relative path",
        );
    }
}

#[test]
fn a_size_of_zero_is_refused() {
    for key in ["target_chars", "bus_message_chars"] {
        assert_refused(
            &format!("singleton = true; context_handoff {{ {key} = 0; }}"),
            &format!("`{key}` must be at least 1"),
        );
    }
}

#[test]
fn a_limit_in_tokens_is_refused() {
    for key in ["target_tokens", "chat_history_tokens"] {
        assert_refused(
            &format!("singleton = true; context_handoff {{ {key} = 8000; }}"),
            key,
        );
    }
}

/// The resolved block of an agent with a mount `notes` and an explicit
/// working directory. `container` puts it in one, with `/work` as its working
/// directory there.
fn resolved(dir: &Path, handoff: ContextHandoffRaw, container: bool) -> ContextHandoff {
    let work = dir.join("work");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::create_dir_all(dir.join("notes")).unwrap();
    let mut config = config_from_dsl(
        r#"
repo notes { remote = "https://example.com/notes.git"; }
agent Assistant() {
    singleton = true;
    compact_soft_pct = 75;
    mount notes {}
    context_handoff {}
}
new alice: Assistant();
"#,
    );
    config.server = test_server_config();
    config.repo_sync = repo_sync_at(dir);
    let app = &mut config.apps[0];
    app.working_dir = Some(work);
    app.context_handoff = Some(handoff);
    if container {
        app.container = Some("sandbox".to_string());
        app.container_working_dir = Some(PathBuf::from("/work"));
        config.container.insert(
            "sandbox".to_string(),
            ContainerConfig {
                image: "sandbox:latest".to_string(),
                home_dir: dir.to_path_buf(),
                container_home: PathBuf::from("/home/alice"),
                extra_mounts: vec![],
                extra_args: vec![],
                tool_socket_selinux_context: None,
            },
        );
    }
    let resolved = validate_and_resolve(
        &config,
        &crate::integration::IntegrationRegistry::new(vec![]),
        test_runtime_dir(),
    );
    resolved.apps["alice"]
        .context_handoff
        .clone()
        .expect("a resolved block")
}

#[test]
fn a_block_without_a_file_resolves_to_a_list_kept_by_brenn() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        resolved(dir.path(), ContextHandoffRaw::default(), false),
        ContextHandoff {
            target_chars: 25000,
            chat_history_chars: 25000,
            bus_message_chars: 2000,
            store: FactsStore::Brenn,
        }
    );
}

#[test]
fn a_stated_chat_history_is_kept_even_if_it_is_none() {
    let dir = tempfile::tempdir().unwrap();
    for chars in [0, 1000] {
        let handoff = ContextHandoffRaw {
            chat_history_chars: Some(chars),
            ..Default::default()
        };
        assert_eq!(
            resolved(dir.path(), handoff, false).chat_history_chars,
            chars
        );
    }
}

#[test]
fn stated_sizes_are_kept_apart() {
    let dir = tempfile::tempdir().unwrap();
    let handoff = ContextHandoffRaw {
        target_chars: Some(5000),
        chat_history_chars: Some(1000),
        bus_message_chars: Some(300),
        ..Default::default()
    };
    let handoff = resolved(dir.path(), handoff, false);
    assert_eq!(handoff.target_chars, 5000);
    assert_eq!(handoff.chat_history_chars, 1000);
    assert_eq!(handoff.bus_message_chars, 300);
}

#[test]
fn a_file_resolves_beneath_the_working_directory_or_its_mount() {
    let dir = tempfile::tempdir().unwrap();
    let store = |mount: Option<&str>, container| {
        let handoff = ContextHandoffRaw {
            file: Some(PathBuf::from("a.facts")),
            mount: mount.map(str::to_string),
            ..Default::default()
        };
        resolved(dir.path(), handoff, container).store
    };
    let expected = |root: &str, agent_path: PathBuf| FactsStore::AgentFile {
        host_root: dir.path().join(root),
        relative: PathBuf::from("a.facts"),
        agent_path,
        read_only: false,
    };
    assert_eq!(
        store(None, false),
        expected("work", dir.path().join("work/a.facts"))
    );
    assert_eq!(
        store(None, true),
        expected("work", PathBuf::from("/work/a.facts"))
    );
    assert_eq!(
        store(Some("notes"), false),
        expected("notes", dir.path().join("notes/a.facts"))
    );
    assert_eq!(
        store(Some("notes"), true),
        expected("notes", PathBuf::from("/home/alice/repos/notes/a.facts"))
    );
}

/// Without `mount`, the file is in the mount that is the working directory.
#[test]
fn a_file_in_a_read_only_mount_resolves_as_read_only() {
    for (docs, block, expected) in [
        ("", r#"file = "a.facts"; mount = "docs";"#, ("docs", true)),
        (
            "",
            r#"file = "a.facts"; mount = "notes";"#,
            ("notes", false),
        ),
        ("", r#"file = "a.facts";"#, ("notes", false)),
        (
            "working_dir = true;",
            r#"file = "a.facts";"#,
            ("docs", true),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        for repo in ["notes", "docs"] {
            std::fs::create_dir_all(dir.path().join(repo)).unwrap();
        }
        let notes = if docs.is_empty() {
            "working_dir = true;"
        } else {
            ""
        };
        let mut config = config_from_dsl(&format!(
            r#"
repo notes {{ remote = "https://example.com/notes.git"; }}
repo docs {{ remote = "https://example.com/docs.git"; }}
agent Assistant() {{
    singleton = true;
    compact_soft_pct = 75;
    mount notes {{ {notes} }}
    mount docs {{ access = read-only; {docs} }}
    context_handoff {{ {block} }}
}}
new alice: Assistant();
"#
        ));
        config.server = test_server_config();
        config.repo_sync = repo_sync_at(dir.path());
        let resolved = validate_and_resolve(
            &config,
            &crate::integration::IntegrationRegistry::new(vec![]),
            test_runtime_dir(),
        );
        let handoff = resolved.apps["alice"].context_handoff.clone().unwrap();
        let (root, read_only) = expected;
        assert_eq!(
            handoff.store,
            FactsStore::AgentFile {
                host_root: dir.path().join(root),
                relative: "a.facts".into(),
                agent_path: dir.path().join(root).join("a.facts"),
                read_only,
            }
        );
    }
}
