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
            r#"context_handoff { file = "pa/context.facts"; mount = "notes"; target_tokens = 5000; chat_history_tokens = 0; }"#
        ),
        ContextHandoffRaw {
            file: Some(PathBuf::from("pa/context.facts")),
            mount: Some("notes".to_string()),
            target_tokens: Some(5000),
            chat_history_tokens: Some(0),
        }
    );
}

#[test]
fn a_block_without_singleton_is_refused() {
    assert_refused("context_handoff {}", "requires `singleton = true`");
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
fn a_read_only_mount_is_refused() {
    assert_refused(
        r#"singleton = true; context_handoff { file = "a.facts"; mount = "docs"; }"#,
        "is read-only",
    );
}

/// Without `mount`, the file is beneath the working directory, which can be a
/// read-only mount too.
#[test]
fn a_file_in_a_read_only_working_directory_is_refused() {
    let refusal = sole_refusal(
        r#"
repo_sync { repo_dir = "/srv/repos"; }
repo docs { remote = "https://example.com/docs.git"; }
agent Assistant() {
    singleton = true;
    mount docs { access = read-only; working_dir = true; }
    context_handoff { file = "a.facts"; }
}
new alice: Assistant();
"#,
    );
    assert!(
        refusal.message.contains("is read-only"),
        "{}",
        refusal.render()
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
fn a_target_of_zero_is_refused() {
    assert_refused(
        "singleton = true; context_handoff { target_tokens = 0; }",
        "at least 1",
    );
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
            target_tokens: 8000,
            chat_history_tokens: 8000,
            store: FactsStore::Brenn,
        }
    );
}

#[test]
fn a_stated_chat_history_is_kept_even_if_it_is_none() {
    let dir = tempfile::tempdir().unwrap();
    for tokens in [0, 1000] {
        let handoff = ContextHandoffRaw {
            chat_history_tokens: Some(tokens),
            ..Default::default()
        };
        assert_eq!(
            resolved(dir.path(), handoff, false).chat_history_tokens,
            tokens
        );
    }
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
