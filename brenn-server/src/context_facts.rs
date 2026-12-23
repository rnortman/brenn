//! The context facts of a conversation. Those Brenn keeps are one bare list per
//! conversation, in a directory beside the database; an agent's own are read
//! from a file in its repo.

use std::fs::{DirBuilder, OpenOptions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use brenn_lib::config::{ContextHandoff, FactsStore};
use brenn_render::context_facts::FoundList;
use chrono::NaiveDate;
use graf_facts::Facts;
use graf_facts::file::{Applied, FileError};
use graf_facts::markdown::Document;

use crate::confined_open::{ReadRefusal, read_beneath};

/// Most bytes read of a facts file in an agent's repo.
const AGENT_FILE_LIMIT: u64 = 256 * 1024;

/// Most faults of a malformed list that are named, so that a file that is no
/// list does not fill the agent's context, the log and an alert.
const MAX_FAULTS: usize = 20;

/// The list of `conversation_id` in `dir`.
pub(crate) fn kept_file(dir: &Path, conversation_id: i64) -> PathBuf {
    dir.join(format!("{conversation_id}.facts"))
}

/// The list of `handoff`, as it is to be shown on `today`. `kept` is the path of
/// the conversation's list if Brenn keeps it; if that is missing, the list has
/// no items.
pub(crate) fn find_list(handoff: &ContextHandoff, kept: &Path, today: NaiveDate) -> FoundList {
    let bytes = match &handoff.store {
        FactsStore::Brenn => match std::fs::read(kept) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(source) => {
                let failure = FileError::Io {
                    action: "read the file",
                    source,
                };
                return FoundList::Unreadable(failure.to_string());
            }
        },
        FactsStore::AgentFile {
            host_root,
            relative,
            ..
        } => match read_beneath(host_root, relative, AGENT_FILE_LIMIT) {
            Ok(bytes) => bytes,
            Err(ReadRefusal::Missing) => return FoundList::Missing,
            Err(refusal) => return FoundList::Unreadable(refusal.to_string()),
        },
    };
    let facts = match parse_list(&bytes, handoff.store.is_markdown()) {
        Ok(facts) => facts,
        Err(malformed) => return malformed,
    };
    FoundList::Facts {
        summary: summary_line(&facts, handoff.target_chars, today),
        items: item_text(&facts),
    }
}

fn parse_list(bytes: &[u8], markdown: bool) -> Result<Facts, FoundList> {
    let malformed = |faults: String| FoundList::Malformed {
        faults,
        raw: (!markdown).then(|| String::from_utf8_lossy(bytes).into_owned()),
    };
    let text = std::str::from_utf8(bytes)
        .map_err(|_| malformed("the file is not valid UTF-8".to_string()))?;
    if markdown {
        Document::new(text)
            .choose(None)
            .map(|(_, facts)| facts)
            .map_err(|error| malformed(name_faults(error.into())))
    } else {
        Facts::parse(text).map_err(|errors| malformed(name_faults(FileError::Malformed(errors))))
    }
}

/// `error` in words, with the number of faults that are left out.
fn name_faults(error: FileError) -> String {
    match error {
        FileError::Malformed(mut errors) if errors.len() > MAX_FAULTS => {
            let more = errors.len() - MAX_FAULTS;
            errors.truncate(MAX_FAULTS);
            format!("{}\nand {more} more", FileError::Malformed(errors))
        }
        error => error.to_string(),
    }
}

/// Runs file work, which waits for the disk and for other editors' locks. A
/// panic in it continues here.
pub(crate) async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    match tokio::task::spawn_blocking(work).await {
        Ok(value) => value,
        Err(failure) => std::panic::resume_unwind(failure.into_panic()),
    }
}

/// Applies a batch of edits to a list kept by Brenn, completely or not at all.
///
/// Creates the file and its directory if they are missing, readable only by
/// Brenn's user. They stay, without items, if the batch is then rejected.
pub(crate) fn apply_kept(file: &Path, ops: &str, today: NaiveDate) -> Result<Applied, FileError> {
    create_kept(file)?;
    graf_facts::file::apply(file, None, ops, today)
}

fn create_kept(file: &Path) -> Result<(), FileError> {
    let dir = file.parent().expect("a kept list is in a directory");
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .map_err(|source| FileError::Io {
            action: "create the directory of the context facts",
            source,
        })?;
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(file)
    {
        Err(source) if source.kind() != io::ErrorKind::AlreadyExists => Err(FileError::Io {
            action: "create the context facts",
            source,
        }),
        _ => Ok(()),
    }
}

/// The size of a list, against its target, and which items are past their
/// expiry date on `today`.
pub(crate) fn summary_line(facts: &Facts, target_chars: usize, today: NaiveDate) -> String {
    let items = facts.items();
    let plural = if items.len() == 1 { "" } else { "s" };
    let mut line = format!(
        "{} item{plural}, {} characters (target {target_chars})",
        items.len(),
        facts.chars()
    );
    let expired: Vec<String> = items
        .iter()
        .filter(|item| item.expired_on(today))
        .map(|item| item.id.to_string())
        .collect();
    if !expired.is_empty() {
        line.push_str("; past their expiry date: ");
        line.push_str(&expired.join(", "));
    }
    line
}

/// The items as the agent sees them, without the list's opening comment.
fn item_text(facts: &Facts) -> String {
    let items: Vec<String> = facts.items().iter().map(ToString::to_string).collect();
    items.join("\n")
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn day(text: &str) -> NaiveDate {
        text.parse().unwrap()
    }

    /// What `ops` makes of an empty list on 2026-12-01.
    fn list(ops: &str) -> Facts {
        Facts::default().apply(ops, day("2026-12-01")).unwrap().0
    }

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    fn found_kept(file: &Path) -> FoundList {
        let handoff = ContextHandoff::with_defaults(FactsStore::Brenn);
        find_list(&handoff, file, day("2026-12-22"))
    }

    #[test]
    fn a_malformed_list_cannot_be_edited() {
        let dir = tempfile::tempdir().unwrap();
        let file = kept_file(dir.path(), 7);
        std::fs::write(&file, "<<<<<<< HEAD\n").unwrap();
        assert!(matches!(
            apply_kept(&file, "+ One", day("2026-12-22")),
            Err(FileError::Malformed(_))
        ));
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "<<<<<<< HEAD\n");
    }

    #[test]
    fn the_first_edit_creates_a_private_directory_and_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = kept_file(&dir.path().join("facts"), 7);
        for ops in ["+ One", "+ Two"] {
            apply_kept(&file, ops, day("2026-12-22")).unwrap();
            assert_eq!(mode(file.parent().unwrap()), 0o700);
            assert_eq!(mode(&file), 0o600);
        }
        assert_eq!(items(found_kept(&file)), "1 20261222 One\n2 20261222 Two");
    }

    #[test]
    fn a_rejected_batch_leaves_the_file_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let file = kept_file(dir.path(), 7);
        apply_kept(&file, "+ One", day("2026-12-22")).unwrap();
        let before = std::fs::read_to_string(&file).unwrap();
        assert!(matches!(
            apply_kept(&file, "+ Two\n- 9", day("2026-12-22")),
            Err(FileError::Rejected(_))
        ));
        assert_eq!(std::fs::read_to_string(&file).unwrap(), before);
    }

    /// What is found of `content` in the agent's file `name`; `None` is no file.
    fn found_in_repo(name: &str, content: Option<&[u8]>) -> FoundList {
        let root = tempfile::tempdir().unwrap();
        if let Some(content) = content {
            std::fs::write(root.path().join(name), content).unwrap();
        }
        let handoff = ContextHandoff::with_defaults(FactsStore::AgentFile {
            host_root: root.path().to_path_buf(),
            relative: PathBuf::from(name),
            agent_path: Path::new("/ws").join(name),
        });
        find_list(&handoff, Path::new("/nonexistent"), day("2026-12-22"))
    }

    fn items(found: FoundList) -> String {
        match found {
            FoundList::Facts { items, .. } => items,
            other => panic!("expected facts, got {other:?}"),
        }
    }

    fn faults(found: FoundList) -> (String, Option<String>) {
        match found {
            FoundList::Malformed { faults, raw } => (faults, raw),
            other => panic!("expected faults, got {other:?}"),
        }
    }

    #[test]
    fn a_bare_repo_file_is_found_in_every_state() {
        let find = |content| found_in_repo("context.facts", content);
        assert_eq!(find(None), FoundList::Missing);
        assert_eq!(items(find(Some(b""))), "");
        assert_eq!(items(find(Some(b"// facts v1. Next ID: 7\n"))), "");
        assert_eq!(
            items(find(Some(b"// facts v1. Next ID: 2\n1 20261222 One\n"))),
            "1 20261222 One"
        );
        let (fault, raw) = faults(find(Some(b"<<<<<<< HEAD\n")));
        assert!(fault.starts_with("file line 1: "), "{fault}");
        assert_eq!(raw.as_deref(), Some("<<<<<<< HEAD\n"));
        assert!(faults(find(Some(b"\xff"))).0.contains("UTF-8"));
    }

    #[test]
    fn a_list_in_a_newer_version_has_one_fault_that_says_to_leave_it() {
        let list = "// facts v2. Next ID: 2\nan item of another form\n";
        for (name, content) in [
            ("context.facts", list.to_string()),
            ("context.md", format!("```facts\n{list}```\n")),
        ] {
            let (fault, _) = faults(found_in_repo(name, Some(content.as_bytes())));
            assert_eq!(fault.lines().count(), 1, "{fault}");
            assert!(fault.contains("facts format v2"), "{fault}");
            assert!(fault.contains("this program reads only v1"), "{fault}");
            assert!(fault.contains("leave the list as it is"), "{fault}");
        }
    }

    #[test]
    fn a_markdown_repo_file_must_have_one_facts_block() {
        let find = |content: &str| found_in_repo("context.md", Some(content.as_bytes()));
        let block = "```facts\n// facts v1. Next ID: 2\n1 20261222 One\n```\n";
        assert_eq!(
            items(find(&format!("# Notes\n\n{block}"))),
            "1 20261222 One"
        );
        assert_eq!(items(find("```facts\n```\n")), "");
        assert_eq!(items(find("```facts\n// facts v1. Next ID: 7\n```\n")), "");
        for (content, expected) in [
            ("# Notes\n".to_string(), "no ```facts block"),
            (format!("{block}\n{block}"), "several facts blocks"),
            ("```facts\nnonsense\n```\n".to_string(), "file line 2: "),
        ] {
            let (fault, raw) = faults(find(&content));
            assert!(fault.starts_with(expected), "{fault}");
            assert_eq!(raw, None, "only a bare list is shown raw");
        }
    }

    #[test]
    fn a_file_full_of_faults_names_the_first_and_how_many_more() {
        let prose = "This is no item.\n".repeat(1000);
        for (name, content) in [
            ("context.txt", prose.clone()),
            ("context.md", format!("```facts\n{prose}```\n")),
        ] {
            let (fault, _) = faults(found_in_repo(name, Some(content.as_bytes())));
            let lines: Vec<&str> = fault.lines().collect();
            assert_eq!(lines.len(), MAX_FAULTS + 1, "{fault}");
            assert!(lines[0].starts_with("file line "), "{fault}");
            assert_eq!(lines[MAX_FAULTS], "and 980 more");
        }
    }

    #[test]
    fn a_repo_file_behind_a_symlink_or_too_large_is_not_shown() {
        let large = vec![b'x'; AGENT_FILE_LIMIT as usize + 1];
        let FoundList::Unreadable(reason) = found_in_repo("context.facts", Some(&large)) else {
            panic!("a file over the limit was read");
        };
        assert!(reason.contains("larger"), "{reason}");

        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("target"),
            "// facts v1. Next ID: 2\n1 20261222 One\n",
        )
        .unwrap();
        std::os::unix::fs::symlink("target", root.path().join("link")).unwrap();
        let handoff = ContextHandoff::with_defaults(FactsStore::AgentFile {
            host_root: root.path().to_path_buf(),
            relative: PathBuf::from("link"),
            agent_path: PathBuf::from("/ws/link"),
        });
        let found = find_list(&handoff, Path::new("/nonexistent"), day("2026-12-22"));
        assert!(matches!(found, FoundList::Unreadable(_)), "{found:?}");
    }

    #[test]
    fn a_kept_list_is_found_in_every_state() {
        let dir = tempfile::tempdir().unwrap();
        let kept = kept_file(&dir.path().join("facts"), 7);
        let find = || found_kept(&kept);
        assert_eq!(items(find()), "", "a missing list has no items");
        assert!(!kept.parent().unwrap().exists(), "reading creates nothing");
        std::fs::create_dir(kept.parent().unwrap()).unwrap();
        std::fs::write(&kept, "").unwrap();
        assert_eq!(items(find()), "");
        apply_kept(&kept, "+ One", day("2026-12-22")).unwrap();
        assert_eq!(items(find()), "1 20261222 One");
        std::fs::write(&kept, "nonsense\n").unwrap();
        assert_eq!(faults(find()).1.as_deref(), Some("nonsense\n"));
        std::fs::remove_file(&kept).unwrap();
        std::fs::create_dir(&kept).unwrap();
        assert!(matches!(find(), FoundList::Unreadable(_)));
    }

    #[test]
    fn a_found_list_is_measured_against_the_stated_target() {
        let dir = tempfile::tempdir().unwrap();
        let kept = kept_file(dir.path(), 7);
        apply_kept(&kept, "+ Open", day("2026-12-22")).unwrap();
        let handoff = ContextHandoff {
            target_chars: 5000,
            chat_history_chars: 1000,
            store: FactsStore::Brenn,
        };
        let FoundList::Facts { summary, .. } = find_list(&handoff, &kept, day("2026-12-22")) else {
            panic!("expected facts");
        };
        assert_eq!(summary, "1 item, 16 characters (target 5000)");
    }

    #[test]
    fn the_summary_line_reports_size_and_expired_items() {
        let facts = list("+ 20261221 Old\n+ 20261222 Last day\n+ Open\n+ 20261220 Older");
        let chars = facts.chars();
        assert_eq!(
            summary_line(&facts, 25000, day("2026-12-22")),
            format!("4 items, {chars} characters (target 25000); past their expiry date: 1, 4")
        );
        assert_eq!(
            summary_line(&facts, 10, day("2026-12-20")),
            format!("4 items, {chars} characters (target 10)"),
            "over the target the line has the same form"
        );
    }

    #[test]
    fn the_summary_line_counts_one_item_in_the_singular() {
        let facts = list("+ Open");
        assert!(
            summary_line(&facts, 25000, day("2026-12-22")).starts_with("1 item, 16 characters ")
        );
    }
}
