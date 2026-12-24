//! Reading and editing the context facts of a conversation. Those Brenn keeps are
//! one bare list per conversation, in a directory beside the database; an agent's
//! own are in a file in its repo.

use std::fs::DirBuilder;
use std::io;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use brenn_lib::config::FactsStore;
use brenn_render::context_facts::{FoundList, UnusableList};
use chrono::NaiveDate;
use graf_facts::file::FileError;
use graf_facts::markdown::Document;
use graf_facts::{Facts, Item};
use tracing::{error, info, warn};

use crate::confined_open::{EditLimits, EditRefusal, ReadRefusal, edit_beneath, read_beneath};

/// Most bytes of a facts file, for reading and after an edit.
const FILE_LIMIT: u64 = 256 * 1024;

/// Longest wait for another program that edits a list in the same directory.
const LOCK_WAIT: Duration = Duration::from_secs(10);

/// What a list in a markdown file starts from.
const EMPTY_BLOCK: &str = "```facts\n```\n";

/// Most faults of a malformed list that are named, so that a file that is no
/// list does not fill the agent's context, the log and an alert.
const MAX_FAULTS: usize = 20;

/// Where the list of one conversation is on the host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListPlace {
    /// Trusted, unlike what is in it.
    root: PathBuf,
    /// The file beneath `root`. Only plain names.
    relative: PathBuf,
    /// Whether Brenn keeps the list, so that `root` is its own directory.
    kept: bool,
    markdown: bool,
}

impl ListPlace {
    /// The list of `conversation_id`, which is in `store`. `context_dir` is where
    /// Brenn keeps lists.
    pub(crate) fn new(store: &FactsStore, context_dir: &Path, conversation_id: i64) -> Self {
        let (root, relative) = match store {
            FactsStore::Brenn => (
                context_dir.to_path_buf(),
                PathBuf::from(format!("{conversation_id}.facts")),
            ),
            FactsStore::AgentFile {
                host_root,
                relative,
                ..
            } => (host_root.clone(), relative.clone()),
        };
        Self {
            root,
            relative,
            kept: matches!(store, FactsStore::Brenn),
            markdown: store.is_markdown(),
        }
    }

    pub(crate) fn host_path(&self) -> PathBuf {
        self.root.join(&self.relative)
    }

    /// Whether `refusal` says only that there is no list yet.
    fn is_absent(&self, refusal: &ReadRefusal) -> bool {
        match refusal {
            ReadRefusal::Missing => true,
            // Brenn's directory is created with the first list in it. Without the
            // agent's mount something is wrong.
            ReadRefusal::Io(error) => self.kept && error.kind() == io::ErrorKind::NotFound,
            _ => false,
        }
    }
}

/// The list at `place`; `None` if the agent's file does not exist. A missing one
/// that Brenn keeps has no items.
pub(crate) fn read_list(place: &ListPlace) -> Result<Option<Facts>, UnusableList> {
    let bytes = match read_beneath(&place.root, &place.relative, FILE_LIMIT) {
        Ok(bytes) => bytes,
        Err(refusal) if place.is_absent(&refusal) => {
            if !place.kept {
                return Ok(None);
            }
            Vec::new()
        }
        Err(refusal) => return Err(UnusableList::Unreadable(refusal.to_string())),
    };
    parse_list(&bytes, place.markdown).map(Some)
}

/// The whole list as it is to be shown on `today`.
pub(crate) fn show_list(facts: &Facts, target_chars: usize, today: NaiveDate) -> FoundList {
    FoundList::Facts {
        summary: summary_line(facts, target_chars, today),
        text: list_text(facts, |_| true),
    }
}

fn parse_list(bytes: &[u8], markdown: bool) -> Result<Facts, UnusableList> {
    let malformed = |faults: String| UnusableList::Malformed {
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

/// Runs work that waits for the disk or for other editors' locks, or that needs
/// the whole stack of a thread. A panic in it continues here.
pub(crate) async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    match tokio::task::spawn_blocking(work).await {
        Ok(value) => value,
        Err(failure) => std::panic::resume_unwind(failure.into_panic()),
    }
}

/// The result of an edit that was written to the file.
#[derive(Debug)]
pub(crate) struct Edited {
    /// The list as it is now.
    pub(crate) facts: Facts,
    pub(crate) created: bool,
}

/// Why an edit changed nothing.
#[derive(Debug)]
pub(crate) enum EditFailure {
    /// The list is not at fault; this is why the edit was not made, for the agent.
    Refused(String),
    Unusable(UnusableList),
}

/// Applies a batch of edits to the list at `place`, completely or not at all.
///
/// Creates the file if it is missing, and its directories, which stay if the batch
/// is then rejected. Those of a list that Brenn keeps are for Brenn's user only.
pub(crate) fn edit_list(
    place: &ListPlace,
    ops: &str,
    today: NaiveDate,
) -> Result<Edited, EditFailure> {
    let (new_file_mode, new_dir_mode) = if place.kept {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&place.root)
            .map_err(|error| not_written(place, "create the file's directory", error))?;
        (0o600, 0o700)
    } else {
        (0o644, 0o755)
    };
    let limits = EditLimits {
        bytes: FILE_LIMIT,
        lock_wait: LOCK_WAIT,
        new_file_mode,
        new_dir_mode,
    };
    let edited = edit_beneath(&place.root, &place.relative, limits, |old| {
        edit_bytes(old, place.markdown, ops, today)
    })
    .map_err(|refusal| edit_failure(place, refusal))?;
    if edited.created {
        info!(file = %place.host_path().display(), "context facts created");
    }
    Ok(edited)
}

/// What the agent is told of `refusal`. The list is called unusable only if it is.
fn edit_failure(place: &ListPlace, refusal: EditRefusal<EditFailure>) -> EditFailure {
    match refusal {
        EditRefusal::Edit(failure) => failure,
        EditRefusal::File(refusal) => {
            EditFailure::Unusable(UnusableList::Unreadable(refusal.to_string()))
        }
        EditRefusal::Write { action, source } => not_written(place, action, source),
        EditRefusal::ResultTooLarge(limit) => EditFailure::Refused(format!(
            "the file would be larger than {limit} bytes; shorten or delete items"
        )),
        EditRefusal::Locked(wait) => {
            let seconds = wait.as_secs();
            warn!(
                file = %place.host_path().display(),
                seconds,
                "the directory of the context facts is locked"
            );
            EditFailure::Refused(format!(
                "another program has locked the list's directory for {seconds} seconds; try again"
            ))
        }
    }
}

fn not_written(place: &ListPlace, action: &str, source: io::Error) -> EditFailure {
    error!(
        file = %place.host_path().display(),
        "the context facts cannot be edited: cannot {action}: {source}"
    );
    EditFailure::Refused(format!(
        "Brenn cannot {action}: {source}\nThe list is as it was. Tell the user what the \
         problem is, word for word."
    ))
}

/// What `ops` makes of a file that holds `old`, or of a new one.
fn edit_bytes(
    old: Option<&[u8]>,
    markdown: bool,
    ops: &str,
    today: NaiveDate,
) -> Result<(Vec<u8>, Edited), EditFailure> {
    let empty = if markdown { EMPTY_BLOCK } else { "" };
    let bytes = old.unwrap_or(empty.as_bytes());
    let list = parse_list(bytes, markdown).map_err(EditFailure::Unusable)?;
    let facts = list
        .apply(ops, today)
        .map_err(|errors| EditFailure::Refused(FileError::Rejected(errors).to_string()))?;
    let text = if markdown {
        let text = std::str::from_utf8(bytes).expect("parsed above");
        let document = Document::new(text);
        let (block, _) = document.choose(None).expect("parsed above");
        document.replace(block, &facts)
    } else {
        facts.render()
    };
    match parse_list(text.as_bytes(), markdown) {
        Ok(written) if written == facts => {}
        other => panic!("BUG: the edited list would read back as {other:?}, not as {facts:?}"),
    }
    let edited = Edited {
        facts,
        created: old.is_none(),
    };
    Ok((text.into_bytes(), edited))
}

#[cfg(test)]
pub(crate) fn kept_file(dir: &Path, conversation_id: i64) -> PathBuf {
    ListPlace::new(&FactsStore::Brenn, dir, conversation_id).host_path()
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

/// The list as the agent sees it, with only the items that `keep` accepts. Empty if
/// there are none, whatever the first line of the file says.
pub(crate) fn list_text(facts: &Facts, keep: impl Fn(&Item) -> bool) -> String {
    let items: Vec<String> = facts
        .items()
        .iter()
        .filter(|item| keep(item))
        .map(ToString::to_string)
        .collect();
    if items.is_empty() {
        return String::new();
    }
    let list = facts.render();
    let (first_line, _) = list
        .split_once('\n')
        .expect("BUG: a rendered list has no first line");
    format!("{first_line}\n{}", items.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{mode, names};

    fn day(text: &str) -> NaiveDate {
        text.parse().unwrap()
    }

    /// What `ops` makes of an empty list on 2026-12-01.
    fn list(ops: &str) -> Facts {
        Facts::default().apply(ops, day("2026-12-01")).unwrap()
    }

    fn kept(dir: &Path) -> ListPlace {
        ListPlace::new(&FactsStore::Brenn, dir, 7)
    }

    fn in_repo(root: &Path, name: &str) -> ListPlace {
        let store = FactsStore::AgentFile {
            host_root: root.to_path_buf(),
            relative: PathBuf::from(name),
            agent_path: Path::new("/ws").join(name),
            read_only: false,
        };
        ListPlace::new(&store, Path::new("/nonexistent"), 7)
    }

    #[test]
    fn a_locked_list_is_not_called_unusable() {
        let place = kept(Path::new("/nonexistent"));
        let failure = edit_failure(&place, EditRefusal::Locked(LOCK_WAIT));
        assert!(
            matches!(
                &failure,
                EditFailure::Refused(reason) if reason
                    == "another program has locked the list's directory for 10 seconds; try again"
            ),
            "{failure:?}"
        );
    }

    /// A list in every kind of place in `dir`.
    fn everywhere(dir: &Path) -> [ListPlace; 3] {
        [
            kept(&dir.join("kept")),
            in_repo(dir, "sub/context.facts"),
            in_repo(dir, "sub/context.md"),
        ]
    }

    fn find(place: &ListPlace) -> FoundList {
        find_for(place, 25000)
    }

    fn find_for(place: &ListPlace, target_chars: usize) -> FoundList {
        match read_list(place) {
            Ok(Some(facts)) => show_list(&facts, target_chars, day("2026-12-22")),
            Ok(None) => FoundList::Missing,
            Err(list) => FoundList::Unusable(list),
        }
    }

    fn edit(place: &ListPlace, ops: &str) -> Result<Edited, EditFailure> {
        edit_list(place, ops, day("2026-12-22"))
    }

    fn write(place: &ListPlace, content: &str) {
        std::fs::create_dir_all(place.host_path().parent().unwrap()).unwrap();
        std::fs::write(place.host_path(), content).unwrap();
    }

    #[test]
    fn edits_create_and_then_change_a_list_everywhere() {
        let dir = tempfile::tempdir().unwrap();
        for place in everywhere(dir.path()) {
            let first = edit(&place, "+ One").unwrap();
            assert!(first.created);
            let second = edit(&place, "+ Two\n- 1").unwrap();
            assert!(!second.created);
            assert_eq!(items(find(&place)), "2 20261222 Two");
            let text = std::fs::read_to_string(place.host_path()).unwrap();
            let expected = if place.markdown {
                format!("```facts\n{}```\n", second.facts.render())
            } else {
                second.facts.render()
            };
            assert_eq!(text, expected);
        }
        assert_eq!(
            names(&dir.path().join("sub")),
            ["context.facts", "context.md"]
        );
    }

    #[test]
    fn a_kept_list_and_its_directory_are_private() {
        let dir = tempfile::tempdir().unwrap();
        let place = kept(&dir.path().join("facts"));
        for ops in ["+ One", "+ Two"] {
            edit(&place, ops).unwrap();
            assert_eq!(mode(&place.root), 0o700);
            assert_eq!(mode(&place.host_path()), 0o600);
        }
    }

    #[test]
    fn a_list_in_a_repo_is_as_readable_as_its_other_files() {
        let dir = tempfile::tempdir().unwrap();
        let place = in_repo(dir.path(), "sub/context.facts");
        edit(&place, "+ One").unwrap();
        std::fs::create_dir(dir.path().join("other")).unwrap();
        std::fs::write(dir.path().join("other/file"), "").unwrap();
        // The umask of the test cuts both alike.
        assert_eq!(
            mode(&dir.path().join("sub")),
            mode(&dir.path().join("other")) & 0o755
        );
        assert_eq!(
            mode(&place.host_path()),
            mode(&dir.path().join("other/file")) & 0o644
        );
    }

    #[test]
    fn a_rejected_batch_changes_and_creates_nothing_anywhere() {
        let dir = tempfile::tempdir().unwrap();
        for place in everywhere(dir.path()) {
            let refused = |ops| match edit(&place, ops) {
                Err(EditFailure::Refused(problem)) => problem,
                other => panic!("expected a refusal, got {other:?}"),
            };
            assert_eq!(refused("+ Two\n- 9"), "line 2: no item 9");
            assert!(!place.host_path().exists());
            edit(&place, "+ One").unwrap();
            let before = std::fs::read_to_string(place.host_path()).unwrap();
            refused("+ Two\n- 9");
            assert_eq!(std::fs::read_to_string(place.host_path()).unwrap(), before);
        }
    }

    #[test]
    fn a_list_that_cannot_be_parsed_is_not_edited_anywhere() {
        let dir = tempfile::tempdir().unwrap();
        let newer = "// facts v2. Next ID: 2\nan item of another form\n";
        for place in everywhere(dir.path()) {
            for list in ["<<<<<<< HEAD\n", newer] {
                let content = if place.markdown {
                    format!("# Notes\n\n```facts\n{list}```\n")
                } else {
                    list.to_string()
                };
                write(&place, &content);
                let Err(EditFailure::Unusable(found)) = edit(&place, "+ One") else {
                    panic!("a malformed list was edited");
                };
                assert!(matches!(found, UnusableList::Malformed { .. }), "{found:?}");
                assert_eq!(
                    FoundList::Unusable(found),
                    find(&place),
                    "the faults are those of reading"
                );
                assert_eq!(std::fs::read_to_string(place.host_path()).unwrap(), content);
            }
        }
    }

    #[test]
    fn the_text_around_a_block_stays_byte_for_byte() {
        let dir = tempfile::tempdir().unwrap();
        let place = in_repo(dir.path(), "context.md");
        let (before, after) = ("# Notes \r\n\n\ttab\n", "\n```sh\nls\n```\nno newline");
        write(&place, &format!("{before}```facts\n```\n{after}"));
        for ops in ["+ One", "+ Two"] {
            let list = edit(&place, ops).unwrap().facts.render();
            assert_eq!(
                std::fs::read_to_string(place.host_path()).unwrap(),
                format!("{before}```facts\n{list}```\n{after}")
            );
        }
        write(&place, "# Notes\n");
        assert!(matches!(
            edit(&place, "+ One"),
            Err(EditFailure::Unusable(UnusableList::Malformed { .. }))
        ));
    }

    #[test]
    fn an_edit_that_would_make_the_file_too_large_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let place = kept(dir.path());
        let ops = format!("+ {}", "x".repeat(FILE_LIMIT as usize));
        let Err(EditFailure::Refused(problem)) = edit(&place, &ops) else {
            panic!("a list over the limit was written");
        };
        assert!(problem.contains("shorten or delete items"), "{problem}");
        assert!(!place.host_path().exists());
    }

    #[test]
    fn without_the_agents_mount_nothing_is_read_or_created() {
        let dir = tempfile::tempdir().unwrap();
        let place = in_repo(&dir.path().join("mount"), "context.facts");
        assert!(matches!(
            find(&place),
            FoundList::Unusable(UnusableList::Unreadable(_))
        ));
        assert!(matches!(
            edit(&place, "+ One"),
            Err(EditFailure::Unusable(UnusableList::Unreadable(_)))
        ));
        assert!(names(dir.path()).is_empty());
    }

    /// What is found of `content` in the agent's file `name`; `None` is no file.
    fn found_in_repo(name: &str, content: Option<&[u8]>) -> FoundList {
        let root = tempfile::tempdir().unwrap();
        if let Some(content) = content {
            std::fs::write(root.path().join(name), content).unwrap();
        }
        find(&in_repo(root.path(), name))
    }

    fn items(found: FoundList) -> String {
        match found {
            FoundList::Facts { text, .. } if text.is_empty() => text,
            FoundList::Facts { text, .. } => {
                let (first, items) = text.split_once('\n').expect("a first line");
                assert!(first.contains(brenn_lib::config::ITEM_FORMAT), "{first}");
                items.to_string()
            }
            other => panic!("expected facts, got {other:?}"),
        }
    }

    fn faults(found: FoundList) -> (String, Option<String>) {
        match found {
            FoundList::Unusable(UnusableList::Malformed { faults, raw }) => (faults, raw),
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
        let large = vec![b'x'; FILE_LIMIT as usize + 1];
        let FoundList::Unusable(UnusableList::Unreadable(reason)) =
            found_in_repo("context.facts", Some(&large))
        else {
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
        let found = find(&in_repo(root.path(), "link"));
        assert!(
            matches!(found, FoundList::Unusable(UnusableList::Unreadable(_))),
            "{found:?}"
        );
    }

    #[test]
    fn a_kept_list_is_found_in_every_state() {
        let dir = tempfile::tempdir().unwrap();
        let place = kept(&dir.path().join("facts"));
        let file = place.host_path();
        assert_eq!(items(find(&place)), "", "a missing list has no items");
        assert!(!place.root.exists(), "reading creates nothing");
        std::fs::create_dir(&place.root).unwrap();
        assert_eq!(items(find(&place)), "");
        std::fs::write(&file, "").unwrap();
        assert_eq!(items(find(&place)), "");
        edit(&place, "+ One").unwrap();
        assert_eq!(items(find(&place)), "1 20261222 One");
        std::fs::write(&file, "nonsense\n").unwrap();
        assert_eq!(faults(find(&place)).1.as_deref(), Some("nonsense\n"));
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).unwrap();
        assert!(matches!(
            find(&place),
            FoundList::Unusable(UnusableList::Unreadable(_))
        ));
    }

    #[test]
    fn a_list_is_shown_with_the_first_line_of_todays_graf() {
        let content = b"// facts v1. An older explanation. Next ID: 2. More.\n1 20261222 One\n";
        let FoundList::Facts { text, .. } = found_in_repo("context.facts", Some(content)) else {
            panic!("expected facts");
        };
        assert_eq!(
            text,
            "// facts v1. Each item: ID, last-used date, optional expiry date, text. Continuation lines start with space. Next ID: 2.\n1 20261222 One"
        );
    }

    #[test]
    fn a_found_list_is_measured_against_the_stated_target() {
        let dir = tempfile::tempdir().unwrap();
        let place = kept(dir.path());
        edit(&place, "+ Open").unwrap();
        let FoundList::Facts { summary, .. } = find_for(&place, 5000) else {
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
