//! Commits and pushes that Brenn makes on its own behalf.
//!
//! Distinct from [`crate::ops`], whose commits are an agent's. Everything here runs
//! on the host, runs no hook, and does not depend on the identity or the signing key
//! of the user Brenn runs as. The branch is always `main`, as in [`crate::pull`].
//!
//! An error names the git command that failed and git's message.

use std::path::Path;

use brenn_lib::util::truncate_with_marker;

use crate::subprocess::{GitSubprocessError, run_git};

pub(crate) const MAIN: &str = "refs/heads/main";

/// What a clone knows of its upstream. Missing in a clone of an empty repository.
pub(crate) const UPSTREAM_MAIN: &str = "refs/remotes/origin/main";

/// Most bytes of git's message in an error.
const MAX_MESSAGE: usize = 2000;

const GIT_SETTINGS: [&str; 8] = [
    "-c",
    "user.name=Brenn",
    "-c",
    "user.email=brenn@localhost",
    "-c",
    "commit.gpgSign=false",
    "-c",
    "core.hooksPath=/dev/null",
];

async fn git(tree: &Path, args: &[&str]) -> Result<String, String> {
    try_git(tree, args).await.map_err(|error| describe(&error))
}

async fn try_git(tree: &Path, args: &[&str]) -> Result<String, GitSubprocessError> {
    run_git(tree, &[&GIT_SETTINGS[..], args].concat()).await
}

fn describe(error: &GitSubprocessError) -> String {
    match error {
        GitSubprocessError::NonZero {
            label,
            stdout,
            stderr,
            ..
        } => {
            // `git commit` says on stdout that there is nothing to commit.
            let message = [stderr, stdout]
                .into_iter()
                .map(|text| text.trim())
                .find(|text| !text.is_empty())
                .unwrap_or("no message");
            format!("{label}: {}", truncate_with_marker(message, MAX_MESSAGE))
        }
        other => other.to_string(),
    }
}

/// The pathspec that matches only the file or directory `path`.
pub fn literal_pathspec(path: &str) -> String {
    format!(":(literal){path}")
}

/// Makes `dir` a repository of its own.
pub async fn init_repo(dir: &Path) -> Result<(), String> {
    git(dir, &["init", "--initial-branch=main"]).await?;
    Ok(())
}

/// The commit that `rev` names, if there is one.
pub(crate) async fn commit_at(tree: &Path, rev: &str) -> Result<Option<String>, String> {
    let args = ["rev-parse", "--verify", "--quiet", rev];
    match try_git(tree, &args).await {
        Ok(commit) => Ok(Some(commit)),
        Err(GitSubprocessError::NonZero {
            exit_code: Some(1), ..
        }) => Ok(None),
        Err(error) => Err(describe(&error)),
    }
}

/// Pushes `main` of `tree` to `remote`, if it has a commit. Never forces.
pub async fn push(tree: &Path, remote: &str) -> Result<(), String> {
    if commit_at(tree, MAIN).await?.is_some() {
        push_main(tree, remote).await?;
    }
    Ok(())
}

/// Like [`push`], from a clone to its `origin`, and only if there is a commit that
/// the clone does not know to be there. A clone that is merely behind has nothing to
/// push, and git would refuse.
pub async fn push_to_upstream(tree: &Path) -> Result<(), String> {
    let Some(main) = commit_at(tree, MAIN).await? else {
        return Ok(());
    };
    if let Some(upstream) = commit_at(tree, UPSTREAM_MAIN).await? {
        let unpushed = format!("{upstream}..{main}");
        if git(tree, &["rev-list", "--count", &unpushed]).await? == "0" {
            return Ok(());
        }
    }
    push_main(tree, "origin").await
}

async fn push_main(tree: &Path, remote: &str) -> Result<(), String> {
    git(tree, &["push", "--", remote, &format!("{MAIN}:{MAIN}")]).await?;
    Ok(())
}

/// Refuses a tree in which `main` is not checked out, as while a rebase is stopped:
/// a commit there would be on another branch or on none, and the first merge into a
/// clone without commits would move another branch. Also refuses one in which a merge,
/// cherry-pick or revert is stopped. In the first two, git refuses to commit single
/// files, but only after `git add` has staged them, and aborting discards what is
/// staged. In a revert, the commit would end it.
///
/// Also refuses one in which `main` has no commit although `origin/main` exists. A
/// commit there would have no parent, and a commit or a merge would hide that `main`
/// may have been lost, and with it commits that are not pushed.
pub(crate) async fn require_main_at_rest(tree: &Path) -> Result<(), String> {
    let branch = match try_git(tree, &["symbolic-ref", "--quiet", "HEAD"]).await {
        Ok(branch) => branch,
        Err(GitSubprocessError::NonZero {
            exit_code: Some(1), ..
        }) => "no branch".to_string(),
        Err(error) => return Err(describe(&error)),
    };
    if branch.trim() != MAIN {
        return Err(format!(
            "git symbolic-ref: {} is checked out, not {MAIN}; is a rebase in progress?",
            branch.trim()
        ));
    }
    for (stopped, name) in [
        ("MERGE_HEAD", "merge"),
        ("CHERRY_PICK_HEAD", "cherry-pick"),
        ("REVERT_HEAD", "revert"),
    ] {
        if commit_at(tree, stopped).await?.is_some() {
            return Err(format!("git rev-parse: a {name} is in progress"));
        }
    }
    if commit_at(tree, MAIN).await?.is_none() && commit_at(tree, UPSTREAM_MAIN).await?.is_some() {
        return Err(
            "git rev-parse: refs/heads/main has no commit, but origin/main exists; \
             was main lost, or its first merge refused?"
                .to_string(),
        );
    }
    Ok(())
}

/// A commit that was made.
#[derive(Debug, PartialEq, Eq)]
pub struct Commit {
    pub id: String,
    pub parent: Option<String>,
    /// How many files it changes.
    pub files: usize,
    /// Names of the files that it deletes, which `parent` has.
    pub deleted: Vec<String>,
}

/// Commits what has changed of the files that match `pathspecs` and whose names
/// `is_wanted` accepts, and nothing else, whatever else is staged. Returns the commit
/// that is then checked out, if one was made. A pathspec may match nothing. If there
/// is something to commit, an ignored file, a merge conflict among the files, another
/// branch than `main`, an unfinished merge, cherry-pick or revert, or a `main` without
/// a commit although `origin/main` exists is an error.
pub async fn commit_paths(
    tree: &Path,
    message: &str,
    pathspecs: &[String],
    is_wanted: impl Fn(&str) -> bool,
) -> Result<Option<Commit>, String> {
    let mut status = vec![
        "status",
        "--porcelain",
        "-z",
        "-uall",
        "--ignored",
        "--no-renames",
        "--",
    ];
    status.extend(pathspecs.iter().map(String::as_str));
    let changes = Changes::parse(&git(tree, &status).await?, is_wanted);
    if !changes.unmerged.is_empty() {
        // `git add` would mark the conflict as resolved.
        return Err(format!(
            "git status: unresolved merge conflict in {}",
            changes.unmerged.join(", ")
        ));
    }
    if changes.all.is_empty() {
        return Ok(None);
    }
    require_main_at_rest(tree).await?;
    // The listed paths and not `pathspecs`: git refuses a command if one of its
    // pathspecs matches nothing. It refuses to add a deletion that is staged.
    if !changes.unstaged.is_empty() {
        let mut add = vec!["add", "-A", "--"];
        add.extend(changes.unstaged.iter().map(String::as_str));
        git(tree, &add).await?;
    }
    let mut commit = vec!["commit", "-m", message, "--"];
    commit.extend(changes.all.iter().map(String::as_str));
    git(tree, &commit).await?;

    let made = git(tree, &["rev-list", "--parents", "--max-count=1", "HEAD"]).await?;
    let mut ids = made.split_whitespace().map(str::to_string);
    Ok(Some(Commit {
        id: ids.next().expect("rev-list names the commit"),
        parent: ids.next(),
        files: changes.all.len(),
        deleted: changes.deleted,
    }))
}

/// What `git status --porcelain -z --no-renames` lists and a commit can take.
#[derive(Debug, Default, PartialEq, Eq)]
struct Changes {
    /// Every path, as a literal pathspec.
    all: Vec<String>,
    /// Those that differ between the index and the working tree.
    unstaged: Vec<String>,
    /// Names of files that the checked out commit has and the working tree has not.
    deleted: Vec<String>,
    /// Names of files with a merge conflict.
    unmerged: Vec<String>,
}

impl Changes {
    fn parse(status: &str, is_wanted: impl Fn(&str) -> bool) -> Self {
        let entries: Vec<(u8, u8, &str)> = status
            .split_terminator('\0')
            .map(|entry| match entry.as_bytes() {
                [index, worktree, b' ', _, ..] => (*index, *worktree, &entry[3..]),
                _ => panic!("unexpected entry of git status: {entry:?}"),
            })
            .filter(|(_, _, path)| is_wanted(path))
            .collect();
        let mut changes = Self::default();
        for &(index, worktree, path) in &entries {
            if matches!(
                (index, worktree),
                (b'U', _) | (_, b'U') | (b'A', b'A') | (b'D', b'D')
            ) {
                changes.unmerged.push(path.to_string());
                continue;
            }
            // Staged, never committed and gone: there is nothing to commit, and git
            // refuses a commit that names it once `git add` has dropped it.
            if (index, worktree) == (b'A', b'D') {
                continue;
            }
            let pathspec = literal_pathspec(path);
            if worktree != b' ' {
                changes.unstaged.push(pathspec.clone());
            }
            // A file whose deletion is staged and that exists has two entries.
            let is_back = entries
                .iter()
                .any(|&(index, _, other)| other == path && matches!(index, b'?' | b'!'));
            if (index == b'D' || worktree == b'D') && !is_back {
                changes.deleted.push(path.to_string());
            }
            if !changes.all.contains(&pathspec) {
                changes.all.push(pathspec);
            }
        }
        changes
    }
}

#[cfg(test)]
mod tests {
    use git_fixture::scratch::{
        head, push_sibling_commit, scratch_empty_remote_and_clone, scratch_remote_and_clone,
        scratch_remote_and_clone_behind_by_one,
    };
    use git_fixture::seed_repo;
    use tempfile::TempDir;

    use super::*;
    use crate::pull::{PullOutcome, pull_clone};

    /// A repository with one commit, which has none of the files that are committed.
    fn repo() -> TempDir {
        let dir = tempfile::tempdir().unwrap();
        seed_repo(dir.path());
        dir
    }

    fn write(tree: &Path, name: &str, text: &str) {
        std::fs::write(tree.join(name), text).unwrap();
    }

    fn git(tree: &Path, args: &[&str]) -> String {
        git_fixture::git(tree, args).trim_end().to_string()
    }

    async fn commit(tree: &Path) -> Result<Option<Commit>, String> {
        commit_paths(tree, "Update", &[":(glob)*.facts".to_string()], |_| true).await
    }

    #[tokio::test]
    async fn a_host_that_signs_commits_does_not_sign_these() {
        let repo = repo();
        git(repo.path(), &["config", "commit.gpgSign", "true"]);
        git(repo.path(), &["config", "gpg.program", "/bin/false"]);
        assert!(!git_fixture::try_git(
            repo.path(),
            &["commit", "-q", "--allow-empty", "-m", "signed"]
        ));
        write(repo.path(), "7.facts", "one\n");
        assert!(commit(repo.path()).await.unwrap().is_some());
    }

    #[test]
    fn a_message_on_stdout_is_not_lost() {
        let error = GitSubprocessError::NonZero {
            label: "git commit".to_string(),
            stdout: "nothing to commit\n".to_string(),
            stderr: "\n".to_string(),
            exit_code: Some(1),
        };
        assert_eq!(describe(&error), "git commit: nothing to commit");
    }

    #[tokio::test]
    async fn only_wanted_names_are_committed() {
        let repo = repo();
        write(repo.path(), "7.facts", "one\n");
        write(repo.path(), "x.facts", "two\n");
        let pathspecs = [":(glob)*.facts".to_string()];
        let made = commit_paths(repo.path(), "Update", &pathspecs, |name| name == "7.facts")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(made.files, 1);
        assert_eq!(git(repo.path(), &["status", "--porcelain"]), "?? x.facts");
    }

    /// The conflict is in another file, and git itself would accept the commit.
    #[tokio::test]
    async fn nothing_is_committed_or_pushed_while_a_rebase_is_stopped() {
        let (remote, clone) = scratch_remote_and_clone();
        let tree = clone.path();
        push_sibling_commit(remote.path(), "n");
        write(tree, "7.facts", "one\n");
        commit(tree).await.unwrap();
        write(tree, "n.txt", "ours\n");
        git(tree, &["add", "n.txt"]);
        git(tree, &["commit", "-q", "-m", "ours"]);
        git(tree, &["fetch", "-q", "origin"]);
        assert!(!git_fixture::try_git(tree, &["rebase", "origin/main"]));
        let stopped_at = head(tree);
        let upstream = git(remote.path(), &["rev-parse", "main"]);
        // The first commit is on top of theirs already, so it could be pushed.
        assert_ne!(stopped_at, upstream);

        write(tree, "7.facts", "two\n");
        let problem = commit(tree).await.unwrap_err();
        assert!(
            problem.contains("no branch is checked out, not refs/heads/main"),
            "{problem}"
        );
        assert_eq!(head(tree), stopped_at);
        let problem = push_to_upstream(tree).await.unwrap_err();
        assert!(problem.starts_with("git push: "), "{problem}");
        assert_eq!(git(remote.path(), &["rev-parse", "main"]), upstream);
    }

    #[tokio::test]
    async fn nothing_is_committed_or_pushed_from_another_branch() {
        let (remote, clone) = scratch_remote_and_clone();
        let tree = clone.path();
        let upstream = git(remote.path(), &["rev-parse", "main"]);
        git(tree, &["switch", "-q", "-c", "topic"]);
        git(tree, &["commit", "-q", "--allow-empty", "-m", "unfinished"]);
        let topic = head(tree);
        assert_eq!(commit(tree).await.unwrap(), None);
        push_to_upstream(tree).await.unwrap();

        write(tree, "7.facts", "one\n");
        let problem = commit(tree).await.unwrap_err();
        assert!(
            problem.contains("refs/heads/topic is checked out"),
            "{problem}"
        );
        assert_eq!(head(tree), topic);
        assert_eq!(git(remote.path(), &["rev-parse", "main"]), upstream);
    }

    #[tokio::test]
    async fn an_edit_outlives_an_operation_that_is_stopped_and_then_aborted() {
        for (operation, commit_id) in [
            ("merge", "other"),
            ("cherry-pick", "other"),
            ("revert", "HEAD~1"),
        ] {
            let repo = repo();
            let tree = repo.path();
            write(tree, "7.facts", "one\n");
            commit(tree).await.unwrap();
            git(tree, &["branch", "other"]);
            for text in ["one\n", "two\n", "three\n"] {
                write(tree, "n.txt", text);
                git(tree, &["add", "n.txt"]);
                git(tree, &["commit", "-q", "-m", "ours"]);
            }
            git(tree, &["switch", "-q", "other"]);
            write(tree, "n.txt", "theirs\n");
            git(tree, &["add", "n.txt"]);
            git(tree, &["commit", "-q", "-m", "theirs"]);
            git(tree, &["switch", "-q", "main"]);
            assert!(!git_fixture::try_git(tree, &[operation, commit_id]));
            let before = head(tree);

            write(tree, "7.facts", "edited\n");
            write(tree, "8.facts", "new\n");
            let status = git(tree, &["status", "--porcelain"]);
            let problem = commit(tree).await.unwrap_err();
            assert_eq!(
                problem,
                format!("git rev-parse: a {operation} is in progress")
            );
            assert_eq!(git(tree, &["status", "--porcelain"]), status);
            assert_eq!(head(tree), before);

            git(tree, &[operation, "--abort"]);
            let read = |name: &str| std::fs::read_to_string(tree.join(name)).unwrap();
            assert_eq!(read("7.facts"), "edited\n", "{operation}");
            assert_eq!(read("8.facts"), "new\n", "{operation}");
            assert!(commit(tree).await.unwrap().is_some(), "{operation}");
        }
    }

    #[tokio::test]
    async fn a_failed_commit_is_named_with_what_git_says() {
        let repo = repo();
        // Git reads the staged state only when it commits.
        write(repo.path(), "7.facts", "one\n");
        git(repo.path(), &["add", "7.facts"]);
        std::fs::create_dir_all(repo.path().join(".git/refs/heads/main.lock")).unwrap();
        let problem = commit(repo.path()).await.unwrap_err();
        assert!(problem.starts_with("git commit: "), "{problem}");
        assert!(problem.contains("main.lock"), "{problem}");
    }

    #[tokio::test]
    async fn an_ignored_file_is_a_failure_and_not_passed_over() {
        let repo = repo();
        write(repo.path(), ".gitignore", "*.facts\n");
        write(repo.path(), "7.facts", "one\n");
        let problem = commit(repo.path()).await.unwrap_err();
        assert!(problem.starts_with("git add: "), "{problem}");
    }

    #[test]
    fn a_file_that_is_there_again_or_was_never_committed_is_not_deleted() {
        let changes = Changes::parse("D  7.facts\0AD 8.facts\0MD 9.facts\0?? 7.facts\0", |_| true);
        let literal = |id: u8| format!(":(literal){id}.facts");
        assert_eq!(
            changes,
            Changes {
                all: vec![literal(7), literal(9)],
                unstaged: vec![literal(9), literal(7)],
                deleted: vec!["9.facts".to_string()],
                unmerged: vec![],
            }
        );
    }

    #[tokio::test]
    async fn a_file_that_was_staged_and_is_gone_does_not_stop_the_others() {
        let repo = repo();
        write(repo.path(), "8.facts", "two\n");
        git(repo.path(), &["add", "8.facts"]);
        std::fs::remove_file(repo.path().join("8.facts")).unwrap();
        assert_eq!(commit(repo.path()).await.unwrap(), None);

        let parent = head(repo.path());
        write(repo.path(), "7.facts", "one\n");
        let made = commit(repo.path()).await.unwrap();
        assert_eq!(
            made,
            Some(Commit {
                id: head(repo.path()),
                parent: Some(parent),
                files: 1,
                deleted: vec![],
            })
        );
    }

    #[tokio::test]
    async fn a_conflict_that_the_operator_is_resolving_is_left_alone() {
        let repo = repo();
        let tree = repo.path();
        write(tree, "a.facts", "one\n");
        commit(tree).await.unwrap();
        git(tree, &["switch", "-q", "-c", "other"]);
        write(tree, "a.facts", "two\n");
        git(tree, &["commit", "-q", "-am", "two"]);
        git(tree, &["switch", "-q", "main"]);
        write(tree, "a.facts", "three\n");
        git(tree, &["commit", "-q", "-am", "three"]);
        assert!(!git_fixture::try_git(tree, &["merge", "other"]));

        let problem = commit(tree).await.unwrap_err();
        assert_eq!(problem, "git status: unresolved merge conflict in a.facts");
        assert_eq!(git(tree, &["status", "--porcelain"]), "UU a.facts");
    }

    #[tokio::test]
    async fn a_clone_that_is_only_behind_pushes_nothing() {
        let (remote, clone) = scratch_remote_and_clone_behind_by_one();
        push_to_upstream(clone.path()).await.unwrap();

        // With a commit of its own, the push is attempted, each time.
        write(clone.path(), "7.facts", "one\n");
        commit(clone.path()).await.unwrap();
        for _ in 0..2 {
            let problem = push_to_upstream(clone.path()).await.unwrap_err();
            assert!(problem.starts_with("git push: "), "{problem}");
        }

        git(clone.path(), &["pull", "-q", "--rebase", "origin", "main"]);
        push_to_upstream(clone.path()).await.unwrap();
        assert_eq!(
            git(remote.path(), &["rev-parse", "main"]),
            head(clone.path())
        );
    }

    #[tokio::test]
    async fn a_pushed_commit_is_not_pushed_again() {
        let (remote, clone) = scratch_remote_and_clone();
        write(clone.path(), "7.facts", "one\n");
        commit(clone.path()).await.unwrap();
        push_to_upstream(clone.path()).await.unwrap();
        push_sibling_commit(remote.path(), "theirs");
        push_to_upstream(clone.path()).await.unwrap();
    }

    #[tokio::test]
    async fn the_first_commit_in_a_clone_of_an_empty_repository_is_pushed() {
        let (remote, clone) = scratch_empty_remote_and_clone();
        push_to_upstream(clone.path()).await.unwrap();

        write(clone.path(), "7.facts", "one\n");
        commit(clone.path()).await.unwrap();
        push_to_upstream(clone.path()).await.unwrap();
        assert_eq!(
            git(remote.path(), &["rev-parse", "main"]),
            head(clone.path())
        );
    }

    #[tokio::test]
    async fn nothing_is_committed_or_staged_after_a_refused_first_merge() {
        let (remote, clone) = scratch_empty_remote_and_clone();
        let tree = clone.path();
        write(tree, "first.txt", "ours\n");
        write(tree, "7.facts", "one\n");
        let theirs = push_sibling_commit(remote.path(), "first");
        let outcome = pull_clone(tree).await;
        assert!(
            matches!(outcome, PullOutcome::Conflict { .. }),
            "expected Conflict, got {outcome:?}"
        );

        assert_eq!(
            commit(tree).await.unwrap_err(),
            "git rev-parse: refs/heads/main has no commit, but origin/main exists; \
             was main lost, or its first merge refused?"
        );
        assert_eq!(commit_at(tree, MAIN).await.unwrap(), None);
        assert_eq!(
            git(tree, &["status", "--porcelain"]),
            "?? 7.facts\n?? first.txt"
        );

        let aside = tempfile::tempdir().unwrap();
        std::fs::rename(tree.join("first.txt"), aside.path().join("first.txt")).unwrap();
        git(tree, &["merge", "-q", "--ff-only", "origin/main"]);
        let made = commit(tree).await.unwrap().unwrap();
        assert_eq!(made.parent, Some(theirs));
    }
}
