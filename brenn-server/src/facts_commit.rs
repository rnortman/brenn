//! Commits the context facts that no agent can commit: the lists Brenn keeps, in a
//! git repository of their own beside the database, and those in a clone that their
//! agent mounts read-only.
//!
//! One task for the server. A tree is due some time after its latest edit, and at
//! the latest some time after its oldest uncommitted one. Every tree is due once
//! after a start, which picks up what an earlier process left, so nothing about a
//! pending commit is stored. That is also why this is a timer of its own and not
//! `deliver_after` on a message: the task is not on the bus, and a channel would
//! exist only to wake it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use brenn_git::commit::{
    Commit, commit_paths, init_repo, literal_pathspec, push, push_to_upstream,
};
use brenn_git::subprocess::sanitize_log_line;
use brenn_git::sync::CloneInfo;
use brenn_lib::config::{AppConfig, CONVERSATION_PLACEHOLDER, ContextFactsConfig, FactsStore};
use brenn_lib::panic_util::abort_on_panic;
use brenn_obs::alerting::{AlertDispatcher, AlertSeverity};
use indexmap::IndexMap;
use tokio::sync::{Mutex, mpsc};
use tokio::time::Instant;
use tracing::{info, warn};

use crate::repo_sync::RepoSyncCtx;

/// Failed runs in a row after which the operator is alerted, once.
const FAILURES_BEFORE_ALERT: u32 = 4;

/// A tree with lists to commit.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Location {
    /// The directory where Brenn keeps lists.
    Kept(PathBuf),
    /// A clone that an agent mounts.
    Clone(PathBuf),
}

impl Location {
    fn path(&self) -> &Path {
        match self {
            Self::Kept(path) | Self::Clone(path) => path,
        }
    }
}

/// Lists in a tree.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Lists {
    /// Those that Brenn keeps, which lie directly in their directory.
    Kept,
    /// The one in this file.
    File(String),
    /// One in a file for each conversation. The name has the placeholder for its id.
    PerConversation(String),
}

impl Lists {
    /// Those in the `file` of an agent.
    fn configured(file: &Path) -> Self {
        let file = name_in_git(file);
        if file.contains(CONVERSATION_PLACEHOLDER) {
            Self::PerConversation(file)
        } else {
            Self::File(file)
        }
    }

    /// Matches every one of them, and maybe other files: git has no pattern for a
    /// number.
    fn pathspec(&self) -> String {
        match self {
            Self::Kept => ":(glob)*.facts".to_string(),
            Self::File(name) => literal_pathspec(name),
            Self::PerConversation(file) => {
                let mut escaped = String::new();
                for c in file.chars() {
                    if matches!(c, '*' | '?' | '[' | '\\') {
                        escaped.push('\\');
                    }
                    escaped.push(c);
                }
                format!(
                    ":(glob){}",
                    escaped.replace(CONVERSATION_PLACEHOLDER, "[0-9]*")
                )
            }
        }
    }

    /// Whether the file `name`, which `pathspec` matches, is one of them.
    fn contains(&self, name: &str) -> bool {
        match self {
            Self::Kept => true,
            Self::File(file) => file == name,
            Self::PerConversation(file) => {
                let start = file
                    .find(CONVERSATION_PLACEHOLDER)
                    .expect("the name has the placeholder");
                let Some(rest) = name.get(start..) else {
                    return false;
                };
                let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
                // The text after the placeholder can start with a digit, too.
                (1..=digits).any(|end| file.replace(CONVERSATION_PLACEHOLDER, &rest[..end]) == name)
            }
        }
    }
}

struct Edit {
    tree: Location,
    lists: Lists,
    at: Instant,
}

/// The clones that agents mount, and what serializes git work on them.
pub struct Clones {
    /// Keyed by repo slug.
    pub index: Arc<HashMap<String, CloneInfo>>,
    /// Keyed by remote.
    pub remote_locks: Arc<HashMap<String, Arc<Mutex<()>>>>,
    /// `None` if repo sync does not run.
    pub repo_sync: Option<RepoSyncCtx>,
}

/// Tells the committer which tree has an edit. The task ends when the last sender
/// is dropped.
#[derive(Clone)]
pub struct FactsCommitSender {
    // Unbounded: a lost notice would leave an edit uncommitted until the next one.
    edits: mpsc::UnboundedSender<Edit>,
}

impl FactsCommitSender {
    /// Starts the task. `context_dir` is where Brenn keeps lists.
    pub fn start(
        context_dir: &Path,
        config: &ContextFactsConfig,
        apps: &IndexMap<String, AppConfig>,
        clones: Clones,
        alert_dispatcher: AlertDispatcher,
    ) -> Self {
        let now = Instant::now();
        let mut trees: BTreeMap<Location, Tree> = BTreeMap::new();
        let exists = context_dir
            .try_exists()
            .unwrap_or_else(|error| panic!("cannot look up {}: {error}", context_dir.display()));
        if exists {
            let tree = trees
                .entry(Location::Kept(context_dir.to_path_buf()))
                .or_default();
            tree.note(now, Lists::Kept);
        }
        for app in apps.values() {
            if let Some(handoff) = &app.context_handoff
                && let FactsStore::AgentFile {
                    host_root,
                    relative,
                    read_only: true,
                    ..
                } = &handoff.store
            {
                let tree = trees.entry(Location::Clone(host_root.clone())).or_default();
                tree.note(now, Lists::configured(relative));
            }
        }
        let timing = Timing::new(config);
        let committer = Arc::new(Committer {
            remote: config.remote.clone(),
            clones,
            alerts: alert_dispatcher.clone(),
        });
        let (edits, received) = mpsc::unbounded_channel();
        let task = serve(
            trees,
            received,
            timing,
            alert_dispatcher,
            move |tree: Location, lists: Vec<Lists>| {
                let committer = committer.clone();
                async move { committer.run(&tree, &lists).await }
            },
        );
        drop(tokio::spawn(abort_on_panic(
            "the task that commits context facts panicked; aborting",
            task,
        )));
        Self { edits }
    }

    /// Records that a list Brenn keeps in `context_dir` was edited just now.
    pub(crate) fn note_kept_edit(&self, context_dir: &Path) {
        self.note(Location::Kept(context_dir.to_path_buf()), Lists::Kept);
    }

    /// Records that the list in the file `relative` of the clone at `root` was
    /// edited just now.
    pub(crate) fn note_file_edit(&self, root: &Path, relative: &Path) {
        self.note(
            Location::Clone(root.to_path_buf()),
            Lists::File(name_in_git(relative)),
        );
    }

    fn note(&self, tree: Location, lists: Lists) {
        let edit = Edit {
            tree,
            lists,
            at: Instant::now(),
        };
        if self.edits.send(edit).is_err() {
            panic!("the task that commits context facts died; process cannot continue safely");
        }
    }

    /// A sender whose edits nobody commits.
    #[cfg(any(test, feature = "testutils"))]
    pub fn unattended() -> Self {
        let (edits, received) = mpsc::unbounded_channel();
        // Without a receiver, an edit is a panic.
        std::mem::forget(received);
        Self { edits }
    }

    /// A sender, and a function that returns the edits since its last call, each as
    /// its tree and the pathspec of its list.
    #[cfg(test)]
    pub(crate) fn recording() -> (Self, impl FnMut() -> Vec<(PathBuf, String)>) {
        let (edits, mut received) = mpsc::unbounded_channel();
        let edited = move || {
            std::iter::from_fn(|| received.try_recv().ok())
                .map(|edit: Edit| (edit.tree.path().to_path_buf(), edit.lists.pathspec()))
                .collect()
        };
        (Self { edits }, edited)
    }
}

/// The name that git lists for the file at `path` in its tree. `path` may be
/// spelled differently, such as `notes//a.facts` or `notes/./a.facts`.
fn name_in_git(path: &Path) -> String {
    let plain: PathBuf = path.components().collect();
    plain
        .into_os_string()
        .into_string()
        .expect("BUG: a facts file path from the config is not UTF-8")
}

#[derive(Clone, Copy)]
struct Timing {
    /// From the latest edit, or a failure, to the next run.
    idle: Duration,
    /// From the oldest uncommitted edit to the next run.
    max: Duration,
}

impl Timing {
    fn new(config: &ContextFactsConfig) -> Self {
        Self {
            idle: Duration::from_secs(config.commit_idle_secs.into()),
            max: Duration::from_secs(config.commit_max_secs.into()),
        }
    }
}

#[derive(Default)]
struct Tree {
    /// None is dropped, because a session can still edit a list that the
    /// configuration no longer names.
    lists: BTreeSet<Lists>,
    /// The oldest and the latest edit since the last run began.
    edits: Option<(Instant, Instant)>,
    failed: Option<Instant>,
    /// Failed runs in a row.
    failures: u32,
}

impl Tree {
    fn note(&mut self, at: Instant, lists: Lists) {
        self.lists.insert(lists);
        let oldest = self.edits.map_or(at, |(oldest, _)| oldest);
        self.edits = Some((oldest, at));
    }

    fn due(&self, timing: Timing) -> Option<Instant> {
        let edits = self
            .edits
            .map(|(oldest, latest)| (latest + timing.idle).min(oldest + timing.max));
        let retry = self.failed.map(|at| at + timing.idle);
        edits.into_iter().chain(retry).min()
    }
}

/// Calls `run` with each tree and its lists when it is due, one at a time.
async fn serve<F, R>(
    mut trees: BTreeMap<Location, Tree>,
    mut edits: mpsc::UnboundedReceiver<Edit>,
    timing: Timing,
    alerts: AlertDispatcher,
    run: F,
) where
    F: Fn(Location, Vec<Lists>) -> R,
    R: Future<Output = Result<(), String>>,
{
    loop {
        let next = trees
            .iter()
            .filter_map(|(location, tree)| Some((tree.due(timing)?, location.clone())))
            .min();
        let due = async {
            match next {
                Some((at, location)) => {
                    tokio::time::sleep_until(at).await;
                    location
                }
                None => std::future::pending().await,
            }
        };
        let location = tokio::select! {
            // Edits first, so that one made before the tree was due counts.
            biased;
            edit = edits.recv() => {
                let Some(edit) = edit else { return };
                let tree = trees.entry(edit.tree).or_default();
                tree.note(edit.at, edit.lists);
                continue;
            }
            location = due => location,
        };

        let tree = trees.get_mut(&location).expect("a due tree is in the map");
        tree.edits = None;
        tree.failed = None;
        let lists = tree.lists.iter().cloned().collect();
        match run(location.clone(), lists).await {
            Ok(()) => tree.failures = 0,
            Err(problem) => {
                tree.failed = Some(Instant::now());
                tree.failures += 1;
                warn!(
                    tree = %location.path().display(),
                    failures = tree.failures,
                    "context facts were not committed or not pushed: {}",
                    sanitize_log_line(&problem)
                );
                if tree.failures == FAILURES_BEFORE_ALERT {
                    alerts.alert(
                        AlertSeverity::Warning,
                        "Context facts are not committed or not pushed".to_string(),
                        format!(
                            "{FAILURES_BEFORE_ALERT} attempts in a row failed in {}. The facts \
                             themselves are not affected, and Brenn keeps trying.\n{problem}",
                            location.path().display()
                        ),
                    );
                }
            }
        }
    }
}

struct Committer {
    /// Remote for the history of the lists that Brenn keeps.
    remote: Option<String>,
    clones: Clones,
    alerts: AlertDispatcher,
}

impl Committer {
    async fn run(&self, tree: &Location, lists: &[Lists]) -> Result<(), String> {
        match tree {
            Location::Kept(dir) => {
                commit_kept_lists(dir, self.remote.as_deref(), &self.alerts).await
            }
            Location::Clone(root) => self.commit_in_clone(root, lists).await,
        }
    }

    async fn commit_in_clone(&self, tree: &Path, lists: &[Lists]) -> Result<(), String> {
        let clone = self
            .clones
            .index
            .values()
            .find(|clone| clone.host_path == tree)
            .unwrap_or_else(|| panic!("BUG: {} is no clone of a repo", tree.display()));
        let repo_sync = self.clones.repo_sync.as_ref();
        // Takes in what others have pushed, so that the commit goes on top.
        if let Some(repo_sync) = repo_sync
            && clone.sync_enabled
        {
            repo_sync.sync_now(&clone.remote).await?;
        }
        let lock = self
            .clones
            .remote_locks
            .get(&clone.remote)
            .unwrap_or_else(|| panic!("BUG: remote_locks has no entry for {:?}", clone.remote));
        let _guard = lock.lock().await;
        let committed = commit_lists(tree, lists, &self.alerts).await?;
        if let Some(repo_sync) = repo_sync
            && let Some(Commit {
                id,
                parent: Some(parent),
                ..
            }) = committed
        {
            repo_sync.pass_over(&clone.slug, &parent, &id).await;
        }
        push_to_upstream(tree).await
    }
}

/// One run on the directory where Brenn keeps lists.
async fn commit_kept_lists(
    dir: &Path,
    remote: Option<&str>,
    alerts: &AlertDispatcher,
) -> Result<(), String> {
    let has_repo = tokio::fs::try_exists(dir.join(".git"))
        .await
        .map_err(|error| format!("cannot look for a git repository: {error}"))?;
    // Asking git instead would find a repository that `dir` happens to be in.
    if !has_repo {
        init_repo(dir).await?;
        info!(tree = %dir.display(), "git repository for context facts created");
    }
    commit_lists(dir, &[Lists::Kept], alerts).await?;
    match remote {
        Some(remote) => push(dir, remote).await,
        None => Ok(()),
    }
}

/// Commits what has changed of `lists`, and nothing else.
/// Alerts about each list that is gone.
async fn commit_lists(
    tree: &Path,
    lists: &[Lists],
    alerts: &AlertDispatcher,
) -> Result<Option<Commit>, String> {
    let pathspecs: Vec<String> = lists.iter().map(Lists::pathspec).collect();
    let is_list = |name: &str| lists.iter().any(|lists| lists.contains(name));
    let Some(commit) = commit_paths(tree, "Update context facts", &pathspecs, is_list).await?
    else {
        return Ok(None);
    };
    info!(tree = %tree.display(), files = commit.files, "context facts committed");
    for name in &commit.deleted {
        let last = commit
            .parent
            .as_deref()
            .expect("a deleted file was in the commit before");
        let file = tree.join(name);
        warn!(file = %file.display(), last, "a list of context facts was deleted");
        alerts.alert(
            AlertSeverity::Warning,
            "Context facts were deleted".to_string(),
            format!(
                "The list {} is gone. Brenn deletes no list, so something else did. The last \
                 commit that has it is {last}.",
                file.display()
            ),
        );
    }
    Ok(Some(commit))
}

#[cfg(test)]
mod tests;
