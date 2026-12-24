use std::sync::{Arc, Mutex};

use brenn_lib::config::{ContextHandoff, test_app_config};
use brenn_obs::alerting::{make_capturing_alerter, noop_alert_dispatcher};
use git_fixture::scratch::{head as tip_of, push_sibling_commit, scratch_remote_and_clone};
use git_fixture::{clone_repo, init_bare_repo};
use tempfile::TempDir;

use super::*;
use crate::repo_sync::test_ctx::{build_ctx, mk_conv, total_repo_sync_event_count};

const TIMING: Timing = Timing {
    idle: Duration::from_secs(600),
    max: Duration::from_secs(3600),
};

/// The task with a stand-in for the git work, on paused time. `runs` has each run
/// as seconds since the start and the tree's name.
struct Rig {
    sender: Option<FactsCommitSender>,
    start: Instant,
    runs: Arc<Mutex<Vec<(u64, String)>>>,
    /// The lists that each run was given.
    lists: Arc<Mutex<Vec<Vec<Lists>>>>,
    broken: Arc<Mutex<bool>>,
    alerts: AlertDispatcher,
    alerted: Arc<Mutex<Vec<(String, String)>>>,
}

impl Rig {
    /// `existing` trees are there at the start.
    fn new(existing: &[&str], timing: Timing) -> Self {
        let start = Instant::now();
        let runs = Arc::new(Mutex::new(Vec::new()));
        let lists = Arc::new(Mutex::new(Vec::new()));
        let broken = Arc::new(Mutex::new(false));
        let (alerts, alerted, _task) = make_capturing_alerter();
        let (edits, received) = mpsc::unbounded_channel();
        let trees = existing
            .iter()
            .map(|dir| {
                let mut tree = Tree::default();
                tree.note(start, Lists::Kept);
                (Location::Kept(dir.into()), tree)
            })
            .collect();
        let (log, given, fail) = (runs.clone(), lists.clone(), broken.clone());
        tokio::spawn(serve(
            trees,
            received,
            timing,
            alerts.clone(),
            move |tree: Location, lists| {
                let at = start.elapsed().as_secs();
                given.lock().unwrap().push(lists);
                log.lock()
                    .unwrap()
                    .push((at, tree.path().display().to_string()));
                let result = match *fail.lock().unwrap() {
                    true => Err("git push: refused".to_string()),
                    false => Ok(()),
                };
                async move { result }
            },
        ));
        Self {
            sender: Some(FactsCommitSender { edits }),
            start,
            runs,
            lists,
            broken,
            alerts,
            alerted,
        }
    }

    async fn at(&self, secs: u64) {
        tokio::time::sleep_until(self.start + Duration::from_secs(secs)).await;
    }

    fn edit(&self, tree: &str) {
        self.sender
            .as_ref()
            .unwrap()
            .note_kept_edit(Path::new(tree));
    }

    fn edit_in_clone(&self, tree: &str, file: &str) {
        self.sender
            .as_ref()
            .unwrap()
            .note_file_edit(Path::new(tree), Path::new(file));
    }

    fn runs(&self) -> Vec<(u64, String)> {
        self.runs.lock().unwrap().clone()
    }

    async fn alert_count(&self) -> usize {
        self.alerts.flush().await;
        self.alerted.lock().unwrap().len()
    }
}

fn run(at: u64, tree: &str) -> (u64, String) {
    (at, tree.to_string())
}

#[tokio::test(start_paused = true)]
async fn an_edit_restarts_the_idle_time() {
    let rig = Rig::new(&[], TIMING);
    rig.at(1000).await;
    assert_eq!(rig.runs(), [], "nothing to commit");
    rig.edit("/a");
    rig.at(1500).await;
    rig.edit("/a");
    rig.at(9000).await;
    assert_eq!(rig.runs(), [run(2100, "/a")]);
}

#[tokio::test(start_paused = true)]
async fn edits_without_a_pause_are_committed_after_the_maximum() {
    let rig = Rig::new(&[], TIMING);
    for at in (0..=4500).step_by(500) {
        rig.at(at).await;
        rig.edit("/a");
    }
    rig.at(9000).await;
    assert_eq!(rig.runs(), [run(3600, "/a"), run(5100, "/a")]);
}

#[tokio::test(start_paused = true)]
async fn a_maximum_below_the_idle_time_decides_alone() {
    let max = Duration::from_secs(60);
    let rig = Rig::new(&[], Timing { max, ..TIMING });
    rig.edit("/a");
    rig.at(50).await;
    rig.edit("/a");
    rig.at(9000).await;
    assert_eq!(rig.runs(), [run(60, "/a")]);
}

#[tokio::test(start_paused = true)]
async fn each_tree_has_its_own_times_and_a_start_makes_them_due() {
    let rig = Rig::new(&["/a", "/b"], TIMING);
    rig.at(500).await;
    rig.edit("/a");
    rig.edit("/c");
    rig.at(9000).await;
    assert_eq!(
        rig.runs(),
        [run(600, "/b"), run(1100, "/a"), run(1100, "/c")]
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_run_is_repeated_and_the_fourth_in_a_row_alerts_once() {
    let rig = Rig::new(&["/a"], TIMING);
    *rig.broken.lock().unwrap() = true;
    rig.at(2300).await;
    assert_eq!(rig.runs(), [600, 1200, 1800].map(|at| run(at, "/a")));
    assert_eq!(rig.alert_count().await, 0);

    rig.at(3700).await;
    assert_eq!(rig.runs().len(), 6);
    assert_eq!(rig.alert_count().await, 1);
    let (_, body) = rig.alerted.lock().unwrap()[0].clone();
    assert!(
        body.contains("/a") && body.ends_with("\ngit push: refused"),
        "{body}"
    );

    *rig.broken.lock().unwrap() = false;
    rig.at(4300).await;
    assert_eq!(rig.runs().len(), 7);
    rig.at(9000).await;
    assert_eq!(rig.runs().len(), 7, "a success ends the attempts");

    *rig.broken.lock().unwrap() = true;
    rig.edit("/a");
    rig.at(9000 + 3 * 600 + 100).await;
    assert_eq!(rig.alert_count().await, 1, "the count starts again");
    rig.at(9000 + 4 * 600 + 100).await;
    assert_eq!(rig.alert_count().await, 2);
}

#[tokio::test(start_paused = true)]
async fn a_tree_keeps_its_lists_after_a_failed_run_and_after_a_successful_one() {
    let rig = Rig::new(&[], TIMING);
    *rig.broken.lock().unwrap() = true;
    rig.edit_in_clone("/a", "a.facts");
    rig.at(1000).await;
    *rig.broken.lock().unwrap() = false;
    rig.at(2000).await;
    rig.edit_in_clone("/a", "b.facts");
    rig.at(9000).await;
    assert_eq!(rig.runs(), [600, 1200, 2600].map(|at| run(at, "/a")));
    let [a, b] = ["a.facts", "b.facts"].map(|name| Lists::File(name.to_string()));
    assert_eq!(
        *rig.lists.lock().unwrap(),
        [vec![a.clone()], vec![a.clone()], vec![a, b]]
    );
}

struct KeptDir {
    dir: TempDir,
    alerts: AlertDispatcher,
    alerted: Arc<Mutex<Vec<(String, String)>>>,
}

impl KeptDir {
    fn new() -> Self {
        let (alerts, alerted, _task) = make_capturing_alerter();
        Self {
            dir: tempfile::tempdir().unwrap(),
            alerts,
            alerted,
        }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.path().join(name), text).unwrap();
    }

    fn git(&self, args: &[&str]) -> String {
        git_fixture::git(self.path(), args).trim_end().to_string()
    }

    async fn commit(&self, remote: Option<&Path>) -> Result<(), String> {
        let remote = remote.map(|remote| remote.to_str().unwrap());
        commit_kept_lists(self.path(), remote, &self.alerts).await
    }

    fn commits(&self) -> usize {
        self.git(&["rev-list", "--count", "HEAD"]).parse().unwrap()
    }

    /// The files of the last commit, with what it did to them.
    fn committed(&self) -> Vec<String> {
        let shown = self.git(&["show", "--format=", "--name-status", "--no-renames"]);
        shown.lines().map(|line| line.replace('\t', " ")).collect()
    }

    async fn alerts(&self) -> Vec<(String, String)> {
        self.alerts.flush().await;
        self.alerted.lock().unwrap().clone()
    }
}

fn no_clones() -> Clones {
    Clones {
        index: Arc::default(),
        remote_locks: Arc::default(),
        repo_sync: None,
    }
}

fn bare() -> TempDir {
    let remote = tempfile::tempdir().unwrap();
    init_bare_repo(remote.path());
    remote
}

#[tokio::test]
async fn the_first_run_creates_the_repository_and_a_later_one_commits_only_changes() {
    let lists = KeptDir::new();
    lists.write("7.facts", "one\n");
    lists.write("8.facts", "two\n");
    lists.commit(None).await.unwrap();
    assert_eq!(lists.committed(), ["A 7.facts", "A 8.facts"]);
    assert_eq!(lists.git(&["branch", "--show-current"]), "main");
    assert_eq!(
        lists.git(&["show", "-s", "--format=%an <%ae>|%s"]),
        "Brenn <brenn@localhost>|Update context facts"
    );

    lists.commit(None).await.unwrap();
    assert_eq!(lists.commits(), 1);

    lists.write("8.facts", "three\n");
    lists.commit(None).await.unwrap();
    assert_eq!(lists.committed(), ["M 8.facts"]);
    assert_eq!(lists.alerts().await, []);
}

#[tokio::test]
async fn only_the_lists_are_committed_whatever_else_is_staged() {
    let lists = KeptDir::new();
    lists.commit(None).await.unwrap();
    std::fs::create_dir(lists.path().join("old")).unwrap();
    lists.write("old/7.facts", "not directly in the directory\n");
    lists.write(".brenn-facts-x", "interrupted\n");
    lists.write("notes.txt", "staged\n");
    lists.git(&["add", "notes.txt"]);
    lists.write("7.facts", "one\n");
    lists.commit(None).await.unwrap();
    assert_eq!(lists.committed(), ["A 7.facts"]);
    assert_eq!(
        lists.git(&["status", "--porcelain", "-uall"]),
        "A  notes.txt\n?? .brenn-facts-x\n?? old/7.facts"
    );
}

#[tokio::test]
async fn a_directory_inside_another_repository_gets_its_own() {
    let outer = tempfile::tempdir().unwrap();
    git_fixture::seed_repo(outer.path());
    let dir = outer.path().join("brenn.db.context");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("7.facts"), "one\n").unwrap();
    commit_kept_lists(&dir, None, &noop_alert_dispatcher().0)
        .await
        .unwrap();
    assert!(dir.join(".git").is_dir());
    let count = git_fixture::git(outer.path(), &["rev-list", "--count", "HEAD"]);
    assert_eq!(count.trim(), "1");
}

#[tokio::test]
async fn commits_are_pushed_and_a_refused_push_changes_nothing_on_the_remote() {
    let lists = KeptDir::new();
    let remote = bare();
    let tip = || git_fixture::git(remote.path(), &["rev-parse", "main"]);
    lists.commit(Some(remote.path())).await.unwrap();
    assert!(
        !git_fixture::try_git(remote.path(), &["rev-parse", "--verify", "main"]),
        "there is no commit to push"
    );

    lists.write("7.facts", "one\n");
    lists.commit(Some(remote.path())).await.unwrap();
    assert_eq!(tip().trim(), lists.git(&["rev-parse", "HEAD"]));

    let other = tempfile::tempdir().unwrap();
    let other = other.path().join("clone");
    clone_repo(remote.path(), &other);
    git_fixture::git(&other, &["commit", "-q", "--allow-empty", "-m", "ahead"]);
    git_fixture::git(&other, &["push", "-q", "origin", "HEAD:main"]);
    let ahead = tip();

    lists.write("7.facts", "two\n");
    let problem = lists.commit(Some(remote.path())).await.unwrap_err();
    assert!(problem.starts_with("git push: "), "{problem}");
    assert!(problem.contains("rejected"), "{problem}");
    assert_eq!(lists.commits(), 2, "it is committed here all the same");
    assert_eq!(tip(), ahead);

    // The operator merges; the next run has only to push.
    lists.git(&[
        "pull",
        "-q",
        "--rebase",
        remote.path().to_str().unwrap(),
        "main",
    ]);
    lists.commit(Some(remote.path())).await.unwrap();
    assert_eq!(tip().trim(), lists.git(&["rev-parse", "HEAD"]));
}

#[tokio::test]
async fn no_hook_runs() {
    use std::os::unix::fs::PermissionsExt;

    let lists = KeptDir::new();
    lists.commit(None).await.unwrap();
    let hook = lists.path().join(".git/hooks/pre-commit");
    std::fs::create_dir_all(hook.parent().unwrap()).unwrap();
    std::fs::write(&hook, "#!/bin/sh\nexit 1\n").unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    lists.write("7.facts", "one\n");
    lists.commit(None).await.unwrap();
    assert_eq!(lists.commits(), 1);
}

#[tokio::test]
async fn a_deleted_list_is_committed_as_gone_and_alerted_staged_or_not() {
    for staged in [false, true] {
        let lists = KeptDir::new();
        lists.write("7.facts", "one\n");
        lists.write("8.facts", "two\n");
        lists.commit(None).await.unwrap();
        let last = lists.git(&["rev-parse", "HEAD"]);

        std::fs::remove_file(lists.path().join("7.facts")).unwrap();
        if staged {
            lists.git(&["add", "-A", "7.facts"]);
        }
        lists.write("8.facts", "three\n");
        lists.commit(None).await.unwrap();
        assert_eq!(lists.committed(), ["D 7.facts", "M 8.facts"]);

        let alerts = lists.alerts().await;
        let [(title, body)] = alerts.as_slice() else {
            panic!("one alert, not {alerts:?}");
        };
        assert_eq!(title, "Context facts were deleted");
        assert!(body.contains("/7.facts is gone"), "{body}");
        assert!(body.contains(&last), "{body}");
        lists.commit(None).await.unwrap();
        assert_eq!(lists.alerts().await.len(), 1);
    }
}

#[tokio::test]
async fn what_an_earlier_process_left_is_committed_after_the_start() {
    let lists = KeptDir::new();
    lists.write("7.facts", "one\n");
    let remote = bare();
    let config = ContextFactsConfig {
        remote: Some(remote.path().to_str().unwrap().to_string()),
        commit_idle_secs: 1,
        ..Default::default()
    };
    let _sender = FactsCommitSender::start(
        lists.path(),
        &config,
        &IndexMap::new(),
        no_clones(),
        lists.alerts.clone(),
    );
    let pushed = async {
        while !git_fixture::try_git(remote.path(), &["rev-parse", "--verify", "main"]) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), pushed)
        .await
        .expect("the lists are pushed");
}

struct Shared {
    remote: TempDir,
    clone: TempDir,
    db: brenn_db::Db,
    repo_sync: RepoSyncCtx,
    alerts: AlertDispatcher,
}

impl Shared {
    fn new() -> Self {
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let path = clone.path().to_path_buf();
        let (repo_sync, _) = build_ctx(db.clone(), path, "facts", &["alice"]);
        Self {
            remote,
            clone,
            db,
            repo_sync,
            alerts: noop_alert_dispatcher().0,
        }
    }

    fn path(&self) -> &Path {
        self.clone.path()
    }

    fn write(&self, name: &str, text: &str) {
        let file = self.path().join(name);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, text).unwrap();
    }

    fn git(&self, args: &[&str]) -> String {
        git_fixture::git(self.path(), args).trim_end().to_string()
    }

    fn clones(&self, repo_sync: bool) -> Clones {
        Clones {
            index: self.repo_sync.clones.clone(),
            remote_locks: self.repo_sync.remote_locks.clone(),
            repo_sync: repo_sync.then(|| self.repo_sync.clone()),
        }
    }

    async fn commit(&self, files: &[&str], repo_sync: bool) -> Result<(), String> {
        let committer = Committer {
            remote: None,
            clones: self.clones(repo_sync),
            alerts: self.alerts.clone(),
        };
        let lists: Vec<Lists> = files
            .iter()
            .map(|file| Lists::configured(Path::new(file)))
            .collect();
        committer
            .run(&Location::Clone(self.path().into()), &lists)
            .await
    }

    fn committed(&self) -> Vec<String> {
        let shown = self.git(&["show", "--format=", "--name-only", "--no-renames"]);
        shown.lines().map(str::to_string).collect()
    }

    fn cursor(&self) -> Option<String> {
        let cursors = self.repo_sync.last_notified_head.lock().unwrap();
        cursors.get("facts").cloned()
    }
}

#[tokio::test]
async fn a_commit_in_a_clone_goes_on_top_of_what_others_pushed_and_wakes_nobody() {
    use std::os::unix::fs::PermissionsExt;

    let shared = Shared::new();
    mk_conv(&shared.db, "alice").await;
    for hook in ["pre-commit", "pre-push"] {
        let hook = shared.path().join(".git/hooks").join(hook);
        std::fs::create_dir_all(hook.parent().unwrap()).unwrap();
        std::fs::write(&hook, "#!/bin/sh\nexit 1\n").unwrap();
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let theirs = push_sibling_commit(shared.remote.path(), "theirs");
    shared.write("a.facts", "one\n");
    shared.commit(&["a.facts"], true).await.unwrap();

    assert_eq!(shared.committed(), ["a.facts"]);
    assert_eq!(shared.git(&["rev-parse", "HEAD^"]), theirs);
    let ours = tip_of(shared.path());
    let pushed = git_fixture::git(shared.remote.path(), &["rev-parse", "main"]);
    assert_eq!(pushed.trim(), ours);

    assert_eq!(shared.cursor().as_ref(), Some(&ours));
    {
        let conn = shared.db.lock().await;
        let stored = brenn_messaging::repo_sync_cursor::load_all(&conn);
        assert_eq!(stored.get("facts"), Some(&ours));
    }
    let remote = shared.repo_sync.clones["facts"].remote.clone();
    shared.repo_sync.sync_now(&remote).await.unwrap();
    assert_eq!(total_repo_sync_event_count(&shared.db).await, 0);
}

#[tokio::test]
async fn another_movement_before_brenns_commit_is_still_reported() {
    let shared = Shared::new();
    mk_conv(&shared.db, "alice").await;
    let remote = shared.repo_sync.clones["facts"].remote.clone();
    shared.repo_sync.sync_now(&remote).await.unwrap();
    let seen = shared.cursor();

    git_fixture::scratch::local_commit(shared.path(), "theirs.txt", "theirs");
    let theirs = tip_of(shared.path());
    git_fixture::scratch::local_commit(shared.path(), "a.facts", "Brenn's");
    let ours = tip_of(shared.path());
    shared.repo_sync.pass_over("facts", &theirs, &ours).await;
    assert_eq!(shared.cursor(), seen);

    shared.repo_sync.sync_now(&remote).await.unwrap();
    assert_eq!(total_repo_sync_event_count(&shared.db).await, 1);
    assert_eq!(shared.cursor(), Some(ours));
}

#[tokio::test]
async fn brenns_commit_is_passed_over_on_top_of_unreported_pulled_and_local_commits() {
    let shared = Shared::new();
    mk_conv(&shared.db, "alice").await;
    let remote = shared.repo_sync.clones["facts"].remote.clone();
    shared.repo_sync.sync_now(&remote).await.unwrap();

    push_sibling_commit(shared.remote.path(), "theirs");
    brenn_git::pull::pull_clone(shared.path()).await;
    git_fixture::scratch::local_commit(shared.path(), "ours.txt", "ours");
    shared.write("a.facts", "one\n");
    shared.commit(&["a.facts"], true).await.unwrap();
    assert_eq!(shared.committed(), ["a.facts"]);
    assert_eq!(shared.cursor(), Some(tip_of(shared.path())));

    assert_eq!(total_repo_sync_event_count(&shared.db).await, 2);
    shared.repo_sync.sync_now(&remote).await.unwrap();
    assert_eq!(total_repo_sync_event_count(&shared.db).await, 2);
}

#[tokio::test]
async fn only_the_lists_of_the_agents_are_committed_in_a_clone() {
    let shared = Shared::new();
    for name in [
        "a[1]/7.facts",
        "a[1]/12.facts",
        "a[1]/x.facts",
        "a[1]/2026-12-01.facts",
        "a1/7.facts",
        "notes.txt",
    ] {
        shared.write(name, "one\n");
    }
    shared.git(&["add", "notes.txt"]);
    let files = [
        "missing.facts",
        "none/{conversation}.md",
        "a[1]/{conversation}.facts",
    ];
    shared.commit(&files, false).await.unwrap();
    assert_eq!(shared.committed(), ["a[1]/12.facts", "a[1]/7.facts"]);
    assert_eq!(
        shared.git(&["status", "--porcelain", "-uall"]),
        "A  notes.txt\n?? a1/7.facts\n?? a[1]/2026-12-01.facts\n?? a[1]/x.facts"
    );

    let before = tip_of(shared.path());
    shared.commit(&files, false).await.unwrap();
    assert_eq!(tip_of(shared.path()), before);
}

#[tokio::test]
async fn a_list_is_committed_however_its_path_is_spelled() {
    let shared = Shared::new();
    let names = ["notes/7.md", "notes/a.facts", "notes/b.facts"];
    for name in names {
        shared.write(name, "one\n");
    }
    let files = [
        "notes//a.facts",
        "notes/./b.facts",
        "notes/.//{conversation}.md",
    ];
    shared.commit(&files, false).await.unwrap();
    assert_eq!(shared.committed(), names);

    let (sender, mut edited) = FactsCommitSender::recording();
    sender.note_file_edit(shared.path(), Path::new("notes//a.facts"));
    let expected = (
        shared.path().to_path_buf(),
        ":(literal)notes/a.facts".to_string(),
    );
    assert_eq!(edited(), [expected]);
}

#[test]
fn a_configured_file_is_matched_literally_but_for_the_conversation() {
    for (file, pathspec) in [
        ("a*.facts", ":(literal)a*.facts"),
        (
            "a*?[x]\\/{conversation}/of-{conversation}.md",
            ":(glob)a\\*\\?\\[x]\\\\/[0-9]*/of-[0-9]*.md",
        ),
    ] {
        assert_eq!(Lists::configured(Path::new(file)).pathspec(), pathspec);
    }
}

#[test]
fn a_list_of_a_conversation_has_its_id_and_nothing_else_for_the_placeholder() {
    for (file, name, expected) in [
        ("notes/{conversation}.md", "notes/12.md", true),
        (
            "notes/{conversation}.md",
            "notes/2026-12-01-journal.md",
            false,
        ),
        ("notes/{conversation}.md", "notes/x.md", false),
        ("notes/{conversation}.md", "é", false),
        ("{conversation}/of-{conversation}.md", "7/of-7.md", true),
        ("{conversation}/of-{conversation}.md", "7/of-8.md", false),
        ("{conversation}0.md", "120.md", true),
        ("{conversation}0.md", "0.md", false),
    ] {
        let lists = Lists::configured(Path::new(file));
        assert_eq!(lists.contains(name), expected, "{file} {name}");
    }
}

/// Without repo sync, whose cycle takes the same lock.
#[tokio::test]
async fn a_run_in_a_clone_waits_for_the_lock_of_its_remote() {
    let shared = Shared::new();
    shared.write("a.facts", "one\n");
    let before = tip_of(shared.path());
    let remote = &shared.repo_sync.clones["facts"].remote;
    let guard = shared.repo_sync.remote_locks[remote].lock().await;
    let mut run = std::pin::pin!(shared.commit(&["a.facts"], false));
    let early = tokio::time::timeout(Duration::from_millis(500), &mut run).await;
    assert!(early.is_err(), "{early:?}");
    assert_eq!(tip_of(shared.path()), before);

    drop(guard);
    run.await.unwrap();
    assert_eq!(shared.committed(), ["a.facts"]);
}

#[tokio::test]
async fn a_commit_whose_push_is_refused_wakes_nobody() {
    use std::os::unix::fs::PermissionsExt;

    let shared = Shared::new();
    mk_conv(&shared.db, "alice").await;
    let hook = shared.remote.path().join("hooks/pre-receive");
    std::fs::create_dir_all(hook.parent().unwrap()).unwrap();
    std::fs::write(&hook, "#!/bin/sh\nexit 1\n").unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    shared.write("a.facts", "one\n");
    let problem = shared.commit(&["a.facts"], true).await.unwrap_err();
    assert!(problem.starts_with("git push: "), "{problem}");
    assert_eq!(shared.committed(), ["a.facts"]);
    assert_eq!(shared.cursor(), Some(tip_of(shared.path())));

    let remote = shared.repo_sync.clones["facts"].remote.clone();
    shared.repo_sync.sync_now(&remote).await.unwrap();
    assert_eq!(total_repo_sync_event_count(&shared.db).await, 0);
}

#[tokio::test]
async fn an_agent_that_takes_no_delivery_does_not_hold_up_the_commit() {
    let mut shared = Shared::new();
    mk_conv(&shared.db, "alice").await;
    let remote = shared.repo_sync.clones["facts"].remote.clone();
    shared.repo_sync.sync_now(&remote).await.unwrap();
    // Without a permit, a delivery never ends.
    shared.repo_sync.pre_fanout_gate = Some(Arc::new(tokio::sync::Semaphore::new(0)));

    push_sibling_commit(shared.remote.path(), "theirs");
    shared.write("a.facts", "one\n");
    let run = shared.commit(&["a.facts"], true);
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("the run does not wait for the delivery")
        .unwrap();
    assert_eq!(shared.committed(), ["a.facts"]);
    assert_eq!(total_repo_sync_event_count(&shared.db).await, 1);
}

#[tokio::test]
async fn a_panic_in_the_sync_cycle_is_a_failed_run() {
    let mut shared = Shared::new();
    let remote = shared.repo_sync.clones["facts"].remote.clone();
    let slugs = HashMap::from([(remote, vec!["unknown".to_string()])]);
    shared.repo_sync.remote_to_slugs = Arc::new(slugs);
    shared.write("a.facts", "one\n");
    let problem = shared.commit(&["a.facts"], true).await.unwrap_err();
    assert!(problem.contains("sync cycle"), "{problem}");
    assert!(problem.contains("panicked"), "{problem}");
}

#[tokio::test]
async fn a_refused_push_from_a_clone_overwrites_nothing_and_is_repeated() {
    let shared = Shared::new();
    let theirs = push_sibling_commit(shared.remote.path(), "theirs");
    shared.write("a.facts", "one\n");
    let problem = shared.commit(&["a.facts"], false).await.unwrap_err();
    assert!(problem.starts_with("git push: "), "{problem}");
    assert_eq!(shared.committed(), ["a.facts"]);
    let tip = || git_fixture::git(shared.remote.path(), &["rev-parse", "main"]);
    assert_eq!(tip().trim(), theirs);

    shared.git(&["pull", "-q", "--rebase", "origin", "main"]);
    shared.commit(&["a.facts"], false).await.unwrap();
    assert_eq!(tip().trim(), tip_of(shared.path()));
}

#[tokio::test]
async fn an_edit_is_committed_although_the_pull_is_refused_and_pushed_after_a_merge() {
    let shared = Shared::new();
    shared.write("a.facts", "one\n");
    shared.commit(&["a.facts"], true).await.unwrap();
    let base = tip_of(shared.path());

    let other = tempfile::tempdir().unwrap();
    clone_repo(shared.remote.path(), other.path());
    std::fs::write(other.path().join("a.facts"), "theirs\n").unwrap();
    git_fixture::git(other.path(), &["commit", "-q", "-a", "-m", "theirs"]);
    git_fixture::git(other.path(), &["push", "-q", "origin", "main"]);
    let theirs = tip_of(other.path());

    shared.write("a.facts", "ours\n");
    let problem = shared.commit(&["a.facts"], true).await.unwrap_err();
    assert!(problem.starts_with("git push: "), "{problem}");
    assert_eq!(shared.git(&["show", "HEAD:a.facts"]), "ours");
    assert_eq!(
        shared.git(&["rev-parse", "HEAD^"]),
        base,
        "nothing is pulled"
    );
    let tip = || git_fixture::git(shared.remote.path(), &["rev-parse", "main"]);
    assert_eq!(tip().trim(), theirs);

    shared.git(&["merge", "-q", "-X", "ours", "origin/main"]);
    shared.commit(&["a.facts"], true).await.unwrap();
    assert_eq!(tip().trim(), tip_of(shared.path()));
}

/// Without a sync cycle, nothing brings the clone up to date.
#[tokio::test]
async fn a_clone_that_is_only_behind_is_no_failure() {
    let shared = Shared::new();
    shared.write("a.facts", "one\n");
    shared.commit(&["a.facts"], false).await.unwrap();
    let theirs = push_sibling_commit(shared.remote.path(), "theirs");
    shared.commit(&["a.facts"], false).await.unwrap();
    let tip = git_fixture::git(shared.remote.path(), &["rev-parse", "main"]);
    assert_eq!(tip.trim(), theirs);
}

/// After a reload, a session can edit a list that the configuration at the start
/// did not name.
#[tokio::test]
async fn read_only_files_are_committed_after_the_start_and_later_ones_after_an_edit() {
    let shared = Shared::new();
    let app = |slug: &str, name: &str, read_only| {
        let mut app = test_app_config(slug);
        app.context_handoff = Some(ContextHandoff::with_defaults(FactsStore::AgentFile {
            host_root: shared.path().to_path_buf(),
            relative: name.into(),
            agent_path: Path::new("/ws").join(name),
            read_only,
        }));
        (slug.to_string(), app)
    };
    let apps = IndexMap::from([
        app("alice", "a.facts", true),
        app("bob", "b.facts", true),
        app("carol", "c.facts", false),
    ]);
    for name in ["a.facts", "c.facts", "d.facts"] {
        shared.write(name, "one\n");
    }
    let config = ContextFactsConfig {
        commit_idle_secs: 1,
        ..Default::default()
    };
    let sender = FactsCommitSender::start(
        Path::new("/nonexistent"),
        &config,
        &apps,
        shared.clones(true),
        shared.alerts.clone(),
    );
    let is_pushed = async |name: &str| {
        let object = format!("main:{name}");
        let pushed = async {
            while !git_fixture::try_git(shared.remote.path(), &["cat-file", "-e", &object]) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), pushed)
            .await
            .unwrap_or_else(|_| panic!("{name} is not pushed"));
    };
    is_pushed("a.facts").await;
    assert_eq!(
        shared.git(&["status", "--porcelain"]),
        "?? c.facts\n?? d.facts"
    );
    sender.note_file_edit(shared.path(), Path::new("d.facts"));
    is_pushed("d.facts").await;
    assert_eq!(shared.git(&["status", "--porcelain"]), "?? c.facts");
}
