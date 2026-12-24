//! Commits in a clone that the agent mounts, and the next request for a handoff.

use brenn_git::pull::{PullOutcome, pull_clone};
use brenn_messaging::{REPO_SYNC_SOURCE_LOCAL, REPO_SYNC_SOURCE_PULLED};
use git_fixture::scratch::{local_commit, push_sibling_commit, scratch_remote_and_clone};

use super::*;
use crate::active_bridge::ActiveBridges;
use crate::active_bridge::hold::tests::set_impetus_pool;
use crate::repo_sync::{RepoSyncCtx, test_ctx};

/// An agent, over a threshold, with a clone that repo sync knows.
struct Synced {
    h: Handoff,
    remote: tempfile::TempDir,
    clone: tempfile::TempDir,
    ctx: RepoSyncCtx,
    remote_url: String,
}

/// Runs `with_git` on the real clock: a paused one jumps to the time limit of git
/// while git runs.
async fn on_the_real_clock<T>(with_git: impl Future<Output = T>) -> T {
    tokio::time::resume();
    let done = with_git.await;
    tokio::time::pause();
    done
}

impl Synced {
    async fn over_the_threshold(usage_pct: u8) -> Synced {
        let h = handoff(Start::Works).await;
        set_context_usage(&h.rig.bridge, usage_pct);
        let (remote, clone) = scratch_remote_and_clone();
        let db = h.rig.bridge.db.clone();
        let (ctx, remote_url) =
            test_ctx::build_ctx(db, clone.path().to_path_buf(), "src-x", &["test"]);
        let ctx = RepoSyncCtx {
            active_bridges: h.rig.registry.clone(),
            ..ctx
        };
        let synced = Synced {
            h,
            remote,
            clone,
            ctx,
            remote_url,
        };
        // The first cycle only notes where the clone is.
        synced.sync_cycle().await;
        synced
    }

    async fn sync_cycle(&self) {
        on_the_real_clock(test_ctx::poll_cycle(&self.ctx, &self.remote_url)).await;
    }

    async fn is_asked(&mut self, usage_pct: u8) {
        self.h.rig.turn_ends().await;
        if usage_pct == 96 {
            assert!(self.h.prompt().contains("critically full"));
        } else {
            self.h.prompt_after_the_idle_time().await;
        }
    }

    async fn the_notice_brings_the_only_request(&mut self) {
        self.h.rig.turn_ends().await;
        self.h.prompt_after_the_idle_time().await;
        self.h.rig.turn_ends().await;
        for _ in 0..2 {
            self.sync_cycle().await;
            self.h.nothing_follows().await;
        }
    }

    /// Somebody else pushes a commit, and Brenn pulls it ahead of the sync cycle, as
    /// `git-repo-pull` does.
    async fn pulls_a_commit_of_others(&self, message: &str) {
        push_sibling_commit(self.remote.path(), message);
        let outcome = on_the_real_clock(pull_clone(self.clone.path())).await;
        assert!(
            matches!(outcome, PullOutcome::Advanced { .. }),
            "{outcome:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_agents_own_commit_brings_no_request() {
    for usage_pct in [80, 96] {
        for found_in_the_turn in [false, true] {
            let mut s = Synced::over_the_threshold(usage_pct).await;
            s.is_asked(usage_pct).await;
            local_commit(s.clone.path(), "list.facts", "update the facts");
            if !found_in_the_turn {
                s.h.rig.turn_ends().await;
            }
            s.sync_cycle().await;
            let notice = s.h.prompt();
            assert!(notice.contains("local: src-x"), "{notice}");
            assert!(notice.contains("update the facts"), "{notice}");
            s.h.rig.turn_ends().await;
            s.h.nothing_follows().await;

            s.h.bus_message_arrives().await;
            s.h.rig.turn_ends().await;
            s.h.prompt_after_the_idle_time().await;
            s.h.rig.turn_ends().await;
            s.h.nothing_follows().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn each_commit_of_others_that_was_pulled_brings_one_request() {
    let mut s = Synced::over_the_threshold(80).await;
    s.is_asked(80).await;
    s.h.rig.turn_ends().await;
    for message in ["first", "second"] {
        s.pulls_a_commit_of_others(message).await;
        s.sync_cycle().await;
        let notice = s.h.prompt();
        assert!(notice.contains("pulled: src-x"), "{notice}");
        assert!(notice.contains(message), "{notice}");
        s.h.rig.turn_ends().await;
        s.h.prompt_after_the_idle_time().await;
        s.h.rig.turn_ends().await;
        s.h.nothing_follows().await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_own_commit_on_top_of_a_pulled_one_brings_no_second_request() {
    let mut s = Synced::over_the_threshold(80).await;
    s.is_asked(80).await;
    s.pulls_a_commit_of_others("theirs").await;
    local_commit(s.clone.path(), "list.facts", "update the facts");
    s.h.rig.turn_ends().await;
    s.sync_cycle().await;
    let notice = s.h.prompt();
    assert!(notice.contains("pulled: src-x; local: src-x"), "{notice}");
    assert!(notice.contains("theirs"), "{notice}");
    assert!(notice.contains("update the facts"), "{notice}");
    s.the_notice_brings_the_only_request().await;
}

#[tokio::test(start_paused = true)]
async fn an_own_commit_that_conflicts_with_a_push_brings_one_request_until_the_next_push() {
    let mut s = Synced::over_the_threshold(80).await;
    s.is_asked(80).await;
    local_commit(s.clone.path(), "list.facts", "update the facts");
    push_sibling_commit(s.remote.path(), "theirs");
    s.h.rig.turn_ends().await;
    s.sync_cycle().await;
    let notice = s.h.prompt();
    assert!(notice.contains("local: src-x"), "{notice}");
    assert!(notice.contains("conflicts: src-x"), "{notice}");
    assert!(notice.contains("update the facts"), "{notice}");
    s.the_notice_brings_the_only_request().await;

    push_sibling_commit(s.remote.path(), "theirs too");
    s.sync_cycle().await;
    let notice = s.h.prompt();
    assert!(notice.contains("conflicts: src-x"), "{notice}");
    s.the_notice_brings_the_only_request().await;
}

#[tokio::test(start_paused = true)]
async fn a_conflict_does_not_hide_the_commits_that_were_pulled_before_it() {
    let mut s = Synced::over_the_threshold(80).await;
    s.is_asked(80).await;
    s.pulls_a_commit_of_others("theirs").await;
    local_commit(s.clone.path(), "list.facts", "update the facts");
    push_sibling_commit(s.remote.path(), "in the way");
    s.h.rig.turn_ends().await;
    s.sync_cycle().await;
    let notice = s.h.prompt();
    assert!(
        notice.contains("pulled: src-x; local: src-x; conflicts: src-x"),
        "{notice}"
    );
    assert!(notice.contains("theirs"), "{notice}");
    assert!(notice.contains("update the facts"), "{notice}");
    s.the_notice_brings_the_only_request().await;
}

#[tokio::test(start_paused = true)]
async fn a_sleeping_conversation_later_reads_of_everything_that_still_holds() {
    let mut s = Synced::over_the_threshold(80).await;
    // The cycles find no process to deliver to.
    s.ctx.active_bridges = ActiveBridges::new();
    s.pulls_a_commit_of_others("theirs").await;
    local_commit(s.clone.path(), "list.facts", "update the facts");
    push_sibling_commit(s.remote.path(), "in the way");
    s.sync_cycle().await;
    local_commit(s.clone.path(), "more.facts", "update them again");
    s.sync_cycle().await;
    assert!(s.h.rig.sent().is_empty());

    drain_pending_events(&s.h.rig.bridge).await;
    let notice = s.h.prompt();
    assert!(
        notice.contains("pulled: src-x; local: src-x; conflicts: src-x"),
        "{notice}"
    );
    for commit in ["theirs", "update the facts", "update them again"] {
        assert!(notice.contains(commit), "{notice}");
    }
}

#[derive(Clone, Copy, Debug)]
enum Sender {
    SyncCycle,
    Drain,
    Router,
}

#[tokio::test]
async fn a_notice_of_local_commits_is_not_new_whoever_delivers_it() {
    for sender in [Sender::SyncCycle, Sender::Drain, Sender::Router] {
        for (source, is_new) in [
            (REPO_SYNC_SOURCE_LOCAL, false),
            (REPO_SYNC_SOURCE_PULLED, true),
        ] {
            let mut h = handoff(Start::Works).await;
            let bridge = h.rig.bridge.clone();
            bridge.news_since_request.store(false, Ordering::SeqCst);
            h.rig.ingress_from(source, "repo advanced").await;
            match sender {
                Sender::SyncCycle => h.rig.inject_repo_sync().await,
                Sender::Drain => drain_pending_events(&bridge).await,
                Sender::Router => h.rig.route_ingress().await,
            }
            assert!(h.prompt().contains("repo advanced"));
            let news = bridge.news_since_request.load(Ordering::SeqCst);
            assert_eq!(news, is_new, "{sender:?} {source}");
        }
    }
}

#[tokio::test]
async fn a_bus_message_with_a_notice_of_local_commits_is_new_once_it_is_delivered() {
    for held in [false, true] {
        let mut h = handoff(Start::Works).await;
        let bridge = h.rig.bridge.clone();
        bridge.news_since_request.store(false, Ordering::SeqCst);
        h.rig
            .ingress_from(REPO_SYNC_SOURCE_LOCAL, "repo advanced")
            .await;
        h.rig.publish("from the bus").await;
        if held {
            set_impetus_pool(&bridge, 0).await;
        }
        drain_pending_events(&bridge).await;
        let sent = h.prompt();
        assert!(sent.contains("repo advanced"), "{sent}");
        assert_eq!(sent.contains("from the bus"), !held, "{sent}");
        let news = bridge.news_since_request.load(Ordering::SeqCst);
        assert_eq!(news, !held);
    }
}
