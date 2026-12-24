//! Replacing the CC process of a live conversation, and doing so to move it onto
//! a different Claude account.
//!
//! An account is `CLAUDE_CODE_OAUTH_TOKEN`, fixed at spawn, so moving a
//! conversation to another account means replacing its CC process. The
//! conversation itself survives: its CC session id is persisted, and the
//! replacement resumes it.
//!
//! The swap runs only at an idle moment and holds `bridge.session` for its whole
//! duration, so a send that arrives mid-swap parks on the mutex and lands on the
//! new process rather than failing against a gap.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use brenn_cc::error::CcError;
use brenn_cc::session::{CcSession, InitAckInfo, ModelOption, SessionEvent};
use brenn_cc_profile::ResolvedProfile;
use brenn_obs::alerting::AlertDispatcher;
use brenn_obs::transcript::TranscriptWriter;
use brenn_ws_types::{CcState, ModelInfo, WsServerMessage};
use tracing::{error, info};

use super::ActiveBridge;
use super::cc_spawn_config::{
    CcSpawnInputs, SessionStart, build_cc_session_config, conversation_container_suffix,
};
use super::facts_delivery::due_at_start;
use crate::model_cache::ModelCache;

/// How long the swap waits for the old process's `Died` acknowledgement before
/// giving the bridge to the ordinary death path. The reader emits `Died` on EOF
/// unconditionally, so a timeout means the event loop is not consuming.
const DIED_ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// How often the wait for that acknowledgement looks for the ordinary death
/// path having claimed the same death instead.
const DIED_ACK_POLL: Duration = Duration::from_millis(100);

/// What a replacement spawn needs to know that the host does not already hold.
pub(in crate::active_bridge) struct RespawnRequest {
    pub conversation_id: i64,
    /// The account the replacement runs under. `None` for an app without
    /// `claude_profiles`.
    pub profile: Option<ResolvedProfile>,
    /// The model the conversation is on, when the bridge has asserted one. The
    /// replacement starts on it rather than reverting to the app default.
    pub model: Option<String>,
    /// The CC session to `--resume`, or an empty context.
    pub session_start: SessionStart,
    /// Where the replacement's events go — the bridge's existing event loop.
    pub events: tokio::sync::mpsc::Sender<SessionEvent>,
}

/// Everything outside the bridge that a swap has to reach: the spawn itself and
/// the model cache the new account's model set lands in.
///
/// A trait because the two are the swap's only contact with the world, and a
/// test wants a swap it can run without a `claude` binary.
#[async_trait::async_trait]
pub(in crate::active_bridge) trait ProfileSwapHost: Send + Sync {
    /// Spawn a replacement CC process for this conversation.
    async fn respawn(&self, req: RespawnRequest) -> Result<(CcSession, InitAckInfo), CcError>;

    /// Record the models the replacement reported, returning them filtered to
    /// the app's allow-list — what the picker may show.
    async fn record_models(&self, models: &[ModelOption]) -> Vec<ModelInfo>;
}

/// The production host. Built in `spawn_new`, because two of its parts — the
/// transcript writer and the conversation-scoped alert dispatcher — belong to
/// the bridge and exist only there.
pub(in crate::active_bridge) struct ServerSwapHost {
    pub(in crate::active_bridge) models: ModelCache,
    /// The app this bridge runs. Held directly rather than looked up: the swap
    /// respawns the one app its bridge belongs to.
    pub(in crate::active_bridge) app_config: brenn_lib::config::AppConfig,
    pub(in crate::active_bridge) mcp_script_path: std::path::PathBuf,
    pub(in crate::active_bridge) tool_cli_path: std::path::PathBuf,
    /// The bridge's tool socket directory; the socket outlives the swap, so
    /// the replacement container mounts the same one.
    pub(in crate::active_bridge) tool_socket_dir: std::path::PathBuf,
    pub(in crate::active_bridge) transcript: Arc<TranscriptWriter>,
    pub(in crate::active_bridge) alert_dispatcher: AlertDispatcher,
    pub(in crate::active_bridge) user_tz: chrono_tz::Tz,
    pub(in crate::active_bridge) server_shutting_down: Arc<std::sync::atomic::AtomicBool>,
}

/// The `AppState`-owned half of [`ServerSwapHost`], carried on `SpawnContext`
/// so `spawn_new` can finish the host with the per-bridge half. Everything
/// else the host needs is already on `SpawnContext` in its own right.
pub struct SwapHostSeed {
    pub(crate) models: ModelCache,
}

impl ServerSwapHost {
    /// The replacement process's spawn config, built through the same
    /// `CcSpawnInputs` as the bridge's first spawn.
    fn respawn_config(&self, req: &RespawnRequest) -> brenn_cc::session::CcSessionConfig {
        build_cc_session_config(CcSpawnInputs {
            app_config: &self.app_config,
            mcp_script_path: &self.mcp_script_path,
            tool_socket_dir: &self.tool_socket_dir,
            tool_cli_path: &self.tool_cli_path,
            model: req
                .model
                .clone()
                .unwrap_or_else(|| self.app_config.model.clone()),
            container_name_suffix: conversation_container_suffix(req.conversation_id),
            session_start: req.session_start.clone(),
            transcript: self.transcript.clone(),
            alert_dispatcher: self.alert_dispatcher.clone(),
            user_tz: self.user_tz,
            server_shutting_down: self.server_shutting_down.clone(),
            cc_profile: req.profile.clone(),
        })
    }
}

#[async_trait::async_trait]
impl ProfileSwapHost for ServerSwapHost {
    async fn respawn(&self, req: RespawnRequest) -> Result<(CcSession, InitAckInfo), CcError> {
        let config = self.respawn_config(&req);
        CcSession::spawn(config, req.events).await
    }

    async fn record_models(&self, models: &[ModelOption]) -> Vec<ModelInfo> {
        self.models
            .record_and_filter(&self.app_config.slug, models)
            .await
    }
}

impl ActiveBridge {
    /// The profile name this bridge's CC process is running under, or `None`
    /// for an app that declared no `claude_profiles`.
    pub(in crate::active_bridge) fn cc_profile_name(&self) -> Option<String> {
        self.cc_profile
            .lock()
            .expect("cc_profile lock poisoned")
            .clone()
    }

    /// Take a swap's outstanding claim on the next `Died`, if there is one.
    ///
    /// The event loop calls this at every death: `Some` means this death is the
    /// swap's and nothing about it is a death to the conversation. Taking is
    /// what limits a claim to exactly one death.
    pub(in crate::active_bridge) fn take_swap_ack(
        &self,
    ) -> Option<tokio::sync::oneshot::Sender<()>> {
        self.swap_ack.lock().expect("swap_ack lock poisoned").take()
    }

    /// The account this bridge *should* be on, when that differs from the one it
    /// is on. `None` means nothing to do: no profiles, or already there.
    fn stale_target(&self) -> Option<ResolvedProfile> {
        // Compare names first: `resolve` allocates (it clones credentials),
        // and this check runs at every turn end of every profiled conversation.
        if !self.is_on_wrong_profile() {
            return None;
        }
        self.cc_profiles.as_ref()?.resolve(&self.app_slug)
    }

    /// Whether this bridge's process runs under another profile than its goal.
    pub(super) fn is_on_wrong_profile(&self) -> bool {
        let goal = self
            .cc_profiles
            .as_ref()
            .and_then(|goals| goals.current(&self.app_slug));
        goal.is_some() && goal != self.cc_profile_name()
    }

    /// Whether a swap may begin now.
    ///
    /// A draining bridge is skipped on purpose — the drain kills the process
    /// anyway, and the next wake spawns under the goal. So is a bridge already
    /// mid-swap, and one whose server is going down: nothing may start a CC
    /// process, or a podman container, that the shutdown path has already
    /// walked past.
    ///
    /// While a look at the stores is due, CC can count as idle although the
    /// event loop is about to write to it. The loop would wait for the session
    /// lock, which a swap keeps until the loop has handled the old process's
    /// death. The turn end that opens the stores asks again.
    fn may_swap(&self) -> bool {
        self.is_quiescent()
            && !self.is_look_due()
            && !self.drain_on_idle.load(Ordering::SeqCst)
            && !self.swapping.load(Ordering::SeqCst)
            && !self.server_shutting_down.load(Ordering::SeqCst)
    }

    /// Swap this bridge's CC process onto its goal profile, if it is on the
    /// wrong one and this is a moment where that is allowed.
    ///
    /// Called from the two places the answer can change: the goal channel's
    /// drain task, and every turn end. Returns immediately in the common case;
    /// an actual swap runs as its own task so neither caller waits on a CC
    /// startup.
    pub fn reconsider_profile(self: &Arc<Self>) {
        if !self.may_swap() {
            return;
        }
        let Some(target) = self.stale_target() else {
            return;
        };
        let bridge = self.clone();
        drop(tokio::spawn(async move {
            swap_session(&bridge, target).await;
        }));
    }

    /// Test-only: pretend this bridge's process was spawned under `name`.
    #[cfg(test)]
    pub(in crate::active_bridge) fn set_cc_profile_for_test(&self, name: Option<&str>) {
        *self.cc_profile.lock().expect("cc_profile lock poisoned") = name.map(str::to_string);
    }
}

/// Replace the bridge's CC process with one running under `target`.
///
/// Holds `bridge.session` from the first re-check to the last broadcast. That is
/// the opposite of [`ActiveBridge::kill_session`]'s rule, and deliberately so:
/// every other holder of that mutex must see either the old live session or the
/// new one, never the gap between them, and the only thing that makes "a send
/// issued during the swap lands on the new process" true is that the sender is
/// parked on this mutex for the duration.
async fn swap_session(bridge: &Arc<ActiveBridge>, target: ResolvedProfile) {
    let guard = bridge.session.lock().await;

    // Re-check everything under the lock: the caller's read was outside it.
    if !bridge.may_swap() {
        return;
    }
    // Outstanding tool cards are safe across a swap: no CC-side state is held
    // open, and a tool answer arriving mid-swap or after parks on the session
    // lock and lands on the replacement process.
    match bridge.stale_target() {
        Some(t) if t.name == target.name => {}
        // Either no longer stale, or the goal moved again while this task was
        // queued; a later `reconsider_profile` handles the new target.
        _ => return,
    }
    if !guard.as_ref().is_some_and(|s| s.is_alive()) || bridge.died_handled() {
        // A dead session, or one whose death has already been accounted for, is
        // the death path's business, not the swap's.
        return;
    }

    info!(
        conversation_id = bridge.conversation_id,
        app_slug = %bridge.app_slug,
        from = ?bridge.cc_profile_name(),
        to = %target.name,
        "swapping CC session onto a new Claude profile"
    );
    bridge.broadcast(WsServerMessage::Status {
        state: CcState::Connecting,
    });
    let replaced = match retire_process(bridge, guard).await {
        Ok(retired) => retired.install(Some(target)).await,
        Err(not_replaced) => Err(not_replaced),
    };
    let _guard = match replaced {
        Ok(guard) => guard,
        Err(NotReplaced::Settled) => return,
        Err(NotReplaced::Failed(failure)) => {
            failure.hand_to_death_path().await;
            return;
        }
    };
    // Whether `--resume` restores the session's own model is unverified, so
    // the first send's unconditional `set_model` stays as the re-assertion.
    bridge.model.lock().await.asserted = false;
    bridge.broadcast(WsServerMessage::Status {
        state: CcState::Idle,
    });
}

/// A bridge whose CC process has been retired, until the replacement is
/// installed. The session lock is held throughout.
pub(super) struct Retired<'a> {
    bridge: &'a Arc<ActiveBridge>,
    guard: tokio::sync::MutexGuard<'a, Option<CcSession>>,
    /// The profile the retired process ran under.
    previous: Option<String>,
    /// Cleared when this drops, so no exit — including a panic in a detached
    /// task — can leave the bridge marked as swapping.
    _swapping: SwappingFlag<'a>,
}

/// Why a CC process has no replacement.
pub(super) enum NotReplaced<'a> {
    /// The bridge already belongs to the death path or to the server's
    /// shutdown.
    Settled,
    /// The bridge has no process, and nobody knows yet. The caller must give it
    /// to the death path.
    Failed(FailedReplacement<'a>),
}

/// A replacement that failed after the old process was retired. It keeps the
/// session lock until [`Self::hand_to_death_path`].
pub(super) struct FailedReplacement<'a> {
    retired: Retired<'a>,
    err: CcError,
    what_happened: String,
}

/// Retire the bridge's CC process. The caller has checked that it is alive and
/// may be replaced.
pub(super) async fn retire_process<'a>(
    bridge: &'a Arc<ActiveBridge>,
    guard: tokio::sync::MutexGuard<'a, Option<CcSession>>,
) -> Result<Retired<'a>, NotReplaced<'a>> {
    let mut retired = Retired {
        bridge,
        guard,
        previous: bridge.cc_profile_name(),
        _swapping: SwappingFlag::set(bridge),
    };

    // Claim the retired process's death *before* tearing it down. The claim,
    // not the flag, is what tells the event loop that one `Died` is the swap's:
    // exactly one death can take it, so a replacement that dies a moment later
    // is an ordinary death no matter what the flag still says.
    let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
    *bridge.swap_ack.lock().expect("swap_ack lock poisoned") = Some(ack_tx);

    // Tear the old process down and wait for the event loop to acknowledge its
    // `Died`. A new process cannot exist until that acknowledgement, so a late
    // `Died` can never be misattributed to the new one.
    if let Some(old) = retired.guard.take() {
        old.mark_shutting_down();
        drop(old);
    }
    match await_died_ack(bridge, ack_rx).await {
        DiedAck::Acked => Ok(retired),
        DiedAck::DeathPathTookIt => {
            // The old process died on its own in the instant before the claim
            // went in, so the ordinary death arm consumed that `Died`: it has
            // alerted, marked the conversation Error and is tearing this bridge
            // down. One death path, and this is not it.
            drop(bridge.take_swap_ack());
            info!(
                conversation_id = bridge.conversation_id,
                app_slug = %bridge.app_slug,
                "the old CC process died on its own as its replacement began; abandoning that"
            );
            Err(NotReplaced::Settled)
        }
        // The reader emits `Died` on EOF unconditionally, so nothing consuming
        // it within the timeout means the event loop is stuck. The bridge holds
        // no process and must not stay registered holding one that never comes.
        DiedAck::TimedOut => Err(NotReplaced::Failed(FailedReplacement {
            retired,
            err: CcError::ProcessDied { exit_status: None },
            what_happened: format!(
                "waited {DIED_ACK_TIMEOUT:?} for the retired CC process's Died \
                 acknowledgement and never got it"
            ),
        })),
    }
}

impl<'a> Retired<'a> {
    /// Start a process under `profile` that resumes the conversation's stored
    /// session, or a new session if none is stored, on the model the
    /// conversation is on. Returns the session lock.
    pub(super) async fn install(
        mut self,
        profile: Option<ResolvedProfile>,
    ) -> Result<tokio::sync::MutexGuard<'a, Option<CcSession>>, NotReplaced<'a>> {
        let bridge = self.bridge;
        // The old process is gone and the lock is still held, but a SIGTERM may
        // have landed while we waited. Spawning now would put a fresh CC process —
        // and a fresh podman container — behind a shutdown path that has already
        // walked past this bridge, with nothing left to reap it.
        if bridge.server_shutting_down.load(Ordering::SeqCst) {
            info!(
                conversation_id = bridge.conversation_id,
                "server shutdown began while the CC process was replaced; leaving the bridge \
                 without one"
            );
            return Err(NotReplaced::Settled);
        }

        let profile_name = profile.as_ref().map(|profile| profile.name.clone());
        // Set the name before the spawn: the new process's init frame can be
        // handled before `spawn` returns.
        *bridge.cc_profile.lock().expect("cc_profile lock poisoned") = profile_name.clone();

        let resume_session_id = {
            let conn = bridge.db.lock().await;
            let resumed =
                brenn_db::conversation::get_conversation_opt(&conn, bridge.conversation_id)
                    .and_then(|c| c.cc_session_id);
            bridge.restart_facts_delivery(due_at_start(
                bridge.context_handoff.as_ref(),
                &conn,
                bridge.conversation_id,
                resumed.as_deref(),
            ));
            resumed
        };
        let session_start = SessionStart::begin(
            bridge.messenger().map(Arc::as_ref),
            bridge.conversation_id,
            resume_session_id,
        );
        // The model the conversation is actually on. Without it the replacement's
        // `--model` flag would be the app default, silently discarding a
        // `model_override` the conversation was spawned with. One that is set
        // from here on is not asserted.
        let model = {
            let mut model = bridge.model.lock().await;
            model.asserted = true;
            model.name.clone()
        };
        let spawned = bridge
            .swap_host
            .respawn(RespawnRequest {
                conversation_id: bridge.conversation_id,
                profile,
                model,
                session_start,
                events: bridge.cc_event_tx.clone(),
            })
            .await;

        let (session, ack) = match spawned {
            Ok(pair) => pair,
            Err(err) => {
                let what_happened = match &profile_name {
                    Some(name) => format!("the respawn onto profile {name} failed"),
                    None => "the respawn failed".to_string(),
                };
                return Err(NotReplaced::Failed(FailedReplacement {
                    retired: self,
                    err,
                    what_happened,
                }));
            }
        };

        *self.guard = Some(session);
        *bridge
            .spawn_instant
            .lock()
            .expect("spawn_instant lock poisoned") = Instant::now();

        // Which models are offered is a property of the account, which may have
        // changed.
        let available_models = bridge.swap_host.record_models(&ack.models).await;
        if !available_models.is_empty() {
            bridge.broadcast(WsServerMessage::ModelsAvailable { available_models });
        }
        info!(
            conversation_id = bridge.conversation_id,
            profile = ?profile_name,
            "CC process replaced"
        );
        Ok(self.guard)
    }
}

/// Sets `bridge.swapping` for as long as it lives.
///
/// A flag left set has no way back: no new swap can start while it is set,
/// so a swap that exits without clearing it —
/// including by panicking in its detached task — would strand the conversation
/// for the life of the process. Clearing it in `Drop` is what makes every exit
/// path, named or not, clear it.
struct SwappingFlag<'a>(&'a std::sync::atomic::AtomicBool);

impl<'a> SwappingFlag<'a> {
    fn set(bridge: &'a ActiveBridge) -> Self {
        bridge.swapping.store(true, Ordering::SeqCst);
        Self(&bridge.swapping)
    }
}

impl Drop for SwappingFlag<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// How the wait for the retired process's `Died` ended.
enum DiedAck {
    /// The event loop took the swap's claim and rang it: the death is accounted
    /// for and the replacement may be spawned.
    Acked,
    /// The ordinary death arm handled that death instead — it beat the claim in
    /// — and now owns this bridge.
    DeathPathTookIt,
    /// Nothing consumed the death at all.
    TimedOut,
}

/// Wait for the event loop to account for the process the swap just retired.
///
/// Two ways it can be accounted for, because the process can die on its own an
/// instant before the swap claims it: the claim is rung (`Acked`), or the
/// ordinary death arm consumed the `Died` first and ran its clean-slate reset,
/// which is exactly what `died_handled` records. Polling for the second is what
/// keeps that race to a poll interval rather than the full timeout.
async fn await_died_ack(
    bridge: &ActiveBridge,
    ack_rx: tokio::sync::oneshot::Receiver<()>,
) -> DiedAck {
    let deadline = tokio::time::Instant::now() + DIED_ACK_TIMEOUT;
    tokio::pin!(ack_rx);
    loop {
        tokio::select! {
            acked = &mut ack_rx => {
                // `Err` is the sender dropped without ringing, which only
                // happens if the loop took the claim and then went away: the
                // process is gone either way and nobody else will report it.
                return if acked.is_ok() { DiedAck::Acked } else { DiedAck::DeathPathTookIt };
            }
            () = tokio::time::sleep(DIED_ACK_POLL) => {
                if bridge.died_handled() {
                    return DiedAck::DeathPathTookIt;
                }
                if tokio::time::Instant::now() >= deadline {
                    return DiedAck::TimedOut;
                }
            }
        }
    }
}

impl FailedReplacement<'_> {
    /// Let the ordinary death path own what follows, alerts and teardown
    /// included. Raises no alert itself.
    pub(super) async fn hand_to_death_path(self) {
        let Self {
            retired:
                Retired {
                    bridge,
                    guard,
                    previous,
                    _swapping,
                },
            err,
            what_happened,
        } = self;
        // Dropping the outstanding claim first keeps the synthetic `Died` below
        // from being read as this swap's own acknowledgement.
        drop(bridge.take_swap_ack());
        *bridge.cc_profile.lock().expect("cc_profile lock poisoned") = previous;
        error!(
            conversation_id = bridge.conversation_id,
            app_slug = %bridge.app_slug,
            "abandoning the replacement of a CC process: {what_happened} ({err})"
        );
        let events = bridge.cc_event_tx.clone();
        drop(guard);
        // The bridge holds no process, and the loop ends on any `Died` that is
        // not a swap's — so the failure has to *produce* one, or the loop parks
        // forever holding this bridge, deregistered and invisible to the
        // watchdog.
        if events.send(SessionEvent::Died(err)).await.is_err() {
            error!(
                conversation_id = bridge.conversation_id,
                "CC event loop is gone; the abandoned replacement has nothing to report to"
            );
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
