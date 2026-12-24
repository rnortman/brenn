//! Bridge I/O: CC subprocess send paths, broadcast channel, system-message persist+broadcast, user-message persist with attachments, and incoming-message persistence.

use std::sync::atomic::Ordering;

use brenn_cc::protocol::CcOutgoing;
use brenn_cc::protocol::outgoing::UserContentBlock;
use brenn_cc::session::CcSession;
use brenn_db::conversation::{self, MessageDirection};
use brenn_render::bus_messages::SentMessage;
use brenn_ws_types::{SystemMessageCategory, ViewportClass, WsServerMessage};
use tokio::sync::broadcast;
use tracing::info;

use super::ActiveBridge;
use super::compaction::CompactionPhase;
use super::facts_delivery::{FactsBlock, WrittenFacts};
use super::hold::{Prompting, Sent, UserSend, WhenHeld};

/// The model of a conversation.
#[derive(Debug, Default, Clone, PartialEq)]
pub(super) struct ConversationModel {
    /// What it is on, and what a replacement process starts on.
    pub(super) name: Option<String>,
    /// Whether the running process is known to be on it.
    pub(super) asserted: bool,
}

/// Who writes a user message to CC.
#[derive(Clone, Copy)]
pub(super) enum Write {
    /// A sender, whose message is subject to the hold.
    Send(WhenHeld),
    /// The hold itself, with no turn running. `turn_follows`: CC is about to
    /// begin one of its own.
    Release { turn_follows: bool },
}

/// Whether CC may act on a message as a command. It then runs alone, and may
/// empty the context.
pub(super) fn is_command(msg: &CcOutgoing) -> bool {
    matches!(
        msg,
        CcOutgoing::User { message } if matches!(
            message.content.first(),
            Some(UserContentBlock::Text { text }) if text.trim_start().starts_with('/')
        )
    )
}

impl ActiveBridge {
    pub async fn set_model(&self, model: &str) -> Result<(), String> {
        {
            // The session lock is taken until the new process is installed, and
            // no sender waits for that: `assert_model` follows then.
            let state = self.compaction.lock().await;
            if matches!(state.phase, CompactionPhase::HandingOff) {
                let mut current = self.model.lock().await;
                if current.name.as_deref() != Some(model) {
                    *current = ConversationModel {
                        name: Some(model.to_string()),
                        asserted: false,
                    };
                }
                return Ok(());
            }
        }
        {
            let current = self.model.lock().await;
            if current.asserted && current.name.as_deref() == Some(model) {
                return Ok(());
            }
        }
        let session = self.session.lock().await;
        let session = session
            .as_ref()
            .ok_or_else(|| "CC session is not running".to_string())?;
        session
            .set_model(model)
            .await
            .map_err(|e| format!("failed to send set_model to CC: {e}"))?;
        *self.model.lock().await = ConversationModel {
            name: Some(model.to_string()),
            asserted: true,
        };
        Ok(())
    }

    /// Puts `session`, which has just been installed, on the conversation's
    /// model if that changed while it started.
    pub(super) async fn assert_model(&self, session: &CcSession) -> Result<(), String> {
        let mut current = self.model.lock().await;
        if current.asserted {
            return Ok(());
        }
        let Some(model) = current.name.clone() else {
            return Ok(());
        };
        session
            .set_model(&model)
            .await
            .map_err(|e| format!("failed to send set_model to CC: {e}"))?;
        current.asserted = true;
        Ok(())
    }

    pub async fn send_message(&self, text: &str) -> Result<(), String> {
        // Forward to send_outgoing; all compaction, session-alive, and busy-flag logic lives there.
        self.send_outgoing(brenn_cc::protocol::builders::user_message(text))
            .await
    }

    /// Send text to CC as a user turn without persisting to DB or broadcasting
    /// to browsers. Used for ephemeral context (lint errors) that the LLM should
    /// see but that should not re-appear on conversation replay.
    ///
    /// Sets `cc_busy` on success — CC will respond to any `CcOutgoing::User`
    /// message; tracking must stay consistent. If the session is dead or the
    /// send fails, returns `Err` and the caller logs and continues.
    ///
    /// Called directly during any compaction phase; lint context is ephemeral
    /// so message loss on a dead/compacting session is acceptable — the
    /// caller's dedup logic will suppress a repeat inject on the next query.
    pub async fn send_cc_only_system_text(&self, text: &str) -> Result<(), String> {
        let send = UserSend {
            msg: brenn_cc::protocol::user_message(text),
            cc_busy_reason: "send_cc_only_system_text",
            prompting: Prompting::News,
            row_seqs: Vec::new(),
        };
        let _sent = self.write_user_message(send, WhenHeld::Queue).await?;
        Ok(())
    }

    /// Send a user message to CC, with the context facts ahead of it if they
    /// are due. Every user message except Brenn's own `/compact` goes through
    /// here. While messages are held, `when_held` decides.
    ///
    /// The session lock is held only until the message has its place in the
    /// stdin order. A caller that does not care about the flush may drop the
    /// receiver in [`Sent::Written`].
    ///
    /// Marks CC busy on success only: a failed send must not leave
    /// `cc_idle = false` with no turn in flight.
    pub(super) async fn write_user_message(
        &self,
        send: UserSend,
        when_held: WhenHeld,
    ) -> Result<Sent, String> {
        let (sent, facts) = self.write_unless_held(send, when_held).await?;
        if let Some(facts) = facts {
            self.show_written_facts(facts).await;
        }
        Ok(sent)
    }

    async fn write_unless_held(
        &self,
        send: UserSend,
        when_held: WhenHeld,
    ) -> Result<(Sent, Option<WrittenFacts>), String> {
        // Before the session lock, so that a held sender does not wait for it.
        let admitted = self.hold().admit(send, when_held)?;
        let Some(send) = admitted else {
            return Ok((Sent::Held, None));
        };
        let session = self.session.lock().await;
        let session = session
            .as_ref()
            .ok_or_else(|| "CC session is not running".to_string())?;
        if !session.is_alive() {
            return Err("CC session has died".to_string());
        }
        self.write_to_session(session, send, Write::Send(when_held))
            .await
    }

    /// Write a user message to `session`, whose lock the caller holds. The
    /// stored messages in it then count as given to CC, unless it is held after all.
    pub(super) async fn write_to_session(
        &self,
        session: &CcSession,
        send: UserSend,
        write: Write,
    ) -> Result<(Sent, Option<WrittenFacts>), String> {
        assert!(
            matches!(send.msg, CcOutgoing::User { .. }),
            "BUG: write_to_session was given {:?}",
            send.msg
        );
        // A command that empties the context would take the facts with it.
        let is_command = is_command(&send.msg);
        let facts = if is_command {
            None
        } else {
            self.compose_due_facts().await
        };
        let slot = session
            .reserve_outgoing()
            .await
            .map_err(|e| format!("failed to send to CC: {e}"))?;

        let (flushed, cc_busy_reason) = {
            // One step with the write: a message is in the stdin queue before a
            // hold begins, or it is held.
            let mut hold = self.hold();
            let UserSend {
                mut msg,
                cc_busy_reason,
                prompting,
                row_seqs,
            } = match write {
                Write::Release { .. } => send,
                Write::Send(when_held) => match hold.admit(send, when_held)? {
                    Some(send) => send,
                    None => return Ok((Sent::Held, None)),
                },
            };
            if let (Some(facts), CcOutgoing::User { message }) = (&facts, &mut msg) {
                message.content.insert(
                    0,
                    UserContentBlock::Text {
                        text: facts.text().to_string(),
                    },
                );
            }
            // Before the write, and so before the end of the turn it joins.
            let joins_a_turn = match write {
                Write::Release { turn_follows } => turn_follows,
                Write::Send(_) => !self.is_cc_idle(),
            };
            if is_command && joins_a_turn {
                self.command_queued.store(true, Ordering::SeqCst);
            }
            if let Some(news) = prompting.leaves_news(joins_a_turn) {
                self.news_since_request.store(news, Ordering::SeqCst);
            }
            let flushed = slot.send(msg);
            let mut not_given = self.not_given();
            for seq in &row_seqs {
                not_given.remove(seq);
            }
            (flushed, cc_busy_reason)
        };
        self.set_cc_busy(cc_busy_reason);
        let is_first = self.note_message_given(is_command);
        let facts = facts.map(|facts: FactsBlock<'_>| facts.written(is_first));
        Ok((Sent::Written(flushed), facts))
    }

    /// Send a pre-built user message to CC.
    ///
    /// Side effect: if the current compaction phase is `WaitingForIdle`, this
    /// call cancels the idle timer and resets phase to `Normal` before sending.
    /// Any caller that must send without cancelling the timer should avoid this
    /// path and acquire the session directly.
    pub async fn send_outgoing(&self, msg: CcOutgoing) -> Result<(), String> {
        self.send_with_seq(msg, None).await
    }

    /// [`ActiveBridge::send_outgoing`] for the chat message stored as `seq`.
    pub(super) async fn send_chat_message(&self, msg: CcOutgoing, seq: i64) -> Result<(), String> {
        self.send_with_seq(msg, Some(seq)).await
    }

    async fn send_with_seq(&self, msg: CcOutgoing, chat_seq: Option<i64>) -> Result<(), String> {
        {
            let mut state = self.compaction.lock().await;
            match &state.phase {
                CompactionPhase::Normal => {} // proceed normally
                CompactionPhase::WaitingForIdle => {
                    // User message cancels the soft-trigger idle timer.
                    // Not yet committed (no visible persist message sent).
                    state.cancel_idle_timer();
                    state.phase = CompactionPhase::Normal;
                    info!("compaction idle timer cancelled by user message");
                    // Fall through to send normally.
                }
                phase => {
                    // PendingTurnCompletion, PersistingState, Compacting:
                    // unless messages are held, send directly into the NDJSON
                    // stream — CC picks up messages written during compaction
                    // after it completes.
                    info!("sending message during compaction ({:?})", phase);
                }
            }
        }

        let send = UserSend {
            msg,
            cc_busy_reason: "send_outgoing",
            prompting: Prompting::News,
            row_seqs: chat_seq.into_iter().collect(),
        };
        let written = self.write_user_message(send, WhenHeld::Queue).await;
        // Nobody sends it again, so the history is where CC can still see it.
        if let (Err(_), Some(seq)) = (&written, chat_seq) {
            self.not_given().remove(&seq);
        }
        let _sent = written?;
        Ok(())
    }

    /// Subscribe to this bridge's broadcast channel.
    pub fn subscribe(&self) -> broadcast::Receiver<WsServerMessage> {
        self.event_tx.subscribe()
    }

    /// Update the shared flag (privacy toggle). Mirrors a DB update.
    pub fn set_shared(&self, shared: bool) {
        self.shared.store(shared, Ordering::Relaxed);
    }

    /// Update the viewport class. Called by WS connections on `SetViewportClass`.
    pub fn set_viewport_class(&self, vc: ViewportClass) {
        *self
            .viewport_class
            .lock()
            .expect("viewport_class lock poisoned") = vc;
    }

    /// Get the current viewport class (last reported by any client).
    pub(super) fn get_viewport_class(&self) -> ViewportClass {
        *self
            .viewport_class
            .lock()
            .expect("viewport_class lock poisoned")
    }

    /// Broadcast a message to all subscribed WS connections.
    pub(crate) fn broadcast(&self, msg: WsServerMessage) {
        // Every state change passes here, so this is where the reporter sees it.
        if let WsServerMessage::Status { state } = &msg {
            self.agent_status
                .session_state(self.conversation_id, super::bus_chat::cc_state(*state));
        }
        // send() fails only when there are zero receivers. This is expected —
        // the bridge stays alive even with no tabs connected (CC keeps running).
        if self.event_tx.send(msg).is_err() {
            tracing::debug!("broadcast with no receivers (expected when no tabs connected)");
        }
    }

    /// Broadcast a `UserMessageEcho` (chat-input origin) to all tabs for
    /// multi-tab sync. Called by `routes/ws.rs` after persisting a human
    /// chat message.
    pub fn broadcast_user_echo(&self, echo: WsServerMessage) {
        self.broadcast(echo);
    }

    /// Send a pre-rendered system message: persist to DB (with `rendered_html`
    /// and `system_category`), broadcast to browsers as a `SystemMessageBroadcast`
    /// carrying the collapsed-card HTML, and send the LLM-facing `text` to CC.
    ///
    /// This is the **only** sender for non-chat-input rows. The variant tag on
    /// `SystemMessageBroadcast` is the discriminator; it cannot be produced
    /// without `rendered_html` and `category` because `SystemMessageRender`
    /// carries them as required fields.
    ///
    /// `attribute_to_user_id`:
    /// - `None` → attribute to the conversation owner (default for cats 1–7).
    /// - `Some(uid)` → attribute to that user in `messages.sender_user_id`
    ///   (used by cat 7 so DB joins on the requesting human remain correct).
    pub async fn send_system_message(
        &self,
        rendered: brenn_render::system_message::SystemMessageRender,
        attribute_to_user_id: Option<i64>,
    ) -> Result<(), String> {
        let prompting = Prompting::of_card(rendered.category);
        self.send_rendered(rendered, attribute_to_user_id, WhenHeld::Queue, prompting)
            .await
    }

    /// [`ActiveBridge::send_system_message`] for a request to the agent to call
    /// RequestCompaction. Fails while messages are held: the session it is meant
    /// for is already being compacted or replaced, and a new one would be asked
    /// to hand off at once.
    pub async fn send_compaction_request(
        &self,
        rendered: brenn_render::system_message::SystemMessageRender,
        attribute_to_user_id: Option<i64>,
    ) -> Result<(), String> {
        // Ahead of the card in the chat; the write asks again.
        if self.is_holding_messages() {
            return Err("compaction is already in progress".to_string());
        }
        let prompting = Prompting::of_card(rendered.category);
        self.send_rendered(
            rendered,
            attribute_to_user_id,
            WhenHeld::RefuseHolding,
            prompting,
        )
        .await
    }

    pub(super) async fn send_rendered(
        &self,
        rendered: brenn_render::system_message::SystemMessageRender,
        attribute_to_user_id: Option<i64>,
        when_held: WhenHeld,
        prompting: Prompting,
    ) -> Result<(), String> {
        let user_id_for_db = attribute_to_user_id.unwrap_or(self.user_id);
        let payload = serde_json::json!({
            "type": "user",
            "message": {"role": "user", "content": rendered.text},
            "rendered_html": rendered.rendered_html,
            "system_category": rendered.category,
        });
        self.persist_broadcast_send(
            &payload.to_string(),
            &rendered.text,
            user_id_for_db,
            rendered.rendered_html,
            rendered.category,
            "send_system_message",
            "failed to send system message to CC",
            when_held,
            prompting,
        )
        .await
    }

    /// Persist a system message row, broadcast a `SystemMessageBroadcast` to
    /// all attached browsers, and send `cc_text` to the CC subprocess.
    ///
    /// The delivered-marking point is post-flush: the
    /// session lock is released after enqueue so interactive ops on this bridge
    /// (chat, approvals, compaction) are never blocked by the flush await, while
    /// FIFO stdin order is fixed at enqueue time by the single writer task.
    #[allow(clippy::too_many_arguments)]
    async fn persist_broadcast_send(
        &self,
        payload_json: &str,
        cc_text: &str,
        sender_user_id: i64,
        rendered_html: String,
        category: SystemMessageCategory,
        cc_busy_reason: &'static str,
        cc_send_err_prefix: &'static str,
        when_held: WhenHeld,
        prompting: Prompting,
    ) -> Result<(), String> {
        // 1. Persist and capture the DB seq for live-broadcast dedup.
        let db_seq = {
            let conn = self.db.lock().await;
            let (_id, seq) = conversation::append_message(
                &conn,
                self.conversation_id,
                MessageDirection::Outgoing,
                "user",
                None,
                None,
                payload_json,
                Some(sender_user_id),
                None, // no timezone for system-generated messages
                None, // no device for system-generated messages
            );
            self.not_given().insert(seq);
            seq
        };

        // 2. Broadcast with the DB seq so attached tabs can deduplicate
        //    against history replay.
        let timestamp = brenn_db::format_ts_for_db(chrono::Utc::now());
        self.broadcast(WsServerMessage::SystemMessageBroadcast {
            rendered_html,
            category,
            timestamp,
            seq: Some(db_seq),
            text: Some(cc_text.to_string()),
        });

        // 3. Enqueue to CC.
        //    CC counts as busy from here: if the flush fails, the row stays
        //    delivered_at IS NULL for a future session, and session death
        //    resets cc_idle before one starts.
        let send = UserSend {
            msg: brenn_cc::protocol::user_message(cc_text),
            cc_busy_reason,
            prompting,
            row_seqs: vec![db_seq],
        };
        let sent = self.write_user_message(send, when_held).await?;
        let Sent::Written(ack_rx) = sent else {
            return Ok(());
        };

        // 4. Await the flush ack with no timeout.
        //    CC crash/kill → broken pipe → writer errors → ack resolves Err →
        //    caller leaves the row delivered_at IS NULL → redelivered on restart.
        //    A permanently-hung-but-alive CC parks this await harmlessly: the
        //    lock is free, other bridges are isolated, and the row stays parked.
        ack_rx
            .await
            .map_err(|_| format!("{cc_send_err_prefix}: writer task exited before flush"))?
            .map_err(|e| format!("{cc_send_err_prefix}: flush failed: {e}"))
    }

    /// Persist a system message to DB and broadcast to attached browsers, but do
    /// NOT send to CC. Used when the caller will fold the CC text into a combined
    /// multi-block message (e.g., device slug reminder batched with a user message).
    pub async fn persist_and_broadcast_system_message(
        &self,
        rendered: brenn_render::system_message::SystemMessageRender,
        attribute_to_user_id: Option<i64>,
    ) {
        let user_id_for_db = attribute_to_user_id.unwrap_or(self.user_id);
        let payload = serde_json::json!({
            "type": "user",
            "message": {"role": "user", "content": rendered.text},
            "rendered_html": rendered.rendered_html,
            "system_category": rendered.category,
        });
        let payload_json = payload.to_string();
        let db_seq = {
            let conn = self.db.lock().await;
            let (_id, seq) = conversation::append_message(
                &conn,
                self.conversation_id,
                MessageDirection::Outgoing,
                "user",
                None,
                None,
                &payload_json,
                Some(user_id_for_db),
                None, // no timezone for system-generated messages
                None, // no device for system-generated messages
            );
            seq
        };
        let timestamp = brenn_db::format_ts_for_db(chrono::Utc::now());
        self.broadcast(WsServerMessage::SystemMessageBroadcast {
            rendered_html: rendered.rendered_html,
            category: rendered.category,
            timestamp,
            seq: Some(db_seq),
            text: Some(rendered.text),
        });
    }

    /// Records a message that the agent sent on the bus and Brenn accepted, or a
    /// change of one, for the chat that a new session is given.
    pub(crate) async fn record_bus_sent(&self, sent: &SentMessage) {
        let payload = serde_json::to_string(sent).expect("a sent message must serialize");
        let conn = self.db.lock().await;
        let (_id, _seq) = conversation::append_message(
            &conn,
            self.conversation_id,
            MessageDirection::Incoming,
            conversation::BUS_SENT,
            None,
            None,
            &payload,
            None,
            None,
            None,
        );
    }

    /// Send an interrupt to CC (stop current generation).
    /// CC will finish gracefully and emit a `result` message.
    ///
    /// With no turn running (`cc_idle`) there is nothing to stop: nothing is
    /// written to CC and the call succeeds. Once the `interrupt` is written,
    /// `interrupt_sent` records that the running turn is followed by no turn of
    /// CC's own.
    pub async fn interrupt(&self) -> Result<(), String> {
        // No turn runs while the process is replaced, and the session lock is
        // taken until it is.
        if matches!(
            self.compaction.lock().await.phase,
            CompactionPhase::HandingOff
        ) {
            return Ok(());
        }
        let session = self.session.lock().await;
        let session = session
            .as_ref()
            .ok_or_else(|| "CC session is not running".to_string())?;

        if !session.is_alive() {
            return Err("CC session has died".to_string());
        }

        if self.cc_idle.load(Ordering::SeqCst) {
            info!(
                conversation_id = self.conversation_id,
                "interrupt requested with no turn running, nothing to stop"
            );
            return Ok(());
        }

        session
            .interrupt()
            .await
            .map_err(|e| format!("failed to interrupt CC: {e}"))?;
        self.interrupt_sent.store(true, Ordering::SeqCst);
        // The turn may have ended between the idle check and this store. The
        // turn end clears the flag after it stores `cc_idle`, so either that
        // clear comes after this store, or this read sees idle and clears it:
        // the flag never outlives the turn it was written in.
        if self.cc_idle.load(Ordering::SeqCst) {
            self.interrupt_sent.store(false, Ordering::SeqCst);
        }
        Ok(())
    }

    /// Check if the CC session is still alive.
    pub async fn is_alive(&self) -> bool {
        let session = self.session.lock().await;
        session.as_ref().is_some_and(|s| s.is_alive())
    }

    /// Persist a user-sent message with optional attachments.
    ///
    /// Returns `(msg_id, db_seq)`. The caller has to send the message with
    /// [`ActiveBridge::send_chat_message`]: until then it counts as not given to
    /// CC.
    ///
    /// `bus_sender` is the participant that sent the message over the bus. The
    /// payload keeps it, because `sender_user_id` then names the owner.
    pub async fn persist_user_message_with_attachments(
        &self,
        text: &str,
        sender_user_id: i64,
        sender_tz: Option<&str>,
        sender_device_id: Option<i64>,
        bus_sender: Option<&str>,
        make_attachments: impl FnOnce(i64) -> Vec<conversation::StoredAttachment>,
    ) -> (i64, i64) {
        let mut payload =
            serde_json::json!({"type": "user", "message": {"role": "user", "content": text}});
        if let Some(sender) = bus_sender {
            payload["bus_sender"] = sender.into();
        }
        let conn = self.db.lock().await;
        let (msg_id, seq) = conversation::append_message(
            &conn,
            self.conversation_id,
            MessageDirection::Outgoing,
            "user",
            None,
            None,
            &payload.to_string(),
            Some(sender_user_id),
            sender_tz,
            sender_device_id,
        );
        let attachments = make_attachments(msg_id);
        if !attachments.is_empty() {
            conversation::insert_attachments(&conn, &attachments);
        }
        self.not_given().insert(seq);
        (msg_id, seq)
    }
}

/// Persist an incoming CC message against a borrowed connection and return its DB seq.
///
/// Live broadcasts of the message must carry the seq, so that the frontend can
/// deduplicate them against history replay.
pub(super) fn persist_incoming_message_sync<T: serde::Serialize>(
    conn: &rusqlite::Connection,
    conversation_id: i64,
    msg_type: &str,
    uuid: Option<&str>,
    parent_tool_use_id: Option<&str>,
    payload: &T,
) -> i64 {
    let payload_json = serde_json::to_string(payload).expect("CC message payload must serialize");
    let (_id, seq) = conversation::append_message(
        conn,
        conversation_id,
        MessageDirection::Incoming,
        msg_type,
        uuid,
        parent_tool_use_id,
        &payload_json,
        None,
        None,
        None,
    );
    seq
}

/// [`persist_incoming_message_sync`] for a caller that does not hold the database
/// lock.
pub(super) async fn persist_incoming_message<T: serde::Serialize>(
    bridge: &ActiveBridge,
    msg_type: &str,
    uuid: Option<&str>,
    parent_tool_use_id: Option<&str>,
    payload: &T,
) -> i64 {
    let conn = bridge.db.lock().await;
    persist_incoming_message_sync(
        &conn,
        bridge.conversation_id,
        msg_type,
        uuid,
        parent_tool_use_id,
        payload,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    use super::super::test_support::{
        create_test_device_for_user, test_bridge, test_bridge_with_failing_session,
    };

    #[tokio::test]
    async fn set_model_dedup_skips_redundant_calls() {
        let (_bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;

        let result = _bridge.set_model("sonnet").await;
        assert!(result.is_err(), "should fail with no CC session");

        // Simulate a previous successful call.
        _bridge.set_last_set_model_for_test(Some("sonnet")).await;

        let result = _bridge.set_model("sonnet").await;
        assert!(result.is_ok(), "should skip redundant set_model");

        let result = _bridge.set_model("opus").await;
        assert!(result.is_err(), "different model should attempt CC call");

        assert_eq!(
            _bridge.last_set_model_for_test().await.as_deref(),
            Some("sonnet"),
            "failed set_model should not update the model"
        );
    }

    #[tokio::test]
    async fn send_message_does_not_set_busy_when_send_fails() {
        // The session is alive but its channel is closed.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_failing_session().await;
        bridge.cc_idle.store(true, Ordering::SeqCst);
        let result = bridge.send_message("hello").await;
        assert!(result.is_err(), "send must fail on dummy-session bridge");
        assert!(
            bridge.cc_idle.load(Ordering::SeqCst),
            "cc_idle must remain true; set_cc_busy must not fire on Err from send_outgoing"
        );
    }

    #[tokio::test]
    async fn send_message_does_not_set_busy_when_session_dead() {
        // send_message must check session aliveness before flipping cc_idle.
        // If `set_cc_busy` ran on a dead-session path, cc_idle would stick at
        // false with no turn ever completing to restore it. Start from `true`
        // (the only direction that actually discriminates: a stray
        // `set_cc_busy` would flip it to false).
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;

        bridge.cc_idle.store(true, Ordering::SeqCst);
        let err = bridge.send_message("hello").await;
        assert!(err.is_err(), "send should fail on test bridge (no session)");
        assert!(
            bridge.cc_idle.load(Ordering::SeqCst),
            "cc_idle must remain true; set_cc_busy must not run on dead-session path"
        );
    }

    #[tokio::test]
    async fn send_system_message_persists_rendered_html_and_category() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        let render = brenn_render::system_message::render_compaction_reminder(75, None);
        // Test bridge has no real CC session so the send to CC fails, but
        // persistence + broadcast happen first.
        let _ = bridge.send_system_message(render, None).await;

        // ── Persistence assertions ───────────────────────────────────────────
        let conn = bridge.db.lock().await;
        let messages = conversation::get_messages(&conn, bridge.conversation_id);
        let row = messages.last().expect("at least one row");
        assert_eq!(row.msg_type, "user");
        let payload: serde_json::Value =
            serde_json::from_str(&row.payload).expect("payload is JSON");
        assert!(
            payload["rendered_html"].is_string(),
            "rendered_html present: {payload}"
        );
        assert_eq!(
            payload["system_category"],
            serde_json::Value::String("CompactionReminder".to_string()),
        );
        assert!(
            payload["message"]["content"]
                .as_str()
                .unwrap()
                .contains("75%"),
            "text contains usage_pct: {payload}"
        );
        drop(conn);

        // ── Broadcast assertions ─────────────────────────────────────────────
        // The broadcast must be `SystemMessageBroadcast`, not `UserMessageEcho`.
        let mut found = false;
        while let Ok(msg) = broadcast_rx.try_recv() {
            if let WsServerMessage::SystemMessageBroadcast {
                rendered_html,
                category,
                ..
            } = msg
            {
                assert!(
                    !rendered_html.is_empty(),
                    "broadcast carries non-empty rendered_html"
                );
                assert_eq!(
                    category,
                    SystemMessageCategory::CompactionReminder,
                    "broadcast carries correct category"
                );
                found = true;
                break;
            }
        }
        assert!(
            found,
            "expected SystemMessageBroadcast from send_system_message, \
             not UserMessageEcho or missing broadcast"
        );
    }

    #[tokio::test]
    async fn send_system_message_attributes_to_specified_user() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        // Create a second, non-owner user.
        let other_uid = {
            let conn = bridge.db.lock().await;
            brenn_db::auth::user::create_user(&conn, "other", "$argon2id$fake")
        };

        let render = brenn_render::system_message::render_compaction_reminder(80, None);
        let _ = bridge.send_system_message(render, Some(other_uid)).await;

        // Persisted row attributed to the specified user, NOT the owner.
        let conn = bridge.db.lock().await;
        let messages = conversation::get_messages(&conn, bridge.conversation_id);
        let row = messages.last().unwrap();
        assert_eq!(
            row.sender_user_id,
            Some(other_uid),
            "row attributed to specified user"
        );
        assert_ne!(
            row.sender_user_id,
            Some(bridge.user_id),
            "not attributed to conversation owner"
        );
        drop(conn);

        // Broadcast is a SystemMessageBroadcast (variant tag discriminates
        // system-origin messages from chat-input echoes). It carries
        // `rendered_html` + `category`; there is no `username` field on
        // this variant — system origin is implicit in the type.
        let mut found = false;
        while let Ok(msg) = broadcast_rx.try_recv() {
            if let WsServerMessage::SystemMessageBroadcast {
                rendered_html,
                category,
                ..
            } = msg
            {
                assert!(
                    !rendered_html.is_empty(),
                    "broadcast carries non-empty rendered_html"
                );
                assert_eq!(
                    category,
                    SystemMessageCategory::CompactionReminder,
                    "broadcast carries correct category"
                );
                found = true;
                break;
            }
        }
        assert!(found, "expected SystemMessageBroadcast broadcast");
    }

    /// Live `SystemMessageBroadcast` broadcasts carry `seq: Some(_)` so that
    /// attached tabs can deduplicate against history replay.
    #[tokio::test]
    async fn persist_broadcast_send_emits_some_seq() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        let render = brenn_render::system_message::render_compaction_reminder(75, None);
        let _ = bridge.send_system_message(render, None).await;

        let mut found_seq: Option<Option<i64>> = None;
        while let Ok(msg) = broadcast_rx.try_recv() {
            if let WsServerMessage::SystemMessageBroadcast { seq, .. } = msg {
                found_seq = Some(seq);
                break;
            }
        }
        let seq_val = found_seq.expect("expected a SystemMessageBroadcast broadcast");
        assert!(
            seq_val.is_some(),
            "live SystemMessageBroadcast must carry seq: Some(_), got None"
        );

        // The seq returned in the broadcast must match the DB row.
        let conn = bridge.db.lock().await;
        let messages = conversation::get_messages(&conn, bridge.conversation_id);
        let row = messages.last().unwrap();
        assert_eq!(
            Some(row.seq),
            seq_val,
            "broadcast seq must match the persisted DB row seq"
        );
    }

    #[tokio::test]
    async fn send_system_message_attributes_to_owner_when_none() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;

        let render = brenn_render::system_message::render_compaction_reminder(82, None);
        let _ = bridge.send_system_message(render, None).await;

        let conn = bridge.db.lock().await;
        let messages = conversation::get_messages(&conn, bridge.conversation_id);
        let row = messages.last().unwrap();
        assert_eq!(
            row.sender_user_id,
            Some(bridge.user_id),
            "row attributed to conversation owner when attribute_to_user_id=None"
        );
    }

    #[tokio::test]
    async fn send_cc_only_system_text_sends_to_session() {
        // Success path: text must reach the CC session and cc_idle must flip to false.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        let mut rx = super::super::test_support::install_recording_session(&bridge).await;
        bridge.cc_idle.store(true, Ordering::SeqCst);

        let result = bridge.send_cc_only_system_text("lint error text").await;
        assert!(result.is_ok(), "must succeed with live recording session");
        assert!(
            !bridge.cc_idle.load(Ordering::SeqCst),
            "cc_idle must flip to false after successful send"
        );

        // The outgoing channel must have received a User message containing our text.
        let msg = rx.try_recv().expect("outgoing channel must have a message");
        assert_eq!(
            super::super::test_support::user_text(&msg),
            "lint error text",
            "text sent to CC must match the input"
        );
    }

    #[tokio::test]
    async fn send_cc_only_system_text_dead_session_returns_err() {
        // With no CC session (`test_bridge` has no real session), the method
        // must return Err and must NOT set cc_busy.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        bridge.cc_idle.store(true, Ordering::SeqCst);

        let result = bridge.send_cc_only_system_text("test text").await;
        assert!(result.is_err(), "must fail with no CC session");
        assert!(
            bridge.cc_idle.load(Ordering::SeqCst),
            "cc_idle must stay true when session is absent"
        );
    }

    #[tokio::test]
    async fn send_cc_only_system_text_failing_session_returns_err() {
        // With a session whose channel is closed (failing session), the method
        // must return Err and must NOT flip cc_idle.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge_with_failing_session().await;
        bridge.cc_idle.store(true, Ordering::SeqCst);

        let result = bridge.send_cc_only_system_text("test text").await;
        assert!(result.is_err(), "must fail on dummy-session bridge");
        assert!(
            bridge.cc_idle.load(Ordering::SeqCst),
            "cc_idle must remain true; set_cc_busy must not fire on Err from send"
        );
    }

    #[tokio::test]
    async fn send_cc_only_system_text_dead_alive_flag_returns_err() {
        // Covers the `is_alive() == false` guard at bridge_io.rs:58-60.
        // Install a live recording session, then mark it dead via the alive flag
        // (simulating a session that died but whose Option has not yet been cleared).
        // The method must return Err without sending and must NOT flip cc_idle.
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        let mut rx = super::super::test_support::install_recording_session(&bridge).await;
        bridge.cc_idle.store(true, Ordering::SeqCst);

        // Mark the session dead via the test-only helper (simulates a session
        // that exited without the Option wrapper being cleared yet).
        {
            let guard = bridge.session.lock().await;
            if let Some(session) = guard.as_ref() {
                session.mark_dead_for_test();
            }
        }

        let result = bridge.send_cc_only_system_text("must not reach CC").await;
        assert!(result.is_err(), "must fail when is_alive() == false");
        assert!(
            bridge.cc_idle.load(Ordering::SeqCst),
            "cc_idle must stay true when is_alive() guard fires"
        );
        assert!(
            rx.try_recv().is_err(),
            "must not send to CC when session is dead"
        );
    }

    #[tokio::test]
    async fn send_outgoing_cancels_waiting_for_idle() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        super::super::test_support::set_waiting_for_idle(&bridge).await;

        // Call send_outgoing directly (not via send_message) to pin the postcondition
        // at the send_outgoing API boundary. It fails (no CC session), but only
        // after WaitingForIdle is cancelled.
        let _ = bridge
            .send_outgoing(brenn_cc::protocol::builders::user_message("direct send"))
            .await;

        let state = bridge.compaction.lock().await;
        assert!(
            matches!(state.phase, CompactionPhase::Normal),
            "send_outgoing must reset phase to Normal when entry phase is WaitingForIdle"
        );
        assert!(
            state.idle_timer.is_none(),
            "send_outgoing must clear idle_timer when entry phase is WaitingForIdle"
        );
    }

    #[tokio::test]
    async fn persist_user_message_writes_sender_device_id() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        let device_id =
            create_test_device_for_user(&bridge.db, bridge.user_id, "Mozilla/5.0 Chrome/125").await;

        bridge
            .persist_user_message_with_attachments(
                "hello",
                bridge.user_id,
                None,
                Some(device_id),
                None,
                |_msg_id| vec![],
            )
            .await;

        let conn = bridge.db.lock().await;
        let sender_device_id: Option<i64> = conn
            .query_row(
                "SELECT sender_device_id FROM messages WHERE conversation_id = ?1 ORDER BY id DESC LIMIT 1",
                rusqlite::params![bridge.conversation_id],
                |row| row.get(0),
            )
            .expect("should find message row");
        assert_eq!(
            sender_device_id,
            Some(device_id),
            "messages.sender_device_id must match the device that sent the message"
        );
    }

    // -------------------------------------------------------------------------
    // Flush-stall isolation
    // -------------------------------------------------------------------------

    /// Flush-stall isolation.
    ///
    /// While `persist_broadcast_send` is awaiting a held-back flush ack (simulating
    /// an alive-but-stalled CC writer), the `bridge.session` lock must be FREE so a
    /// concurrent `send_cc_only_system_text` on the same bridge is not serialized
    /// behind the stalled dispatch.
    ///
    /// This validates the "enqueue under lock, release lock, then await ack" guarantee.
    ///
    /// Test structure:
    ///   1. Install a stalling session (sends succeed; ack is not auto-fired).
    ///   2. Spawn task A: call `send_system_message` — blocks awaiting the ack.
    ///   3. Let task A enter `persist_broadcast_send` and release the session lock.
    ///   4. From the main task, call `send_cc_only_system_text` with a short timeout.
    ///      If the lock had been held, this would time out. Assert it succeeds promptly.
    ///   5. Release the ack sender → task A completes with Ok(()).
    ///   6. Assert task A's result is Ok(()).
    #[tokio::test]
    async fn persist_broadcast_send_releases_lock_before_ack_await() {
        use std::time::Duration;
        use tokio::time::timeout;

        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        let mut rx = super::super::test_support::install_stalling_session(&bridge).await;
        bridge.cc_idle.store(true, Ordering::SeqCst);

        // Spawn task A: send_system_message calls persist_broadcast_send which
        // enqueues, drops the lock, then awaits the ack (will block until we fire it).
        let bridge_clone = bridge.clone();
        let task_a = tokio::spawn(async move {
            let render = brenn_render::system_message::render_compaction_reminder(50, None);
            bridge_clone.send_system_message(render, None).await
        });

        // Receive the envelope from the stalling session channel.
        // This confirms task A has enqueued the message and released the session lock.
        let envelope = timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("timed out waiting for task A to enqueue its message")
            .expect("session channel closed unexpectedly");

        // The envelope must carry an ack sender (stalling session, auto_ack=false).
        let ack_tx = envelope
            .ack
            .expect("stalling session must place ack:Some in the envelope");

        // Task A is now blocked awaiting ack_rx. The session lock must be FREE.
        // Send a second message on the same bridge — must not block behind task A.
        let second_result = timeout(
            Duration::from_millis(500),
            bridge.send_cc_only_system_text("concurrent send while task A awaits ack"),
        )
        .await
        .expect(
            "send_cc_only_system_text timed out — session lock was NOT released before the ack \
             await; lock-release guarantee is violated",
        );
        // The second send must succeed (session is alive, channel has capacity).
        assert!(
            second_result.is_ok(),
            "concurrent send_cc_only_system_text must succeed while task A awaits its ack: \
             {second_result:?}"
        );

        // Release ack: task A unblocks and returns Ok(()).
        ack_tx
            .send(Ok(()))
            .expect("task A must still be awaiting the ack");
        let task_a_result = timeout(Duration::from_secs(2), task_a)
            .await
            .expect("task A timed out after ack was released")
            .expect("task A panicked");
        assert!(
            task_a_result.is_ok(),
            "send_system_message must return Ok(()) after ack resolves Ok: {task_a_result:?}"
        );
        // NOTE: this test validates same-bridge lock release but does not test cross-bridge
        // fan-out isolation (a stall on bridge A must not delay bridge B's dispatch task).
        // The cross-bridge isolation comes from per-bridge tokio::spawn in dispatcher_loop.
        // That property is tested by `dispatcher_loop_cross_bridge_isolation` below.
    }

    /// Cross-bridge fan-out isolation (R11b): a delivery stall on bridge A must not
    /// delay delivery to bridge B.
    ///
    /// The isolation mechanism is the per-group `tokio::spawn` in `dispatcher_loop`
    /// (dispatcher.rs:300–335). Two bridges = two distinct subscriber keys = two
    /// independent spawned tasks. This test drives the real `dispatcher_loop` via
    /// `spawn_dispatcher_task` to exercise that structure directly.
    ///
    /// Setup:
    ///   - One shared `ActiveBridges` registry.
    ///   - Bridge A: stalling session (ack withheld; delivery parks at the ack await).
    ///   - Bridge B: recording session (auto-acks; captures every `OutgoingEnvelope`).
    ///
    /// Regression-sensitivity (deterministic): rows are inserted in two scans, not one.
    /// Scan 1 contains only A's row; once A's fan-out task is confirmed to have started
    /// (rx_a receives A's envelope), B's row is inserted and kick fires scan 2. Under
    /// the inline-join regression, scan 1 blocks forever awaiting A's handle, scan 2
    /// never starts, rx_b never returns — deterministic hang regardless of HashMap
    /// iteration order. A single-scan approach with both rows would be only
    /// probabilistically sensitive (if B's group iterates first, B delivers before A
    /// blocks the loop).
    ///
    /// Pass condition: `rx_b.recv().await` returns (no timeout). Returns iff
    /// `dispatcher_loop` spawned B's fan-out task independently of A's.
    #[tokio::test]
    async fn dispatcher_loop_cross_bridge_isolation() {
        use std::sync::Arc;

        use brenn_lib::messaging::ParticipantId;
        use brenn_lib::messaging::config::{
            Depth, MessagingGlobalConfig, NoiseLevel, ResolvedChannel, ResolvedMessagingConfig,
            ResolvedSubscription, Sink,
        };
        use brenn_lib::messaging::{
            ChannelEntry, ChannelScheme, MessagingDirectory, SubscriberEntry, SubscriberEntryKind,
            Urgency, WakeMin, canonical_address,
        };
        use brenn_messaging::Messenger;
        use brenn_messaging::WakeRouter;
        use brenn_messaging::dispatcher::spawn_dispatcher_task;
        use brenn_messaging::query::NoopWakeRouter;
        use brenn_messaging_store::db::upsert_channels;
        use brenn_messaging_store::db::{insert_ingress_message, utc_to_ns};
        use chrono::Utc;
        use indexmap::IndexMap;
        use uuid::Uuid;

        use crate::active_bridge::test_fixtures::TestBridgeConfig;
        use crate::active_bridge::{ActiveBridge, ActiveBridges};
        use crate::messaging_router::WakeRouterImpl;
        use crate::test_support::app_config::default_test_app_config;

        // ------------------------------------------------------------------
        // 1. Shared DB + channel setup.
        // ------------------------------------------------------------------
        let db = crate::test_support::init_db_memory();

        // Two conversations (A and B) with distinct app slugs.
        let (conv_id_a, conv_id_b) = {
            let conn = db.lock().await;
            // Insert a user.
            let uid = brenn_db::auth::user::create_user(&conn, "testuser", "$argon2id$fake");
            let cid_a = brenn_db::conversation::create_conversation(&conn, uid, "app-a", false);
            let cid_b = brenn_db::conversation::create_conversation(&conn, uid, "app-b", false);
            (cid_a, cid_b)
        };

        // Channel A: subscribed by "app-a".
        let channel_uuid_a = Uuid::new_v4();
        let channel_addr_a = canonical_address("xb-ch-a");
        // Channel B: subscribed by "app-b".
        let channel_uuid_b = Uuid::new_v4();
        let channel_addr_b = canonical_address("xb-ch-b");

        // TODO(wasm-messenger-test-helper): mk_entry is the 4th inline construction of a
        // ChannelEntry with this shape (cc_event_loop.rs:3241, messaging_router.rs:560,
        // bridge_io.rs here). Extract to a shared test helper when consolidating
        // the Messenger setup pattern.
        let mk_entry = |uuid: Uuid, addr: &str, app: &str| ChannelEntry {
            uuid,
            address: addr.to_string(),
            description: None,
            resolved_channel: ResolvedChannel {
                send_rate: Default::default(),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                standing_retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                sink: Sink::Drop,
                wake_min: WakeMin::Normal,
                non_text: false,
                untyped_content_type: None,
            },
            subscribers: vec![SubscriberEntry {
                kind: SubscriberEntryKind::App(app.to_string()),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                wake_min: Some(WakeMin::Normal),
            }],
            transport_type: ChannelScheme::Brenn,
            mount: None,
        };

        {
            let conn = db.lock().await;
            let entry_a = mk_entry(channel_uuid_a, &channel_addr_a, "app-a");
            let entry_b = mk_entry(channel_uuid_b, &channel_addr_b, "app-b");
            upsert_channels(&conn, &[entry_a.clone(), entry_b.clone()]);
        }

        // ------------------------------------------------------------------
        // 2. Build the Messenger both bridges deliver from. A conversation is
        //    served from its position on its channel, so the bridges hold this
        //    same Messenger and its positions exist before anything is
        //    published. Use a NoopWakeRouter as the Messenger's internal router
        //    to avoid a circular dependency with the WakeRouterImpl below.
        // ------------------------------------------------------------------
        let dir = MessagingDirectory::with_entries(vec![
            mk_entry(channel_uuid_a, &channel_addr_a, "app-a"),
            mk_entry(channel_uuid_b, &channel_addr_b, "app-b"),
        ]);

        let mk_app_config = |slug: &str, ch_uuid: Uuid, ch_addr: &str| {
            let mut cfg = default_test_app_config(slug, slug);
            cfg.singleton = true;
            cfg.allowed_users = vec!["testuser".to_string()];
            cfg.messaging = Some(ResolvedMessagingConfig {
                send_budget: 100,
                subscriptions: vec![ResolvedSubscription {
                    channel_uuid: ch_uuid,
                    channel_address: ch_addr.to_string(),
                    push_depth: Depth::Unbounded,
                    retain_depth: Depth::Unbounded,
                    noise: NoiseLevel::Silent,
                    wake_min: WakeMin::Normal,
                }],
            });
            // The delivery-time ACL gate re-authorizes every push against the
            // app's policy; without a covering matcher the row is denied.
            cfg.policy = std::sync::Arc::new(
                brenn_lib::access::test_fixtures::delivery_policy_for_addresses([ch_addr]),
            );
            cfg
        };
        let mut apps: IndexMap<String, brenn_lib::config::AppConfig> = IndexMap::new();
        apps.insert(
            "app-a".to_string(),
            mk_app_config("app-a", channel_uuid_a, &channel_addr_a),
        );
        apps.insert(
            "app-b".to_string(),
            mk_app_config("app-b", channel_uuid_b, &channel_addr_b),
        );

        let internal_router: Arc<dyn WakeRouter> = Arc::new(NoopWakeRouter);
        let messenger = Messenger::new(
            db.clone(),
            Arc::new(dir),
            Arc::from("test"),
            Arc::new(apps),
            internal_router,
            MessagingGlobalConfig::default(),
        );
        messenger.attach_conversation_subscribers().await;

        // ------------------------------------------------------------------
        // 3. Build the shared ActiveBridges registry + two bridges.
        //    make_bridge_no_loop allocates a fresh in-memory DB per call, so
        //    we use inject_for_test_full directly with the shared DB.
        // ------------------------------------------------------------------
        let shared_registry = ActiveBridges::new();

        let (broadcast_tx_a, _broadcast_rx_a) = tokio::sync::broadcast::channel(16);
        let bridge_a = ActiveBridge::inject_for_test_full(
            1,
            conv_id_a,
            "app-a",
            db.clone(),
            broadcast_tx_a,
            brenn_obs::alerting::noop_alert_dispatcher().0,
            TestBridgeConfig {
                active_bridges: Some(shared_registry.clone()),
                messenger: Some(messenger.clone()),
                ..Default::default()
            },
        );

        let (broadcast_tx_b, _broadcast_rx_b) = tokio::sync::broadcast::channel(16);
        let bridge_b = ActiveBridge::inject_for_test_full(
            1,
            conv_id_b,
            "app-b",
            db.clone(),
            broadcast_tx_b,
            brenn_obs::alerting::noop_alert_dispatcher().0,
            TestBridgeConfig {
                active_bridges: Some(shared_registry.clone()),
                messenger: Some(messenger.clone()),
                ..Default::default()
            },
        );

        // ------------------------------------------------------------------
        // 4. Install sessions: A stalls (ack withheld), B records and auto-acks.
        // ------------------------------------------------------------------
        let mut rx_a = super::super::test_support::install_stalling_session(&bridge_a).await;
        let mut rx_b = super::super::test_support::install_recording_session(&bridge_b).await;

        // Insert both bridges into the shared registry.
        shared_registry.insert(conv_id_a, bridge_a).await;
        shared_registry.insert(conv_id_b, bridge_b).await;

        let router = Arc::new(WakeRouterImpl::new(shared_registry));
        for slug in ["app-a", "app-b"] {
            router.register_delivery_binding(
                brenn_lib::messaging::SubscriberEntryKind::App(slug.to_string()),
                crate::messaging_router::DeliveryBinding::ConversationBridge,
            );
        }
        let kick = messenger.dispatch_kick_notify();

        // Spawn the real dispatcher loop (the code under test).
        let _dispatcher_handle = spawn_dispatcher_task(
            db.clone(),
            router as Arc<dyn WakeRouter>,
            kick.clone(),
            messenger,
        );

        // ------------------------------------------------------------------
        // 5. Scan 1: insert only A's row and kick. Wait for A's fan-out task to start
        //    (confirmed by rx_a receiving A's envelope). This ensures A's task is
        //    genuinely parked at the ack await before B's row is introduced.
        //
        //    Deterministic regression sensitivity: under the inline-join regression,
        //    scan 1 processes A's group and then blocks awaiting A's join handle. A's
        //    fan-out task still enqueues A's envelope in rx_a (the stalling session
        //    enqueues before awaiting the ack), so rx_a.recv() returns even under the
        //    regression. But the loop is now stuck — it never reaches scan 2.
        // ------------------------------------------------------------------
        {
            let conn = db.lock().await;
            let ts = utc_to_ns(Utc::now());
            insert_ingress_message(
                &conn,
                &ParticipantId::for_conversation(conv_id_a),
                "app-a",
                "mqtt:isolation",
                "msg-for-a",
                "msg-for-a",
                Urgency::Normal,
                ts,
            );
        }
        kick.notify_one();

        // Confirm A's fan-out task started and is parked at the ack await.
        // 2s timeout is a hung-guard (not a correctness margin): A's envelope arrives
        // almost immediately once the dispatcher scans and spawns A's fan-out task.
        let envelope_a = tokio::time::timeout(std::time::Duration::from_secs(2), rx_a.recv())
            .await
            .expect("bridge A must receive its message within 2s (hung-guard)")
            .expect("stalling session channel closed");

        // ------------------------------------------------------------------
        // 6. Scan 2: insert B's row and kick. A's fan-out task is parked (ack withheld).
        //    Under the inline-join regression, the loop is stuck waiting for A's handle
        //    and never processes scan 2 — rx_b never returns → harness-killed (FAIL).
        //    With the correct independent-spawn behavior, B's fan-out task spawns from
        //    scan 2, B's recording session auto-acks, and rx_b returns (PASS).
        // ------------------------------------------------------------------
        {
            let conn = db.lock().await;
            let ts = utc_to_ns(Utc::now());
            insert_ingress_message(
                &conn,
                &ParticipantId::for_conversation(conv_id_b),
                "app-b",
                "mqtt:isolation",
                "msg-for-b",
                "msg-for-b",
                Urgency::Normal,
                ts,
            );
        }
        kick.notify_one();

        // Pass condition (no timeout): returns iff the loop spawned B's fan-out task
        // independently of A's. Under the inline-join regression this never returns.
        let _outgoing_b: brenn_cc::session::OutgoingEnvelope = rx_b
            .recv()
            .await
            .expect("bridge B's recording session must deliver the message");

        // Release A's withheld ack, confirming A was genuinely parked (not absent)
        // during B's delivery.
        let ack_tx = envelope_a
            .ack
            .expect("stalling session must place ack:Some in the envelope");
        ack_tx
            .send(Ok(()))
            .expect("dispatcher fan-out task must still be awaiting the ack");
    }

    #[tokio::test]
    async fn persist_incoming_message_sync_pins_argument_wiring() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        let conn = bridge.db.lock().await;

        let seq = persist_incoming_message_sync(
            &conn,
            bridge.conversation_id,
            "test-msg-type",
            Some("test-uuid-123"),
            Some("test-parent-tool-use-456"),
            &serde_json::json!({"key": "value"}),
        );

        // test_bridge() inserts no messages, so the first inserted row gets seq 0.
        assert_eq!(seq, 0, "first inserted message must get seq 0");

        let msgs = conversation::get_messages_from(&conn, bridge.conversation_id, seq);
        let row = msgs
            .first()
            .expect("message row must exist at returned seq");

        assert_eq!(
            row.direction,
            conversation::MessageDirection::Incoming,
            "direction must be incoming"
        );
        assert_eq!(
            row.msg_type, "test-msg-type",
            "msg_type must match argument"
        );
        assert_eq!(
            row.cc_uuid,
            Some("test-uuid-123".to_string()),
            "cc_uuid column must receive the uuid argument, not parent_tool_use_id"
        );
        assert_eq!(
            row.parent_tool_use_id,
            Some("test-parent-tool-use-456".to_string()),
            "parent_tool_use_id column must receive the parent_tool_use_id argument, not uuid"
        );
    }
}
