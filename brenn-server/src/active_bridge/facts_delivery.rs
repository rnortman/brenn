//! Giving a CC session the conversation's context facts, and a new one the end of
//! the chat: when they are due, and the block that carries them ahead of the next
//! message.

use std::collections::HashSet;

use brenn_db::conversation;
use brenn_lib::config::{ContextHandoff, FactsStore};
use brenn_obs::alerting::AlertSeverity;
use brenn_render::chat_history::ChatHistoryReader;
use brenn_render::context_facts::{
    FactsRecipient, FactsToUpdate, FoundList, RenderedFacts, UnusableList, render_context_facts,
};
use brenn_render::system_message::SystemMessageRender;
use chrono::{Local, NaiveDate};
use graf_facts::Facts;
use rusqlite::Connection;
use tracing::{info, warn};

use super::ActiveBridge;
use super::compaction::is_context_nearly_full;
use crate::context_facts::{ListPlace, read_list, run_blocking, show_list};

/// Whether the current CC session has the facts.
#[derive(Debug, Default)]
pub(in crate::active_bridge) struct FactsDelivery {
    /// Set while the next message to CC has to carry the facts.
    due: Option<FactsRecipient>,
    /// Whether the process has been given a user message.
    message_given: bool,
    /// Whether the process has been given a command, which may have cleared its
    /// context.
    command_given: bool,
    /// The process's first message carried the facts and no `result` has
    /// followed. A later message can wait in CC behind a turn, whose `result`
    /// does not show that CC has read it.
    unconfirmed: bool,
}

impl FactsDelivery {
    pub(in crate::active_bridge) fn starting(due: Option<FactsRecipient>) -> Self {
        Self {
            due,
            ..Self::default()
        }
    }

    /// Records a user message to the process. Returns whether it was the first.
    fn give_message(&mut self, is_command: bool) -> bool {
        self.command_given |= is_command;
        !std::mem::replace(&mut self.message_given, true)
    }

    /// Records that the facts, composed for `recipient`, are on their way to CC.
    fn give_facts(&mut self, recipient: FactsRecipient, is_first: bool) {
        // If the session was replaced by a new one meanwhile, that one still lacks
        // the chat.
        if self.due == Some(recipient) {
            self.due = None;
        }
        self.unconfirmed = is_first && self.due.is_none();
    }

    /// A session that is new stays so until it has been given the facts.
    fn mark_due(&mut self, recipient: FactsRecipient) {
        if self.due != Some(FactsRecipient::NewSession) {
            self.due = Some(recipient);
        }
        self.unconfirmed = false;
    }
}

/// Whether a process that starts with `resume_session_id` needs the facts: also
/// if its session was given another list than the one in `handoff`, which is the
/// block for this conversation. Never without `handoff`.
pub(in crate::active_bridge) fn due_at_start(
    handoff: Option<&ContextHandoff>,
    conn: &Connection,
    conversation_id: i64,
    resume_session_id: Option<&str>,
) -> Option<FactsRecipient> {
    let handoff = handoff?;
    match resume_session_id {
        None => Some(FactsRecipient::NewSession),
        Some(_) if conversation::is_session_unbriefed(conn, conversation_id) => {
            Some(FactsRecipient::NewSession)
        }
        Some(resumed) => {
            let (informed, list) = conversation::get_facts_record(conn, conversation_id);
            let has_them =
                informed.as_deref() == Some(resumed) && list == Some(handoff.store.recorded_as());
            (!has_them).then_some(FactsRecipient::SessionWithHistory)
        }
    }
}

/// The facts block for one message. The facts stay due until
/// [`FactsBlock::written`].
pub(super) struct FactsBlock<'a> {
    bridge: &'a ActiveBridge,
    recipient: FactsRecipient,
    rendered: RenderedFacts,
    /// Why the list itself could not be shown, for the operator.
    problem: Option<String>,
}

impl FactsBlock<'_> {
    pub(super) fn text(&self) -> &str {
        &self.rendered.text
    }

    /// Records that a message with the block is on its way to CC. `is_first`:
    /// nothing was given to the process before it.
    pub(super) fn written(self, is_first: bool) -> WrittenFacts {
        self.bridge
            .facts_delivery()
            .give_facts(self.recipient, is_first);
        WrittenFacts {
            card: self.rendered.card,
            problem: self.problem,
        }
    }
}

/// A block that was sent and is not in the chat yet.
#[must_use]
pub(super) struct WrittenFacts {
    card: SystemMessageRender,
    problem: Option<String>,
}

impl ActiveBridge {
    fn facts_delivery(&self) -> std::sync::MutexGuard<'_, FactsDelivery> {
        self.facts_delivery
            .lock()
            .expect("facts_delivery lock poisoned")
    }

    /// Has the next message to CC carry the facts. Does nothing for an agent
    /// without `context_handoff`.
    pub(in crate::active_bridge) fn set_facts_due(&self, recipient: FactsRecipient) {
        if self.context_handoff.is_some() {
            self.facts_delivery().mark_due(recipient);
        }
    }

    /// Starts the record afresh for a process that replaces the bridge's old
    /// one. Facts that were due and never sent stay due.
    pub(in crate::active_bridge) fn restart_facts_delivery(&self, due: Option<FactsRecipient>) {
        let mut delivery = self.facts_delivery();
        *delivery = FactsDelivery::starting(delivery.due);
        if let Some(recipient) = due {
            delivery.mark_due(recipient);
        }
    }

    /// Records that the process has been given a user message, with the facts or
    /// without. Returns whether it was the first.
    pub(super) fn note_message_given(&self, is_command: bool) -> bool {
        self.facts_delivery().give_message(is_command)
    }

    /// Whether the process has been given a command.
    pub(in crate::active_bridge) fn was_given_command(&self) -> bool {
        self.facts_delivery().command_given
    }

    /// Whether the session started with nothing and still has to be given the
    /// facts.
    pub(in crate::active_bridge) fn is_session_unbriefed(&self) -> bool {
        self.facts_delivery().due == Some(FactsRecipient::NewSession)
    }

    /// The stored messages that CC has not been given. A `seq` is added under the
    /// database lock that its row is written under, so whoever has that lock finds
    /// both or neither.
    pub(super) fn not_given(&self) -> std::sync::MutexGuard<'_, HashSet<i64>> {
        self.not_given.lock().expect("not_given lock poisoned")
    }

    /// Records in the conversation's row that its session has the facts, if the
    /// process's first message carried them and they are not due again.
    pub(in crate::active_bridge) fn confirm_facts(&self, conn: &Connection) {
        if std::mem::take(&mut self.facts_delivery().unconfirmed) {
            let handoff = self
                .context_handoff
                .as_ref()
                .expect("BUG: facts were given without context_handoff");
            conversation::mark_facts_in_session(
                conn,
                self.conversation_id,
                &handoff.store.recorded_as(),
            );
        }
    }

    /// Where the conversation's list is, if it is in `store`.
    pub(super) fn list_place(&self, store: &FactsStore) -> ListPlace {
        ListPlace::new(store, &self.context_facts_dir, self.conversation_id)
    }

    /// The conversation's list as it is now, to be shown on `today`. Logs a list
    /// that cannot be used, with its path.
    pub(super) async fn find_facts(&self, handoff: &ContextHandoff, today: NaiveDate) -> FoundList {
        match self.load_facts(handoff).await {
            Ok(Some(facts)) => show_list(&facts, handoff.target_chars, today),
            Ok(None) => FoundList::Missing,
            Err(list) => FoundList::Unusable(list),
        }
    }

    /// The conversation's list as it is now; `None` if the agent's file does not
    /// exist. Logs a list that cannot be used, with its path.
    pub(super) async fn load_facts(
        &self,
        handoff: &ContextHandoff,
    ) -> Result<Option<Facts>, UnusableList> {
        let place = self.list_place(&handoff.store);
        let loaded = run_blocking(move || read_list(&place)).await;
        if let Err(list) = &loaded {
            let problem = self.list_problem(&handoff.store, list);
            warn!(
                conversation_id = self.conversation_id,
                app_slug = %self.app_slug,
                "the context facts cannot be used: {problem}"
            );
        }
        loaded
    }

    /// Why `list` cannot be used, for the operator, with its path on the host.
    fn list_problem(&self, store: &FactsStore, list: &UnusableList) -> String {
        let reason = match list {
            UnusableList::Malformed { faults, .. } => format!("it is malformed\n{faults}"),
            UnusableList::Unreadable(reason) => reason.clone(),
        };
        let host_path = self.list_place(store).host_path();
        format!("{}: {reason}", host_path.display())
    }

    /// The facts as they are now, for a prompt that asks the agent to update
    /// them. `None` without `context_handoff`.
    pub(crate) async fn facts_to_update(&self) -> Option<FactsToUpdate> {
        let handoff = self.context_handoff.as_ref()?;
        let list = self.find_facts(handoff, Local::now().date_naive()).await;
        Some(FactsToUpdate {
            handoff: handoff.clone(),
            list,
            nearly_full: is_context_nearly_full(self),
        })
    }

    /// The facts block, if the next message has to carry one. For a new session
    /// the end of the chat is in it.
    pub(super) async fn compose_due_facts(&self) -> Option<FactsBlock<'_>> {
        let recipient = self.facts_delivery().due?;
        let handoff = self
            .context_handoff
            .as_ref()
            .expect("BUG: facts are due without context_handoff");
        let store = &handoff.store;
        let list = self.find_facts(handoff, Local::now().date_naive()).await;
        let problem = match &list {
            FoundList::Unusable(list) => Some(self.list_problem(store, list)),
            FoundList::Facts { .. } | FoundList::Missing => None,
        };

        let wants_chat = recipient == FactsRecipient::NewSession && handoff.passes_chat_on();
        let (open, answered, reader) = {
            // One lock for all: a card answered meanwhile is in one of the lists, and
            // chat rows added from here on are left out.
            let conn = self.db.lock().await;
            (
                brenn_db::get_pending_tool_requests_for_conversation(&conn, self.conversation_id),
                brenn_db::get_undelivered_results(&conn, self.conversation_id),
                wants_chat.then(|| {
                    let not_given = self.not_given().clone();
                    ChatHistoryReader::new(
                        &conn,
                        self.conversation_id,
                        handoff,
                        not_given,
                        self.app_config().prefix_username,
                    )
                }),
            )
        };
        let chat = match reader {
            Some(mut reader) => {
                // The lock is free between pages.
                while {
                    let conn = self.db.lock().await;
                    reader.read_page(&conn)
                } {}
                reader.finish()
            }
            None => None,
        };
        if recipient == FactsRecipient::NewSession {
            info!(
                conversation_id = self.conversation_id,
                chat_history_chars = handoff.chat_history_chars,
                turns = chat.as_ref().map_or(0, |chat| chat.turns),
                since = chat.as_ref().map(|chat| chat.since.as_str()),
                not_given = self.not_given().len(),
                "context facts and chat composed for a new session"
            );
        }
        Some(FactsBlock {
            bridge: self,
            recipient,
            rendered: render_context_facts(
                recipient,
                store,
                &list,
                &open,
                &answered,
                chat.as_ref(),
            ),
            problem,
        })
    }

    /// Shows a block that was sent as a card in the chat, and alerts if the
    /// list in it could not be used.
    pub(super) async fn show_written_facts(&self, facts: WrittenFacts) {
        self.persist_and_broadcast_system_message(facts.card, None)
            .await;
        if let Some(problem) = facts.problem {
            self.alert_dispatcher.alert(
                AlertSeverity::Warning,
                "Context facts cannot be used".to_string(),
                problem,
            );
        }
    }
}

#[cfg(test)]
mod tests;
