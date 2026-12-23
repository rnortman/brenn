//! Giving a CC session the conversation's context facts: when they are due, and
//! the block that carries them ahead of the next message.

use brenn_db::conversation;
use brenn_lib::config::{ContextHandoff, FactsStore};
use brenn_obs::alerting::AlertSeverity;
use brenn_render::context_facts::{FactsRecipient, FactsToUpdate, FoundList, render_context_facts};
use brenn_render::system_message::SystemMessageRender;
use chrono::{Local, NaiveDate};
use rusqlite::Connection;
use tracing::warn;

use super::ActiveBridge;
use super::compaction::is_context_nearly_full;
use crate::context_facts::{find_list, kept_file, run_blocking};

/// Whether the current CC session has the facts.
#[derive(Debug, Default)]
pub(in crate::active_bridge) struct FactsDelivery {
    /// Set while the next message to CC has to carry the facts.
    due: Option<FactsRecipient>,
    /// Whether the process has been given a user message.
    message_given: bool,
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
    fn give_message(&mut self) -> bool {
        !std::mem::replace(&mut self.message_given, true)
    }

    /// A session that is new stays so until it has been given the facts.
    fn mark_due(&mut self, recipient: FactsRecipient) {
        if self.due != Some(FactsRecipient::NewSession) {
            self.due = Some(recipient);
        }
        self.unconfirmed = false;
    }
}

/// Whether a process that starts with `resume_session_id` needs the facts.
/// Never without `handoff`.
pub(in crate::active_bridge) fn due_at_start(
    handoff: Option<&ContextHandoff>,
    conn: &Connection,
    conversation_id: i64,
    resume_session_id: Option<&str>,
) -> Option<FactsRecipient> {
    handoff?;
    match resume_session_id {
        None => Some(FactsRecipient::NewSession),
        Some(resumed) => {
            let informed = conversation::get_facts_session_id(conn, conversation_id);
            (informed.as_deref() != Some(resumed)).then_some(FactsRecipient::SessionWithHistory)
        }
    }
}

/// The facts block for one message. If it is dropped before
/// [`FactsBlock::written`], the facts are due again.
pub(super) struct FactsBlock<'a> {
    due: TakenDue<'a>,
    render: SystemMessageRender,
    /// Why the list itself could not be shown, for the operator.
    problem: Option<String>,
}

struct TakenDue<'a> {
    bridge: &'a ActiveBridge,
    recipient: FactsRecipient,
    written: bool,
}

impl Drop for TakenDue<'_> {
    fn drop(&mut self) {
        if !self.written {
            self.bridge.set_facts_due(self.recipient);
        }
    }
}

impl FactsBlock<'_> {
    pub(super) fn text(&self) -> &str {
        &self.render.text
    }

    /// Records that a message with the block is on its way to CC. `is_first`:
    /// nothing was given to the process before it.
    pub(super) fn written(mut self, is_first: bool) -> WrittenFacts {
        self.due.written = true;
        self.due.bridge.facts_delivery().unconfirmed = is_first;
        WrittenFacts {
            render: self.render,
            problem: self.problem,
        }
    }
}

/// A block that was sent and is not in the chat yet.
#[must_use]
pub(super) struct WrittenFacts {
    render: SystemMessageRender,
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
    pub(super) fn note_message_given(&self) -> bool {
        self.facts_delivery().give_message()
    }

    /// Records in the conversation's row that its session has the facts, if the
    /// process's first message carried them and they are not due again.
    pub(in crate::active_bridge) fn confirm_facts(&self, conn: &Connection) {
        if std::mem::take(&mut self.facts_delivery().unconfirmed) {
            conversation::mark_facts_in_session(conn, self.conversation_id);
        }
    }

    /// The conversation's list as it is now, to be shown on `today`. Logs a list
    /// that cannot be used, with its path.
    pub(super) async fn find_facts(&self, handoff: &ContextHandoff, today: NaiveDate) -> FoundList {
        let list = {
            let handoff = handoff.clone();
            let kept = kept_file(&self.context_facts_dir, self.conversation_id);
            run_blocking(move || find_list(&handoff, &kept, today)).await
        };
        if let Some(problem) = self.list_problem(&handoff.store, &list) {
            warn!(
                conversation_id = self.conversation_id,
                app_slug = %self.app_slug,
                "the context facts cannot be used: {problem}"
            );
        }
        list
    }

    /// Why `list` cannot be used, for the operator, with its path on the host.
    fn list_problem(&self, store: &FactsStore, list: &FoundList) -> Option<String> {
        let reason = match list {
            FoundList::Facts { .. } | FoundList::Missing => return None,
            FoundList::Malformed { faults, .. } => format!("it is malformed\n{faults}"),
            FoundList::Unreadable(reason) => reason.clone(),
        };
        let host_path = match store {
            FactsStore::Brenn => kept_file(&self.context_facts_dir, self.conversation_id),
            FactsStore::AgentFile {
                host_root,
                relative,
                ..
            } => host_root.join(relative),
        };
        Some(format!("{}: {reason}", host_path.display()))
    }

    /// The facts as they are now, for a prompt that asks the agent to update
    /// them. `None` without `context_handoff`.
    pub(crate) async fn facts_to_update(&self) -> Option<FactsToUpdate> {
        let handoff = self.context_handoff.as_ref()?;
        let list = self.find_facts(handoff, Local::now().date_naive()).await;
        Some(FactsToUpdate {
            store: handoff.store.clone(),
            list,
            nearly_full: is_context_nearly_full(self),
            // Looked up after the list, so that a turn which began meanwhile counts.
            mid_turn: !self.is_cc_idle(),
        })
    }

    /// The facts block, if the next message has to carry one.
    pub(super) async fn take_due_facts(&self) -> Option<FactsBlock<'_>> {
        let recipient = self.facts_delivery().due.take()?;
        let due = TakenDue {
            bridge: self,
            recipient,
            written: false,
        };
        let handoff = self
            .context_handoff
            .as_ref()
            .expect("BUG: facts are due without context_handoff");
        let store = &handoff.store;
        let list = self.find_facts(handoff, Local::now().date_naive()).await;
        let problem = self.list_problem(store, &list);

        let (open, answered) = {
            // One lock for both, so a card answered meanwhile is in one of them.
            let conn = self.db.lock().await;
            (
                brenn_db::get_pending_tool_requests_for_conversation(&conn, self.conversation_id),
                brenn_db::get_undelivered_results(&conn, self.conversation_id),
            )
        };
        Some(FactsBlock {
            due,
            render: render_context_facts(recipient, store, &list, &open, &answered),
            problem,
        })
    }

    /// Shows a block that was sent as a card in the chat, and alerts if the
    /// list in it could not be used.
    pub(super) async fn show_written_facts(&self, facts: WrittenFacts) {
        self.persist_and_broadcast_system_message(facts.render, None)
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
