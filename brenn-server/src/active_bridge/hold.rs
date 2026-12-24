//! Holding back messages for CC: from Brenn's own `/compact`, or from the agent's
//! request for a new session, until the last held message has been written. The
//! writing begins when the `/compact` has ended, or when the new session has
//! started or is called off, and can take several turns.
//!
//! From then on, messages that wait in a store (bus messages, ingress events,
//! repo-sync notices, answers to cards) stay closed off until the stores have
//! nothing left. CC is given one message of them per `result`, so that a due
//! stop finds none unanswered. Other messages are written at once.
//!
//! Without `context_handoff` nothing is ever held.

use std::collections::VecDeque;

use brenn_cc::error::TransportError;
use brenn_cc::protocol::CcOutgoing;
use brenn_cc::session::CcSession;
use brenn_render::system_message::{SystemMessageRender, render_messages_lost};
use brenn_ws_types::SystemMessageCategory;
use tokio::sync::oneshot;
use tracing::{debug, error, info};

use super::ActiveBridge;
use super::bridge_io::{Write, is_command};
use super::facts_delivery::WrittenFacts;

/// Whether messages for CC are held back, and those that are.
#[derive(Default)]
pub(in crate::active_bridge) enum Hold {
    #[default]
    Open,
    Holding(VecDeque<UserSend>),
    /// Only the look at the stores after a turn may write a message from a
    /// store. CC owes a `result`, at which Brenn looks, or Brenn is looking.
    StoresClosed,
    /// The bridge is torn down: nothing would release a message held now.
    Closed,
}

/// What a message means for the next request for a handoff, which follows only
/// something that Brenn's own prompting did not cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::active_bridge) enum Prompting {
    /// Brenn's request for a handoff. `at_turn_end`: it is sent at the end of a
    /// turn, before CC is marked idle.
    Request { at_turn_end: bool },
    /// Another prompt of Brenn's own, or a notice of commits made in the agent's
    /// own clone of a repo, which are usually its own.
    Other,
    /// Anything else.
    News,
}

impl Prompting {
    pub(super) fn of_card(category: SystemMessageCategory) -> Self {
        match category {
            SystemMessageCategory::CompactionIdlePrompt => Self::Request { at_turn_end: false },
            SystemMessageCategory::CompactionHardTrigger => Self::Request { at_turn_end: true },
            SystemMessageCategory::CompactionReminder | SystemMessageCategory::IdleHook => {
                Self::Other
            }
            SystemMessageCategory::MessagesReceived
            | SystemMessageCategory::EventDrain
            | SystemMessageCategory::CompactionUserRequest
            | SystemMessageCategory::UiError
            | SystemMessageCategory::DeviceSlugReminder
            | SystemMessageCategory::GrafError
            | SystemMessageCategory::CompactionFailed
            | SystemMessageCategory::DebugSnapshot
            | SystemMessageCategory::ContextFacts => Self::News,
        }
    }

    /// What two messages are that go to CC as one.
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::News, _) | (_, Self::News) => Self::News,
            (Self::Other, other) => other,
            (request, _) => request,
        }
    }

    /// Whether there is news once the message is written, `None` if that does not
    /// change. A request that joins a running turn does not start it, and that turn
    /// goes on after it.
    pub(super) fn leaves_news(self, joins_a_turn: bool) -> Option<bool> {
        match self {
            Self::Request { at_turn_end } => Some(joins_a_turn && !at_turn_end),
            Self::Other => None,
            Self::News => Some(true),
        }
    }
}

/// A user message on its way to CC.
#[derive(Clone)]
pub(in crate::active_bridge) struct UserSend {
    pub(super) msg: CcOutgoing,
    pub(super) cc_busy_reason: &'static str,
    pub(super) prompting: Prompting,
    /// The `seq` of each stored message in it. Once it is written, their rows can
    /// be given to a new session as history.
    pub(super) row_seqs: Vec<i64>,
}

/// What becomes of a message if CC may not have it now.
#[derive(Clone, Copy)]
pub(super) enum WhenHeld {
    /// It is kept in memory and written when the hold ends. The send succeeds.
    Queue,
    /// The send fails, also while only the stores are closed. For a sender whose
    /// message is in a store, which marks it delivered on success: the look at
    /// the stores finds it there.
    Refuse,
    /// The send fails, but not while only the stores are closed. For the look at
    /// the stores itself, and for a message that is meant only for the running
    /// session.
    RefuseHolding,
}

/// Leave to give CC messages from the bus or the ingress queue, with the lock
/// that serializes it. Whoever has it marks what it sent as delivered before
/// dropping this.
///
/// It does not keep a new hold from beginning, which refuses the send. The
/// message's card is then in the chat already, and appears there again with the
/// later delivery, as after any send that fails. CC gets the message once.
pub(crate) struct StoreDelivery<'a> {
    bridge: &'a ActiveBridge,
    when_held: WhenHeld,
    _delivering: tokio::sync::MutexGuard<'a, ()>,
}

impl StoreDelivery<'_> {
    /// [`ActiveBridge::send_system_message`] for a message that is in a store:
    /// `Ok` means that it has been flushed to CC's stdin. `brings_news`: whether
    /// anything in it can bring the next request for a handoff.
    pub(crate) async fn send(
        &self,
        rendered: SystemMessageRender,
        brings_news: bool,
    ) -> Result<(), String> {
        let prompting = if brings_news {
            Prompting::News
        } else {
            Prompting::Other
        };
        self.bridge
            .send_rendered(rendered, None, self.when_held, prompting)
            .await
    }
}

/// What a release of held messages gave CC.
enum Released {
    Nothing,
    /// One message, with the facts that went ahead of it.
    Message(Option<WrittenFacts>),
}

/// A message that was accepted.
#[must_use]
pub(super) enum Sent {
    /// It is in CC's stdin queue; the receiver resolves when it is flushed.
    Written(oneshot::Receiver<Result<(), TransportError>>),
    Held,
}

impl Hold {
    /// Returns the message if it may be written now.
    pub(super) fn admit(
        &mut self,
        send: UserSend,
        when_held: WhenHeld,
    ) -> Result<Option<UserSend>, String> {
        if self.refuses(when_held) {
            let reason = match self {
                Self::StoresClosed => "messages from a store wait for the end of CC's turn",
                _ => "messages to CC are being held",
            };
            return Err(reason.to_string());
        }
        let Self::Holding(held) = self else {
            return Ok(Some(send));
        };
        held.push_back(send);
        Ok(None)
    }

    pub(super) fn refuses(&self, when_held: WhenHeld) -> bool {
        match when_held {
            WhenHeld::Queue => false,
            WhenHeld::Refuse => matches!(self, Self::Holding(_) | Self::StoresClosed),
            WhenHeld::RefuseHolding => matches!(self, Self::Holding(_)),
        }
    }
}

impl ActiveBridge {
    /// The lock is never held across an `.await`. Tolerates poison because the
    /// watchdog's teardown runs after panics.
    pub(super) fn hold(&self) -> std::sync::MutexGuard<'_, Hold> {
        self.hold.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether messages for CC are held back, whoever sends them.
    pub(super) fn is_holding_messages(&self) -> bool {
        matches!(*self.hold(), Hold::Holding(_))
    }

    /// Leave to send from the bus or the ingress queue. `None` while the stores
    /// are closed: the message stays where it is, and the next look finds it.
    pub(crate) async fn begin_store_delivery(&self) -> Option<StoreDelivery<'_>> {
        self.store_delivery(WhenHeld::Refuse).await
    }

    /// [`ActiveBridge::begin_store_delivery`] for the look at the stores, which
    /// only a new hold refuses.
    pub(super) async fn begin_look_delivery(&self) -> Option<StoreDelivery<'_>> {
        self.store_delivery(WhenHeld::RefuseHolding).await
    }

    async fn store_delivery(&self, when_held: WhenHeld) -> Option<StoreDelivery<'_>> {
        // The lock before the question: a look that is under way has then ended.
        let delivering = self.bus_delivery.lock().await;
        if self.hold().refuses(when_held) {
            debug!(
                conversation_id = self.conversation_id,
                "stored messages wait: the stores are closed"
            );
            return None;
        }
        Some(StoreDelivery {
            bridge: self,
            when_held,
            _delivering: delivering,
        })
    }

    /// Whether a message from a store would be refused.
    #[cfg(test)]
    pub(super) fn are_stores_closed(&self) -> bool {
        self.hold().refuses(WhenHeld::Refuse)
    }

    /// Whether the end of this turn has to look at the stores.
    pub(super) fn is_look_due(&self) -> bool {
        matches!(*self.hold(), Hold::StoresClosed)
    }

    /// Ends what a hold left closed. The caller has both delivery locks and has
    /// found the stores empty under them. A new hold stays.
    pub(super) fn open_stores(&self) {
        {
            let mut hold = self.hold();
            if !matches!(*hold, Hold::StoresClosed) {
                return;
            }
            *hold = Hold::Open;
        }
        info!(
            conversation_id = self.conversation_id,
            "stores open again after a hold"
        );
    }

    fn log_stores_closed(&self) {
        info!(
            conversation_id = self.conversation_id,
            "hold ended; stores stay closed until they have nothing left"
        );
    }

    /// Holds back every user message from here on. One that is not held is
    /// already in CC's stdin queue.
    pub(super) fn hold_messages(&self) {
        let mut hold = self.hold();
        if matches!(*hold, Hold::Open | Hold::StoresClosed) {
            *hold = Hold::Holding(VecDeque::new());
        }
    }

    /// Gives CC the next held message, or ends the hold if there is none. The
    /// caller knows that no turn runs, except that CC may be about to begin one
    /// of its own (`turn_follows`). Without a message, CC is marked idle unless
    /// that is so.
    ///
    /// CC gets one message, so that one `result` answers it: consecutive held
    /// messages go as one, and a command goes alone. The hold ends with the last
    /// of them, for all but the stores. If any are left, the end of the turn has
    /// to call this again.
    ///
    /// Returns whether a message was written. If not, no `result` need come, and
    /// the caller has to look at the stores.
    ///
    /// On an error everything stays held. The session is then gone, and the
    /// bridge's teardown reports what was not written.
    pub(super) async fn release_held_messages(
        &self,
        session: tokio::sync::MutexGuard<'_, Option<CcSession>>,
        turn_follows: bool,
    ) -> Result<bool, String> {
        let released = match session.as_ref().filter(|s| s.is_alive()) {
            Some(session) => self.write_next_held(session, turn_follows).await?,
            None => return Err("CC session is not running".to_string()),
        };
        drop(session);
        match released {
            Released::Nothing => Ok(false),
            Released::Message(facts) => {
                if let Some(facts) = facts {
                    self.show_written_facts(facts).await;
                }
                Ok(true)
            }
        }
    }

    async fn write_next_held(
        &self,
        session: &CcSession,
        turn_follows: bool,
    ) -> Result<Released, String> {
        let (next, ended) = {
            let mut hold = self.hold();
            let next = match &*hold {
                Hold::Holding(held) => next_message(held),
                Hold::Open | Hold::StoresClosed | Hold::Closed => None,
            };
            let ended = next.is_none() && matches!(*hold, Hold::Holding(_));
            if ended {
                *hold = Hold::StoresClosed;
            }
            (next, ended)
        };
        if ended {
            self.log_stores_closed();
        }
        let Some((next, count)) = next else {
            if !turn_follows {
                self.mark_cc_idle();
            }
            return Ok(Released::Nothing);
        };
        let (_flushed, facts) = self
            .write_to_session(session, next, Write::Release { turn_follows })
            .await?;
        let mut left = 0;
        let mut ended = false;
        {
            let mut hold = self.hold();
            if let Hold::Holding(held) = &mut *hold {
                held.drain(..count);
                left = held.len();
                ended = left == 0;
                if ended {
                    *hold = Hold::StoresClosed;
                }
            }
        }
        info!(
            conversation_id = self.conversation_id,
            count, left, "held messages written to CC"
        );
        if ended {
            self.log_stores_closed();
        }
        Ok(Released::Message(facts))
    }

    /// Ends the hold for a bridge that is being torn down, and reports held
    /// messages as lost, in a card that stays in the chat.
    pub(super) async fn drop_held_messages(&self) {
        let dropped = match std::mem::replace(&mut *self.hold(), Hold::Closed) {
            Hold::Holding(held) => held.len(),
            Hold::Open | Hold::StoresClosed | Hold::Closed => 0,
        };
        if dropped == 0 {
            return;
        }
        error!(
            conversation_id = self.conversation_id,
            dropped, "session ended with messages held back; they did not reach CC"
        );
        self.persist_and_broadcast_system_message(render_messages_lost(dropped), None)
            .await;
    }
}

/// What CC is given next, and how many of the held messages that is.
fn next_message(held: &VecDeque<UserSend>) -> Option<(UserSend, usize)> {
    let mut next = held.front()?.clone();
    let mut count = 1;
    if !is_command(&next.msg) {
        for more in held.iter().skip(1).take_while(|m| !is_command(&m.msg)) {
            let (CcOutgoing::User { message }, CcOutgoing::User { message: added }) =
                (&mut next.msg, &more.msg)
            else {
                panic!("BUG: something other than a user message was held");
            };
            message.content.extend(added.content.iter().cloned());
            next.row_seqs.extend(&more.row_seqs);
            next.prompting = next.prompting.and(more.prompting);
            count += 1;
        }
    }
    Some((next, count))
}

#[cfg(test)]
pub(super) mod tests;
