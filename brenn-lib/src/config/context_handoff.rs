use std::path::{Component, Path, PathBuf};

/// An agent's `context_handoff` block as authored.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ContextHandoffRaw {
    /// The file with the agent's facts, relative to its working directory or to
    /// `mount`, which can contain [`CONVERSATION_PLACEHOLDER`]. `None`: Brenn
    /// keeps the list.
    pub file: Option<PathBuf>,
    /// Repo slug of the mount that `file` is in.
    pub mount: Option<String>,
    /// Defaults to [`ContextHandoff::DEFAULT_TARGET_CHARS`].
    pub target_chars: Option<usize>,
    /// Defaults to [`ContextHandoff::DEFAULT_CHAT_HISTORY_CHARS`].
    pub chat_history_chars: Option<usize>,
    /// Defaults to [`ContextHandoff::DEFAULT_BUS_MESSAGE_CHARS`].
    pub bus_message_chars: Option<usize>,
}

/// Stands for the conversation's id in the path of an agent's facts file.
pub const CONVERSATION_PLACEHOLDER: &str = "{conversation}";

/// How an agent's context facts are kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextHandoff {
    /// The size, in characters, the agent is asked to keep its list under.
    /// Reported, never enforced.
    pub target_chars: usize,
    /// Most characters of the end of the chat that a new session is given. 0:
    /// none.
    pub chat_history_chars: usize,
    /// Most characters shown of one bus message in that chat. At least 1.
    pub bus_message_chars: usize,
    pub store: FactsStore,
}

impl ContextHandoff {
    /// `target_chars` for a block that states none.
    pub const DEFAULT_TARGET_CHARS: usize = 25000;

    /// `chat_history_chars` for a block that states none.
    pub const DEFAULT_CHAT_HISTORY_CHARS: usize = 25000;

    /// `bus_message_chars` for a block that states none.
    pub const DEFAULT_BUS_MESSAGE_CHARS: usize = 2000;

    /// The defaults with the list in `store`.
    pub fn with_defaults(store: FactsStore) -> Self {
        Self {
            target_chars: Self::DEFAULT_TARGET_CHARS,
            chat_history_chars: Self::DEFAULT_CHAT_HISTORY_CHARS,
            bus_message_chars: Self::DEFAULT_BUS_MESSAGE_CHARS,
            store,
        }
    }

    /// The block for one conversation: its id in place of every
    /// [`CONVERSATION_PLACEHOLDER`] in the path of the list.
    pub fn for_conversation(&self, conversation_id: i64) -> Self {
        let mut handoff = self.clone();
        if let FactsStore::AgentFile {
            relative,
            agent_path,
            ..
        } = &mut handoff.store
        {
            let filled = PathBuf::from(
                relative
                    .to_str()
                    .expect("BUG: a facts file path from the config is not UTF-8")
                    .replace(CONVERSATION_PLACEHOLDER, &conversation_id.to_string()),
            );
            // Only the operator's `file` has placeholders, not the directory it
            // is beneath.
            let visible_root = agent_path
                .ancestors()
                .nth(relative.components().count())
                .expect("BUG: a facts file's agent path does not end in its relative path");
            *agent_path = visible_root.join(&filled);
            *relative = filled;
        }
        handoff
    }

    /// Whether a new session is given any of the chat.
    pub fn passes_chat_on(&self) -> bool {
        self.chat_history_chars > 0
    }

    /// The part of the chat that a new session is given, for what the old one is
    /// told: a noun phrase. `None` if it is given none.
    pub fn chat_passed_on(&self) -> Option<String> {
        self.passes_chat_on().then(|| {
            format!(
                "the end of this chat with your bus messages, but no other tool calls (up to {} \
                 characters, at most {} of each bus message)",
                self.chat_history_chars, self.bus_message_chars
            )
        })
    }

    /// All that a new session is given, for what the old one is told: a noun
    /// phrase that ends in "your context facts".
    pub fn passed_on(&self) -> String {
        match self.chat_passed_on() {
            Some(chat) => format!("{chat} and your context facts"),
            None => "your context facts".to_string(),
        }
    }

    /// [`CHAT_IS_NOT_FOR_FACTS`] with a space in front, to follow a sentence.
    /// Empty if no chat is passed on.
    pub fn on_chat(&self) -> String {
        if self.passes_chat_on() {
            format!(" {CHAT_IS_NOT_FOR_FACTS}")
        } else {
            String::new()
        }
    }
}

/// Where an agent's context facts are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FactsStore {
    /// One file per conversation, kept by Brenn. The agent is given no path.
    Brenn,
    /// A file in the agent's working directory or in one of its mounts. All of its
    /// conversations share it, unless `relative` contains
    /// [`CONVERSATION_PLACEHOLDER`].
    AgentFile {
        /// Host path of the mount or working directory the file is beneath.
        host_root: PathBuf,
        /// The file, relative to `host_root`. Only plain names.
        relative: PathBuf,
        /// The file as the agent sees it.
        agent_path: PathBuf,
        /// Whether the file is in a mount the agent can only read, so that Brenn
        /// commits it.
        read_only: bool,
    },
}

/// What an agent's facts have to cover before a new session starts from them, as
/// the object of "include".
pub const FACTS_TO_INCLUDE: &str = "what you and the user are in the middle of, and anything the \
     user may mention without explaining";

/// What an agent whose chat is passed on puts into its facts all the same, as
/// sentences for the agent.
pub const CHAT_IS_NOT_FOR_FACTS: &str = "Rely on the chat that Brenn passes on only for what was \
     just being talked about. Do not copy it into the facts, but record there, in a line or two \
     each, everything important, however recent, and what matters in the rest of a longer bus \
     message.";

/// How an agent's list stays small, as sentences for the agent.
pub const HOW_FACTS_AGE: &str = "Shorten a finished matter to one short line, and delete it only when the user is unlikely \
     to mention it again. Let other items become shorter and vaguer the longer they go unused. \
     If the list is over its target, bring it under, starting with the items that have gone \
     unused longest, above all for more than a month: shorten them first, and only then \
     delete, from among them, what the user is least likely to mention.";

/// How to read an item of the list, for the agent.
pub const ITEM_FORMAT: &str = "Each item: ID, last-used date (YYYYMMDD), optional expiry date \
     (good through that day, then review), text. A line starting with a space continues the \
     item above.";

/// How every agent edits its list: a phrase that follows "update them" or the
/// like.
pub const EDIT_MEANS: &str = "with the ContextFacts tool";

/// How every agent reads its list: an instruction that "first" can follow.
pub const READ_MEANS: &str = "call ContextFacts without `ops`";

/// Has the agent mark the items it used, as a sentence for the agent.
pub const MARK_USED: &str = "Mark every item you relied on in this session as used, with one \
     ContextFacts edit: `! ID...`.";

impl FactsStore {
    /// The list as a conversation's row records it: `brenn` for a list that Brenn
    /// keeps, else the path the agent is given and the file on the host. The
    /// agent's path alone can stay the same when the directory behind it changes.
    pub fn recorded_as(&self) -> String {
        match self {
            Self::Brenn => "brenn".to_string(),
            Self::AgentFile {
                host_root,
                relative,
                agent_path,
                read_only: _,
            } => format!(
                "{} at {}",
                agent_path.display(),
                host_root.join(relative).display()
            ),
        }
    }

    /// Whether the list is a fenced block in a markdown file. Only the file's
    /// extension decides.
    pub fn is_markdown(&self) -> bool {
        match self {
            Self::Brenn => false,
            Self::AgentFile { relative, .. } => relative.extension().is_some_and(|extension| {
                extension.eq_ignore_ascii_case("md") || extension.eq_ignore_ascii_case("markdown")
            }),
        }
    }
}

/// Whether `path` consists only of names, so that it cannot leave the
/// directory it is joined to.
pub(super) fn is_plain_relative(path: &Path) -> bool {
    let mut components = path.components().peekable();
    components.peek().is_some() && components.all(|part| matches!(part, Component::Normal(_)))
}

/// Whether each conversation has a file of its own at `path`.
pub(super) fn has_conversation_placeholder(path: &Path) -> bool {
    path.to_string_lossy().contains(CONVERSATION_PLACEHOLDER)
}

/// Whether `path` has a brace outside of [`CONVERSATION_PLACEHOLDER`].
pub(super) fn has_stray_brace(path: &Path) -> bool {
    path.to_string_lossy()
        .split(CONVERSATION_PLACEHOLDER)
        .any(|part| part.contains(['{', '}']))
}

#[cfg(test)]
mod tests {
    use super::MARK_USED;

    #[test]
    fn the_edit_that_marks_items_is_in_grafs_syntax() {
        let edit = MARK_USED.split('`').nth(1).expect("an edit in backticks");
        assert!(
            graf_facts::EDIT_SYNTAX
                .lines()
                .any(|line| line.starts_with(&format!("{edit} ")))
        );
    }
}
