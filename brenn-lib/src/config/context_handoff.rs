use std::path::{Component, Path, PathBuf};

/// An agent's `context_handoff` block as authored.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ContextHandoffRaw {
    /// The agent's own facts file, relative to its working directory or to
    /// `mount`, which can contain [`CONVERSATION_PLACEHOLDER`]. `None`: Brenn
    /// keeps the list.
    pub file: Option<PathBuf>,
    /// Repo slug of the mount that `file` is in.
    pub mount: Option<String>,
    /// Defaults to [`ContextHandoff::DEFAULT_TARGET_CHARS`].
    pub target_chars: Option<usize>,
    /// Defaults to [`ContextHandoff::DEFAULT_CHAT_HISTORY_CHARS`].
    pub chat_history_chars: Option<usize>,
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
    pub store: FactsStore,
}

impl ContextHandoff {
    /// `target_chars` for a block that states none.
    pub const DEFAULT_TARGET_CHARS: usize = 25000;

    /// `chat_history_chars` for a block that states none.
    pub const DEFAULT_CHAT_HISTORY_CHARS: usize = 25000;

    /// The defaults with the list in `store`.
    pub fn with_defaults(store: FactsStore) -> Self {
        Self {
            target_chars: Self::DEFAULT_TARGET_CHARS,
            chat_history_chars: Self::DEFAULT_CHAT_HISTORY_CHARS,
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
                "the end of this chat (up to {} characters of it, without tool calls)",
                self.chat_history_chars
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
    /// A file the agent edits itself. All of its conversations share it, unless
    /// `relative` contains [`CONVERSATION_PLACEHOLDER`].
    AgentFile {
        /// Host path of the mount or working directory the file is beneath.
        host_root: PathBuf,
        /// The file, relative to `host_root`. Only plain names.
        relative: PathBuf,
        /// The file as the agent sees it.
        agent_path: PathBuf,
    },
}

/// What an agent's facts have to cover before a new session starts from them, as
/// the object of "include".
pub const FACTS_TO_INCLUDE: &str = "what you and the user are in the middle of, and anything the \
     user may mention without explaining";

/// What an agent whose chat is passed on need not put into its facts, as
/// sentences for the agent.
pub const CHAT_IS_NOT_FOR_FACTS: &str = "Do not transcribe recent chat into the facts; Brenn \
     passes the end of it on. Still record, in a line or two each, the matters that should \
     outlast it.";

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

/// A list with two items as it is written in a file, for an agent whose list has
/// none yet. `YYYYMMDD` and `TEXT` are placeholders.
pub const LIST_EXAMPLE: &str = "// facts v1. Next ID: 3\n1 YYYYMMDD TEXT\n2 YYYYMMDD TEXT";

/// The graf edit that adds an item, for an agent whose list has none yet. `TEXT`
/// is a placeholder.
pub const ADD_EDIT: &str = "+ TEXT";

/// The graf edit that marks items as used today. `ID` is a placeholder.
const MARK_EDIT: &str = "! ID...";

impl FactsStore {
    /// How the agent edits its list, for what the agent is told: a phrase that
    /// follows "update them" or the like.
    pub fn edit_means(&self) -> String {
        match self {
            Self::Brenn => "with the ContextFacts tool".to_string(),
            Self::AgentFile {
                relative,
                agent_path,
                ..
            } => {
                let place = if has_conversation_placeholder(relative) {
                    "in this conversation's own facts file, whose path you were last given with \
                     the facts"
                        .to_string()
                } else {
                    format!("in the file {}", agent_path.display())
                };
                format!(
                    "{place}, with `graf_facts_apply` or `graf facts apply`, or directly if you \
                     do not have graf"
                )
            }
        }
    }

    /// Has the agent mark the items it used, as a sentence for the agent. One
    /// that edits its file by hand must not take the edit for a line of the list.
    pub fn mark_used(&self) -> String {
        match self {
            Self::Brenn => format!(
                "Mark every item you relied on in this session as used, with one ContextFacts \
                 edit: `{MARK_EDIT}`."
            ),
            Self::AgentFile { .. } => format!(
                "With graf, mark every item you relied on in this session as used, by the edit \
                 `{MARK_EDIT}`."
            ),
        }
    }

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
            } => format!(
                "{} at {}",
                agent_path.display(),
                host_root.join(relative).display()
            ),
        }
    }

    /// How the agent reads its list, for what the agent is told: an instruction
    /// that "first" can follow.
    pub fn read_means(&self) -> &'static str {
        match self {
            Self::Brenn => "call ContextFacts without `ops`",
            Self::AgentFile { .. } => "read the file",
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
    use graf_facts::Facts;
    use graf_facts::markdown::Document;

    use super::{ADD_EDIT, LIST_EXAMPLE, MARK_EDIT};

    #[test]
    fn the_example_is_a_valid_list() {
        let list = LIST_EXAMPLE.replace("YYYYMMDD", "20261223");
        let bare = Facts::parse(&list).expect("a valid bare list");
        let text = format!("# Notes\n\n```facts\n{list}\n```\n");
        let (_, in_block) = Document::new(&text)
            .choose(None)
            .expect("a valid list in a block");
        for facts in [bare, in_block] {
            let items: Vec<(u32, &str)> = facts
                .items()
                .iter()
                .map(|item| (item.id, item.text.as_str()))
                .collect();
            assert_eq!(items, [(1, "TEXT"), (2, "TEXT")]);
            assert_eq!(facts.next_id(), 3);
        }
    }

    #[test]
    fn the_edit_that_adds_an_item_is_the_first_in_grafs_syntax() {
        assert!(graf_facts::EDIT_SYNTAX.starts_with(&format!("{ADD_EDIT} ")));
    }

    #[test]
    fn the_edit_that_marks_items_is_in_grafs_syntax() {
        let line = format!("{MARK_EDIT} ");
        assert!(
            graf_facts::EDIT_SYNTAX
                .lines()
                .any(|edit| edit.starts_with(&line))
        );
    }
}
