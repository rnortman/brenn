use std::path::{Component, Path, PathBuf};

/// An agent's `context_handoff` block as authored.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ContextHandoffRaw {
    /// The agent's own facts file, relative to its working directory or to
    /// `mount`. `None`: Brenn keeps the list.
    pub file: Option<PathBuf>,
    /// Repo slug of the mount that `file` is in.
    pub mount: Option<String>,
    /// Defaults to [`ContextHandoff::DEFAULT_TARGET_TOKENS`].
    pub target_tokens: Option<usize>,
    /// Defaults to [`ContextHandoff::DEFAULT_CHAT_HISTORY_TOKENS`].
    pub chat_history_tokens: Option<usize>,
}

/// How an agent's context facts are kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextHandoff {
    /// The size the agent is asked to keep its list under. Reported, never
    /// enforced.
    pub target_tokens: usize,
    /// About how much of the end of the chat a new session is given. 0: none.
    pub chat_history_tokens: usize,
    pub store: FactsStore,
}

impl ContextHandoff {
    /// `target_tokens` for a block that states none.
    pub const DEFAULT_TARGET_TOKENS: usize = 8000;

    /// `chat_history_tokens` for a block that states none.
    pub const DEFAULT_CHAT_HISTORY_TOKENS: usize = 8000;

    /// The defaults with the list in `store`.
    pub fn with_defaults(store: FactsStore) -> Self {
        Self {
            target_tokens: Self::DEFAULT_TARGET_TOKENS,
            chat_history_tokens: Self::DEFAULT_CHAT_HISTORY_TOKENS,
            store,
        }
    }

    /// Whether a new session is given any of the chat.
    pub fn passes_chat_on(&self) -> bool {
        self.chat_history_tokens > 0
    }

    /// The part of the chat that a new session is given, for what the old one is
    /// told: a noun phrase. `None` if it is given none.
    pub fn chat_passed_on(&self) -> Option<String> {
        self.passes_chat_on().then(|| {
            format!(
                "the end of this chat (up to about {} tokens of it, without tool calls)",
                self.chat_history_tokens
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
    /// A file the agent edits itself, shared by all of its conversations.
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
     to mention it again. Let other items become shorter and vaguer as they get old. If the list \
     is over its target, bring it under: shorten the oldest items first, and only then delete, \
     starting with what the user is least likely to mention.";

/// How to read an item of the list, for the agent.
pub const ITEM_FORMAT: &str = "Each item: ID, date last written or confirmed (YYYYMMDD), optional \
     expiry date (good through that day, then review), text. A line starting with a space \
     continues the item above.";

impl FactsStore {
    /// How the agent edits its list, for what the agent is told: a phrase that
    /// follows "update them" or the like.
    pub fn edit_means(&self) -> String {
        match self {
            Self::Brenn => "with the ContextFacts tool".to_string(),
            Self::AgentFile { agent_path, .. } => format!(
                "in the file {}, with `graf_facts_apply` or `graf facts apply`, or directly if \
                 you do not have graf",
                agent_path.display()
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
