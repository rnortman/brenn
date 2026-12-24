/// The `context_facts` section: when Brenn commits the lists of context facts that
/// no agent can commit, and where it pushes those it keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextFactsConfig {
    /// Git remote for the history of the lists Brenn keeps. `None`: it stays on the host.
    pub remote: Option<String>,
    /// Commit once no list in the same repository has been edited for this many
    /// seconds. At least 1.
    pub commit_idle_secs: u32,
    /// Commit at the latest this many seconds after an edit. At least 1.
    pub commit_max_secs: u32,
}

impl Default for ContextFactsConfig {
    fn default() -> Self {
        Self {
            remote: None,
            commit_idle_secs: 600,
            commit_max_secs: 3600,
        }
    }
}
