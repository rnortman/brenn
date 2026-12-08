//! The attribute names a shell's furniture is stamped with.
//!
//! These are a runtime contract with every skin: a skin built against one
//! brenn dresses the banner and the toasts of a shell built against another by
//! these names, with no shell named in its selectors. The page half stamps
//! nothing else and holds no literal of its own for any of them.

/// The marker on the page's one connection banner. Every banner rule in a
/// shell's sheet and in brenn's skins selects on it, so a banner without it
/// renders undressed.
pub const BANNER: &str = "data-surface-banner";

/// The banner's styling hook carrying its state's name
/// ([`crate::banner_state_name`]).
pub const BANNER_STATE: &str = "data-banner-state";

/// The marker on the toast container.
pub const TOAST_CONTAINER: &str = "data-surface-toasts";

/// The marker on each rendered toast.
pub const TOAST: &str = "data-surface-toast";

/// The attribute a rendered toast carries its core-assigned id on, which a
/// click on the container is read back by.
pub const TOAST_ID: &str = "data-toast-id";

/// The attribute a rendered toast carries its severity on.
pub const TOAST_SEVERITY: &str = "data-toast-severity";

/// The attribute a rendered toast carries its raiser on.
pub const TOAST_SOURCE: &str = "data-toast-source";

/// The `<body>` attribute carrying the runtime theme axis.
pub const THEME: &str = "data-theme";

/// The page-root flag set, with an empty value, while a takeover-mode holder
/// is up. Selected by presence.
pub const TAKEOVER: &str = "data-takeover";

/// The flag set, with an empty value, while an overlay-mode holder is up: on
/// the page root, and on the holder's own section. Selected by presence.
pub const OVERLAY: &str = "data-overlay";

/// The attribute on a section naming the instance it holds.
pub const SECTION_INSTANCE: &str = "data-instance";
