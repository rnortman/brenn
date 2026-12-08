//! The in-tree default chrome component (`brenn-chrome`).
//!
//! Chrome is an ordinary page-hosted component: the router kernel activates it
//! like any other, and it learns everything it renders from port messages — the
//! layout channel and the five reserved `local:brenn/*` control planes. It is
//! the one instance holding `page-dom`, so it may reparent other components'
//! wrappers into its layout sections.
//!
//! It is a shell built on the shell kit, on the same terms as any other: the
//! banner, the toasts, the theme, the roster, the takeover arbitration and the
//! activation sequence are the kit's (`brenn-shell-kit` and its page half).
//! What is chrome's own is its layout vocabulary — the layout document, its
//! four grids, the default and takeover layouts — DOM-free in [`logic`] and
//! [`layout`], and applied to the page by the glue.

/// The help sidecar's generator. Host-only: it depends on the contract and
/// schema crates, which are not available in the wasm32 build.
#[cfg(not(target_arch = "wasm32"))]
pub mod help;

/// The layout document chrome folds, and its validator.
pub mod layout;

/// Chrome's layout against the kit's roster and holder, and its port routing.
pub mod logic;

/// Port names and types from this component's specification.
pub mod spec;

#[cfg(target_arch = "wasm32")]
mod component;

/// The styling seam between the markers chrome and the kit stamp and the
/// stylesheets that select on them. Host-only, and tests alone.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod css_parity;
