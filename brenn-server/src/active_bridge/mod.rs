//! Active CC session bridge, shared across WebSocket connections.
//!
//! `ActiveBridge` wraps a live CC subprocess and broadcasts events to all
//! attached WS connections. `ActiveBridges` is the global registry.
//!
//! The CC event loop runs as a detached tokio task, independent of any WS
//! connection. The bridge stays alive until CC exits, regardless of how many
//! tabs are connected.

mod approval_dispatch;
mod blob_transfer;
mod brenn_tools;
mod bridge;
mod bridge_io;
mod bus_chat;
mod cc_event_loop;
mod cc_spawn_config;
mod compaction;
mod facts_delivery;
mod handoff;
mod hold;
mod idle_hooks;
mod impetus_pool;
mod lifecycle;
mod lifetime;
mod limit;
mod mcp_constants;
mod permission_sync;
mod profile_swap;
mod registry;
mod reload_retire;
mod supersede;
#[cfg(any(test, feature = "testutils"))]
pub mod test_fixtures;
#[cfg(any(test, feature = "testutils"))]
pub use test_fixtures::{RecordedSession, test_bridge_for_reload, test_bridge_receiving_bus};
#[cfg(test)]
pub mod test_support;
mod tool_card;
pub mod tool_socket;
mod tool_summary;
mod user_send;
mod watchdog;

pub(in crate::active_bridge) use brenn_tools::handle_brenn_tools;
pub(crate) use brenn_tools::render_pending_tool_request;
pub(crate) use brenn_tools::{ToolOutcome, execute_admitted};
pub use bridge::ActiveBridge;
pub(crate) use mcp_constants::MCP_BRENN_PREFIX;
// SpawnContext is not needed in tests because spawn_new is never called directly in tests
// (inject_for_test is used instead). The cfg(not(test)) gate keeps test builds clean.
#[cfg(not(test))]
pub use bridge::SpawnContext;
pub(crate) use cc_event_loop::drain::deliver_conversation_backlog;
pub use cc_spawn_config::{render_virtual_tools, virtual_tools, write_virtual_tools_file};
pub(in crate::active_bridge) use compaction::CompactionPhase;
pub use profile_swap::SwapHostSeed;
pub use registry::ActiveBridges;
pub use reload_retire::RetireOutcome;
pub(crate) use tool_summary::{FamilyCard, emit_family_card, mark_tool_handled};
pub(in crate::active_bridge) use tool_summary::{
    PendingToolUse, emit_prerendered_summary, emit_tool_result_summaries,
};
#[cfg(test)]
pub(crate) use user_send::NOT_DELIVERED;
pub(crate) use user_send::{AcceptedSend, Interstitial, SendOrigin, accept_user_send};
pub use watchdog::spawn_watchdog;
