//! The processor scaffold goldens, compiled.
//!
//! The dom half compiles on the host (`scaffold_goldens_compile.rs`); this half
//! names the guest SDK, which builds for wasm32 alone, so it is reached through
//! a transition instead. Both exist for the same reason: every other gate on a
//! golden is a byte comparison, which says the emitter is stable and nothing
//! about whether what it emits is Rust the toolchain accepts.
//!
//! The uninhabited-inbound shape is the one that needs it most — no in-tree
//! processor has zero inbound ports, so nothing else ever compiles a `name`
//! that is `match self {}` or a `from_name` that returns `None` outright.

#[path = "corpus/scaffold/processor-full.rs"]
mod processor_full;

#[path = "corpus/scaffold/no-inbound.rs"]
mod no_inbound;

#[path = "corpus/scaffold/no-outbound.rs"]
mod no_outbound;
