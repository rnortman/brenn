//! Component contract v1 — the kernel ↔ component seam.
//!
//! These names and shapes never cross the WS wire; they are the contract between
//! the surface kernel and the component instances it hosts, plus the
//! `window`-event seam between the kernel and the TS bootstrap. They live in
//! their own crate because they are the seam: contract surface as load-bearing
//! as the wire frames, which both the kernel and every component crate compile
//! against, and which out-of-tree component authors depend on directly. The wire
//! frames themselves are `brenn-surface-schema`; this crate depends on it for the
//! types the seam's details carry as JSON strings, never the other way round.
//!
//! Envelopes cross the kernel↔component boundary as JSON **strings**, so the
//! boundary stays serialization-clean across independently-built components. All
//! rendered text reaches the DOM as `textContent`, never `innerHTML`.
//!
//! # The doctrine lives in `brenn-activation`
//!
//! The invariant ("there is one component model; hosting eligibility is an
//! import profile"), the delivery doctrine (the port is a view not a pipe,
//! attach is a delivery point, `dropped` is a counter, err consumes, attaches
//! are legitimately everything-is-new, coalescing, one instant per activation),
//! the mount guarantee, the deferred-chain re-arm rule, the activation-scoped
//! linear memory rule and the exhaustive list of host-specific behaviours are
//! all `brenn-activation`'s crate docs. They are written there because both
//! hosts compile against that crate and neither this file nor the wasmtime
//! host's is read by the other host's author as an obligation. What is written
//! *here* is the surface seam: the sync port class, the mount port, the DOM
//! vocabulary, and the `window`-event seam between the kernel and the TS
//! bootstrap.
//!
//! Two of those rules bear directly on what a component may assume on this host,
//! and are named again here for the author reading only this file:
//!
//! - **Every mount gets exactly one activation.** On this host a `dom`-granted
//!   instance gets it as a sync-call activation on [`MOUNT_SYNC_PORT`] (below);
//!   a headless one gets the ordinary async shape. Both settle the same debt,
//!   both happen once per mount, and a re-registration is a new mount.
//! - **Linear memory is activation-scoped.** A component must not carry state in
//!   a `thread_local!` or a static from one activation to the next; state is
//!   published on a retained `io` port and read back from its context window.
//!   The page's loader mints an instance inside the activation entry and drops
//!   it when the entry returns, and `brenn-page-harness` instantiates per
//!   activation, so a kind that relies on memory surviving fails its own suite.
//!
//! Typed gaps (`EpochChanged`, `BeyondRetained`) survive only at the
//! websocket/resume layer, where the kernel handles them by re-resuming; the
//! component observes at most a first-window-after-resubscription. `GapReason`
//! is not part of the component seam.
//!
//! **Nothing a component sends stands outside the activation boundary.** A
//! browser event handler — click, input — causes an activation rather than
//! publishing beside one: it asks for a **sync-call activation** ([the sync port
//! class](#the-sync-port-class) below), which is assembled and run inside the
//! handler's own `dispatchEvent`. There is exactly one publish path for a
//! component, the in-flight activation's buffer, and the only other publisher on
//! the page is the kernel itself.
//!
//! # The sync port class
//!
//! A **sync port** carries one live request into one activation and carries a
//! reply back out of it. That is the whole class: a sync-call activation is the
//! ordinary activation shape plus a return obligation, which is why a component
//! reads its request through the same window API as everything else.
//!
//! The facility itself is `brenn-activation`'s — the shape, the request
//! envelope, the answer vocabulary — and is not this host's to define. What is
//! written here is what is the page's: the gesture cause, the mount cause, and
//! the door they run through.
//!
//! - **One live request, no history.** A sync port has no queue, no retention and
//!   no position. Its window is exactly the one minted request (`new_from == 0`,
//!   `dropped == 0`), and it appears in `ports` only on the activation it caused.
//!   None of the gap/replay/`dropped` vocabulary above applies to it — there is no
//!   stream to have a view onto.
//! - **The rest of the activation is ordinary.** Every bound input port windows as
//!   usual, the deferred windows ride along, `now` is set, publishes buffer and
//!   flush iff the entry returns ok. A sync activation consumes queued input like
//!   any other, so no async activation follows it for input it already drained.
//! - **Three callers.** Two are the kernel's own: the gesture listeners a
//!   component installs with `dom.listen`, and the mount call
//!   ([`MOUNT_SYNC_PORT`]). A gesture is why the class exists on this host: the
//!   same-task reply gives a live gesture token and the chance to suppress the
//!   browser's default action. The third is a **peer**, through the `calls`
//!   import: the document wires a caller's `call` port to a callee's `sync` port
//!   ([`CallBinding`](brenn_surface_schema::CallBinding)), and the callee's whole
//!   activation runs inside the caller's. The three differ in who asks and in
//!   what the request is judged against; below the door they are one pass.
//! - **Port names are declared `sync` in the specification.** A component does
//!   not choose one at request time: the class declares `sync <name>;` beside
//!   its `in`/`out`/`io` ports, and a `dom.listen` on anything else ends the
//!   activation. The name cannot collide with a bound input port, because a
//!   class may not declare one name twice — which is what keeps the
//!   activation's `ports` list unambiguous. A sync port binds to no channel,
//!   so it carries no depth, no noise rung, no doctype and no `optional`.
//! - **The request envelope.** Freshly minted by the kernel: sender is the
//!   requesting instance, `channel` is `local:brenn/sync/<port>` (see
//!   [`SYNC_CHANNEL_PREFIX`]) and `envelope_type` is `local`. Sync-ness is the
//!   activation's `sync` field and never a property of the envelope.
//! - **Ok returns before the wire does.** A sync `ok` says the entry returned and
//!   its buffer flushed into the page; a transportable publish in that buffer is
//!   committed by the server later, and while detached it parks until reconnect.
//!   An author who needs server confirmation waits for its own output channel to
//!   say so, exactly as in an async activation.
//!
//! # The timer idiom
//!
//! There is no timer concept on this seam and no arming API: a timer is a
//! deferred self-publish on an `io` port, and the re-arm rule is
//! `brenn-activation`'s. One thing about it is this host's: a tick dispatches as
//! a **normal async activation** — a later task, subject to the kernel's
//! ordinary pacing — not synchronously inside a `setTimeout` callback. At the
//! cadences components actually tick on (a minute boundary, a toast lifetime)
//! that is immaterial, but a component that assumed same-task fire would be
//! assuming something this seam never promised.
//!
//! # The context rule
//!
//! Exactly three contexts exist in a component, and what may happen in each is
//! fixed:
//!
//! - **Inside an activation entry** (async- or sync-caused): the full worldview,
//!   the buffered publisher, the deferred ops, and rendering. Every decision that
//!   sends anything belongs here.
//! - **Browser event listeners**: encode and request, nothing else. A gesture
//!   wiring turns an event into a sync request; a non-publishing listener may of
//!   course just render or read. Publishing from a listener is impossible — no API
//!   exists — and a listener must not fire during an activation (a programmatic
//!   `element.click()` from inside an entry is refused as re-entrant).
//! - **Instantiation**: nothing. A component's module-level initialization runs
//!   before its registration is admitted, so it has no ports, no DOM handles and
//!   no kernel to talk to. The mount activation ([`MOUNT_SYNC_PORT`]) is where a
//!   rendering component builds its UI and where any component's first output
//!   belongs.
//!
//! # The activation seam
//!
//! A component joins activation delivery through its host, not through this
//! crate: the page's loader registers an entry for each instance with the
//! kernel, which calls it once per activation with the [`Activation`] as JSON
//! and reads its return for the flush rule. The entry is to instantiate the
//! kind's compiled module per call and drop the instance when it returns, which
//! is what makes linear memory activation-scoped here as `brenn-activation`
//! states it everywhere. The kind's glue and its core modules are compiled once
//! per kind at bring-up: only instantiation is per activation.
//! [`ENTRY_REPLY_FIELD`] is the one name that convention needs here — the key a
//! sync reply rides back on.
//!
//! The kernel mints a sync-call activation for two things: a gesture the
//! component asked for with `dom.listen`, and the mount call
//! ([`MOUNT_SYNC_PORT`]) a rendering instance gets as its first invocation. Both
//! run synchronously, so a gesture's whole activation completes inside the
//! browser's event handler.
//!
//! Publishes made from inside an entry are **buffered**: the component's
//! `ports.*` imports route into the in-flight activation's buffer, which flushes
//! iff the entry returns ok. A publish outside an activation has no buffer to
//! join and is refused; a component's world gives it no way to try.
//!
//! The deferred-message ops — park a message for later, cancel one, edit one —
//! are buffered the same way, because a schedule that escaped the flush-iff-ok
//! boundary would outlive the activation that failed to stage it.
//!
//! # The privileged entries (component → kernel)
//!
//! Delivery is not on this list: it is the direct entry call described above.
//! What a component reaches the other way is its own world's imports, each gated
//! on that instance's own grant word and each answered by the kernel:
//!
//! - `ports.*` — publish, publish-with-urgency, publish-deferred, defer-cancel,
//!   defer-edit. Components see **ports only** — logical config names — never
//!   channel addresses, mirroring the backend WASM port model for exact policy
//!   symmetry. Buffered into the in-flight activation, as above.
//! - `log.log` — one leveled line. The kernel stamps `source =
//!   "component:<instance>"` and forwards a `Log` frame.
//! - `alert.alert` — a page to an operator, forwarded as an `Alert` frame **only**
//!   for an instance granted `alert`; an ungranted one is dropped with a `warn`
//!   breadcrumb naming it.
//! - `config.get` — one key of the instance's own static config map, gated on
//!   `config`. The map is fixed for the page's lifetime, so a component may read
//!   it once at mount and keep the answer.
//! - `dom.*` / `page-dom.*` — the DOM capability. Element vocabulary is an
//!   allow-list ([`DOM_ALLOWED_TAGS`], [`DOM_ALLOWED_ATTRIBUTES`]); misuse traps.
//!   One entry has a recoverable arm: `dom.animate` answers a browser refusal
//!   of its keyframes or options as `animate-error.refused`, because that data
//!   may have come from a message, and traps only on its own malformed call;
//!   it substitutes one value, an `iterations` of
//!   [`ANIMATE_ITERATIONS_INFINITE`], with `Infinity`. `dom.listen` answers
//!   each event with a sync-call activation whose body names the event, the
//!   listener, the target and the listener's child the hit came through, plus
//!   pointer, key and modifier detail for the event classes that carry them
//!   ([`GestureBody`]).
//!   `dom.prefers-reduced-motion`, `dom.utc-offset-minutes` and
//!   `dom.instance` (the calling instance's own name, the one chrome reports
//!   as an overlay `holder`) are page facts riding the same grant.
//!
//! A component's death is not on this list either: it panics, the host catches
//! the trap, and the kernel error-cards that one instance. There is no way for a
//! component to report anyone else's death.
//!
//! # Bootstrap-seam events (kernel → bootstrap, on `window`)
//!
//! A different audience — the permanent TS bootstrap floor, not component
//! modules — but the same frozen-contract discipline:
//!
//! - [`SURFACE_RELOAD`] — `detail = { reason }` (a string). The kernel requests a
//!   page reload; the bootstrap funnels it through its capped reload guard. The
//!   kernel's panic hook dispatches this with the panic message as `reason`.
//! - [`SURFACE_READY`] — no detail. First successful connect after load; the
//!   bootstrap resets its reload-loop counter on this.
//! - [`PROCESSOR_START`] — `detail = { instances }` (an array of instance-id
//!   strings). The kernel names this page's component instances once its first
//!   bindings land, and the loader instantiates and registers each one.
//! - [`SURFACE_FAILURE`] — `detail = { message }` (a string). The page cannot be
//!   made to work by reloading it; the bootstrap renders the message and latches
//!   its terminal state instead of reloading. Distinct from [`SURFACE_RELOAD`]
//!   precisely because the reload cap is the wrong instrument for a condition
//!   only an operator can clear: reloading would spend the cap and end on a
//!   message naming neither the cause nor the cure.
//!
//! # Why the seam is imports and one entry call
//!
//! Each component is its own wasm component, because that is what contains a
//! trap to one component. The host holds every instance's call handles, so the
//! kernel calls a component's `receive` directly and a component calls the
//! kernel's entries directly; nothing rides an in-page message bus. Vocabulary is
//! ports and messages, and the import list underneath is plumbing a component is
//! never asked to understand as anything else.
//!
//! # The side-effect gradient
//!
//! "Atomic flush" never meant "nothing happened." An activation that returns err
//! or traps unwinds only the transactional effects; everything else has already
//! happened and stays happened:
//!
//! | Effect | On err/trap |
//! |---|---|
//! | Port publishes (buffered during the activation) | Discarded — transactional |
//! | Deferred-message ops (park / cancel / edit) | Discarded — transactional |
//! | `store` writes (backend hosting) | Rolled back — transactional |
//! | `log` / `alert` / filesystem-`sync` tool imports | Immediate, unrollbackable |
//! | DOM mutation (surface hosting) | Immediate, unrollbackable |
//! | The sync-call reply (surface hosting) | Never sent — err and trap are answered as themselves |
//!
//! The `sync` in the third row is the backend's filesystem-sync tool import and
//! has nothing to do with the sync port class: they share a word and no
//! machinery.
//!
//! A sync-call requester learns the outcome either way — `err` carries the
//! entry's own account and `trap` says the instance is terminal — so an
//! unsuccessful activation cannot be read as a silent ok. What it cannot learn is
//! a reply, because an entry that did not return ok did not answer.
//!
//! DOM mutation joins the non-transactional bucket: pixels the entry painted
//! before it erred stay painted. An author who needs the rendered state to match
//! the flushed state must paint last, after every fallible step.
//!
//! # Rendering is not a port
//!
//! DOM access is an **import capability**, not a port and not an output binding.
//! A component does not "publish to the screen": it holds DOM capability by
//! virtue of its import profile (the invariant above), and it mutates. That
//! mutation is non-transactional in every activation flavor — see the gradient
//! table. The only per-flavor difference is the **gesture token**: it is live
//! during a sync activation (a gesture handler's call stack, where the browser
//! still honours user-activation-gated APIs) and absent during an async one.
//! Nothing else about rendering changes between flavors.
//!
//! # Reserved names
//!
//! Two reservation families exist so that a name cannot be squatted before the
//! machinery behind it lands:
//!
//! - **`local:brenn/*` control channels** — exhaustively enumerated by
//!   [`brenn_surface_schema::RESERVED_LOCAL_CHANNELS`]; a `local:brenn/*` address
//!   absent from that table is undefined vocabulary and boot rejects it. The
//!   [`SYNC_CHANNEL_PREFIX`] family is the one address family inside
//!   `local:brenn/` that is deliberately *not* in the table: it names no routable
//!   channel, so its absence is what keeps it unbindable and unwritable.
//! - **`<prefix>.surface.<slug>.instance.<name>.config`** — the future
//!   per-instance runtime config channel. The address builder exists and its
//!   grammar is pinned by test; nothing publishes it, no `[[channel]]` block
//!   declares it, and it is not special-cased anywhere. The reservation is a
//!   naming fact, not machinery.
//!
//! # Light DOM and skinning
//!
//! Components render into the light DOM: the `dom` capability creates elements
//! under the instance's own host element and offers no way to attach a shadow
//! root. That is deliberate — `data-*` hooks plus global stylesheets are exactly
//! what make "new skin = one CSS file" cheap, and a shadow root is opaque to
//! them. CSS collisions in the light DOM are managed by component-prefixed
//! naming.
//!
//! # In-page separation is never a security boundary
//!
//! A surface component module runs **unsandboxed** in the authenticated page's
//! JS realm with the full authority of the logged-in page: the DOM, the session
//! WS channel, every other component's ports and rendered data. It is *not*
//! capability-gated the way a backend wasmtime guest is, so installing an
//! out-of-tree component trusts it with that full authority. Everything this
//! seam enforces — identity from the loader's own closure, the ungranted-alert
//! drop, the element allow-list, the reserved names — is **bug containment**: it
//! keeps an honest component's bug inside that component, and it stops nothing a
//! malicious module wants to do.
//!
//! Real enforcement is server-side, without exception: every effect a component
//! can have off this page travels through the kernel → WS → server gates, which
//! trust nothing the page says about itself.
//!
//! # Naming conventions
//!
//! A component's config `kind` names its slice of the served asset tree:
//! `processor/<kind>/` holds the transpiled module, its binding record and its
//! packaged specification (see [`processor_module_path`]), and the kind's
//! documentation sidecar ships flat beside it.
//!
//! `kind` is boot-validated to `^[a-z0-9][a-z0-9-]*$`, which is a valid filename
//! stem.
//!
//! # Instances
//!
//! One component `kind` may be hosted several times on one surface, each an
//! **instance** with its own id, its own module instantiation, and its own port
//! bindings. The instance is the principal: it owns the bindings, the send
//! budget, and the attribution, exactly as a backend `[[app]]` slug does. The
//! kind is the manifest — what the module needs — and holds no authority.
//!
//! Identity is never something a component states. The loader closes over the
//! instance it instantiated for and supplies it to every kernel entry; a
//! component has no way to name another instance and no need to name itself.
//!
//! # Mount and arrange
//!
//! Mounting and arranging are two jobs with two owners, and the boundary between
//! them is one element:
//!
//! - **The kernel mounts.** It creates one **wrapper** element per instance —
//!   `data-instance="<instance>"`, `data-kind="<kind>"` — and, for an instance
//!   granted `dom`, one plain host `div` inside it, which is what that
//!   instance's `dom.root` resolves to. The kernel owns the wrapper: the host
//!   element while the instance lives, an error card once it dies. The host
//!   element carries no stamp of its own, because it is handed to the component,
//!   which may write any `data-` name on it. Wrappers are born in a hidden
//!   kernel-owned staging container under `#surface-root`, and the kernel never
//!   moves one again: the wrapper is
//!   `div#brenn-surface-wrapper-<instance>`, and it holds exactly one child,
//!   the host element or an error card.
//! - **Staging is hidden twice**: by the `hidden` attribute and by the kernel's
//!   stylesheet, so no shell or skin puts it on screen by resetting `[hidden]`.
//! - **The kernel's stylesheet sets nothing on a wrapper or a host element
//!   outside staging beyond the page-wide reset** — `margin: 0`, `padding: 0`
//!   and `box-sizing: border-box` on every element, in the `base` layer. A
//!   wrapper a shell has placed is otherwise a block box by the browser's
//!   default; its place, its size and whether it has a box at all are the
//!   shell's, set in the shell's own stylesheet. What is inside the host
//!   element is the kind's.
//! - **A wrapper declares `contain: paint` inline.** It takes effect where the
//!   wrapper has a box: there the wrapper clips its instance's painting and is
//!   the containing block for the instance's `position: fixed` descendants. A
//!   shell whose sheet removes the box gives the containment up for its pages;
//!   brenn's `Chrome` gives every wrapper it places a box.
//! - **A kind's stylesheet roots at `[data-kind="<kind>"]`**, the wrapper,
//!   which exists under every shell.
//! - **Chrome arranges.** Chrome reparents wrappers into its own layout sections
//!   and stamps layout state (`data-panel`, a panel label header) on wrappers and
//!   sections — **never inside a wrapper**. An instance no layout places is
//!   live, warm, and pumping, with no pixels; whether that is expressed by
//!   leaving it staged or by a section chrome hides is chrome's business, not the
//!   contract's.
//! - **A shell's furniture is the shell kit's.** The connection banner, the
//!   toast container and the theme, takeover and overlay flags are built and
//!   stamped by `brenn-shell-kit`, under the marker names in
//!   `brenn_shell_kit::markers`, for every shell built on it, `Chrome`
//!   included; where the furniture sits is the shell's.
//!
//! Reparenting preserves element identity, so an instance's host element and
//! every DOM handle it holds survive arrangement untouched. A component MUST NOT
//! assume it is arranged only once, and MUST NOT assume it is ever arranged at
//! all: it may run with no pixels for the whole page's life.
//!
//! Chrome holds a **page-DOM authority grant** (`page-dom`): it is the one
//! component that can touch DOM outside its own subtree — `body` attributes,
//! `#surface-root` attributes, and other instances' wrappers. Every other
//! instance is confined by construction: its handles all descend from its own
//! `dom.root`, and handle tables are per instance, so a foreign handle traps.
//!
//! Per-instance state is per instance: a module-level static cannot bleed across
//! siblings, because each instance is instantiated separately and its import
//! table carries its own instance id. It is not per *page* — linear memory is
//! activation-scoped (above), so state belongs on a retained `io` port and not
//! in a static.

// ── Activation delivery (kernel → component) ───────────────────────────────

/// One activation: every bound input port of one instance, windowed.
///
/// This is the only delivery shape. The kernel batches deliveries into
/// activations, assembles the windows, and invokes the instance's registered
/// activation entry once per activation, buffering its publishes and flushing
/// them atomically iff the entry returns ok.
///
/// Every bound input port appears in **every** activation, in config order,
/// whether or not it has new messages — a port with nothing new arrives as a
/// pure-context window. A component must not assume `ports.len() == 1`, and must
/// not assume a port's presence means that port is why it woke.
///
/// Semantics are `processor.wit`'s, verbatim, and so is the carrier: this is
/// `brenn_activation::Activation` at the envelope type a surface component is
/// handed. The same shape reaches a component under wasmtime on the backend,
/// where the host names it `ProcessorActivation` and carries the same envelope
/// JSON.
pub type Activation = brenn_activation::ProcessorActivation;

/// One input port's view onto its channel at activation time: retained context
/// followed by new messages. See [`brenn_activation::PortWindow`] for what the
/// fields mean — the port is a view, not a pipe.
///
/// An element is one canonical [`brenn_envelope::MessageEnvelope`] serialized as
/// JSON — the `envelope-json` of `processor.wit`, not a decoded struct.
pub type PortWindow = brenn_activation::ProcessorPortWindow;

/// The sync-call vocabulary, re-exported: the address family a request rides on
/// and the channel builder for one port.
///
/// Defined in `brenn-activation` because both hosts mint the same request — a
/// sync-call activation is a facility of the component model, not of this page.
/// Named here because this is the file a surface component's author reads.
pub use brenn_activation::sync::{SYNC_CHANNEL_PREFIX, sync_channel};

/// One output port's view onto the messages this component itself has parked on
/// that port's channel, soonest release first.
///
/// Re-exported rather than aliased at an envelope type: a parked message is a body
/// and a release time, so the carrier is the same on every hosting.
pub use brenn_activation::{DeferredEntry, DeferredWindow};
use serde::{Deserialize, Serialize};

/// Why a buffered publish was refused, returned synchronously to the component
/// from inside its activation entry.
///
/// The variants are `processor-0.2.wit`'s publish-error variants, of which
/// `processor.wit`'s are a subset, so a component's publish-error vocabulary
/// does not change with its hosting. A variant that carries a diagnostic in the
/// WIT carries it here; [`publish_status_str`] is the bare tag. A component on
/// `brenn:processor@0.1.0` publishes untyped text, which draws neither
/// `InvalidBody` nor `TextOnlyChannel`. Refusal is an answer, never a failure:
/// a refused publish is simply not buffered, the rest of the buffer is intact,
/// and the activation continues. What to do about it is the component's
/// decision, as it is on the backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishError {
    /// The port is not a bound output of this instance. The component named a
    /// port its config does not give it.
    NotPermitted,
    /// The body exceeds the surface's publish-body cap. The cap applies to every
    /// class, `local:` included: a component's body-size contract must not change
    /// because an operator rebound its output. Carries the gate's account.
    InvalidPayload(String),
    /// A budget is exhausted — this activation's per-activation cap
    /// (publishes / bytes / calls) or the port's own millitoken sink bucket.
    /// Buckets refill per activation, so the next activation may well succeed.
    QuotaExceeded,
    /// The body is malformed: the content type is not a well-formed media
    /// type, or a text body is not UTF-8. Carries which.
    InvalidBody(String),
    /// The body is not text, and the port's channel is not declared
    /// `non_text`.
    TextOnlyChannel,
}

/// Why a buffered deferred-message control op (cancel / edit) was refused,
/// returned synchronously to the component from inside its activation entry.
///
/// The `processor.wit` `defer-error` variants verbatim. Note what is *not* here: a
/// drain-vs-release race is not a refusal. The op names a message by an index into
/// the deferred window this activation was handed, and the message may release
/// before the flush applies it — the kernel logs and counts that and the op still
/// returned ok, because the component had already returned by the time the race
/// was resolvable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeferError {
    /// The port is not a bound output of this instance.
    NotPermitted,
    /// The index is outside the deferred window this activation delivered for the
    /// port. Snapshot-relative: an index valid against another activation's window
    /// is still out of range here. A component bug, so it fails while the
    /// component still holds the error channel.
    OutOfRange,
    /// A budget is exhausted — the per-activation call budget (shared with
    /// publishes), the buffered-op ceiling, or, for an edit that replaces the
    /// body, the publish-body cap or the activation's aggregate body bytes, both
    /// shared with publishes. An edit body is weighed exactly as a published body.
    QuotaExceeded,
    /// An edit's release time is not a representable timestamp. Refused here
    /// rather than left to collapse into an immediate release downstream.
    InvalidDeliverAfter,
    /// An edit body is refused as [`PublishError::InvalidBody`] refuses a
    /// published one. Carries why.
    InvalidBody(String),
    /// An edit body is not text, as [`PublishError::TextOnlyChannel`].
    TextOnlyChannel,
}

/// Why a component's synchronous call to a peer did not answer.
///
/// The `processor-0.2.wit` `call-error` variants verbatim, of which
/// `processor.wit`'s six are a subset — a component's call-error vocabulary
/// does not change with its hosting, and the backend host maps the same
/// [`brenn_activation::sync::SyncAnswer`] onto the same words.
///
/// Note which of these are answers and which are deployment facts. `unwired` and
/// `refused` say something about the document or the peer's state, not about the
/// caller; `quota-exceeded` and `invalid-payload` say the caller asked for more
/// than its activation may spend. None of them ends the caller's activation — a
/// port outside the caller's declared `call` vocabulary does, and that is a trap
/// rather than a variant here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// Ungranted, or the call came from outside an in-flight activation of the
    /// calling instance.
    NotPermitted,
    /// A declared `call` port the deployer left unbound: nobody to answer.
    Unwired,
    /// The peer did not run — it is not in service, it is terminal, or (on the
    /// page) it holds `dom` and its mount has not run yet.
    Refused,
    /// The peer ran and did not answer ok: it erred or trapped, and its buffer
    /// flushed nothing.
    Failed,
    /// The payload failed host validation. Carries the host's account of why.
    InvalidPayload(String),
    /// The activation's call budget — shared with publishes — is exhausted.
    QuotaExceeded,
    /// The request body is malformed, as [`PublishError::InvalidBody`]'s first
    /// meaning. Carries why.
    InvalidBody(String),
    /// The request body is not text and the peer is on
    /// `brenn:processor@0.1.0`, which cannot be handed one. The peer did not
    /// run.
    TextOnlyPeer,
}

/// The WIT `call-error` wire string for one refused call.
///
/// The single executable definition of the values, shared by the kernel that
/// writes them and the guest glue that lifts them, so the seam cannot drift by
/// hand-copied literal. A variant's detail string is carried beside the tag
/// rather than in it, exactly as the WIT variant carries it.
pub fn call_error_str(error: &CallError) -> &'static str {
    match error {
        CallError::NotPermitted => "not-permitted",
        CallError::Unwired => "unwired",
        CallError::Refused => "refused",
        CallError::Failed => "failed",
        CallError::InvalidPayload(_) => "invalid-payload",
        CallError::QuotaExceeded => "quota-exceeded",
        CallError::InvalidBody(_) => "invalid-body",
        CallError::TextOnlyPeer => "text-only-peer",
    }
}

/// Why an activation entry returned unsuccessfully.
///
/// An err is a **failed activation, not a death**: the buffer is discarded, a
/// failure is counted, and the instance keeps running and keeps being delivered.
/// The messages the failed activation consumed reappear only as retained
/// context — the same recovery every other drop has, and the same contract the
/// backend gives a guest that returns `err`.
///
/// A *trap* is the other thing entirely, and is not this type: a panic (a JS
/// exception in the browser, a `catch_unwind` natively) leaves the instance's
/// memory presumed poisoned, so it is terminal for that one instance. A
/// component cannot express a trap by returning; it expresses one by panicking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivationError {
    /// The component's own description of what went wrong. Diagnostic detail for
    /// the operator, never parsed: the kernel treats every err identically.
    pub message: String,
}

// ── The activation seam (component ↔ kernel) ───────────────────────────────

/// The field an activation entry's **return object** carries its sync reply on.
///
/// The entry is a JS function the loader registers with the kernel; it returns
/// `undefined` for ok-with-no-reply, this object for ok-with-a-reply, a string
/// for err, and throws for a trap. The reply is an opaque string the kernel never
/// parses; it hands it straight back to whoever asked. An object carrying no
/// string under this key is a non-conformant return and reads as a trap: a
/// returned object means "here is my answer", and one with no answer in it is
/// gibberish rather than an ok.
pub const ENTRY_REPLY_FIELD: &str = "reply";

/// The WIT `publish-error` wire string for a buffered publish's answer. The
/// single executable definition of the values, shared by the kernel that writes
/// them and the guest glue that reads them, so the seam cannot drift by
/// hand-copied literal.
pub fn publish_status_str(status: &Result<(), PublishError>) -> &'static str {
    match status {
        Ok(()) => "ok",
        Err(PublishError::NotPermitted) => "not-permitted",
        Err(PublishError::InvalidPayload(_)) => "invalid-payload",
        Err(PublishError::QuotaExceeded) => "quota-exceeded",
        Err(PublishError::InvalidBody(_)) => "invalid-body",
        Err(PublishError::TextOnlyChannel) => "text-only-channel",
    }
}

// ── The gesture seam (kernel → component, and back) ─────────────────────────

/// A gesture request: the body the kernel synthesizes when a listener's event
/// fires, and the guest SDK's `dom::Gesture` parses.
///
/// The SDK is built for wasm32 and links none of this crate, so the field names
/// are spelled twice: here, through the derive, pinned to a golden body by
/// `gesture_body_field_names_frozen`, and on the guest's structs, held to these
/// by `the_guest_half_of_the_gesture_seam_spells_the_same_names`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GestureBody {
    /// The DOM event type that fired.
    pub event: String,
    /// The node whose listener fired, as that instance's own handle.
    pub listener: u64,
    /// The nearest handle-mapped ancestor of the event's target — how a
    /// delegated listener tells apart which child was hit.
    pub target: u64,
    /// The listener's child on the path to the target: the outermost node the
    /// instance holds a handle for strictly inside the listener, on the
    /// target's ancestor chain. For a subtree the instance built itself, the
    /// listener's direct child the hit came through; equal to `target` when
    /// nothing mapped lies beneath that child. Absent, not `null`, when
    /// `target` is the listener itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child: Option<u64>,
    /// The detail objects, which sit beside the fields above.
    #[serde(flatten)]
    pub detail: GestureDetail,
}

/// The detail objects of a [`GestureBody`], each present only for the event
/// class that carries it on the page: `pointer` for a `MouseEvent` (every
/// pointer, mouse, click and wheel event), `key` for a `KeyboardEvent`,
/// `modifiers` for either. An unset one is absent from the body, not `null`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GestureDetail {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pointer: Option<GesturePointer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<GestureKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modifiers: Option<GestureModifiers>,
}

/// A gesture's pointer detail, in CSS pixels relative to the listening node's
/// bounding rect.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GesturePointer {
    /// `clientX` less the listening node's left edge.
    pub x: f64,
    /// `clientY` less the listening node's top edge.
    pub y: f64,
    /// The listening node's width.
    pub width: f64,
    /// The listening node's height.
    pub height: f64,
    /// The event's `button`: which button changed state.
    pub button: i16,
    /// The event's `buttons`: the bitmask of buttons held.
    pub buttons: u16,
    /// The event's `pointerType` (`mouse`, `pen`, `touch`), present only when
    /// the event is a `PointerEvent`.
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub pointer_type: Option<String>,
}

/// A gesture's key detail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GestureKey {
    /// The key's value under the current layout.
    pub key: String,
    /// The physical key.
    pub code: String,
    /// Whether the key is held and auto-repeating.
    pub repeat: bool,
}

/// The modifier keys held when a gesture's event fired.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GestureModifiers {
    pub alt: bool,
    pub ctrl: bool,
    pub meta: bool,
    pub shift: bool,
}

/// The one key a gesture reply has: `true` asks the kernel to `preventDefault`
/// the event that caused the activation, `false` lets it proceed.
///
/// A reply outside this dialect — including an empty object — is a component
/// talking to itself in two languages, and the reader faults on it rather than
/// reading it as "do not cancel". No reply at all is the other way to let the
/// event proceed.
pub const GESTURE_CANCEL_FIELD: &str = "cancel";

/// The `dom.animate` options value of `iterations` the host replaces with
/// `Infinity` before calling `Element.animate`: JSON cannot spell `Infinity`,
/// and this is how an endless animation is asked for.
pub const ANIMATE_ITERATIONS_FIELD: &str = "iterations";

/// See [`ANIMATE_ITERATIONS_FIELD`]: the one string the host substitutes.
pub const ANIMATE_ITERATIONS_INFINITE: &str = "infinite";

/// The port a mount activation names — the sync-call activation the kernel
/// mints for a `dom`-granted instance's first invocation, where it builds its
/// UI.
///
/// Reserved by its colon: no specification identifier can spell one, so the
/// name cannot collide with a bound input port. The guest SDK spells the same
/// string as `MOUNT_PORT_NAME`, held to this constant by
/// `the_guest_half_of_the_mount_port_spells_the_same_string`.
pub const MOUNT_SYNC_PORT: &str = "brenn:mount";

// ── The `dom` element vocabulary ────────────────────────────────────────────

/// Every tag a `dom`-granted component may create. Anything else traps.
///
/// An allow-list, not a filter: containment is by construction, so the question
/// asked of a candidate entry is not "can this be abused" but "does this cause
/// script execution, navigation, a resource fetch, or any effect outside the
/// instance's own subtree" — a `no` on all four admits it, and nothing else
/// does. That rule excludes `script`, `iframe`, `object`, `embed`, `template`,
/// `meta`, `base`, `style`, `link`, `form` and `a` without enumerating them.
///
/// Growing the list is a one-line, reviewed change that travels with the WIT
/// doc, which is what an out-of-tree author reads.
pub const DOM_ALLOWED_TAGS: &[&str] = &[
    "blockquote",
    "br",
    "button",
    "code",
    "div",
    "em",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "header",
    "hr",
    "input",
    "li",
    "ol",
    "p",
    "pre",
    "s",
    "section",
    "span",
    "strong",
    "ul",
];

/// Every attribute name a `dom`-granted component may set, beyond the prefixes
/// of [`DOM_ALLOWED_ATTRIBUTE_PREFIXES`]. Anything else traps.
///
/// Admitted by the same rule as [`DOM_ALLOWED_TAGS`], which is why no
/// URL-bearing name and no `on*` name is here. With no name that can carry a
/// URL or a handler, no value is parsed; the one value rule is
/// [`dom_attribute_value_allowed`]'s exact match on `tabindex`.
///
/// `id` is absent deliberately. Ids live in the page-global namespace and the
/// surface's chrome resolves its own furniture through it, so an id set inside
/// a confined subtree is an effect outside that subtree.
pub const DOM_ALLOWED_ATTRIBUTES: &[&str] = &[
    "class",
    "disabled",
    "hidden",
    "placeholder",
    "role",
    "start",
    "tabindex",
    "title",
    "type",
];

/// The attribute-name prefixes a `dom`-granted component may set: the two
/// families that are inert by specification.
pub const DOM_ALLOWED_ATTRIBUTE_PREFIXES: &[&str] = &["aria-", "data-"];

/// Whether the host will create `tag`.
///
/// Exact ASCII-lowercase match against [`DOM_ALLOWED_TAGS`] — no case folding,
/// so a guest sending `DIV` traps rather than being quietly repaired. One
/// spelling per element keeps the contract's list and the DOM the component
/// gets in the same vocabulary.
pub fn dom_tag_allowed(tag: &str) -> bool {
    DOM_ALLOWED_TAGS.contains(&tag)
}

/// Whether the host will set an attribute named `name`, by the same exact-match
/// rule as [`dom_tag_allowed`] plus the allowed prefixes.
pub fn dom_attribute_allowed(name: &str) -> bool {
    DOM_ALLOWED_ATTRIBUTES.contains(&name)
        || DOM_ALLOWED_ATTRIBUTE_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

/// The only values the host will set `tabindex` to, matched exactly.
///
/// `0` puts the element in the page's sequential focus order where it stands in
/// the document, as a `button` already is; `-1` makes it focusable without a
/// place in that order. A positive value moves the element ahead of every
/// element without one across the whole page, chrome's controls included,
/// which is an effect outside the instance's subtree.
pub const DOM_TABINDEX_VALUES: &[&str] = &["0", "-1"];

/// Whether the host will set an attribute already admitted by
/// [`dom_attribute_allowed`] to `value`: any value, except that `tabindex`
/// takes only one of [`DOM_TABINDEX_VALUES`].
pub fn dom_attribute_value_allowed(name: &str, value: &str) -> bool {
    name != "tabindex" || DOM_TABINDEX_VALUES.contains(&value)
}

// ── The deferred-message ops (component → kernel) ───────────────────────────

/// The WIT `defer-error` wire string for a cancel's or an edit's answer.
///
/// A deferred *publish* is a publish and adds no error vocabulary, so it answers
/// in [`publish_status_str`]'s spellings instead; a caller knows which op it made,
/// so it knows which vocabulary to read the answer in.
///
/// The single executable definition of the values, shared by the kernel that writes
/// them and the SDK that reads them, so the seam cannot drift by hand-copied
/// literal.
pub fn defer_status_str(status: &Result<(), DeferError>) -> &'static str {
    match status {
        Ok(()) => "ok",
        Err(DeferError::NotPermitted) => "not-permitted",
        Err(DeferError::OutOfRange) => "out-of-range",
        Err(DeferError::QuotaExceeded) => "quota-exceeded",
        Err(DeferError::InvalidDeliverAfter) => "invalid-deliver-after",
        Err(DeferError::InvalidBody(_)) => "invalid-body",
        Err(DeferError::TextOnlyChannel) => "text-only-channel",
    }
}

// ── Bootstrap-seam events (kernel → bootstrap, on `window`) ─────────────────

/// Kernel → bootstrap, on `window`. `detail = { reason }` (a string). Funnelled
/// through the bootstrap's capped reload guard.
pub const SURFACE_RELOAD: &str = "brenn-surface-reload";

/// Kernel → bootstrap, on `window`. No detail. First successful connect after
/// load; resets the bootstrap's reload-loop counter.
pub const SURFACE_READY: &str = "brenn-surface-ready";

/// Kernel → bootstrap, on `window`. `detail = { message }` (a string). The
/// bootstrap renders the message as the page's terminal state and latches it;
/// no reload is attempted and the reload counter is untouched.
pub const SURFACE_FAILURE: &str = "brenn-surface-failure";

/// Kernel → bootstrap, on `window`. `detail = { instances }` (an array of
/// instance-id strings). Asks the bootstrap to load and instantiate the
/// transpiled module of every named headless processor instance.
///
/// Processor instantiation cannot ride the bootstrap's own module-loading pass:
/// an instance's config map and its bindings row arrive in the bindings
/// document, i.e. after `start()`, and both the `config` import and registration
/// admission resolve against them. The kernel therefore names its processor instances once
/// its first bindings land, and the loader answers — kernel-decided, exactly like
/// every other mount-plan outcome.
pub const PROCESSOR_START: &str = "brenn-processor-start";

// ── Naming conventions ─────────────────────────────────────────────────────

/// The id of the surface DOM root element. A page ↔ kernel contract point: the
/// backend page renders `<div id="surface-root">`, the kernel mounts components
/// and its banner inside it, and the TS bootstrap renders pre-kernel failures
/// into it. One definition all Rust consumers compile against.
pub const SURFACE_ROOT_ID: &str = "surface-root";

/// First line of every in-tree help sidecar, which is generated rather than
/// hand-written: an HTML comment, so it is invisible in rendered markdown and
/// merely informative in the raw text an LLM reads. Nothing at runtime parses
/// it; the in-tree drift gate asserts a generator emits it, and the repo's
/// help-sidecar guard matches on the `<!-- AUTO-GENERATED` prefix.
pub const HELP_SIDECAR_HEADER: &str =
    "<!-- AUTO-GENERATED from this component's src/help.rs. Do not edit. -->\n";

/// The jco-transpiled module path for a component `kind`, relative to the
/// surface asset root: `processor/<kind>/<kind>.js`.
///
/// A transpiled component is a directory — the entry JS plus one or more core
/// wasm files jco emits beside it, whose exact set is jco-version-dependent. The
/// entry module resolves its siblings relative to its own URL, so the directory
/// is the unit and this names only its entry point. The single home for the
/// layout the transpile rule writes and the page manifest reads.
pub fn processor_module_path(kind: &str) -> String {
    processor_asset_path(kind, &format!("{kind}.js"))
}

/// The path of one file `file` inside a component `kind`'s transpile
/// directory, relative to the surface asset root: `processor/<kind>/<file>`.
///
/// The entry JS and the core wasm files jco emits beside it are both served out
/// of that directory, so the layout is spelled here and nowhere else — a page
/// minting a core URL and a page minting the glue's URL are asking the same
/// question.
pub fn processor_asset_path(kind: &str, file: &str) -> String {
    format!("{PROCESSOR_DIR}/{kind}/{file}")
}

/// The one directory every transpiled kind is staged under, in the served tree
/// and in every installed surface root alike.
pub const PROCESSOR_DIR: &str = "processor";

/// The kind a `processor/<kind>/…` path names, or `None` for a path that is not
/// under [`PROCESSOR_DIR`] at all.
///
/// `path` is root-relative and carries no leading slash.
pub fn processor_kind_from_path(path: &str) -> Option<&str> {
    let rest = path.strip_prefix(PROCESSOR_DIR)?.strip_prefix('/')?;
    let kind = rest.split('/').next()?;
    (!kind.is_empty()).then_some(kind)
}

/// The one directory every skin package is staged under, in the served tree
/// and in every installed surface root alike: `skin/<name>/`.
pub const SKIN_DIR: &str = "skin";

/// The path of one file `file` inside skin `name`'s package directory, relative
/// to the surface asset root: `skin/<name>/<file>`.
pub fn skin_asset_path(name: &str, file: &str) -> String {
    format!("{SKIN_DIR}/{name}/{file}")
}

/// The skin a `skin/<name>/…` path names, or `None` for a path that is not
/// under [`SKIN_DIR`] at all.
///
/// `path` is root-relative and carries no leading slash.
pub fn skin_from_path(path: &str) -> Option<&str> {
    let rest = path.strip_prefix(SKIN_DIR)?.strip_prefix('/')?;
    let name = rest.split('/').next()?;
    (!name.is_empty()).then_some(name)
}

/// The `brenn_<kind with - → _>` stem a kind's documentation sidecars ship
/// under, flat in the surface asset root.
///
/// Documentation is served by kind-derived name and lives beside the kernel
/// rather than inside the kind's transpile directory, so the generator, the
/// staging rule and the description reader all derive it here.
pub fn sidecar_stem(kind: &str) -> String {
    format!("brenn_{}", kind.replace('-', "_"))
}

/// The kernel's own wasm-bindgen `--target web` module artifact. Unlike component
/// modules (keyed by `kind` under [`processor_module_path`]), the kernel is a
/// single fixed artifact every surface page references; this is its one canonical
/// name, shared by the page manifest and the boot asset-existence check.
pub const KERNEL_ARTIFACT: &str = "brenn_surface_kernel.js";

/// Whether a component `kind` or instance id matches the frozen
/// `^[a-z0-9][a-z0-9-]*$` charset **with no `--` run** — the invariant
/// [`processor_module_path`] depends on to emit a valid path segment and
/// filename. The single executable definition of the rule the crate docs
/// describe; callers enforcing it at boot call here.
///
/// The `--` rejection survives because a name with a `--` run reads as a
/// compound and nothing needs one: no in-tree name uses it and zero out-of-tree
/// components exist.
pub fn is_valid_kind(kind: &str) -> bool {
    let mut chars = kind.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c.is_ascii_digit())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        && !kind.contains("--")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn processor_path_round_trips() {
        let path = processor_module_path("mode-clock");
        assert_eq!(path, "processor/mode-clock/mode-clock.js");
        assert_eq!(processor_kind_from_path(&path), Some("mode-clock"));
        assert_eq!(
            processor_kind_from_path("processor/echo-stub"),
            Some("echo-stub")
        );
        assert_eq!(
            processor_kind_from_path("processor/echo-stub/"),
            Some("echo-stub")
        );
        assert_eq!(processor_kind_from_path("processor/"), None);
        assert_eq!(processor_kind_from_path("processor"), None);
        assert_eq!(processor_kind_from_path("brenn_surface_kernel.js"), None);
        assert_eq!(processor_kind_from_path("processors/x/y"), None);
    }

    #[test]
    fn skin_path_round_trips() {
        let path = skin_asset_path("bench", "bench.css");
        assert_eq!(path, "skin/bench/bench.css");
        assert_eq!(skin_from_path(&path), Some("bench"));
        assert_eq!(
            skin_from_path(&skin_asset_path("bench", "fonts/b612-400.woff2")),
            Some("bench")
        );
        assert_eq!(skin_from_path("skin/plain"), Some("plain"));
        assert_eq!(skin_from_path("skin/plain/"), Some("plain"));
        assert_eq!(skin_from_path("skin/"), None);
        assert_eq!(skin_from_path("skin"), None);
        assert_eq!(skin_from_path("skins/bench/bench.css"), None);
        assert_eq!(skin_from_path("processor/bench/bench.css"), None);
    }

    #[test]
    fn event_names_frozen() {
        assert_eq!(SURFACE_RELOAD, "brenn-surface-reload");
        assert_eq!(SURFACE_READY, "brenn-surface-ready");
        assert_eq!(SURFACE_FAILURE, "brenn-surface-failure");
        assert_eq!(PROCESSOR_START, "brenn-processor-start");
        assert_eq!(ENTRY_REPLY_FIELD, "reply");
    }

    #[test]
    fn defer_status_strings_are_frozen() {
        // Same argument as the publish status: the kernel writes these and the
        // guest glue lifts them across the component boundary, so the two halves
        // agree only if the mapping is one function.
        assert_eq!(defer_status_str(&Ok(())), "ok");
        assert_eq!(
            defer_status_str(&Err(DeferError::NotPermitted)),
            "not-permitted"
        );
        assert_eq!(
            defer_status_str(&Err(DeferError::OutOfRange)),
            "out-of-range"
        );
        assert_eq!(
            defer_status_str(&Err(DeferError::QuotaExceeded)),
            "quota-exceeded"
        );
        assert_eq!(
            defer_status_str(&Err(DeferError::InvalidDeliverAfter)),
            "invalid-deliver-after"
        );
        assert_eq!(
            defer_status_str(&Err(DeferError::InvalidBody("not UTF-8".to_string()))),
            "invalid-body"
        );
        assert_eq!(
            defer_status_str(&Err(DeferError::TextOnlyChannel)),
            "text-only-channel"
        );
    }

    #[test]
    fn call_error_strings_are_frozen() {
        // Same argument as the publish and defer statuses, with one more party:
        // the backend host lifts the identical words out of its own bindgen
        // enum, so a rename here is a component seeing two vocabularies for one
        // facility depending on where it was placed.
        assert_eq!(call_error_str(&CallError::NotPermitted), "not-permitted");
        assert_eq!(call_error_str(&CallError::Unwired), "unwired");
        assert_eq!(call_error_str(&CallError::Refused), "refused");
        assert_eq!(call_error_str(&CallError::Failed), "failed");
        assert_eq!(
            call_error_str(&CallError::InvalidPayload("too big".to_string())),
            "invalid-payload"
        );
        assert_eq!(call_error_str(&CallError::QuotaExceeded), "quota-exceeded");
        assert_eq!(
            call_error_str(&CallError::InvalidBody("not UTF-8".to_string())),
            "invalid-body"
        );
        assert_eq!(call_error_str(&CallError::TextOnlyPeer), "text-only-peer");
    }

    /// A gesture body with every detail object present.
    fn full_gesture() -> GestureBody {
        GestureBody {
            event: "pointerdown".to_string(),
            listener: 7,
            target: 12,
            child: Some(9),
            detail: GestureDetail {
                pointer: Some(GesturePointer {
                    x: 123.5,
                    y: 40.0,
                    width: 1920.0,
                    height: 720.0,
                    button: 0,
                    buttons: 1,
                    pointer_type: Some("touch".to_string()),
                }),
                key: Some(GestureKey {
                    key: "ArrowLeft".to_string(),
                    code: "ArrowLeft".to_string(),
                    repeat: false,
                }),
                modifiers: Some(GestureModifiers {
                    shift: true,
                    ..GestureModifiers::default()
                }),
            },
        }
    }

    #[test]
    fn gesture_body_field_names_frozen() {
        // The kernel writes this body and a guest SDK it cannot link parses it;
        // a rename on one side alone is a gesture that silently stops carrying
        // its target.
        let full = serde_json::to_value(full_gesture()).expect("serialize");
        assert_eq!(
            full,
            serde_json::json!({
                "event": "pointerdown", "listener": 7, "target": 12, "child": 9,
                "pointer": {"x": 123.5, "y": 40.0, "width": 1920.0, "height": 720.0,
                            "button": 0, "buttons": 1, "type": "touch"},
                "key": {"key": "ArrowLeft", "code": "ArrowLeft", "repeat": false},
                "modifiers": {"alt": false, "ctrl": false, "meta": false, "shift": true},
            })
        );
        assert_eq!(
            serde_json::from_value::<GestureBody>(full).expect("parse"),
            full_gesture()
        );
        // An unset `child` or detail object is absent, and a body without them —
        // the one a host older than `child` writes — parses.
        let bare = r#"{"event":"click","listener":3,"target":3}"#;
        let parsed: GestureBody = serde_json::from_str(bare).expect("parse");
        assert_eq!(parsed.child, None);
        assert_eq!(parsed.detail, GestureDetail::default());
        assert_eq!(serde_json::to_string(&parsed).expect("serialize"), bare);
        assert_eq!(GESTURE_CANCEL_FIELD, "cancel");
    }

    /// The other half of the seam, which cannot assert itself.
    ///
    /// The guest SDK is built for wasm32, links none of this crate, and has no
    /// test target of its own, so its `Gesture` field names and its cancel key
    /// are independent literals held to this crate's by nothing but prose. Its
    /// source is compile data here, and the needles are the field names this
    /// crate's [`GestureBody`] serializes: rename either side alone and this
    /// fails, instead of every gesture body silently losing a field.
    #[test]
    fn the_guest_half_of_the_gesture_seam_spells_the_same_names() {
        const GUEST: &str = include_str!("../../../brenn-wasm/components/guest/src/lib.rs");
        /// The body of the guest's `pub struct {name} { … }`.
        fn guest_struct(name: &str) -> &'static str {
            let opening = format!("pub struct {name} {{");
            let start = GUEST
                .find(&opening)
                .unwrap_or_else(|| panic!("the guest declares no `{opening}`"));
            let rest = &GUEST[start..];
            let end = rest
                .find("\n    }")
                .unwrap_or_else(|| panic!("the guest's `{opening}` has no closing brace"));
            &rest[..end]
        }
        /// The field names of a serialized object.
        fn names(object: &serde_json::Value) -> Vec<&str> {
            object
                .as_object()
                .expect("a gesture object")
                .keys()
                .map(String::as_str)
                .collect()
        }

        // A field whose wire name is a Rust keyword is renamed onto it; every
        // other field is spelled as its wire name.
        let declares = |body: &str, field: &str| {
            body.contains(&format!("pub {field}: "))
                || body.contains(&format!("#[serde(rename = \"{field}\""))
        };
        let full = serde_json::to_value(full_gesture()).expect("serialize");
        for (name, fields) in [
            ("Gesture", names(&full)),
            ("Pointer", names(&full["pointer"])),
            ("Key", names(&full["key"])),
            ("Modifiers", names(&full["modifiers"])),
        ] {
            let body = guest_struct(name);
            for &field in &fields {
                assert!(
                    declares(body, field),
                    "the guest's `{name}` declares no `{field}`; the two halves of the gesture \
                     body have drifted"
                );
            }
            // A rename onto any other name moves a field off its wire name, and
            // `serde(default)` would read every body as the field absent.
            for renamed in body.split("rename = \"").skip(1) {
                let wire = renamed.split('"').next().expect("a closing quote");
                assert!(
                    fields.contains(&wire),
                    "the guest's `{name}` renames a field onto `{wire}`, which the host's body \
                     does not carry; the two halves of the gesture body have drifted"
                );
            }
        }
        let key = format!("const CANCEL_KEY: &str = \"{GESTURE_CANCEL_FIELD}\";");
        assert!(
            GUEST.contains(&key),
            "the guest spells no `{key}`; the two halves of the reply dialect have drifted"
        );
    }

    #[test]
    fn the_guest_half_of_the_mount_port_spells_the_same_string() {
        // The kernel mints mount activations on this port and the guest matches
        // on its own copy; a drift means every migrated UI kind renders nothing,
        // silently, in the stack CI does not run.
        const GUEST: &str = include_str!("../../../brenn-wasm/components/guest/src/lib.rs");
        let needle = format!("const MOUNT_PORT_NAME: &str = \"{MOUNT_SYNC_PORT}\";");
        assert!(
            GUEST.contains(&needle),
            "the guest spells no `{needle}`; the two halves of the mount port have drifted"
        );
        // The colon is what reserves it: a specification identifier cannot spell
        // one, so no class can declare this name and nothing can collide with the
        // kernel's own mount cause.
        assert!(MOUNT_SYNC_PORT.contains(':'));
    }

    #[test]
    fn the_dom_vocabulary_admits_only_what_it_lists() {
        assert!(dom_tag_allowed("div"));
        assert!(dom_tag_allowed("h6"));
        // Exact ASCII-lowercase, not case-folded: a guest that shouts traps.
        assert!(!dom_tag_allowed("DIV"));
        for refused in [
            "script", "iframe", "object", "embed", "template", "meta", "base", "style", "link",
            "form", "a", "",
        ] {
            assert!(!dom_tag_allowed(refused), "`{refused}` is creatable");
        }
        assert!(dom_attribute_allowed("class"));
        assert!(dom_attribute_allowed("data-instance"));
        assert!(dom_attribute_allowed("aria-label"));
        assert!(dom_attribute_allowed("tabindex"));
        // The prefix is a prefix, not a substring.
        assert!(!dom_attribute_allowed("x-data-instance"));
        for refused in [
            "onclick", "ONCLICK", "srcdoc", "href", "src", "id", "style", "",
        ] {
            assert!(!dom_attribute_allowed(refused), "`{refused}` is settable");
        }
        assert!(dom_attribute_value_allowed("tabindex", "0"));
        assert!(dom_attribute_value_allowed("tabindex", "-1"));
        // The match is exact: no spelling of a number is repaired.
        for refused in ["1", "32767", "+0", "00", " 0", "-2", ""] {
            assert!(
                !dom_attribute_value_allowed("tabindex", refused),
                "`tabindex={refused:?}` is settable"
            );
        }
        assert!(dom_attribute_value_allowed("class", "1"));
        assert!(dom_attribute_value_allowed("data-tabindex", "1"));
    }

    /// The lists are contract vocabulary an out-of-tree author reads off the WIT
    /// interface doc, so the doc is data of this test rather than prose beside
    /// the constants: the two cannot drift.
    #[test]
    fn the_wit_doc_carries_the_dom_vocabulary_verbatim() {
        const WIT: &str = include_str!("../../../brenn-wasm/wit/processor.wit");
        const TAGS_MARKER: &str = "Allowed tags";
        const ATTRS_MARKER: &str = "Allowed attribute names";
        const END_MARKER: &str = "interface dom {";

        fn quoted(region: &str) -> Vec<&str> {
            region.split('`').skip(1).step_by(2).collect()
        }
        fn region<'a>(wit: &'a str, from: &str, to: &str) -> &'a str {
            let start = wit.find(from).unwrap_or_else(|| {
                panic!("the WIT carries no `{from}` heading for the dom vocabulary")
            });
            let rest = &wit[start..];
            let end = rest
                .find(to)
                .unwrap_or_else(|| panic!("no `{to}` after `{from}` in the WIT"));
            &rest[..end]
        }

        let mut tags = quoted(region(WIT, TAGS_MARKER, ATTRS_MARKER));
        tags.sort_unstable();
        let mut expected_tags = DOM_ALLOWED_TAGS.to_vec();
        expected_tags.sort_unstable();
        assert_eq!(
            tags, expected_tags,
            "the WIT's tag list and DOM_ALLOWED_TAGS have drifted"
        );

        let mut names = quoted(region(WIT, ATTRS_MARKER, END_MARKER));
        names.sort_unstable();
        let mut expected_names = DOM_ALLOWED_ATTRIBUTES.to_vec();
        expected_names.extend_from_slice(DOM_ALLOWED_ATTRIBUTE_PREFIXES);
        expected_names.sort_unstable();
        assert_eq!(
            names, expected_names,
            "the WIT's attribute list and DOM_ALLOWED_ATTRIBUTE{{S,_PREFIXES}} have drifted"
        );

        let values = DOM_TABINDEX_VALUES
            .iter()
            .map(|value| format!("`{value}`"))
            .collect::<Vec<_>>()
            .join(" or ");
        let rule = format!("`tabindex` takes only {values}");
        assert!(
            WIT.contains(&rule),
            "the WIT does not state `{rule}`, which DOM_TABINDEX_VALUES holds"
        );
    }

    #[test]
    fn publish_status_strings_are_frozen() {
        // The kernel writes these and the guest glue lifts them across the
        // component boundary, so the two halves only agree if the mapping is one
        // function.
        assert_eq!(publish_status_str(&Ok(())), "ok");
        assert_eq!(
            publish_status_str(&Err(PublishError::NotPermitted)),
            "not-permitted"
        );
        assert_eq!(
            publish_status_str(&Err(PublishError::InvalidPayload("too big".to_string()))),
            "invalid-payload"
        );
        assert_eq!(
            publish_status_str(&Err(PublishError::InvalidBody("not UTF-8".to_string()))),
            "invalid-body"
        );
        assert_eq!(
            publish_status_str(&Err(PublishError::TextOnlyChannel)),
            "text-only-channel"
        );
        assert_eq!(
            publish_status_str(&Err(PublishError::QuotaExceeded)),
            "quota-exceeded"
        );
    }

    #[test]
    fn sync_channel_addresses_sit_under_the_reserved_prefix() {
        assert_eq!(SYNC_CHANNEL_PREFIX, "local:brenn/sync/");
        assert_eq!(sync_channel("ack"), "local:brenn/sync/ack");
        // The reservation works by *absence*: boot rejects a `local:brenn/*`
        // binding the routable table does not name, so a sync address staying out
        // of that table is what makes it unbindable.
        assert!(
            !brenn_surface_schema::RESERVED_LOCAL_CHANNELS
                .iter()
                .any(|channel| channel.address.starts_with(SYNC_CHANNEL_PREFIX)),
            "a sync address is never a routable channel"
        );
    }

    #[test]
    fn sidecar_stem_underscores_a_hyphenated_kind() {
        // The generator, the staging rule and the description reader all reach a
        // kind's documentation by this name; the served tree spells it by hand.
        assert_eq!(sidecar_stem("chrome"), "brenn_chrome");
        assert_eq!(sidecar_stem("mode-clock"), "brenn_mode_clock");
        assert_eq!(sidecar_stem("echo-stub"), "brenn_echo_stub");
    }

    /// The other half of the sidecar seam, which the function cannot assert.
    ///
    /// A kind's `help.md` is staged under a basename spelled by hand at its
    /// stage, and resolved at serve time through [`sidecar_stem`]. A
    /// disagreement is a warning and a stub help page, not a failure, so the
    /// served file set is data of this test: a staged name no kind's stem
    /// spells fails here instead of silently unpublishing that kind's
    /// documentation.
    #[test]
    fn every_served_sidecar_is_named_for_the_kind_it_documents() {
        const PATHS: &str = include_str!("../../dist-paths.txt");
        let kinds: Vec<&str> = PATHS
            .lines()
            .filter_map(|line| line.strip_prefix("processor/"))
            .filter_map(|rest| rest.split('/').next())
            .collect();
        assert!(kinds.contains(&"mode-clock"), "{kinds:?}");
        let mut documented = 0;
        for line in PATHS.lines() {
            let Some(stem) = line.strip_suffix(".help.md") else {
                continue;
            };
            documented += 1;
            assert!(
                kinds.iter().any(|kind| sidecar_stem(kind) == stem),
                "`{line}` is served under a stem no staged kind spells; the \
                 description endpoint resolves it for nobody"
            );
        }
        assert!(documented > 0, "no sidecar is served at all");
    }

    #[test]
    fn processor_module_path_is_the_kind_directory_entry() {
        assert_eq!(
            processor_module_path("transplant"),
            "processor/transplant/transplant.js"
        );
        // Dashes survive: a transpiled tree is named by the kind verbatim, unlike
        // wasm-bindgen's crate-name-derived artifact.
        assert_eq!(
            processor_module_path("echo-stub"),
            "processor/echo-stub/echo-stub.js"
        );
    }

    #[test]
    fn is_valid_kind_matches_frozen_charset() {
        assert!(is_valid_kind("protobar"));
        assert!(is_valid_kind("echo-stub"));
        assert!(is_valid_kind("a1"));
        assert!(is_valid_kind("9"));
        // Rejected: empty, uppercase, underscore, leading hyphen, dot, tilde.
        assert!(!is_valid_kind(""));
        assert!(!is_valid_kind("Echo"));
        assert!(!is_valid_kind("echo_stub"));
        assert!(!is_valid_kind("-echo"));
        assert!(!is_valid_kind("echo.stub"));
        assert!(!is_valid_kind("echo~stub"));
        // Rejected: a `--` run anywhere.
        assert!(!is_valid_kind("echo--stub"));
        assert!(!is_valid_kind("a--"));
    }
}
