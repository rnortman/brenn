//! The bindings document, applied: parsed, checked against what this build can
//! actually size, and indexed for the lookups the surface layer makes on every
//! delivery, activation and publish.
//!
//! A surface's wiring is retained state on its config channel, so it arrives as
//! an ordinary message and is re-applied on every attachment. Applying it is
//! three things the parsed document is not:
//!
//! 1. **The target-dependent checks.** A depth the server can serialize is not
//!    automatically one this page can allocate against — `usize` is 32-bit on
//!    the wasm target — so the schema, which is shared with a 64-bit writer,
//!    deliberately leaves that verdict to the consumer sizing the queue.
//! 2. **The derived tables.** The document is declaration-ordered lists; the
//!    hot paths ask by key: which components exist, what a channel's bound
//!    ports are, where an instance's port publishes, how deep a channel's store
//!    is, and what depths to state when subscribing it on the wire.
//! 3. **The exact body.** Two attachments whose bodies are byte-identical
//!    describe the same wiring, which is what decides whether a reconnect
//!    reloads the page. The document builder is deterministic for exactly this
//!    comparison, so it is made on the bytes rather than on a structural walk.
//!
//! Every refusal here is a document this build cannot run. The usual cause is
//! page assets older than the server; a writer bug or a depth this target
//! cannot hold is the rare one. Nothing here tells them apart, and the caller's
//! answer to every refusal is the same capped reload.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use brenn_attach_client::subs::SubscriptionDepths;
use brenn_envelope::grants::ComponentGrant;
use brenn_envelope::{MessageBody, channel_capabilities};
use brenn_surface_schema::bindings::{BindingsDocument, BindingsError, PlatformSection};
use brenn_surface_schema::{
    Binding, CallBinding, ComponentEntry, LocalChannel, OutputBinding, RESERVED_LOCAL_CHANNELS,
    surface_bindable_address,
};

use crate::logic::GrantSet;

/// Whether this channel's messages cross the page/backend boundary.
///
/// The kernel's single derivation of the only channel-class distinction its
/// delivery paths are allowed to make. Every channel the kernel routes came
/// from boot-validated bindings or the reserved table, so an address the surface
/// cannot bind at all is a kernel bug rather than a tolerated input — and that
/// gate is what keeps a `webhook:` address (durable and transportable on the
/// bus, never a surface transport) fatal here instead of silently routed onto the
/// wire. Past the gate every remaining scheme carries capabilities, so the
/// derivation itself cannot come up empty.
pub(crate) fn channel_is_transportable(channel: &str) -> bool {
    assert!(
        surface_bindable_address(channel),
        "surface client: unbindable channel address reached the kernel: {channel:?}"
    );
    channel_capabilities(channel)
        .expect("every surface-bindable scheme carries capabilities")
        .transportable
}

/// Whether a channel declared `declared_non_text` may carry `body`.
///
/// The one rule every publish and edit body from a component passes before it
/// is buffered, and every delivered row before it is stored, so no store and
/// no flush holds a body its channel's declaration does not admit.
/// `declared_non_text` is the channel's declaration in the wiring in force
/// ([`AppliedBindings::carries_non_text`]), for either class of channel: the
/// page's wire carries every body, so the declaration is the whole rule.
pub(crate) fn channel_carries(declared_non_text: bool, body: &MessageBody) -> bool {
    body.is_text() || declared_non_text
}

/// The output ports one instance's component kind declares, with the form its
/// specification gives each: the parameters a publish on it names, and whether
/// the class types it `on mqtt`.
///
/// What a publish is judged against before anything about its wiring: a name
/// outside [`contains`](Self::contains) is the component contradicting its own
/// specification, and so is a publish whose parameters or stated options the
/// port's form does not admit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeclaredOutPorts {
    names: BTreeSet<String>,
    parameters: BTreeMap<String, BTreeSet<String>>,
    /// Typed port → the input port its reports arrive on, if any.
    typed: BTreeMap<String, Option<String>>,
}

impl DeclaredOutPorts {
    /// The forms `entry` declares.
    pub fn of(entry: &ComponentEntry) -> Self {
        Self {
            names: entry.declared_out_ports.iter().cloned().collect(),
            parameters: entry
                .port_parameters
                .iter()
                .map(|(port, names)| (port.clone(), names.iter().cloned().collect()))
                .collect(),
            typed: entry.mqtt_typed_ports.clone(),
        }
    }

    /// These ports, `parameters` and `typed` laid over them: `parameters` maps
    /// a port to the names it declares, and every port in `typed` is typed
    /// `on mqtt` with the outcome port beside it.
    #[cfg(test)]
    pub fn with_forms(
        mut self,
        parameters: impl IntoIterator<Item = (String, BTreeSet<String>)>,
        typed: impl IntoIterator<Item = (String, Option<String>)>,
    ) -> Self {
        self.parameters.extend(parameters);
        self.typed.extend(typed);
        self
    }

    /// Whether the specification declares `port`.
    pub fn contains(&self, port: &str) -> bool {
        self.names.contains(port)
    }

    /// The parameter names `port` declares; empty for a port that declares
    /// none and for a name the specification does not declare.
    pub fn parameters(&self, port: &str) -> &BTreeSet<String> {
        static NONE: BTreeSet<String> = BTreeSet::new();
        self.parameters.get(port).unwrap_or(&NONE)
    }

    /// Whether the class declares `port` `on mqtt`.
    pub fn is_typed(&self, port: &str) -> bool {
        self.typed.contains_key(port)
    }
}

#[cfg(test)]
impl FromIterator<String> for DeclaredOutPorts {
    /// Ports that declare no parameters and none of them typed.
    fn from_iter<I: IntoIterator<Item = String>>(names: I) -> Self {
        Self {
            names: names.into_iter().collect(),
            ..Self::default()
        }
    }
}

#[cfg(test)]
impl From<BTreeSet<String>> for DeclaredOutPorts {
    fn from(names: BTreeSet<String>) -> Self {
        names.into_iter().collect()
    }
}

/// Whether `instance`'s port `port` declares parameters in `bindings`: false
/// for an instance or port the document does not declare.
pub(crate) fn port_declares_parameters(
    bindings: &AppliedBindings,
    instance: &str,
    port: &str,
) -> bool {
    bindings
        .declared_out_ports
        .get(instance)
        .is_some_and(|declared| !declared.parameters(port).is_empty())
}

/// One surface's wiring, ready to run on.
///
/// Holds the document it was built from, the body those bytes came in as, and
/// the indexes every hot path reads. Immutable once built: a change of wiring is
/// a new document, and what the kernel does about one is decided by comparing
/// the two rather than by mutating either.
#[derive(Debug)]
pub struct AppliedBindings {
    /// The retained body exactly as delivered, for the wiring-changed
    /// comparison.
    body: String,
    doc: BindingsDocument,
    /// Instance id → index into `doc.components`.
    components: BTreeMap<String, usize>,
    /// Instance id → port → index into `doc.outputs`. Nested rather than keyed
    /// by a `(String, String)` pair so resolving a port is two borrowed probes:
    /// a pair key would have the publish path compose an owned key, and its two
    /// allocations, on every publish.
    outputs: BTreeMap<String, BTreeMap<String, usize>>,
    /// Channel address → indexes into `doc.subscriptions`, in declaration order.
    /// The fan-out table: one arriving envelope is windowed for every binding
    /// listed here, each at its own depths and loudness.
    inputs_by_channel: BTreeMap<String, Vec<usize>>,
    /// Transportable channel → the depths to state when subscribing it, folded
    /// across every binding on it.
    wire_depths: BTreeMap<String, SubscriptionDepths>,
    /// Channel → the depth its page-side store is sized to, both classes.
    store_depths: BTreeMap<String, u64>,
    /// The channels the document declares `non_text`, both classes.
    non_text_channels: BTreeSet<String>,
    /// Transportable channel → its fetch bound, for the channels whose bound
    /// is above zero: the gated channels.
    fetch_bounds: BTreeMap<String, u64>,
    /// Instance id → the ports its component kind declares it may publish to,
    /// with their forms. Shared rather than copied because every activation of
    /// the instance seeds its buffer with the same set.
    declared_out_ports: BTreeMap<String, Arc<DeclaredOutPorts>>,
    /// Instance id → `call` port → index into `doc.calls`. Nested for the same
    /// reason `outputs` is: resolving a call is two borrowed probes, on a path
    /// a guest reaches synchronously.
    calls: BTreeMap<String, BTreeMap<String, usize>>,
    /// Instance id → the capabilities its entry declares, collected once here
    /// rather than re-scanned per question.
    grants: BTreeMap<String, GrantSet>,
}

impl AppliedBindings {
    /// Parse, check and index a retained bindings body.
    ///
    /// One call for all of it because a caller has one answer to every failure —
    /// the capped reload: a body that does not parse, does not validate, or names
    /// depths this build cannot allocate is equally unusable, and there is nothing
    /// to be done with the parts.
    pub fn apply(body: &str) -> Result<Self, BindingsError> {
        let doc = BindingsDocument::parse(body)?;
        Self::index(body.to_string(), doc)
    }

    /// Build the indexes over a validated document, refusing the depths this
    /// build cannot allocate against.
    ///
    /// # Panics
    ///
    /// On a repeated component instance, output port, input port, call port, or
    /// local channel address. All five are refused by [`BindingsDocument::validate`],
    /// which every parse runs, so reaching one here means the index and the
    /// validation disagree about what a well-formed document is.
    fn index(body: String, doc: BindingsDocument) -> Result<Self, BindingsError> {
        let mut components = BTreeMap::new();
        let mut declared_out_ports = BTreeMap::new();
        let mut grants: BTreeMap<String, GrantSet> = BTreeMap::new();
        for (i, c) in doc.components.iter().enumerate() {
            let prior = components.insert(c.instance.clone(), i);
            assert!(
                prior.is_none(),
                "surface client: bindings document declares component instance {} twice",
                c.instance
            );
            grants.insert(c.instance.clone(), c.grants.iter().copied().collect());
            declared_out_ports.insert(c.instance.clone(), Arc::new(DeclaredOutPorts::of(c)));
        }

        let mut outputs: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
        for (i, b) in doc.outputs.iter().enumerate() {
            let prior = outputs
                .entry(b.instance.clone())
                .or_default()
                .insert(b.port.clone(), i);
            assert!(
                prior.is_none(),
                "surface client: bindings document binds output port {}/{} twice",
                b.instance,
                b.port
            );
        }

        let mut calls: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
        for (i, c) in doc.calls.iter().enumerate() {
            let prior = calls
                .entry(c.instance.clone())
                .or_default()
                .insert(c.port.clone(), i);
            assert!(
                prior.is_none(),
                "surface client: bindings document binds call port {}/{} twice",
                c.instance,
                c.port
            );
        }

        let mut inputs_by_channel: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        let mut wire_depths: BTreeMap<String, SubscriptionDepths> = BTreeMap::new();
        let mut store_depths: BTreeMap<String, u64> = BTreeMap::new();

        // A declared confined channel gets a store whether or not anything binds
        // it: the page's own router accepts publishes on it, and the declared
        // ring depth is the floor under what it retains.
        let mut local_addresses = BTreeSet::new();
        let mut non_text_channels = BTreeSet::new();
        for lc in &doc.local_channels {
            assert!(
                local_addresses.insert(lc.channel.as_str()),
                "surface client: bindings document declares local channel {} twice",
                lc.channel
            );
            let depth = store_depths.entry(lc.channel.clone()).or_default();
            *depth = (*depth).max(lc.ring_depth);
            if lc.non_text {
                non_text_channels.insert(lc.channel.clone());
            }
        }
        // A transportable channel's declaration is the directory's, carried in
        // the wire table; the document's validation has proved the table names
        // exactly the transportable channels the bindings do.
        let mut fetch_bounds = BTreeMap::new();
        for wc in &doc.wire_channels {
            if wc.non_text {
                non_text_channels.insert(wc.channel.clone());
            }
            if wc.fetch_bytes > 0 {
                fetch_bounds.insert(wc.channel.clone(), wc.fetch_bytes);
            }
        }

        let mut input_ports = BTreeSet::new();
        for (i, b) in doc.subscriptions.iter().enumerate() {
            assert!(
                input_ports.insert((b.instance.as_str(), b.port.as_str())),
                "surface client: bindings document binds input port {}/{} twice",
                b.instance,
                b.port
            );
            check_sizable(b)?;
            inputs_by_channel
                .entry(b.channel.clone())
                .or_default()
                .push(i);
            // A store has one size per channel, shared by every binding on it:
            // the fold of `max(push_depth, retain_depth)`. Both halves are
            // load-bearing — `retain_depth` is what a binding reads as context
            // and `push_depth` is what it can be handed as new — and the store
            // is the only thing holding either, so a store shallower than a
            // binding's window would silently cap it.
            let depth = store_depths.entry(b.channel.clone()).or_default();
            *depth = (*depth).max(b.push_depth.max(b.retain_depth));
            if channel_is_transportable(&b.channel) {
                let stated = wire_depths
                    .entry(b.channel.clone())
                    .or_insert(SubscriptionDepths {
                        push_depth: 0,
                        retain_depth: 0,
                    });
                stated.push_depth = stated.push_depth.max(b.push_depth);
                stated.retain_depth = stated.retain_depth.max(b.retain_depth);
            }
        }

        // A reserved plane's contract depth is a floor under its store, raised
        // by whatever binds it and never lowered. Applied only to planes this
        // document declares: an undeclared plane has no store to floor.
        for reserved in RESERVED_LOCAL_CHANNELS {
            if let Some(depth) = store_depths.get_mut(reserved.address) {
                *depth = (*depth).max(reserved.ring_depth);
            }
        }

        Ok(Self {
            body,
            doc,
            components,
            outputs,
            inputs_by_channel,
            wire_depths,
            store_depths,
            non_text_channels,
            fetch_bounds,
            declared_out_ports,
            calls,
            grants,
        })
    }

    /// The retained body these bindings were applied from.
    pub fn body(&self) -> &str {
        &self.body
    }

    /// Whether `other` describes the same wiring as these bindings.
    ///
    /// Byte equality of the retained bodies. The document builder reads no clock
    /// and no per-connection data and orders every collection, so a rebuild of
    /// unchanged config produces the same bytes — which makes "the wiring
    /// changed" a comparison the kernel can make without walking two documents
    /// field by field and getting the walk subtly wrong.
    pub fn same_wiring_as(&self, other: &AppliedBindings) -> bool {
        self.body == other.body
    }

    /// The document itself, for the readers that want a field these accessors do
    /// not index.
    pub fn document(&self) -> &BindingsDocument {
        &self.doc
    }

    /// The kernel's own wiring: where its telemetry and error reports go, and
    /// which surface-wide grants it holds.
    pub fn platform(&self) -> &PlatformSection {
        &self.doc.platform
    }

    /// The instance id of this surface's chrome component. Always names a
    /// declared component — the document is refused otherwise.
    pub fn chrome_instance(&self) -> &str {
        &self.doc.chrome_instance
    }

    /// Every declared component instance, in declaration order.
    pub fn components(&self) -> &[ComponentEntry] {
        &self.doc.components
    }

    /// The component entry for `instance`, or `None` if this surface declares no
    /// such instance.
    pub fn component(&self, instance: &str) -> Option<&ComponentEntry> {
        self.components
            .get(instance)
            .map(|&i| &self.doc.components[i])
    }

    /// Whether `instance` is a component this surface declares.
    pub fn is_declared_instance(&self, instance: &str) -> bool {
        self.components.contains_key(instance)
    }

    /// Whether the document grants `grant` to `instance`.
    ///
    /// Read off the parsed index built with the rest of them, so the answer is a
    /// lookup rather than a scan of the entry's words — this is asked on the
    /// guest's synchronous path, once per chained call.
    ///
    /// An instance the surface does not declare holds nothing.
    pub fn instance_granted(&self, instance: &str, grant: ComponentGrant) -> bool {
        self.grants
            .get(instance)
            .is_some_and(|held| held.contains(&grant))
    }

    /// Every page-local channel this surface declares, with the ring depth its
    /// page-local router retains. Local channels have no `[[channel]]` block, so
    /// this table is the only place their parameters come from.
    pub fn local_channels(&self) -> &[LocalChannel] {
        &self.doc.local_channels
    }

    /// Whether the document declares `channel` — page-local or transportable —
    /// a channel that may carry non-text bodies. `false` for every other
    /// channel, declared or not.
    pub fn carries_non_text(&self, channel: &str) -> bool {
        self.non_text_channels.contains(channel)
    }

    /// The largest attachment, in bytes, the page fetches on `channel` before
    /// a delivered message enters its store. `0` — the channel is not gated —
    /// for a page-local channel, a transportable one no binding fetches on, and
    /// a channel the document does not declare.
    pub fn fetch_bound(&self, channel: &str) -> u64 {
        self.fetch_bounds.get(channel).copied().unwrap_or(0)
    }

    /// Every channel whose fetch bound is above zero, in address order.
    pub fn gated_channels(&self) -> impl Iterator<Item = &str> {
        self.fetch_bounds.keys().map(String::as_str)
    }

    /// The output binding `instance` publishes on through `port`, or `None` for
    /// a port this surface does not wire.
    pub fn output(&self, instance: &str, port: &str) -> Option<&OutputBinding> {
        self.outputs
            .get(instance)?
            .get(port)
            .map(|&i| &self.doc.outputs[i])
    }

    /// Every output binding of one instance, in declaration order — what an
    /// activation's publish budget and port table are seeded from.
    pub fn outputs_of<'a>(&'a self, instance: &'a str) -> impl Iterator<Item = &'a OutputBinding> {
        self.doc
            .outputs
            .iter()
            .filter(move |b| b.instance == instance)
    }

    /// The port vocabulary `instance`'s component kind declares it may publish
    /// to — every `out` and `io` port of its specification, wired or not — with
    /// each port's declared parameters and whether it is typed `on mqtt`.
    ///
    /// The set a publish is judged against: a name in it that no output binding
    /// wires is a legal publish onto no channel, and a name outside it is the
    /// component contradicting its own specification.
    ///
    /// # Panics
    ///
    /// On an instance this surface does not declare. Every caller resolved the
    /// instance from the document first, so a miss is a broken kernel invariant.
    pub fn declared_out_ports(&self, instance: &str) -> Arc<DeclaredOutPorts> {
        Arc::clone(self.declared_out_ports.get(instance).unwrap_or_else(|| {
            panic!("surface client: no declared port vocabulary for instance {instance:?}")
        }))
    }

    /// The peer `instance` reaches through its `call` port `port`, or `None` for
    /// a declared `call` port the deployer left unbound — which is what the
    /// kernel answers a guest `unwired` for.
    ///
    /// Always names a declared instance and one of its declared `sync` ports:
    /// the document is refused otherwise.
    pub fn call_target(&self, instance: &str, port: &str) -> Option<&CallBinding> {
        self.calls
            .get(instance)?
            .get(port)
            .map(|&i| &self.doc.calls[i])
    }

    /// Every input binding of one instance, in declaration order — the positions
    /// and subscription references a registration takes.
    pub fn inputs_of<'a>(&'a self, instance: &'a str) -> impl Iterator<Item = &'a Binding> {
        self.doc
            .subscriptions
            .iter()
            .filter(move |b| b.instance == instance)
    }

    /// Every binding on `channel`, in declaration order: the fan-out table for
    /// one arriving envelope. Empty for a channel nothing binds.
    pub fn inputs_on<'a>(&'a self, channel: &'a str) -> impl Iterator<Item = &'a Binding> {
        self.inputs_by_channel
            .get(channel)
            .into_iter()
            .flatten()
            .map(|&i| &self.doc.subscriptions[i])
    }

    /// The depths to state when subscribing `channel` on the wire, folded across
    /// every binding on it, or `None` for a channel this surface does not
    /// subscribe across the wire.
    ///
    /// The fold is the client's half of the two-sided depth story: the server
    /// clamps whatever is stated to its own boot fold, so stating the max across
    /// local readers asks for exactly what some reader can use and no more.
    pub fn wire_depths(&self, channel: &str) -> Option<SubscriptionDepths> {
        self.wire_depths.get(channel).copied()
    }

    /// Every channel this surface subscribes across the wire, address-ordered,
    /// with the depths to state for it.
    pub fn wire_channels(&self) -> impl Iterator<Item = (&str, SubscriptionDepths)> {
        self.wire_depths.iter().map(|(c, d)| (c.as_str(), *d))
    }

    /// The depth the page's store for `channel` is sized to, or `None` for a
    /// channel this surface neither binds nor declares.
    pub fn store_depth(&self, channel: &str) -> Option<u64> {
        self.store_depths.get(channel).copied()
    }

    /// Every channel needing a page-side store, address-ordered, with its depth.
    /// Both classes: a confined channel's store is the channel, and a wire
    /// channel's is what its bindings read their windows out of.
    pub fn store_depths(&self) -> impl Iterator<Item = (&str, u64)> {
        self.store_depths.iter().map(|(c, d)| (c.as_str(), *d))
    }
}

/// Refuse a binding whose depths this build cannot allocate against.
///
/// Both knobs size page memory — `push_depth` a port's queue, `retain_depth` the
/// context window read out of the store — so both must be representable as a
/// `usize` here. The answer is target-dependent (`usize` is 32-bit on the wasm
/// target), which is why it is asked at the consumer rather than in the schema
/// the server also validates against. Checked once, so the sizing paths convert
/// infallibly.
///
/// `0` is legal on either knob: a depth-0 binding is context-only, with no queue
/// to size and no window to fill.
fn check_sizable(b: &Binding) -> Result<(), BindingsError> {
    check_sizable_within(b, max_sizable_depth())
}

/// The deepest binding this build can allocate against, in the document's `u64`
/// currency.
///
/// A function rather than a constant because the bound is the whole
/// target-dependence: on a 64-bit build it refuses nothing, so the refusals below
/// are reachable only by driving [`check_sizable_within`] against a smaller
/// bound.
fn max_sizable_depth() -> u64 {
    u64::try_from(usize::MAX).expect("usize fits u64 on every target this builds for")
}

/// [`check_sizable`] against a stated bound.
fn check_sizable_within(b: &Binding, max: u64) -> Result<(), BindingsError> {
    if b.push_depth > max {
        return Err(format!(
            "bindings document binding {}/{} on {} declares an unusable push_depth: {}",
            b.instance, b.port, b.channel, b.push_depth
        ));
    }
    if b.retain_depth > max {
        return Err(format!(
            "bindings document binding {}/{} on {} declares an unusable retain_depth: {}",
            b.instance, b.port, b.channel, b.retain_depth
        ));
    }
    Ok(())
}
