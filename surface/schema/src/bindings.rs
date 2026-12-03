//! The bindings document: a surface's boot-resolved wiring, carried as a
//! retained message on its per-surface config channel.
//!
//! The server builds one document per surface at boot and publishes it; the
//! kernel subscribes to the config channel, parses the retained copy, and
//! applies it. The document is the surface application layer's whole
//! configuration: the component instances to mount, the input and output
//! bindings, the page-local channel table, the chrome singleton, and the
//! [`PlatformSection`] of kernel-level addresses and grants.
//!
//! **Determinism.** The body is a pure function of boot-resolved config: no
//! clock reads, no per-connection data, no map iteration order that a rebuild
//! could permute ([`ComponentEntry::config`] is a `BTreeMap`, every other
//! collection is a declaration-ordered `Vec`). Two boots on the same config
//! produce byte-identical bodies, which is what lets the kernel compare a
//! freshly delivered document against the one it is running on and reload only
//! on a real difference.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use brenn_envelope::is_local_channel;
use brenn_envelope::port_parameters::MAX_PORT_PARAMETERS;

use crate::{
    Binding, CallBinding, ComponentEntry, LocalChannel, LogLevel, OutputBinding, PAGE_BLOB_BYTES,
    WireChannel, is_reserved_local_namespace, reserved_local_channel, surface_bindable_address,
    wire_bound_address,
};

/// The body-schema version stamped on every bindings document. Bumped whenever
/// the document's shape changes; a reader that does not recognize the value
/// refuses the document rather than guessing at its fields.
pub const BINDINGS_DOCUMENT_VERSION: u32 = 9;

/// Lowest admissible [`PlatformSection::status_interval_secs`]. The status
/// channel is a heartbeat, not a meter: below this the kernel would write
/// high-frequency data onto a retained channel.
pub const STATUS_INTERVAL_SECS_MIN: u32 = 5;

/// Highest admissible [`PlatformSection::status_interval_secs`]. Past an hour a
/// heartbeat says nothing about liveness.
pub const STATUS_INTERVAL_SECS_MAX: u32 = 3600;

/// One surface's boot-resolved wiring.
///
/// Strict on parse: an unrecognized field is a refusal, not a shrug. Both ends
/// of a live surface are built together, so a field this reader does not know
/// means the document was written by something other than the matching server —
/// exactly the case where guessing is worse than stopping. The entry structs
/// ([`ComponentEntry`], [`Binding`], [`OutputBinding`], [`LocalChannel`]) live
/// at the crate root because the page-local planes name them too; the strictness
/// is stated once, here, on the document that carries them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingsDocument {
    /// Body-schema version; [`BINDINGS_DOCUMENT_VERSION`] for a document this
    /// build can read.
    pub v: u32,
    /// Mounted component instances, declaration order. Each names its `instance`
    /// id (the routing/mount key) and its component `kind` — the component kind
    /// that names the artifact the page instantiates. One kind may back several
    /// instances.
    pub components: Vec<ComponentEntry>,
    /// Channel → instance/port.
    pub subscriptions: Vec<Binding>,
    /// Instance/port → channel, each carrying the port's default urgency.
    pub outputs: Vec<OutputBinding>,
    /// Instance/port → instance/port: the calls this surface's components may
    /// raise on each other. No channel is involved, so these appear in no
    /// subscription and no router table; the kernel resolves a `calls.call` to
    /// the peer named here and answers `unwired` for a port absent from it.
    pub calls: Vec<CallBinding>,
    /// Every distinct `local:` channel some binding above names, with the ring
    /// depth its page-local router must retain. Page-local channels have no
    /// `[[channel]]` block and no directory entry — the per-surface config block
    /// *is* the declaration — so this table is the only place their per-channel
    /// parameters can be resolved. Deduped, in first-binding order.
    pub local_channels: Vec<LocalChannel>,
    /// Every distinct transportable channel some binding above names, with the
    /// directory's declaration of whether it may carry non-text bodies. The
    /// page learns a transportable channel's declaration from nowhere else.
    /// Deduped, in first-binding order (subscriptions, then outputs).
    pub wire_channels: Vec<WireChannel>,
    /// The `instance` id of this surface's chrome component: the singleton the
    /// kernel treats specially (pre-chrome connect-indicator handoff and
    /// chrome-death-is-fatal). One field rather than a per-entry flag makes the
    /// singleton invariant unrepresentable-wrong. Always names an instance in
    /// [`components`](Self::components) — every surface has exactly one chrome
    /// component, so an empty or unknown id is a refused document rather than a
    /// chromeless surface.
    pub chrome_instance: String,
    /// The kernel's own wiring, as opposed to the components'.
    pub platform: PlatformSection,
}

/// The kernel-level half of a bindings document: where the kernel's own
/// telemetry and error reports go.
///
/// It carries no capability flags. What a page's components may do is stated
/// per component in [`ComponentEntry::grants`](crate::ComponentEntry::grants) —
/// a page-wide flag every component reads alike gates nothing.
///
/// Addresses are explicit rather than derived. The kernel cannot know the
/// operator's channel prefix, and a client that reconstructs addresses from a
/// naming convention is a second implementation of that convention.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlatformSection {
    /// Where the kernel publishes its viewport document.
    pub geometry_channel: String,
    /// Where the kernel publishes its status document.
    pub status_channel: String,
    /// Status document cadence, seconds. The kernel emits a snapshot on this
    /// interval (and immediately on any transition into `failed`). The operator
    /// tunes it; there is no off state.
    pub status_interval_secs: u32,
    /// Where the kernel publishes error reports, or `None` when the surface
    /// declares no error-report channel — in which case the kernel reports
    /// nothing and keeps its console copy only.
    pub error_channel: Option<String>,
    /// The lowest level admitted to `error_channel`: a report is published iff
    /// `level >= floor`. `None` exactly when `error_channel` is `None`.
    pub error_report_floor: Option<LogLevel>,
}

/// Why a bindings document was refused. Carries a rendered message rather than
/// a code: the reader answers every one of these the same way, and the message
/// is what reaches the report a human reads.
pub type BindingsError = String;

impl BindingsDocument {
    /// Serialize to the retained body, byte-stable per the module's determinism
    /// rule.
    ///
    /// # Panics
    ///
    /// If the document does not serialize — impossible for these types (no
    /// non-string map keys, no floats, no custom `Serialize`), so a failure is a
    /// broken invariant rather than a condition to handle.
    pub fn to_body(&self) -> String {
        serde_json::to_string(self).expect("bindings document serializes to JSON")
    }

    /// Parse and validate a retained body.
    ///
    /// Three refusals in one call because a caller has the same answer to all
    /// three — a document that does not parse, does not carry this build's
    /// version, or does not satisfy [`validate`](Self::validate) is equally
    /// unusable, and there is nothing a reader can do with the parts.
    pub fn parse(body: &str) -> Result<Self, BindingsError> {
        let doc: Self = serde_json::from_str(body)
            .map_err(|e| format!("bindings document does not parse: {e}"))?;
        if doc.v != BINDINGS_DOCUMENT_VERSION {
            return Err(format!(
                "bindings document declares schema version {} — this build reads {}",
                doc.v, BINDINGS_DOCUMENT_VERSION
            ));
        }
        doc.validate()?;
        Ok(doc)
    }

    /// Every channel a binding names that the wire table must declare
    /// ([`wire_bound_address`]), in first-binding order — subscriptions, then
    /// outputs — repeats included.
    pub fn bound_wire_channels(&self) -> impl Iterator<Item = &str> {
        self.subscriptions
            .iter()
            .map(|b| b.channel.as_str())
            .chain(self.outputs.iter().map(|b| b.channel.as_str()))
            .filter(|c| wire_bound_address(c))
    }

    /// Check the document's internal consistency.
    ///
    /// Every rule here holds by construction on the writing side, so a failure
    /// names a broken writer, never a tolerable difference of opinion. Run on
    /// both sides for that reason: the builder proves what it wrote and the
    /// reader refuses to run on wiring it cannot resolve.
    ///
    /// Not checked here: that each `push_depth` fits the reader's `usize`. That
    /// answer is target-dependent (the wasm target's `usize` is 32-bit), so it
    /// belongs to the consumer sizing the queue, not to a shared schema rule
    /// whose verdict would differ per build.
    pub fn validate(&self) -> Result<(), BindingsError> {
        // The instance id is the mount key and the routing key; two entries
        // claiming one id leave both meanings ambiguous.
        let mut instances = BTreeSet::new();
        for c in &self.components {
            if !instances.insert(&c.instance) {
                return Err(format!(
                    "bindings document declares component instance {} twice",
                    c.instance
                ));
            }
        }
        // The declared vocabulary is sorted and duplicate-free by contract, and
        // the contract is load-bearing: the reader diffs a freshly delivered
        // document against the running one and reloads only on a real
        // difference, so an unstable order is a reload on every delivery with
        // no behavioural difference to point at it.
        for c in &self.components {
            if c.declared_out_ports.windows(2).any(|w| w[0] >= w[1]) {
                return Err(format!(
                    "bindings document declares component instance {}'s port vocabulary {:?}, \
                     which is not sorted and duplicate-free",
                    c.instance, c.declared_out_ports
                ));
            }
            if c.sync_ports.windows(2).any(|w| w[0] >= w[1]) {
                return Err(format!(
                    "bindings document declares component instance {}'s sync vocabulary {:?}, \
                     which is not sorted and duplicate-free",
                    c.instance, c.sync_ports
                ));
            }
            if c.call_ports.windows(2).any(|w| w[0] >= w[1]) {
                return Err(format!(
                    "bindings document declares component instance {}'s call vocabulary {:?}, \
                     which is not sorted and duplicate-free",
                    c.instance, c.call_ports
                ));
            }
        }
        // The port forms. Every parameterized or typed port is a declared
        // outbound port; every parameter list is sorted, duplicate-free and of
        // a length a port may declare; every outcome port is one some input
        // binding of the same instance names. The kernel judges each publish
        // against these, so a form the writer could not have produced would
        // trap a component that did nothing wrong.
        for c in &self.components {
            for (port, params) in &c.port_parameters {
                if !c.declared_out_ports.contains(port) {
                    return Err(format!(
                        "bindings document declares parameters of component instance {}'s port \
                         {port}, which its declared port vocabulary does not contain",
                        c.instance
                    ));
                }
                if !(1..=MAX_PORT_PARAMETERS).contains(&params.len())
                    || params.windows(2).any(|w| w[0] >= w[1])
                {
                    return Err(format!(
                        "bindings document declares component instance {}'s port {port} with \
                         parameters {params:?}, which is not 1 to {MAX_PORT_PARAMETERS} sorted, \
                         duplicate-free names",
                        c.instance
                    ));
                }
            }
            for (port, outcome_port) in &c.mqtt_typed_ports {
                if !c.declared_out_ports.contains(port) {
                    return Err(format!(
                        "bindings document declares component instance {}'s port {port} typed, \
                         which its declared port vocabulary does not contain",
                        c.instance
                    ));
                }
                if let Some(outcome_port) = outcome_port
                    && !self
                        .subscriptions
                        .iter()
                        .any(|b| b.instance == c.instance && b.port == *outcome_port)
                {
                    return Err(format!(
                        "bindings document names {}/{outcome_port} as the outcome port of typed \
                         port {port}, which no subscription of that instance names",
                        c.instance
                    ));
                }
            }
        }
        // A port publishes onto one channel. Two entries for one port would make
        // a component's publish resolve to whichever the reader indexed first,
        // which is a coin toss dressed as configuration.
        let mut output_ports = BTreeSet::new();
        for b in &self.outputs {
            if !output_ports.insert((&b.instance, &b.port)) {
                return Err(format!(
                    "bindings document binds output port {}/{} twice",
                    b.instance, b.port
                ));
            }
        }
        // An input port reads one channel; a duplicate entry produces double
        // activations and double loss accounting.
        let mut input_ports = BTreeSet::new();
        for b in &self.subscriptions {
            if !input_ports.insert((&b.instance, &b.port)) {
                return Err(format!(
                    "bindings document binds input port {}/{} twice",
                    b.instance, b.port
                ));
            }
        }
        // A bound output port must be one its component's specification declares.
        // The writer resolves bindings against that specification, so a binding
        // outside it means the resolver and the vocabulary it lowered disagree —
        // and the kernel would then have a bound port it must refuse to publish
        // on. Walks the components once into a lookup: a nested scan would be
        // quadratic on a page with many instances and many ports.
        let declared: BTreeMap<&String, &Vec<String>> = self
            .components
            .iter()
            .map(|c| (&c.instance, &c.declared_out_ports))
            .collect();
        for b in &self.outputs {
            // An instance absent from the component list is caught below, with
            // the inputs, in one message about the same mistake.
            if let Some(ports) = declared.get(&b.instance)
                && !ports.contains(&b.port)
            {
                return Err(format!(
                    "bindings document binds output port {}/{}, which the component's declared \
                     port vocabulary does not contain",
                    b.instance, b.port
                ));
            }
        }
        // A `call` port reaches one peer. Two entries for one port would make
        // the target of a call whichever the reader indexed first.
        let mut bound_call_ports = BTreeSet::new();
        for c in &self.calls {
            if !bound_call_ports.insert((&c.instance, &c.port)) {
                return Err(format!(
                    "bindings document binds call port {}/{} twice",
                    c.instance, c.port
                ));
            }
        }
        // Both ends of a call must be instances this document declares, and the
        // port that answers must be one the callee's specification declares
        // `sync`.
        let sync: BTreeMap<&String, &Vec<String>> = self
            .components
            .iter()
            .map(|c| (&c.instance, &c.sync_ports))
            .collect();
        for c in &self.calls {
            let Some(caller) = self.components.iter().find(|e| e.instance == c.instance) else {
                return Err(format!(
                    "bindings document binds call port {}/{}, naming an instance absent from \
                     the component list",
                    c.instance, c.port
                ));
            };
            // A binding names a port the caller's kind declares `call`. Wiring
            // a name outside that vocabulary would give the kernel a target for
            // a port the guest can only trap on.
            if !caller.call_ports.contains(&c.port) {
                return Err(format!(
                    "bindings document binds call port {}/{}, which the caller's declared call \
                     vocabulary does not contain",
                    c.instance, c.port
                ));
            }
            match sync.get(&c.target_instance) {
                None => {
                    return Err(format!(
                        "bindings document wires call port {}/{} to instance {}, which is \
                         absent from the component list",
                        c.instance, c.port, c.target_instance
                    ));
                }
                Some(ports) if !ports.contains(&c.target_port) => {
                    return Err(format!(
                        "bindings document wires call port {}/{} to {}/{}, which the target's \
                         declared sync vocabulary does not contain",
                        c.instance, c.port, c.target_instance, c.target_port
                    ));
                }
                Some(_) => {}
            }
        }
        // And the one rule about the graph rather than about an edge. The kernel
        // *asserts* this one when a call is raised — a panic inside a component's
        // entry, at whatever moment a gesture first reaches the cycle, which
        // takes the tab with it. Every other structural rule of this document is
        // read here so that a writer the server did not write is refused at the
        // seam; this one is read here so the refusal happens instead of the
        // panic.
        if let Some(cycle) = call_cycle(&self.calls) {
            return Err(format!(
                "bindings document wires a cycle of calls {}; a caller waits for its callee, \
                 so a cycle is a deadlock",
                cycle.join(" -> ")
            ));
        }
        // A confined channel's ring depth is one number. Two entries for one
        // address state two, and a reader folding them by `max` would resolve the
        // disagreement by silently picking a winner.
        let mut local_addresses = BTreeSet::new();
        for lc in &self.local_channels {
            if !local_addresses.insert(&lc.channel) {
                return Err(format!(
                    "bindings document declares local channel {} twice",
                    lc.channel
                ));
            }
        }
        // Only an unreserved page-local channel belongs in this table with
        // `non_text`: a transportable channel's declaration is the directory's
        // and is carried in `wire_channels`, and the kernel and chrome read
        // every reserved plane as text, so a declaration there would admit a
        // body some reader cannot represent.
        for lc in &self.local_channels {
            if lc.non_text
                && (!is_local_channel(&lc.channel) || is_reserved_local_namespace(&lc.channel))
            {
                return Err(format!(
                    "bindings document declares {} `non_text`, which only an unreserved \
                     page-local channel may be",
                    lc.channel
                ));
            }
        }
        // Inputs and outputs are separate structs (an output carries a default
        // urgency an input has nothing to say about), and the channel rules read
        // only the address — so walk the channels, not the bindings.
        let binding_channels = self
            .subscriptions
            .iter()
            .map(|b| &b.channel)
            .chain(self.outputs.iter().map(|b| &b.channel));
        for channel in binding_channels {
            // Only surface-bindable channels belong in a bindings document;
            // anything else was not written by a healthy builder.
            if !surface_bindable_address(channel) {
                return Err(format!(
                    "bindings document binds channel {channel}, whose scheme is not surface-bindable"
                ));
            }
            // A local binding's channel must appear in the router table, which is
            // the only place its ring depth can come from (local channels have no
            // `[[channel]]` block). Checked here so the router can index its
            // rings infallibly: past this point a resolved local binding always
            // has a ring.
            if is_local_channel(channel)
                && !self.local_channels.iter().any(|lc| lc.channel == *channel)
            {
                return Err(format!(
                    "bindings document binds local channel {channel} but declares no router \
                     entry for it"
                ));
            }
        }
        // The wire table states each transportable channel's declaration once,
        // and states it for exactly the transportable channels the bindings
        // name: an entry nothing binds, or a bound channel with no entry, means
        // the table and the bindings were not written from one plan.
        let mut wire_addresses = BTreeSet::new();
        for wc in &self.wire_channels {
            if !wire_addresses.insert(wc.channel.as_str()) {
                return Err(format!(
                    "bindings document declares wire channel {} twice",
                    wc.channel
                ));
            }
            if !wire_bound_address(&wc.channel) {
                return Err(format!(
                    "bindings document declares wire channel {}, which is not a transportable \
                     surface-bindable address",
                    wc.channel
                ));
            }
            if wc.fetch_bytes > PAGE_BLOB_BYTES {
                return Err(format!(
                    "bindings document declares wire channel {} with fetch bound {} bytes, over \
                     the page's {PAGE_BLOB_BYTES}",
                    wc.channel, wc.fetch_bytes
                ));
            }
        }
        let bound_wire: BTreeSet<&str> = self.bound_wire_channels().collect();
        if let Some(missing) = bound_wire.difference(&wire_addresses).next() {
            return Err(format!(
                "bindings document binds transportable channel {missing} but declares no wire \
                 channel entry for it"
            ));
        }
        if let Some(unbound) = wire_addresses.difference(&bound_wire).next() {
            return Err(format!(
                "bindings document declares wire channel {unbound}, which no binding names"
            ));
        }
        // A reserved control plane's ring depth is contract-fixed, so a router
        // entry that restates it must restate it *exactly*. Never silently
        // honoured: the depth is the plane's semantics, not a tunable —
        // `link-state` at 0 would kill the late-attach replay the plane exists
        // for, and `toast` above 0 would resurface stale events to a late chrome.
        for lc in &self.local_channels {
            if let Some(reserved) = reserved_local_channel(&lc.channel)
                && lc.ring_depth != reserved.ring_depth
            {
                return Err(format!(
                    "bindings document declares reserved local channel {} at ring depth {}, but \
                     the contract fixes it at {}",
                    lc.channel, lc.ring_depth, reserved.ring_depth
                ));
            }
        }
        // Every binding's instance must appear in the component list. Checked
        // here so a local publish can derive an identity infallibly: past this
        // point every resolvable binding has a declared instance, and an
        // unattributable publish is what the identity model exists to prevent.
        let binding_instances = self
            .subscriptions
            .iter()
            .map(|b| (&b.instance, &b.port, &b.channel))
            .chain(
                self.outputs
                    .iter()
                    .map(|b| (&b.instance, &b.port, &b.channel)),
            );
        for (instance, port, channel) in binding_instances {
            if !self.components.iter().any(|c| c.instance == *instance) {
                return Err(format!(
                    "bindings document binds {instance}/{port} on {channel}, naming an instance \
                     absent from the component list"
                ));
            }
        }
        // The chrome singleton must resolve too, and for a sharper reason than
        // the bindings do: the kernel's chrome rules key on an exact match
        // against this id, so an id naming nobody does not fail loudly — it
        // quietly leaves the page with no chrome, no chrome-death-is-fatal, and
        // no takeover authority. Empty is refused with the rest: a surface
        // always declares exactly one chrome component, so an empty id is a
        // broken writer, not a chromeless profile.
        if !self
            .components
            .iter()
            .any(|c| c.instance == self.chrome_instance)
        {
            return Err(format!(
                "bindings document names chrome instance {:?}, which is absent from the component \
                 list",
                self.chrome_instance
            ));
        }
        // An error-report floor without a channel names a level for nowhere, and
        // a channel without a floor leaves the kernel no admission rule. Both are
        // resolved from one operator declaration, so a half-set pair is a broken
        // builder.
        match (
            &self.platform.error_channel,
            self.platform.error_report_floor,
        ) {
            (Some(_), Some(_)) | (None, None) => {}
            (Some(channel), None) => {
                return Err(format!(
                    "bindings document declares error channel {channel} with no report floor"
                ));
            }
            (None, Some(floor)) => {
                return Err(format!(
                    "bindings document declares error report floor {} with no error channel",
                    floor.as_wire_str()
                ));
            }
        }
        // The platform addresses are the kernel's own publish targets and it
        // publishes them across the wire, so each must name a surface-bindable
        // channel that crosses it — an empty, unbindable, or page-local address
        // would be accepted here and discovered as a refused publish later, far
        // from the writer that wrote it. Checked for the same reason the binding
        // channels are: the reader acts on these addresses.
        let platform_channels = [
            ("geometry_channel", &self.platform.geometry_channel),
            ("status_channel", &self.platform.status_channel),
        ]
        .into_iter()
        .chain(
            self.platform
                .error_channel
                .iter()
                .map(|channel| ("error_channel", channel)),
        );
        for (field, channel) in platform_channels {
            if !surface_bindable_address(channel) || is_local_channel(channel) {
                return Err(format!(
                    "bindings document names {field} {channel:?}, which is not a channel the \
                     kernel can publish across the wire"
                ));
            }
        }
        // The cadence arms a timer. Zero would spin it; an unbounded value would
        // silence the heartbeat the status channel exists to carry.
        if !(STATUS_INTERVAL_SECS_MIN..=STATUS_INTERVAL_SECS_MAX)
            .contains(&self.platform.status_interval_secs)
        {
            return Err(format!(
                "bindings document declares status_interval_secs {}, outside \
                 {STATUS_INTERVAL_SECS_MIN}..={STATUS_INTERVAL_SECS_MAX}",
                self.platform.status_interval_secs
            ));
        }
        Ok(())
    }
}

/// A cycle in a document's `call` graph, spelled out, or `None` where there is
/// none.
///
/// The ordinary three-colour depth-first search, and the same rule the resolver
/// and the boot backstop each state in their own terms. An instance calling
/// itself is the one-node case and needs no separate reading. Walked with an
/// explicit stack rather than by recursion: this reads a document the kernel did
/// not write, and a chain of instances is exactly as long as that document says.
fn call_cycle(calls: &[CallBinding]) -> Option<Vec<String>> {
    let mut out: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for call in calls {
        out.entry(call.instance.as_str())
            .or_default()
            .push(call.target_instance.as_str());
    }
    // 0 unvisited, 1 on the current path, 2 finished.
    let mut state: BTreeMap<&str, u8> = BTreeMap::new();
    let mut path: Vec<&str> = Vec::new();
    for call in calls {
        let start = call.instance.as_str();
        if state.get(start).copied().unwrap_or(0) != 0 {
            continue;
        }
        state.insert(start, 1);
        path.push(start);
        // Each frame is a node and the index of the edge it walks next.
        let mut stack: Vec<(&str, usize)> = vec![(start, 0)];
        while let Some((node, edge)) = stack.pop() {
            let Some(&target) = out.get(node).and_then(|targets| targets.get(edge)) else {
                state.insert(node, 2);
                path.pop();
                continue;
            };
            stack.push((node, edge + 1));
            match state.get(target).copied().unwrap_or(0) {
                1 => {
                    let from = path
                        .iter()
                        .position(|node| *node == target)
                        .expect("a node coloured on-path is on the path");
                    let mut cycle: Vec<String> =
                        path[from..].iter().map(|node| node.to_string()).collect();
                    cycle.push(target.to_string());
                    return Some(cycle);
                }
                2 => {}
                _ => {
                    state.insert(target, 1);
                    path.push(target);
                    stack.push((target, 0));
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::{LOCAL_THEME_CHANNEL, NoiseLevel, Urgency};

    fn component(instance: &str) -> ComponentEntry {
        ComponentEntry {
            instance: instance.to_string(),
            kind: "protobar".to_string(),
            parked_batch_depth: 4,
            config: BTreeMap::new(),
            grants: vec![],
            declared_out_ports: vec!["alt".to_string(), "out".to_string()],
            sync_ports: vec!["press".to_string()],
            call_ports: vec![],
            port_parameters: BTreeMap::new(),
            mqtt_typed_ports: BTreeMap::new(),
        }
    }

    fn subscription(instance: &str, channel: &str) -> Binding {
        Binding {
            channel: channel.to_string(),
            instance: instance.to_string(),
            port: "in".to_string(),
            push_depth: 8,
            retain_depth: 2,
            noise: NoiseLevel::Metered,
        }
    }

    fn output(instance: &str, channel: &str) -> OutputBinding {
        OutputBinding {
            channel: channel.to_string(),
            instance: instance.to_string(),
            port: "out".to_string(),
            urgency: Urgency::Normal,
            fill_mt: 1_000,
            capacity_mt: 4_000,
        }
    }

    fn wire(channel: &str, non_text: bool) -> WireChannel {
        WireChannel {
            channel: channel.to_string(),
            non_text,
            fetch_bytes: 0,
        }
    }

    /// A valid document: a bound component plus the chrome singleton, one
    /// durable input, one local output, and a fully declared platform section.
    fn doc() -> BindingsDocument {
        BindingsDocument {
            v: BINDINGS_DOCUMENT_VERSION,
            components: vec![component("p1"), component("chrome")],
            subscriptions: vec![subscription("p1", "brenn:site.bar.in")],
            outputs: vec![output("p1", LOCAL_THEME_CHANNEL)],
            local_channels: vec![LocalChannel {
                channel: LOCAL_THEME_CHANNEL.to_string(),
                ring_depth: reserved_local_channel(LOCAL_THEME_CHANNEL)
                    .expect("the theme plane is reserved")
                    .ring_depth,
                non_text: false,
            }],
            wire_channels: vec![wire("brenn:site.bar.in", false)],
            calls: vec![],
            chrome_instance: "chrome".to_string(),
            platform: PlatformSection {
                geometry_channel: "brenn:site.surface.bar.geometry".to_string(),
                status_channel: "brenn:site.surface.bar.status".to_string(),
                status_interval_secs: 60,
                error_channel: Some("brenn:site.surface.bar.errors".to_string()),
                error_report_floor: Some(LogLevel::Warn),
            },
        }
    }

    /// [`doc`] with `p1` calling the chrome's declared `resolve` port.
    fn doc_with_call() -> BindingsDocument {
        let mut doc = doc();
        doc.components[0].call_ports = vec!["lookup".to_string()];
        doc.components[1].sync_ports = vec!["resolve".to_string()];
        doc.calls = vec![CallBinding {
            instance: "p1".to_string(),
            port: "lookup".to_string(),
            target_instance: "chrome".to_string(),
            target_port: "resolve".to_string(),
        }];
        doc
    }

    #[test]
    fn a_call_binding_round_trips_through_its_body() {
        let doc = doc_with_call();
        assert_eq!(BindingsDocument::parse(&doc.to_body()).unwrap(), doc);
    }

    #[test]
    fn rejects_a_repeated_call_port() {
        let mut doc = doc_with_call();
        doc.calls.push(doc.calls[0].clone());
        let err = doc.validate().expect_err("a call port reaches one peer");
        assert!(err.contains("lookup") && err.contains("twice"), "{err}");
    }

    #[test]
    fn rejects_a_call_from_an_undeclared_instance() {
        let mut doc = doc_with_call();
        doc.calls[0].instance = "stranger".to_string();
        let err = doc
            .validate()
            .expect_err("both ends are declared instances");
        assert!(err.contains("stranger"), "{err}");
    }

    #[test]
    fn rejects_a_call_to_an_undeclared_instance() {
        let mut doc = doc_with_call();
        doc.calls[0].target_instance = "stranger".to_string();
        let err = doc
            .validate()
            .expect_err("both ends are declared instances");
        assert!(err.contains("stranger"), "{err}");
    }

    #[test]
    fn rejects_a_call_from_a_port_outside_the_callers_call_vocabulary() {
        let mut doc = doc_with_call();
        doc.calls[0].port = "unspoken".to_string();
        let err = doc
            .validate()
            .expect_err("a call is made through a declared call port");
        assert!(err.contains("call vocabulary"), "{err}");
    }

    /// [`doc`] with `p1`'s `out` port declaring `room` and `lamp`, and `alt`
    /// typed with its outcomes arriving on `in`.
    fn doc_with_port_forms() -> BindingsDocument {
        let mut doc = doc();
        doc.components[0].port_parameters = BTreeMap::from([(
            "out".to_string(),
            vec!["lamp".to_string(), "room".to_string()],
        )]);
        doc.components[0].mqtt_typed_ports =
            BTreeMap::from([("alt".to_string(), Some("in".to_string()))]);
        doc
    }

    #[test]
    fn port_forms_round_trip_through_the_body() {
        let doc = doc_with_port_forms();
        doc.validate().expect("the forms are legal");
        assert_eq!(BindingsDocument::parse(&doc.to_body()).unwrap(), doc);
        let mut unwired = doc_with_port_forms();
        unwired.components[0].mqtt_typed_ports = BTreeMap::from([("alt".to_string(), None)]);
        unwired
            .validate()
            .expect("a typed port with no outcome port is legal");
    }

    #[test]
    fn rejects_each_illegal_port_form() {
        type Mutation = fn(&mut ComponentEntry);
        let cases: [(&str, Mutation, &str); 7] = [
            (
                "parameters of an undeclared port",
                |c| {
                    c.port_parameters
                        .insert("absent".to_string(), vec!["room".to_string()]);
                },
                "declared port vocabulary does not contain",
            ),
            (
                "no parameters",
                |c| {
                    c.port_parameters.insert("out".to_string(), vec![]);
                },
                "sorted, duplicate-free names",
            ),
            (
                "nine parameters",
                |c| {
                    c.port_parameters
                        .insert("out".to_string(), ('a'..='i').map(String::from).collect());
                },
                "sorted, duplicate-free names",
            ),
            (
                "unsorted parameters",
                |c| {
                    c.port_parameters.insert(
                        "out".to_string(),
                        vec!["room".to_string(), "lamp".to_string()],
                    );
                },
                "sorted, duplicate-free names",
            ),
            (
                "a repeated parameter",
                |c| {
                    c.port_parameters.insert(
                        "out".to_string(),
                        vec!["lamp".to_string(), "lamp".to_string()],
                    );
                },
                "sorted, duplicate-free names",
            ),
            (
                "an undeclared typed port",
                |c| {
                    c.mqtt_typed_ports.insert("absent".to_string(), None);
                },
                "declared port vocabulary does not contain",
            ),
            (
                "an outcome port no subscription names",
                |c| {
                    c.mqtt_typed_ports
                        .insert("alt".to_string(), Some("elsewhere".to_string()));
                },
                "which no subscription of that instance names",
            ),
        ];
        for (what, mutate, needle) in cases {
            let mut doc = doc_with_port_forms();
            mutate(&mut doc.components[0]);
            let err = doc.validate().expect_err(what);
            assert!(err.contains(needle), "{what}: {err}");
        }
        // An outcome port is the same instance's: another instance's input of
        // that name does not answer for it.
        let mut doc = doc_with_port_forms();
        doc.subscriptions[0].instance = "chrome".to_string();
        let err = doc
            .validate()
            .expect_err("another instance's input is not this one's outcome port");
        assert!(err.contains("no subscription of that instance"), "{err}");
    }

    #[test]
    fn rejects_an_unsorted_call_vocabulary() {
        let mut doc = doc_with_call();
        doc.components[0].call_ports = vec!["lookup".to_string(), "ask".to_string()];
        let err = doc
            .validate()
            .expect_err("the declared vocabulary is sorted and duplicate-free");
        assert!(err.contains("call vocabulary"), "{err}");
    }

    /// The kernel asserts this one when the call is raised, so a document that
    /// carries it is a panic inside a component's entry deferred to whenever a
    /// gesture first reaches it. Refused here instead.
    #[test]
    fn rejects_a_self_call() {
        let mut doc = doc_with_call();
        doc.components[0].sync_ports = vec!["lookup".to_string()];
        doc.calls[0].target_instance = "p1".to_string();
        doc.calls[0].target_port = "lookup".to_string();
        let err = doc
            .validate()
            .expect_err("an instance does not call itself");
        assert!(err.contains("p1 -> p1"), "{err}");
    }

    #[test]
    fn rejects_a_call_cycle() {
        let mut doc = doc_with_call();
        doc.components[1].call_ports = vec!["back".to_string()];
        doc.components[0].sync_ports = vec!["answer".to_string()];
        doc.calls.push(CallBinding {
            instance: "chrome".to_string(),
            port: "back".to_string(),
            target_instance: "p1".to_string(),
            target_port: "answer".to_string(),
        });
        let err = doc.validate().expect_err("a cycle of calls is a deadlock");
        assert!(err.contains("p1 -> chrome -> p1"), "{err}");
    }

    #[test]
    fn rejects_a_call_to_a_port_outside_the_targets_sync_vocabulary() {
        let mut doc = doc_with_call();
        doc.calls[0].target_port = "unheard".to_string();
        let err = doc
            .validate()
            .expect_err("a call is answered by a declared sync port");
        assert!(err.contains("sync vocabulary"), "{err}");
    }

    #[test]
    fn round_trips_through_its_body() {
        let doc = doc();
        assert_eq!(BindingsDocument::parse(&doc.to_body()).unwrap(), doc);
    }

    /// The determinism rule the reload check rests on: same input, same bytes.
    /// Rebuilt from scratch rather than cloned, so a field that serialized from
    /// an unordered collection would show up as a flake here.
    #[test]
    fn body_is_byte_stable_across_rebuilds() {
        assert_eq!(doc().to_body(), doc().to_body());
    }

    /// A config map is a `BTreeMap`, so its bytes follow key order rather than
    /// insertion order — the one collection in the document a rebuild could
    /// otherwise permute.
    #[test]
    fn config_map_serializes_in_key_order() {
        let mut a = doc();
        let mut b = doc();
        for (k, v) in [("zeta", "1"), ("alpha", "2"), ("mid", "3")] {
            a.components[0].config.insert(k.to_string(), v.to_string());
        }
        for (k, v) in [("mid", "3"), ("alpha", "2"), ("zeta", "1")] {
            b.components[0].config.insert(k.to_string(), v.to_string());
        }
        assert_eq!(a.to_body(), b.to_body());
        let body = a.to_body();
        let alpha = body.find("alpha").expect("the map reaches the body");
        let mid = body.find("mid").expect("the map reaches the body");
        let zeta = body.find("zeta").expect("the map reaches the body");
        assert!(alpha < mid && mid < zeta, "key order in the body: {body}");
    }

    /// A changed input changes the bytes — the other half of the reload check.
    #[test]
    fn changed_config_changes_the_body() {
        let before = doc().to_body();
        let mut after = doc();
        after.subscriptions[0].push_depth += 1;
        assert_ne!(before, after.to_body());
    }

    /// [`doc`] with a page-local `notes` channel declared `non_text`, bound
    /// by `p1`'s output.
    fn doc_with_non_text_channel() -> BindingsDocument {
        let mut doc = doc();
        doc.outputs.push(OutputBinding {
            port: "alt".to_string(),
            ..output("p1", "local:bar/notes")
        });
        doc.local_channels.push(LocalChannel {
            channel: "local:bar/notes".to_string(),
            ring_depth: 1,
            non_text: true,
        });
        doc
    }

    #[test]
    fn a_non_text_channel_round_trips_through_its_body() {
        let doc = doc_with_non_text_channel();
        let body = doc.to_body();
        assert!(body.contains(r#""non_text":true"#), "{body}");
        assert_eq!(BindingsDocument::parse(&body).unwrap(), doc);
    }

    /// The flag has no default: a body without it was written by another build
    /// and is refused at the parse, not read as text-only.
    #[test]
    fn a_local_channel_without_the_flag_fails_the_parse() {
        let body = doc().to_body();
        let stripped = body.replacen(r#","non_text":false"#, "", 1);
        assert_ne!(stripped, body, "the fixture carries a flag to strip");
        let err = BindingsDocument::parse(&stripped).expect_err("the flag is required");
        assert!(err.contains("non_text"), "unexpected: {err}");
    }

    /// A version-7 document is another build's and is refused whatever it
    /// holds.
    #[test]
    fn rejects_a_version_7_document() {
        let mut doc = doc();
        doc.v = 7;
        let err = BindingsDocument::parse(&doc.to_body()).expect_err("version 7 is refused");
        assert!(err.contains("schema version 7"), "unexpected: {err}");
    }

    #[test]
    fn rejects_a_version_8_document() {
        let mut doc = doc();
        doc.v = 8;
        let err = BindingsDocument::parse(&doc.to_body()).expect_err("version 8 is refused");
        assert!(err.contains("schema version 8"), "unexpected: {err}");
    }

    #[test]
    fn the_document_version_is_9() {
        assert_eq!(BINDINGS_DOCUMENT_VERSION, 9);
    }

    /// [`doc`] with `p1`'s `alt` port publishing onto an `ephemeral:` channel
    /// declared `non_text`.
    fn doc_with_non_text_wire_channel() -> BindingsDocument {
        let mut doc = doc();
        doc.outputs.push(OutputBinding {
            port: "alt".to_string(),
            ..output("p1", "ephemeral:site.bar.frames")
        });
        doc.wire_channels
            .push(wire("ephemeral:site.bar.frames", true));
        doc
    }

    #[test]
    fn a_wire_channel_table_round_trips_through_its_body() {
        let doc = doc_with_non_text_wire_channel();
        let body = doc.to_body();
        assert!(
            body.contains(r#""wire_channels":[{"channel":"brenn:site.bar.in","non_text":false,"fetch_bytes":0},{"channel":"ephemeral:site.bar.frames","non_text":true,"fetch_bytes":0}]"#),
            "{body}"
        );
        assert_eq!(BindingsDocument::parse(&body).unwrap(), doc);
    }

    /// The flag has no default on a wire entry either.
    #[test]
    fn a_wire_channel_without_the_flag_fails_the_parse() {
        let body = doc().to_body();
        let stripped = body.replacen(
            r#"{"channel":"brenn:site.bar.in","non_text":false,"fetch_bytes":0}"#,
            r#"{"channel":"brenn:site.bar.in","fetch_bytes":0}"#,
            1,
        );
        assert_ne!(stripped, body, "the fixture carries a wire entry to strip");
        let err = BindingsDocument::parse(&stripped).expect_err("the flag is required");
        assert!(err.contains("non_text"), "unexpected: {err}");
    }

    /// The fetch bound has no default: a document without it was written by
    /// another build.
    #[test]
    fn a_wire_channel_without_a_fetch_bound_fails_the_parse() {
        let body = doc().to_body();
        let stripped = body.replacen(r#","fetch_bytes":0"#, "", 1);
        assert_ne!(stripped, body, "the fixture carries a fetch bound to strip");
        let err = BindingsDocument::parse(&stripped).expect_err("the bound is required");
        assert!(err.contains("fetch_bytes"), "unexpected: {err}");
    }

    #[test]
    fn a_fetch_bound_up_to_the_page_cap_round_trips() {
        let mut doc = doc();
        doc.wire_channels[0].fetch_bytes = PAGE_BLOB_BYTES;
        let body = doc.to_body();
        assert!(
            body.contains(&format!(r#""fetch_bytes":{PAGE_BLOB_BYTES}"#)),
            "{body}"
        );
        assert_eq!(BindingsDocument::parse(&body).unwrap(), doc);
    }

    #[test]
    fn rejects_a_fetch_bound_over_the_page_cap() {
        let mut doc = doc();
        doc.wire_channels[0].fetch_bytes = PAGE_BLOB_BYTES + 1;
        let err = doc
            .validate()
            .expect_err("no binding fetches more than the page holds");
        assert!(
            err.contains("brenn:site.bar.in") && err.contains("fetch bound"),
            "{err}"
        );
    }

    #[test]
    fn rejects_a_repeated_wire_channel() {
        let mut doc = doc();
        doc.wire_channels.push(wire("brenn:site.bar.in", true));
        let err = doc.validate().expect_err("a channel has one declaration");
        assert!(
            err.contains("brenn:site.bar.in") && err.contains("twice"),
            "{err}"
        );
    }

    #[test]
    fn rejects_a_page_local_address_in_the_wire_table() {
        let mut doc = doc();
        doc.wire_channels.push(wire(LOCAL_THEME_CHANNEL, false));
        let err = doc
            .validate()
            .expect_err("a page-local channel's entry is in the local table");
        assert!(
            err.contains(LOCAL_THEME_CHANNEL) && err.contains("not a transportable"),
            "{err}"
        );
    }

    #[test]
    fn rejects_an_unbindable_address_in_the_wire_table() {
        let mut doc = doc();
        doc.wire_channels.push(wire("webhook:hooks/in", false));
        let err = doc
            .validate()
            .expect_err("webhook does not bind to a surface");
        assert!(err.contains("not a transportable"), "{err}");
    }

    /// Both directions of a binding count: a bound input and a bound output
    /// each need their entry.
    #[test]
    fn rejects_a_bound_transportable_channel_missing_from_the_wire_table() {
        let mut missing_input = doc();
        missing_input.wire_channels.clear();
        let err = missing_input
            .validate()
            .expect_err("the input's channel has no declaration");
        assert!(
            err.contains("brenn:site.bar.in") && err.contains("no wire channel entry"),
            "{err}"
        );

        let mut missing_output = doc_with_non_text_wire_channel();
        missing_output.wire_channels.pop();
        let err = missing_output
            .validate()
            .expect_err("the output's channel has no declaration");
        assert!(
            err.contains("ephemeral:site.bar.frames") && err.contains("no wire channel entry"),
            "{err}"
        );
    }

    #[test]
    fn rejects_a_wire_channel_no_binding_names() {
        let mut doc = doc();
        doc.wire_channels
            .push(wire("ephemeral:site.bar.elsewhere", false));
        let err = doc
            .validate()
            .expect_err("an entry nothing binds was not written from the plan");
        assert!(
            err.contains("ephemeral:site.bar.elsewhere") && err.contains("no binding names"),
            "{err}"
        );
    }

    #[test]
    fn rejects_non_text_on_a_reserved_plane() {
        let mut doc = doc();
        doc.local_channels[0].non_text = true;
        let err = doc
            .validate()
            .expect_err("the kernel and chrome read a reserved plane as text");
        assert!(
            err.contains(LOCAL_THEME_CHANNEL) && err.contains("unreserved page-local"),
            "unexpected: {err}"
        );
    }

    /// A transportable address in the local table is refused for `non_text`
    /// by the rule on the flag itself, whatever else is wrong with it: its
    /// declaration belongs in the wire table.
    #[test]
    fn rejects_non_text_on_a_transportable_entry() {
        let mut doc = doc();
        doc.local_channels.push(LocalChannel {
            channel: "ephemeral:site.bar.notes".to_string(),
            ring_depth: 1,
            non_text: true,
        });
        let err = doc
            .validate()
            .expect_err("a transportable declaration is the wire table's");
        assert!(
            err.contains("ephemeral:site.bar.notes") && err.contains("unreserved page-local"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn rejects_an_unreadable_version() {
        let mut doc = doc();
        doc.v = BINDINGS_DOCUMENT_VERSION + 1;
        let err = BindingsDocument::parse(&doc.to_body()).expect_err("a future version is refused");
        assert!(err.contains("schema version"), "unexpected: {err}");
    }

    #[test]
    fn an_unknown_grant_word_fails_the_parse() {
        let body = doc().to_body();
        let skewed = body.replacen(r#""grants":[]"#, r#""grants":["telepathy"]"#, 1);
        assert_ne!(
            skewed, body,
            "the fixture carries a grant list to splice over"
        );
        let err = BindingsDocument::parse(&skewed).expect_err("an unknown grant word is refused");
        assert!(err.contains("does not parse"), "unexpected: {err}");
        assert!(err.contains("telepathy"), "the word is named: {err}");
    }

    #[test]
    fn rejects_an_unknown_field() {
        let body = doc().to_body();
        let with_extra = body.replace("{\"v\":", "{\"surprise\":true,\"v\":");
        let err = BindingsDocument::parse(&with_extra).expect_err("an unknown field is refused");
        assert!(err.contains("does not parse"), "unexpected: {err}");
    }

    #[test]
    fn rejects_junk() {
        let err = BindingsDocument::parse("not json").expect_err("junk is refused");
        assert!(err.contains("does not parse"), "unexpected: {err}");
    }

    #[test]
    fn rejects_a_repeated_component_instance() {
        let mut doc = doc();
        doc.components.push(component("p1"));
        let err = doc
            .validate()
            .expect_err("an instance id names one component");
        assert!(err.contains("p1") && err.contains("twice"), "{err}");
    }

    /// The cross-check the declared vocabulary exists for on the writing side:
    /// a bound port the component never declared would leave the kernel holding
    /// a binding it must refuse to publish on.
    #[test]
    fn rejects_an_output_binding_outside_the_declared_vocabulary() {
        let mut doc = doc();
        let mut undeclared = output("p1", "brenn:site.bar.elsewhere");
        undeclared.port = "nope".to_string();
        doc.outputs.push(undeclared);
        let err = doc
            .validate()
            .expect_err("a bound port must be a declared port");
        assert!(
            err.contains("p1/nope") && err.contains("declared port vocabulary"),
            "{err}"
        );
    }

    /// The ordering claim the field's own documentation makes is checked where
    /// it is made. Nothing downstream misbehaves on an unsorted set, which is
    /// exactly why an ordering regression needs a validator to be visible at all.
    #[test]
    fn rejects_a_vocabulary_that_is_not_sorted_and_duplicate_free() {
        let mut unsorted = doc();
        unsorted.components[0].declared_out_ports = vec!["out".to_string(), "in".to_string()];
        let err = unsorted
            .validate()
            .expect_err("the vocabulary is out of order");
        assert!(err.contains("sorted and duplicate-free"), "{err}");

        let mut repeated = doc();
        repeated.components[0].declared_out_ports = vec!["out".to_string(), "out".to_string()];
        let err = repeated.validate().expect_err("the vocabulary repeats");
        assert!(err.contains("sorted and duplicate-free"), "{err}");
    }

    /// The sync vocabulary carries the same claim as the out-port one, and it
    /// is the reason the reload diff stays quiet: a reordered `sync` line in a
    /// specification would otherwise bounce every page on every delivery.
    #[test]
    fn rejects_a_sync_vocabulary_that_is_not_sorted_and_duplicate_free() {
        let mut unsorted = doc();
        unsorted.components[0].sync_ports = vec!["press".to_string(), "dismiss".to_string()];
        let err = unsorted
            .validate()
            .expect_err("the sync vocabulary is out of order");
        assert!(err.contains("sorted and duplicate-free"), "{err}");

        let mut repeated = doc();
        repeated.components[0].sync_ports = vec!["press".to_string(), "press".to_string()];
        let err = repeated
            .validate()
            .expect_err("the sync vocabulary repeats");
        assert!(err.contains("sorted and duplicate-free"), "{err}");
    }

    /// An output binding whose instance is absent from the component list is
    /// reported as the missing instance it is, not as a vocabulary miss — the
    /// vocabulary check has nothing to say about a component that is not there.
    #[test]
    fn an_output_on_an_unknown_instance_reports_the_missing_instance() {
        let mut doc = doc();
        doc.outputs
            .push(output("ghost", "brenn:site.bar.elsewhere"));
        doc.wire_channels
            .push(wire("brenn:site.bar.elsewhere", false));
        let err = doc.validate().expect_err("the instance is absent");
        assert!(err.contains("absent from the component list"), "{err}");
    }

    #[test]
    fn rejects_a_repeated_output_port() {
        let mut doc = doc();
        doc.outputs.push(output("p1", "brenn:site.bar.out"));
        let err = doc
            .validate()
            .expect_err("a port publishes onto one channel");
        assert!(err.contains("p1/out") && err.contains("twice"), "{err}");
    }

    /// A duplicated input row hands one port every arriving message twice, which
    /// no reader can tell from two messages.
    #[test]
    fn rejects_a_repeated_input_port() {
        let mut doc = doc();
        doc.subscriptions
            .push(subscription("p1", "brenn:site.bar.other"));
        let err = doc.validate().expect_err("a port reads one channel");
        assert!(err.contains("p1/in") && err.contains("twice"), "{err}");
    }

    /// Two input ports of one instance may read different channels; only the same
    /// port twice is ambiguous.
    #[test]
    fn admits_a_second_input_port_on_one_instance() {
        let mut doc = doc();
        let mut second = subscription("p1", "brenn:site.bar.other");
        second.port = "alt".to_string();
        doc.subscriptions.push(second);
        doc.wire_channels.push(wire("brenn:site.bar.other", false));
        assert!(doc.validate().is_ok(), "distinct ports are not a conflict");
    }

    /// One address, one ring depth: two entries state two, and folding them by
    /// `max` would pick a winner nobody wrote.
    #[test]
    fn rejects_a_repeated_local_channel() {
        let mut doc = doc();
        doc.local_channels.push(LocalChannel {
            channel: "local:bar/notes".to_string(),
            ring_depth: 4,
            non_text: false,
        });
        doc.local_channels.push(LocalChannel {
            channel: "local:bar/notes".to_string(),
            ring_depth: 8,
            non_text: false,
        });
        let err = doc
            .validate()
            .expect_err("a local channel has one ring depth");
        assert!(
            err.contains("local:bar/notes") && err.contains("twice"),
            "{err}"
        );
    }

    /// Two ports of one instance may publish onto different channels; only the
    /// same port twice is ambiguous.
    #[test]
    fn admits_a_second_port_on_one_instance() {
        let mut doc = doc();
        let mut second = output("p1", "brenn:site.bar.out");
        second.port = "alt".to_string();
        doc.outputs.push(second);
        doc.wire_channels.push(wire("brenn:site.bar.out", false));
        assert!(doc.validate().is_ok(), "distinct ports are not a conflict");
    }

    #[test]
    fn rejects_an_unbindable_scheme() {
        let mut doc = doc();
        doc.subscriptions[0].channel = "webhook:hooks/in".to_string();
        let err = doc
            .validate()
            .expect_err("webhook does not bind to a surface");
        assert!(err.contains("not surface-bindable"), "unexpected: {err}");
    }

    /// An `mqtt:` subscription binds as any wire channel does: with its entry
    /// in the wire table, the document validates.
    #[test]
    fn admits_an_mqtt_subscription() {
        let mut doc = doc();
        doc.subscriptions[0].channel = "mqtt:broker:home/lamp/state".to_string();
        doc.wire_channels = vec![wire("mqtt:broker:home/lamp/state", true)];
        assert_eq!(doc.validate(), Ok(()));
    }

    /// The rule reads outputs too, not just subscriptions: an output on an
    /// unroutable channel is equally inexplicable.
    #[test]
    fn rejects_an_unbindable_scheme_on_an_output() {
        let mut doc = doc();
        doc.outputs[0].channel = "webhook:hooks/out".to_string();
        doc.local_channels.clear();
        let err = doc
            .validate()
            .expect_err("webhook does not bind to a surface");
        assert!(err.contains("not surface-bindable"), "unexpected: {err}");
    }

    #[test]
    fn rejects_a_local_binding_with_no_router_entry() {
        let mut doc = doc();
        doc.local_channels.clear();
        let err = doc.validate().expect_err("a local binding needs a ring");
        assert!(err.contains("no router entry"), "unexpected: {err}");
    }

    #[test]
    fn rejects_a_reserved_plane_at_the_wrong_depth() {
        let mut doc = doc();
        doc.local_channels[0].ring_depth += 1;
        let err = doc
            .validate()
            .expect_err("a reserved plane's depth is contract-fixed");
        assert!(
            err.contains("the contract fixes it at"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn rejects_a_binding_naming_an_undeclared_instance() {
        let mut doc = doc();
        doc.subscriptions[0].instance = "ghost".to_string();
        let err = doc
            .validate()
            .expect_err("a binding must name a declared instance");
        assert!(
            err.contains("absent from the component list"),
            "unexpected: {err}"
        );
    }

    /// Outputs wear the instance rule too: a local publish derives its sender
    /// identity from the binding's instance, so an undeclared one is
    /// unattributable.
    #[test]
    fn rejects_an_output_naming_an_undeclared_instance() {
        let mut doc = doc();
        doc.outputs[0].instance = "ghost".to_string();
        let err = doc
            .validate()
            .expect_err("an output must name a declared instance");
        assert!(
            err.contains("absent from the component list"),
            "unexpected: {err}"
        );
    }

    /// The chrome id is checked against the component list like any binding's:
    /// an id naming nobody would otherwise disable chrome silently rather than
    /// refuse the document.
    #[test]
    fn rejects_a_chrome_instance_naming_no_component() {
        let mut doc = doc();
        doc.chrome_instance = "ghost".to_string();
        let err = doc
            .validate()
            .expect_err("chrome must name a declared instance");
        assert!(
            err.contains("absent from the component list"),
            "unexpected: {err}"
        );
    }

    /// Empty is not the chromeless state: a surface declares exactly one chrome
    /// component, so an empty id is a broken writer.
    #[test]
    fn rejects_an_empty_chrome_instance() {
        let mut doc = doc();
        doc.chrome_instance = String::new();
        let err = doc.validate().expect_err("chrome is not optional");
        assert!(
            err.contains("absent from the component list"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn rejects_a_half_declared_error_report_pair() {
        let mut with_channel = doc();
        with_channel.platform.error_report_floor = None;
        let err = with_channel
            .validate()
            .expect_err("a channel with no floor has no admission rule");
        assert!(err.contains("no report floor"), "unexpected: {err}");

        let mut with_floor = doc();
        with_floor.platform.error_channel = None;
        let err = with_floor
            .validate()
            .expect_err("a floor with no channel names a level for nowhere");
        assert!(err.contains("no error channel"), "unexpected: {err}");
    }

    /// The kernel publishes its telemetry to whatever these fields name, so a
    /// blank one is a document that fails at the publish rather than at the gate.
    #[test]
    fn rejects_an_empty_platform_channel() {
        for blank in [
            |p: &mut PlatformSection| p.geometry_channel = String::new(),
            |p: &mut PlatformSection| p.status_channel = String::new(),
            |p: &mut PlatformSection| p.error_channel = Some(String::new()),
        ] {
            let mut doc = doc();
            blank(&mut doc.platform);
            let err = doc
                .validate()
                .expect_err("a platform address must name a channel");
            assert!(
                err.contains("not a channel the kernel can publish across the wire"),
                "unexpected: {err}"
            );
        }
    }

    /// Unbindable and page-local addresses fail alike: the kernel publishes these
    /// documents over the wire, and neither scheme gets there.
    #[test]
    fn rejects_an_unroutable_platform_channel() {
        for address in ["webhook:hooks/geo", LOCAL_THEME_CHANNEL, "site.bar.geo"] {
            let mut doc = doc();
            doc.platform.geometry_channel = address.to_string();
            let err = doc
                .validate()
                .expect_err("geometry does not cross the wire on this scheme");
            assert!(
                err.contains("geometry_channel"),
                "the failing field is named: {err}"
            );
        }
    }

    /// The cadence arms a timer, so the reader holds it to the same bounds the
    /// operator's config is held to — a zero would spin.
    #[test]
    fn rejects_a_status_interval_outside_the_bounds() {
        for secs in [
            0,
            STATUS_INTERVAL_SECS_MIN - 1,
            STATUS_INTERVAL_SECS_MAX + 1,
        ] {
            let mut doc = doc();
            doc.platform.status_interval_secs = secs;
            let err = doc.validate().expect_err("the cadence is bounded");
            assert!(err.contains("status_interval_secs"), "unexpected: {err}");
        }
        for secs in [STATUS_INTERVAL_SECS_MIN, STATUS_INTERVAL_SECS_MAX] {
            let mut doc = doc();
            doc.platform.status_interval_secs = secs;
            assert!(doc.validate().is_ok(), "the bounds themselves are admitted");
        }
    }

    /// A surface that declares no error-report channel at all is valid: the
    /// kernel keeps its console copy and publishes nothing.
    #[test]
    fn accepts_an_absent_error_report_pair() {
        let mut doc = doc();
        doc.platform.error_channel = None;
        doc.platform.error_report_floor = None;
        assert!(doc.validate().is_ok());
    }
}
