//! The per-surface bindings document: build at boot, publish once, before the
//! server accepts a connection.
//!
//! A surface's wiring — which components to mount, what they bind, where the
//! kernel's own telemetry and error reports go — is boot-resolved state, and
//! state on this bus is a retained channel. So the document is built from the
//! same [`ResolvedSurface`] list every other boot consumer reads and published
//! onto the surface's config channel under the reserved single-writer
//! `system:surface-config` identity. A surface replays it on every attach.
//!
//! The body is a pure function of resolved config (the schema crate's
//! determinism rule): two boots on unchanged config produce identical bytes, so
//! a reconnecting surface can compare what it is handed against what it is
//! running and reload only on a real difference.

use brenn_lib::messaging::config::{ResolvedSurface, SurfaceBinding, SurfaceCall, SurfaceOutput};
use brenn_messaging::{Messenger, PublishResult};
use brenn_surface_schema::bindings::{
    BINDINGS_DOCUMENT_VERSION, BindingsDocument, PlatformSection,
};
use brenn_surface_schema::{
    Binding, CallBinding, ComponentEntry, LocalChannel, LogLevel, OutputBinding, WireChannel,
};

use super::description::{
    SURFACE_CONFIG_COMPONENT, surface_config_channel, surface_geometry_channel,
    surface_status_channel,
};

/// The parameters the document carries that are not per-surface config: the
/// derived-channel namespace, the status cadence, and the substrate
/// error-reporting wiring (channel + floor, `None` when no error channel is
/// configured — the kernel then keeps its console copy only).
pub struct BindingsDocParams<'a> {
    /// Bare-name namespace rooting every derived channel address.
    pub prefix: &'a str,
    /// Status document cadence, seconds.
    pub status_interval_secs: u32,
    /// `(channel address, publish floor)` from `[observability]`, or `None`.
    pub error_report: Option<(&'a str, LogLevel)>,
}

/// Map one resolved input binding to the document's entry form.
fn doc_binding(b: &SurfaceBinding) -> Binding {
    Binding {
        channel: b.channel_address.clone(),
        instance: b.instance.clone(),
        port: b.port.clone(),
        push_depth: b.push_depth,
        retain_depth: b.retain_depth,
        noise: b.noise,
    }
}

/// The document form of a resolved output binding. Separate from [`doc_binding`]
/// because an output carries its resolved default urgency — the page needs it to
/// stamp page-local envelopes, whose router never consults the server.
fn doc_output(b: &SurfaceOutput) -> OutputBinding {
    OutputBinding {
        channel: b.channel_address.clone(),
        instance: b.instance.clone(),
        port: b.port.clone(),
        urgency: b.default_urgency,
        fill_mt: b.budget.fill_mt,
        capacity_mt: b.budget.capacity_mt,
    }
}

fn doc_call(c: &SurfaceCall) -> CallBinding {
    CallBinding {
        instance: c.instance.clone(),
        port: c.port.clone(),
        target_instance: c.target_instance.clone(),
        target_port: c.target_port.clone(),
    }
}

/// Build one surface's bindings document from its resolved config.
///
/// Every field is read off `resolved` or off boot-wide parameters; nothing here
/// reads a clock, a connection, or a random source, which is what makes the body
/// byte-stable across boots on unchanged config.
///
/// # Panics
///
/// If the surface declares no chrome component. Surface resolution enforces
/// exactly one per surface, so a miss is a broken boot invariant.
pub fn build_bindings_document(
    resolved: &ResolvedSurface,
    params: &BindingsDocParams<'_>,
) -> BindingsDocument {
    let (error_channel, error_report_floor) = match params.error_report {
        Some((channel, floor)) => (Some(channel.to_string()), Some(floor)),
        None => (None, None),
    };
    BindingsDocument {
        v: BINDINGS_DOCUMENT_VERSION,
        components: resolved
            .components
            .iter()
            .map(|c| ComponentEntry {
                instance: c.instance.clone(),
                kind: c.kind.clone(),
                parked_batch_depth: c.parked_batch_depth,
                // In the enum's `Ord`: resolution carries the grants as a
                // `BTreeSet`.
                grants: c.grants.iter().copied().collect(),
                // Sorted by construction: resolution carries the vocabulary as a
                // `BTreeSet`, and the document's determinism rule needs the order
                // to be a function of the names alone.
                declared_out_ports: c.declared_out_ports.iter().cloned().collect(),
                // Keys and names sorted by construction, for the same reason.
                port_parameters: c
                    .port_parameters
                    .iter()
                    .map(|(port, params)| (port.clone(), params.iter().cloned().collect()))
                    .collect(),
                mqtt_typed_ports: c.mqtt_typed_ports.clone(),
                // Sorted by construction, for the same reason.
                sync_ports: c.sync_ports.iter().cloned().collect(),
                // Sorted by construction, for the same reason.
                call_ports: c.call_ports.iter().cloned().collect(),
                config: c.config.clone(),
            })
            .collect(),
        subscriptions: resolved.subscriptions.iter().map(doc_binding).collect(),
        outputs: resolved.outputs.iter().map(doc_output).collect(),
        calls: resolved.calls.iter().map(doc_call).collect(),
        // Page-local channels have no `[[channel]]` block and no directory
        // entry, so this table is the only place their ring depths and
        // `non_text` declarations can come from.
        local_channels: resolved
            .local_channels
            .iter()
            .map(|c| LocalChannel {
                channel: c.address.clone(),
                ring_depth: c.ring_depth,
                non_text: c.non_text,
            })
            .collect(),
        // The directory's declaration of each transportable channel the
        // bindings name: the page's only source for it.
        wire_channels: resolved
            .wire_channels
            .iter()
            .map(|c| WireChannel {
                channel: c.address.clone(),
                non_text: c.non_text,
                fetch_bytes: c.fetch_bytes,
            })
            .collect(),
        chrome_instance: resolved
            .components
            .iter()
            .find(|c| c.chrome)
            .map(|c| c.instance.clone())
            .expect("resolve_surfaces enforces exactly one chrome component per surface"),
        platform: PlatformSection {
            geometry_channel: surface_geometry_channel(params.prefix, &resolved.slug),
            status_channel: surface_status_channel(params.prefix, &resolved.slug),
            status_interval_secs: params.status_interval_secs,
            error_channel,
            error_report_floor,
        },
    }
}

/// Build one bindings document per given surface, as `(config channel address,
/// body)` pairs in the order they arrive — the publish loop's input.
///
/// Takes an iterator rather than the whole resolved list because a document is a
/// pure function of its own surface: a caller rebuilding part of the topology
/// passes the part.
///
/// # Panics
///
/// If a built document fails the schema's own validation. The builder is the
/// only writer these documents ever have, so a document it cannot validate means
/// the resolver and the schema disagree about what wiring is representable —
/// worse to publish than to refuse.
pub fn build_bindings_documents<'a>(
    surfaces: impl IntoIterator<Item = &'a ResolvedSurface>,
    params: &BindingsDocParams<'_>,
) -> Vec<(String, String)> {
    surfaces
        .into_iter()
        .map(|resolved| {
            let doc = build_bindings_document(resolved, params);
            doc.validate().unwrap_or_else(|err| {
                panic!(
                    "built bindings document for surface {:?} does not validate ({err}) — the \
                     surface resolver and the document schema disagree about representable \
                     wiring, which is a host defect.",
                    resolved.slug,
                )
            });
            (
                surface_config_channel(params.prefix, &resolved.slug),
                doc.to_body(),
            )
        })
        .collect()
}

/// Publish the given bindings documents under the reserved
/// `system:surface-config` identity, reporting the first that does not succeed.
pub async fn try_publish_bindings_documents(
    messenger: &Messenger,
    docs: &[(String, String)],
) -> Result<(), (String, PublishResult)> {
    crate::publish::try_publish_from_system(messenger, SURFACE_CONFIG_COMPONENT, docs).await
}

/// Publish every bindings document under the `system:surface-config` identity,
/// once at boot, before the server begins accepting connections.
///
/// # Panics
///
/// A publish that does not return `Ok` panics rather than starting with surfaces
/// that can never boot. `BodyTooLarge` is the operator-reachable arm — a surface
/// with many components and large config maps against an operator-set
/// `max_body_bytes` — so it gets a config-flavored message; every other arm is a
/// host bug made unreachable by the code-built policy and the boot-validated
/// channels.
pub async fn publish_bindings_documents(messenger: &Messenger, docs: &[(String, String)]) {
    crate::publish::publish_from_system_or_panic(
        messenger,
        SURFACE_CONFIG_COMPONENT,
        docs,
        "bindings-document",
        |len| {
            format!(
                "A surface cannot boot without it; raise max_body_bytes above {len} \
                 (or shrink the surface's component config maps)."
            )
        },
    )
    .await;
}

#[cfg(test)]
mod tests;
