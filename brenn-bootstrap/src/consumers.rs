//! Loading, starting and stopping one `[[wasm_consumer]]`.
//!
//! Boot walks the resolved consumers once, loading each and then starting each,
//! and holds what came back in a [`ConsumerRegistry`]. The two halves are
//! separate because they answer to different failures: a load reads the
//! components roots and the host's state directory and may refuse, while a
//! start is wiring that cannot fail once the component is in hand.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use brenn_lib::messaging::ChannelScheme;
use brenn_lib::messaging::config::ResolvedWasmConsumer;
use brenn_lib::wasm_package::Verified;
use brenn_messaging::Messenger;
use brenn_obs::alerting::AlertDispatcher;
use tokio::sync::Notify;
use tracing::{info, warn};

/// The environment-free half of a `[[wasm_consumer]]`'s `ProcessorLoadSpec`:
/// everything derivable from the resolved consumer alone. The remaining fields
/// (alerter, store path, MQTT egress callback, tool host) depend on process-wide
/// services and stay at the call site.
pub(crate) struct ConsumerLoadParts {
    pub output_ports: std::collections::HashMap<String, brenn_wasm::OutputPortSpec>,
    pub declared_out_ports: std::collections::BTreeSet<String>,
    pub port_parameters: brenn_wasm::PortParameters,
    pub mqtt_typed_ports: brenn_wasm::MqttTypedPorts,
    pub input_amplification_mt: std::collections::HashMap<String, u64>,
    pub mqtt_sinks: std::collections::HashMap<String, brenn_wasm::SinkBudget>,
    pub grants: std::collections::BTreeSet<brenn_wasm::ComponentGrant>,
    pub output_acl: brenn_wasm::OutputAclFn,
}

/// Lower a resolved consumer to the load-spec fields it fully determines.
pub(crate) fn lower_consumer_load_parts(
    consumer: &brenn_lib::messaging::config::ResolvedWasmConsumer,
) -> ConsumerLoadParts {
    use brenn_lib::messaging::ComponentGrant;
    use brenn_lib::messaging::Urgency;
    use brenn_wasm::ProcessorUrgency;
    use std::collections::{BTreeSet, HashMap};

    let output_ports: HashMap<String, brenn_wasm::OutputPortSpec> = consumer
        .outputs
        .iter()
        .map(|o| {
            let wu = match o.default_urgency {
                Urgency::VeryLow => ProcessorUrgency::VeryLow,
                Urgency::Low => ProcessorUrgency::Low,
                Urgency::Normal => ProcessorUrgency::Normal,
                Urgency::High => ProcessorUrgency::High,
            };
            (
                o.port.clone(),
                brenn_wasm::OutputPortSpec {
                    channel_address: o.channel_address.clone(),
                    default_urgency: wu,
                    budget: brenn_wasm::SinkBudget {
                        fill_mt: o.budget.fill_mt,
                        capacity_mt: o.budget.capacity_mt,
                    },
                    non_text: o.non_text,
                },
            )
        })
        .collect();
    // Windows are built from the same `inputs`, so every driven window port
    // is present.
    let input_amplification_mt: HashMap<String, u64> = consumer
        .inputs
        .iter()
        .map(|i| (i.port.clone(), i.amplification_mt))
        .collect();
    let mqtt_sinks: HashMap<String, brenn_wasm::SinkBudget> = consumer
        .mqtt_sinks
        .iter()
        .map(|(client, b)| {
            (
                client.clone(),
                brenn_wasm::SinkBudget {
                    fill_mt: b.fill_mt,
                    capacity_mt: b.capacity_mt,
                },
            )
        })
        .collect();
    // `takeover` names no interface and cannot reach a top-level consumer.
    // Asserted here because a hand-built config reaches this loader without
    // passing through the config front end's refusal.
    let grants: BTreeSet<ComponentGrant> = consumer
        .grants
        .iter()
        .inspect(|g| {
            assert!(
                g.names_interface(),
                "consumer {:?}: granted `{}`, which names no WIT interface and belongs to a \
                 page — a top-level consumer has no page, and the config front end refuses \
                 the word",
                consumer.slug,
                g.word(),
            )
        })
        .copied()
        .collect();
    // The word and the statements it consents to are one configuration, refused
    // at derive in either direction. Asserted again here because a hand-built
    // config reaches this loader without passing through that refusal.
    assert_eq!(
        grants.contains(&ComponentGrant::Tools),
        !consumer.policy.tool_grants.is_empty(),
        "consumer {:?}: `tools` is granted iff the consumer names a tool — a grant with \
         no tool reaches nothing, and a tool with no grant is authority nobody gave",
        consumer.slug,
    );
    // `brenn-wasm` never sees a brenn-lib type; this closure bridges the two.
    let policy = consumer.policy.clone();
    let output_acl: brenn_wasm::OutputAclFn =
        std::sync::Arc::new(move |addr: &str| match ChannelScheme::split(addr) {
            Some((scheme, name)) => {
                brenn_lib::messaging::gates::publish_acl_allows(&policy, scheme, name)
            }
            None => false,
        });

    ConsumerLoadParts {
        output_ports,
        declared_out_ports: consumer.declared_out_ports.clone(),
        port_parameters: consumer.port_parameters.clone(),
        mqtt_typed_ports: consumer.mqtt_typed_ports.clone(),
        input_amplification_mt,
        mqtt_sinks,
        grants,
        output_acl,
    }
}

/// Resolve a consumer's package, verify it, then load what it names.
///
/// Same ordering rule as [`crate::load_verified_replay`], and one function for the
/// same reason: the resolution is the only source of an artifact path, so a
/// component whose package does not bind it cannot reach the loader. The
/// caller assembles the dozen wired fields of the load spec but never its
/// `component_path` — whatever it staged there is discarded for the artifact
/// the package bound.
fn load_verified_consumer(
    components_roots: &[PathBuf],
    package: &str,
    slug: &str,
    config_spec_sha256: &str,
    record: Option<brenn_lib::wasm_package::Verified>,
    spec: brenn_wasm::ProcessorLoadSpec<'_>,
) -> (
    brenn_wasm::ProcessorComponent,
    brenn_lib::wasm_package::Verified,
) {
    // A caller that has already read the record hands it over rather than
    // letting a second reading answer: re-hashing the artifact would both cost
    // the hash twice and admit a bundle swapped between the two readings, so
    // that what a caller decided on and what it loads could differ.
    let verified = match record {
        Some(verified) => verified,
        None => {
            let roots = brenn_lib::wasm_package::require_components_root(
                components_roots,
                &format!("consumer {slug:?}"),
            );
            brenn_lib::wasm_package::verify_consumer(roots, package, slug, config_spec_sha256)
        }
    };
    // The spec's borrows outlive this call; narrowing them to the artifact's
    // scope is what lets the path the verification produced be the one loaded.
    let mut spec: brenn_wasm::ProcessorLoadSpec<'_> = spec;
    spec.component_path = &verified.artifact;
    let component = brenn_wasm::ProcessorComponent::load(spec);
    (component, verified)
}

/// Assert that the directory a consumer's KV store would be created in exists
/// on this host.
///
/// A fact about the deployment target, not about the document: the same
/// `store_path` is right on the host whose state directory holds it and wrong on
/// a workstation that has never had one. So it is asked here, beside the load
/// that opens the store, rather than in consumer resolution — which runs under
/// `config-check` on machines that are not the target.
///
/// # Panics
///
/// When the parent directory is absent. A path with no parent component is
/// checked against the current directory, which is what `std::path::absolute`
/// resolved it against.
pub(crate) fn assert_store_parent_exists(slug: &str, store_path: &std::path::Path) {
    let parent = store_path
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."));
    assert!(
        parent.exists(),
        "[[wasm_consumer]] {slug:?}: store_path {:?} — parent directory does not exist",
        store_path,
    );
}

/// Refuse a component whose contract carries only text when any port it binds,
/// input or output, is on a channel that may carry non-text bodies: one
/// declared `non_text`, or an `mqtt:` or `webhook:` channel, which always may.
///
/// Output ports count as well as inputs: a component reads its own parked
/// messages back through its deferred view, so a 0.1.0 build bound to an output
/// a 0.2.0 build once parked a non-text body on would be handed that body as a
/// string. The tool inboxes are system channels and never `non_text`.
///
/// Asked after the artifact is loaded, because the contract is a fact of the
/// artifact's imports and the configuration does not state it.
///
/// # Panics
///
/// On the first such port, naming the component, the port, the channel and
/// both contracts. At boot that stops the process before any consumer starts;
/// at reload the panic is caught and the reload refused.
pub(crate) fn assert_contract_carries_bound_channels(
    consumer: &ResolvedWasmConsumer,
    contract: brenn_wasm::ProcessorContract,
) {
    if contract.carries_non_text_bodies() {
        return;
    }
    let inputs = consumer
        .inputs
        .iter()
        .map(|i| ("input", &i.port, &i.sub.channel_address, i.non_text));
    let outputs = consumer
        .outputs
        .iter()
        .map(|o| ("output", &o.port, &o.channel_address, o.non_text));
    if let Some((direction, port, channel, _)) =
        inputs.chain(outputs).find(|(_, _, _, non_text)| *non_text)
    {
        let why = if matches!(
            ChannelScheme::of(channel),
            Some(ChannelScheme::Mqtt | ChannelScheme::Webhook)
        ) {
            "a channel that carries its transport's payload, text or not, as the body"
        } else {
            "a channel declared `non_text`"
        };
        panic!(
            "consumer {:?}: its {direction} port {port:?} is bound to {channel}, {why}, and the \
             component is built against {}, which carries only text — bind the port to a \
             text-only channel, or load a build of the component against {}",
            consumer.slug,
            brenn_wasm::ProcessorContract::V0_1,
            brenn_wasm::ProcessorContract::V0_2,
        );
    }
}

/// The string contract's removal period, in the one wording every text that
/// states it carries: both WIT headers, `docs/component-packages.md` and the
/// two notices below. A literal, so `concat!` can build the notices from it;
/// `period_tests` fails until every text carries this wording.
macro_rules! string_contract_period {
    () => {
        "the string contract is served by the release that declares brenn:processor@0.2.0 \
         stable and by the three brenn releases after it, and no release before the fourth \
         after it removes it"
    };
}

/// The title of the `CHANGELOG.md` entry whose release heading names the
/// declaring release.
macro_rules! declaration_entry_title {
    () => {
        "brenn:processor@0.2.0 is stable"
    };
}

/// What both notices tell the operator to do and where to look, from the
/// sentence after the consequence clause to the end.
macro_rules! string_contract_rebuild {
    () => {
        concat!(
            " Rebuild them against brenn:processor@0.2.0, which a brenn-guest pin at or after \
             the declaring release builds. The declaring release is the one whose CHANGELOG.md \
             heading holds the entry \"",
            declaration_entry_title!(),
            "\"."
        )
    };
}

#[cfg(test)]
const STRING_CONTRACT_PERIOD: &str = string_contract_period!();

#[cfg(test)]
const DECLARATION_ENTRY_TITLE: &str = declaration_entry_title!();

/// The text of the notice [`warn_string_contract_components`] writes.
pub(crate) const STRING_CONTRACT_NOTICE: &str = concat!(
    "components built against the string component contract brenn:processor@0.1.0 are loaded, \
     and that contract is being removed: ",
    string_contract_period!(),
    "; a brenn without it refuses these components at boot.",
    string_contract_rebuild!()
);

/// The slugs of the components in `running` built against the string
/// contract, sorted.
pub(crate) fn string_contract_slugs<'a>(
    running: impl IntoIterator<Item = (&'a str, brenn_wasm::ProcessorContract)>,
) -> Vec<&'a str> {
    let mut slugs: Vec<&str> = running
        .into_iter()
        .filter_map(|(slug, contract)| match contract {
            brenn_wasm::ProcessorContract::V0_1 => Some(slug),
            brenn_wasm::ProcessorContract::V0_2 => None,
        })
        .collect();
    slugs.sort_unstable();
    slugs
}

/// Tell the operator, in one `warn!`, which running components are built
/// against the string contract, when any are; nothing otherwise.
///
/// `running` must be the whole running set, so the line describes what is
/// running. It states the string contract's removal period and asks for a
/// rebuild against the byte-carrying contract. A log line and not an alert,
/// because the period is counted in releases and nothing stops working at the
/// release that writes it: it reaches the console and the diagnostic file and
/// pages nobody.
pub(crate) fn warn_string_contract_components<'a>(
    running: impl IntoIterator<Item = (&'a str, brenn_wasm::ProcessorContract)>,
) {
    let slugs = string_contract_slugs(running);
    if slugs.is_empty() {
        return;
    }
    // TODO(string-contract-removal): this notice leaves with the string contract.
    warn!(count = slugs.len(), slugs = ?slugs, "{STRING_CONTRACT_NOTICE}");
}

/// The text of the notice [`warn_string_contract_surface_kinds`] writes.
pub(crate) const STRING_CONTRACT_SURFACE_NOTICE: &str = concat!(
    "surface component kinds built against the string component contract \
     brenn:processor@0.1.0 are instantiated, and that contract is being removed: ",
    string_contract_period!(),
    "; a brenn without it does not run these kinds.",
    string_contract_rebuild!()
);

/// The served kinds on the string contract that some surface in `surfaces`
/// instantiates, sorted and deduplicated. A withheld kind is not served and
/// is not listed.
pub(crate) fn string_contract_surface_kinds<'a>(
    roots: &brenn_surface_server::SurfaceRoots,
    surfaces: &'a [brenn_lib::messaging::config::ResolvedSurface],
) -> Vec<&'a str> {
    let mut kinds: Vec<&str> = surfaces
        .iter()
        .flat_map(|surface| &surface.components)
        .map(|component| component.kind.as_str())
        .filter(|kind| roots.kind_contract(kind) == Some(brenn_wasm::ProcessorContract::V0_1))
        .collect();
    kinds.sort_unstable();
    kinds.dedup();
    kinds
}

/// Tell the operator, in one `warn!`, which instantiated surface kinds are
/// built against the string contract, when any are; nothing otherwise.
///
/// `surfaces` must be every configured surface, so the line describes what
/// pages run.
pub(crate) fn warn_string_contract_surface_kinds(
    roots: &brenn_surface_server::SurfaceRoots,
    surfaces: &[brenn_lib::messaging::config::ResolvedSurface],
) {
    let kinds = string_contract_surface_kinds(roots, surfaces);
    if kinds.is_empty() {
        return;
    }
    // TODO(string-contract-removal): this notice leaves with the string contract.
    warn!(count = kinds.len(), kinds = ?kinds, "{STRING_CONTRACT_SURFACE_NOTICE}");
}

/// The process-wide services a consumer's load spec is wired to.
///
/// One value for the whole walk: every field is a service the process built
/// before any consumer was loaded, and none of them is per-consumer.
pub(crate) struct ConsumerLoadContext<'a> {
    pub components_roots: &'a [PathBuf],
    pub alert_dispatcher: &'a AlertDispatcher,
    /// The bus. A consumer holding the `mqtt` grant gets an admission callback
    /// over it; `None` is a host with no messaging, where such a consumer cannot
    /// be loaded at all.
    pub messenger: Option<Arc<brenn_messaging::Messenger>>,
    pub tool_registry: &'a brenn_tool_registry::ToolRegistryCell,
    /// The process's pending-call table. A consumer holding the `provides`
    /// grant answers its requests and acts for their users through a host
    /// over it.
    pub provider_runtime: &'a Arc<brenn_tool_registry::ProviderRuntime>,
    /// `[messaging].max_body_bytes`, the ceiling on one published payload.
    pub max_payload_bytes: usize,
    /// The wake router, which is also how one consumer reaches another's
    /// sync-request channel. A consumer holding the `calls` grant gets a caller
    /// over it; `None` is a host with no router, where such a consumer cannot
    /// be loaded at all.
    pub sync_router: Option<Arc<brenn_server::messaging_router::WakeRouterImpl>>,
    /// The blob store as a component reaches it, built once by
    /// [`brenn_wasm_dispatch::blob_host_over`]. A consumer holding the `blobs`
    /// grant is loaded with it; `None` is a host with no blob store, where such
    /// a consumer cannot be loaded at all.
    pub blob_host: Option<brenn_wasm::BlobHostFn>,
}

/// A loaded consumer: the instantiated component, what the package bound, and
/// the `Notify` its dispatch task will park on.
///
/// The `Notify` is minted here rather than at the start because the delivery
/// binding that carries wakes to it is registered before the task exists.
pub(crate) struct LoadedConsumer {
    pub component: Arc<brenn_wasm::ProcessorComponent>,
    pub verified: Verified,
    pub notify: Arc<Notify>,
    /// The sending half of the consumer's sync-request channel, minted here for
    /// the same reason the `Notify` is: the delivery binding that carries a
    /// caller's request to the task is registered before the task exists.
    pub sync_tx: tokio::sync::mpsc::Sender<brenn_wasm_dispatch::SyncRequest>,
    /// The receiving half. The task is its sole owner, which is what serializes
    /// a sync call against every other activation of this consumer.
    pub sync_rx: tokio::sync::mpsc::Receiver<brenn_wasm_dispatch::SyncRequest>,
}

/// Load one resolved consumer: check its store's parent, wire its load spec to
/// the process's services, verify its package, and instantiate it.
///
/// Nothing on disk is written and nothing exclusive is taken: the consumer's KV
/// store is named here and opened at the start ([`start_consumer`]), so a
/// replacement for a consumer that is still running can be loaded before the
/// old instance is retired.
///
/// `record` is what the package bound, for a caller that has already read it;
/// `None` reads it here. One reading either way — the artifact is hashed once
/// and the bytes loaded are the bytes that reading described.
///
/// Every refusal here is an environment fact, and at boot they are all asked
/// *after* the messaging layer has been committed: the channel rows are
/// upserted, the cursors reconciled and primed. So a boot refused by this
/// function has already written to the database — idempotently, and the next
/// boot of either document reconciles it, but a caller that needs the refusal
/// before anything is written has to call this before it commits, not after.
///
/// # Panics
///
/// On anything that makes the consumer unrunnable — an absent store parent, a
/// package the roots do not hold, an artifact its record does not bind, a
/// specification hash that is not the packaged one. A boot that cannot load a
/// declared component must not serve.
pub(crate) fn load_consumer(
    ctx: &ConsumerLoadContext<'_>,
    consumer: &ResolvedWasmConsumer,
    record: Option<brenn_lib::wasm_package::Verified>,
) -> LoadedConsumer {
    if let Some(store_path) = consumer.store_path.as_deref() {
        assert_store_parent_exists(&consumer.slug, store_path);
    }
    let notify = Arc::new(Notify::new());
    let (sync_tx, sync_rx) = brenn_wasm_dispatch::sync_request_channel();
    let ConsumerLoadParts {
        output_ports,
        declared_out_ports,
        port_parameters,
        mqtt_typed_ports,
        input_amplification_mt,
        mqtt_sinks,
        grants,
        output_acl,
    } = lower_consumer_load_parts(consumer);
    let alerter = Arc::new(brenn_wasm_dispatch::DispatcherAlerter::new(
        ctx.alert_dispatcher
            .clone()
            .with_field("wasm_slug", &consumer.slug),
        consumer.slug.clone(),
    ));
    // MQTT admission seam over the bus. Built iff the consumer holds the `Mqtt`
    // grant — the `mqtt` interface is linked iff this is `Some`, and
    // `ProcessorComponent::load` re-asserts that invariant.
    let mqtt_publish: Option<brenn_wasm::MqttPublishFn> = if consumer
        .grants
        .contains(&brenn_lib::messaging::ComponentGrant::Mqtt)
    {
        let messenger = ctx.messenger.as_ref().unwrap_or_else(|| {
            panic!(
                "consumer {}: holds the `mqtt` grant on a host with no messenger",
                consumer.slug,
            )
        });
        Some(brenn_wasm_dispatch::mqtt_publisher_over(
            messenger,
            consumer.policy.clone(),
            consumer.slug.clone(),
            ctx.alert_dispatcher.clone(),
        ))
    } else {
        None
    };
    // Real tool host over the shared registry. Linked as `tool_host` iff the
    // consumer holds ≥1 tool grant (so `tool_host.is_some()` tracks the `Tools`
    // capability — `ProcessorComponent::load` re-asserts that invariant). A
    // provider's nested calls resolve through this same host, so they are
    // admitted by the same grants; a provider with no tool grant gets one that
    // answers every nested call `not-granted`.
    let tools = Arc::new(brenn_tool_registry::WasmToolHost::new(
        ctx.tool_registry.clone(),
        consumer.policy.tool_grants.clone(),
        consumer.slug.clone(),
        consumer
            .grants
            .contains(&brenn_lib::messaging::ComponentGrant::Blobs),
        ctx.alert_dispatcher.clone(),
    ));
    let tool_host: Option<brenn_wasm::ToolHostFn> =
        (!consumer.policy.tool_grants.is_empty()).then(|| tools.clone() as brenn_wasm::ToolHostFn);
    // Provider seam over the pending-call table, built iff the consumer is a
    // provider — the `provides` interface is linked iff this is `Some`, and
    // `ProcessorComponent::load` re-asserts that invariant.
    let provides_host: Option<brenn_wasm::ProvidesHostFn> = is_provider(consumer).then(|| {
        Arc::new(brenn_tool_registry::WasmProvidesHost::new(
            ctx.provider_runtime.clone(),
            tools.clone(),
        )) as brenn_wasm::ProvidesHostFn
    });
    // Peer-call seam. Built iff the consumer holds the `Calls` grant — the
    // `calls` interface is linked iff this is `Some`, and
    // `ProcessorComponent::load` re-asserts that invariant.
    //
    // The closure blocks on the router's future via the captured runtime
    // handle: the guest is already stopped on a blocking thread for the call.
    let sync_caller: Option<brenn_wasm::SyncCallerFn> = if consumer
        .grants
        .contains(&brenn_lib::messaging::ComponentGrant::Calls)
    {
        let router = ctx.sync_router.clone().unwrap_or_else(|| {
            panic!(
                "consumer {}: holds the `calls` grant on a host with no wake router — there is \
                 no peer it could reach",
                consumer.slug,
            )
        });
        Some(sync_caller_over(router))
    } else {
        None
    };
    // Blob seam. Set iff the consumer holds the `Blobs` grant — the `blobs`
    // interface is linked iff this is `Some`, and `ProcessorComponent::load`
    // re-asserts that invariant.
    let blob_host: Option<brenn_wasm::BlobHostFn> = consumer
        .grants
        .contains(&brenn_lib::messaging::ComponentGrant::Blobs)
        .then(|| {
            ctx.blob_host.clone().unwrap_or_else(|| {
                panic!(
                    "consumer {}: holds the `blobs` grant on a host with no blob store",
                    consumer.slug,
                )
            })
        });
    let calls: std::collections::HashMap<String, brenn_wasm::ProcessorCallTarget> = consumer
        .calls
        .iter()
        .map(|call| {
            (
                call.port.clone(),
                brenn_wasm::ProcessorCallTarget {
                    target_slug: call.target_slug.clone(),
                    target_port: call.target_port.clone(),
                },
            )
        })
        .collect();
    let (component, verified) = load_verified_consumer(
        ctx.components_roots,
        &consumer.package,
        &consumer.slug,
        &consumer.spec_sha256,
        record,
        brenn_wasm::ProcessorLoadSpec {
            // Placeholder; the callee owns this field.
            component_path: std::path::Path::new(""),
            slug: &consumer.slug,
            output_ports,
            declared_out_ports,
            port_parameters,
            mqtt_typed_ports,
            input_amplification_mt,
            mqtt_sinks,
            config: consumer.config.clone(),
            grants,
            store_path: consumer.store_path.as_deref(),
            max_page_count: consumer.max_page_count,
            max_payload_bytes: ctx.max_payload_bytes,
            alerter,
            output_acl,
            mqtt_publish,
            tool_host,
            provides_host,
            declared_call_ports: consumer.call_ports.clone(),
            calls,
            sync_caller,
            blob_host,
            fuel: consumer.fuel,
        },
    );
    assert_contract_carries_bound_channels(consumer, component.contract());
    let store_path_present = consumer.store_path.is_some();
    info!(
        slug = %consumer.slug,
        package = %consumer.package,
        component_path = %verified.artifact.display(),
        root = %verified.root.display(),
        world = %verified.world,
        artifact_sha256 = %verified.artifact_sha256,
        spec_sha256 = verified.spec_sha256.as_deref(),
        store_path_present,
        store_path = consumer.store_path.as_deref().map(|p| p.display().to_string()),
        fuel_minimum = consumer.fuel.minimum,
        fuel_per_envelope = consumer.fuel.per_envelope,
        fuel_per_body_byte = consumer.fuel.per_body_byte,
        fuel_per_attachment_byte = consumer.fuel.per_attachment_byte,
        "WASM processor component loaded"
    );
    LoadedConsumer {
        component: Arc::new(component),
        verified,
        notify,
        sync_tx,
        sync_rx,
    }
}

/// One consumer in service: what the package bound it to, the instantiated
/// component, and the handle that ends its task.
///
/// Every field is read by the converger — the binding record to decide whether
/// this consumer is still bound to the bytes the roots hold, the component and
/// the handle to take it out of service. The consumer's *resolved value* is not
/// here: the driver's baseline carries one copy of that, off the plan, and a
/// second copy here would be a second answer to the same question that nothing
/// refreshes. Holding the handle is load-bearing on its own: dropping its stop
/// sender stops the task.
pub(crate) struct RunningConsumer {
    pub verified: Verified,
    pub component: Arc<brenn_wasm::ProcessorComponent>,
    pub handle: brenn_wasm_dispatch::ConsumerHandle,
}

/// Every consumer in service, by slug.
///
/// Deliberately not on `AppState`: nothing outside the holder of this map needs
/// a consumer's component or its stop signal, and a shared registry would be a
/// second answer to "what is running" beside the directory's subscribers.
pub(crate) type ConsumerRegistry = HashMap<String, RunningConsumer>;

/// The peer-call seam a consumer holding the `calls` grant is loaded with.
///
/// One statement of it, so the closure a component's calls actually travel
/// through is the one a test can drive: it captures the runtime handle at load
/// and blocks on the router's future from the guest's blocking thread, which is
/// where the guest is already stopped. A copy written beside a test would prove
/// the copy.
///
/// # Panics
///
/// If no tokio runtime is entered — the handle is captured here, not at the
/// call.
pub(crate) fn sync_caller_over(
    router: Arc<brenn_server::messaging_router::WakeRouterImpl>,
) -> brenn_wasm::SyncCallerFn {
    let handle = tokio::runtime::Handle::current();
    Arc::new(
        move |target_slug: &str,
              target_port: &str,
              body: brenn_envelope::MessageBody,
              chain: &[String]| {
            let router = router.clone();
            let target_slug = target_slug.to_string();
            let target_port = target_port.to_string();
            handle.block_on(async move {
                router
                    .sync_call(&target_slug, &target_port, body, chain)
                    .await
            })
        },
    )
}

/// Start a loaded consumer's dispatch task.
///
/// The task delivers the mount activation before its first wait: every mount is
/// owed one activation, and it windows every port, so a backlog left by a prior
/// process is drained in it without waiting for a new wake.
///
/// The KV store is opened here rather than at the load, because the file admits
/// one holder: a replacement for a running consumer is loaded while the old
/// instance still holds its store, and only a start is late enough to be sure
/// the old one is gone.
///
/// # Panics
///
/// If the consumer's store cannot be opened, or is already open — the latter
/// meaning a caller started a second instance without retiring the first.
pub(crate) fn start_consumer(
    loaded: LoadedConsumer,
    consumer: &ResolvedWasmConsumer,
    messenger: &Arc<Messenger>,
    alert_dispatcher: &AlertDispatcher,
    provider_runtime: &Arc<brenn_tool_registry::ProviderRuntime>,
) -> RunningConsumer {
    loaded.component.open_store();
    let handle = brenn_wasm_dispatch::spawn_wasm_consumer_task(
        brenn_wasm_dispatch::WasmConsumerConfig {
            slug: consumer.slug.clone(),
            component: loaded.component.clone(),
            notify: loaded.notify,
            messenger: messenger.clone(),
            alert_dispatcher: alert_dispatcher.clone(),
            inputs: consumer.inputs.clone(),
            outputs: consumer.outputs.clone(),
            sync_ports: consumer.sync_ports.clone(),
            activation_pacing: consumer.activation_pacing,
            provider: consumer_provider(consumer, provider_runtime),
        },
        loaded.sync_rx,
    );
    info!(slug = %consumer.slug, "wasm_dispatch: consumer task spawned");
    RunningConsumer {
        verified: loaded.verified,
        component: loaded.component,
        handle,
    }
}

/// Whether the consumer provides tools: it holds the `provides` grant, which
/// the boot plan admits iff it declares a provided tool. Both of a provider's seams —
/// the provides host at load and the failure hook at start — follow this.
fn is_provider(consumer: &ResolvedWasmConsumer) -> bool {
    consumer
        .grants
        .contains(&brenn_lib::messaging::ComponentGrant::Provides)
}

/// The provider runtime a consumer's dispatcher answers failed activations
/// through: the shared one for a provider, none otherwise.
fn consumer_provider(
    consumer: &ResolvedWasmConsumer,
    provider_runtime: &Arc<brenn_tool_registry::ProviderRuntime>,
) -> Option<Arc<brenn_tool_registry::ProviderRuntime>> {
    is_provider(consumer).then(|| provider_runtime.clone())
}

/// A built component fixture's bytes, by artifact file name.
///
/// The staging root is a build-system fact — the `//brenn-wasm:fixture_*`
/// targets wired through `BUILD.bazel` `data` — so it is spelled once, here,
/// and every test that wants a real component's bytes comes through this.
#[cfg(test)]
pub(crate) fn fixture_artifact(file_name: &str) -> Vec<u8> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../brenn-wasm/target/components")
        .join(file_name);
    std::fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string contract's removal period reads the same in every text that
    /// states it, so lengthening it in one text and not the others fails here.
    ///
    /// Only the file texts can drift: the notices are built from the same
    /// macros as the constants they are checked against, so their checks fail
    /// only if a notice stops being built from them. That the `CHANGELOG.md`
    /// entry carries the title the notices quote is held by review; no test
    /// reads `CHANGELOG.md`.
    mod period_tests {
        use super::super::{
            DECLARATION_ENTRY_TITLE, STRING_CONTRACT_NOTICE, STRING_CONTRACT_PERIOD,
            STRING_CONTRACT_SURFACE_NOTICE,
        };

        /// The texts an out-of-tree author reads at their pin, relative to
        /// the repository root.
        const TEXTS: [&str; 3] = [
            "brenn-wasm/wit/processor.wit",
            "brenn-wasm/wit/processor-0.2.wit",
            "docs/component-packages.md",
        ];

        /// `text` with WIT doc markers and backticks removed and every run of
        /// whitespace collapsed to one space, so a line break or code font
        /// does not change the wording.
        fn normalized(text: &str) -> String {
            text.replace("///", " ")
                .replace('`', "")
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
        }

        #[test]
        fn every_text_states_the_period_in_one_wording() {
            for relative in TEXTS {
                let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("..")
                    .join(relative);
                let text = std::fs::read_to_string(&path)
                    .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
                assert!(
                    normalized(&text).contains(STRING_CONTRACT_PERIOD),
                    "{relative} does not state the string contract's removal period as \
                     `string_contract_period!` in brenn-bootstrap/src/consumers.rs words it"
                );
            }
            for notice in [STRING_CONTRACT_NOTICE, STRING_CONTRACT_SURFACE_NOTICE] {
                assert!(
                    notice.contains(STRING_CONTRACT_PERIOD),
                    "notice {notice:?} does not state the period"
                );
            }
        }

        #[test]
        fn the_notices_say_what_to_do_and_where_to_look() {
            for notice in [STRING_CONTRACT_NOTICE, STRING_CONTRACT_SURFACE_NOTICE] {
                for needed in [
                    "brenn:processor@0.1.0",
                    "Rebuild",
                    "brenn-guest",
                    DECLARATION_ENTRY_TITLE,
                ] {
                    assert!(
                        notice.contains(needed),
                        "notice {notice:?} lacks {needed:?}"
                    );
                }
                for stale in ["no removal is scheduled", "nothing needs to change"] {
                    assert!(
                        !notice.contains(stale),
                        "notice {notice:?} still says {stale:?}"
                    );
                }
            }
        }
    }

    /// The verify-then-load pair, over a package on disk.
    ///
    /// The unit checks live in `brenn-lib`; what is pinned here is that the boot
    /// path runs them, and runs them *first*. Each case hands the loader an
    /// artifact it would reject on its own terms, so a panic naming the package
    /// is proof the verification happened before the load rather than instead of
    /// it — and a refactor that drops or reorders the call fails here instead of
    /// shipping a host that loads unbound components.
    mod verified_load {
        use std::path::{Path, PathBuf};

        struct NoopAlerter;

        impl brenn_wasm::ProcessorAlerter for NoopAlerter {
            fn alert(&self, _severity: brenn_wasm::GuestAlertSeverity, _title: &str, _body: &str) {}
        }

        /// A components root holding one package directory, with a record
        /// binding whatever `artifact_bytes` and `spec` are given here. The
        /// record is written by hand — not by the emitter — because these cases
        /// need records the emitter refuses to write.
        fn package(root: &Path, name: &str, artifact_bytes: &[u8], spec: Option<&str>) -> PathBuf {
            let dir = root.join(name);
            std::fs::create_dir_all(&dir).expect("create package dir");
            let artifact = dir.join(format!("{name}.wasm"));
            std::fs::write(&artifact, artifact_bytes).expect("write artifact");
            let artifact_sha = brenn_lib::util::sha256_hex(artifact_bytes);
            let record = match spec {
                Some(text) => {
                    std::fs::write(dir.join(format!("{name}.brenn")), text).expect("write spec");
                    format!(
                        "{{\n  \"v\": 2,\n  \"name\": \"{name}\",\n  \"world\": \
                         \"brenn:processor\",\n  \"artifact\": \"{name}.wasm\",\n  \
                         \"artifact_sha256\": \"{artifact_sha}\",\n  \"spec\": \
                         \"{name}.brenn\",\n  \"spec_sha256\": \"{}\"\n}}\n",
                        brenn_lib::util::sha256_hex(text.as_bytes()),
                    )
                }
                None => format!(
                    "{{\n  \"v\": 2,\n  \"name\": \"{name}\",\n  \"world\": \
                     \"brenn:replay\",\n  \"artifact\": \"{name}.wasm\",\n  \
                     \"artifact_sha256\": \"{artifact_sha}\"\n}}\n",
                ),
            };
            std::fs::write(dir.join("package.json"), record).expect("write record");
            artifact
        }

        fn load_spec(slug: &str) -> brenn_wasm::ProcessorLoadSpec<'_> {
            brenn_wasm::ProcessorLoadSpec {
                // Placeholder; the callee owns this field.
                component_path: Path::new(""),
                slug,
                output_ports: Default::default(),
                declared_out_ports: Default::default(),
                port_parameters: Default::default(),
                mqtt_typed_ports: Default::default(),
                input_amplification_mt: Default::default(),
                mqtt_sinks: Default::default(),
                config: Default::default(),
                grants: Default::default(),
                store_path: None,
                max_page_count: 1,
                max_payload_bytes: 1024,
                alerter: std::sync::Arc::new(NoopAlerter),
                output_acl: std::sync::Arc::new(|_| true),
                mqtt_publish: None,
                tool_host: None,
                provides_host: None,
                declared_call_ports: Default::default(),
                calls: Default::default(),
                sync_caller: None,
                blob_host: None,
                fuel: brenn_wasm::FuelFigures::STANDARD,
            }
        }

        /// Resolve, verify, and load a consumer's package by calling the boot
        /// path itself, so these cases cover the sequence `run_server` runs
        /// rather than a copy of it.
        ///
        /// `root` is an `Option` because a host whose declared mounts offer no
        /// `components/` tree has no root to resolve against, and the refusal
        /// that fact earns is part of the path under test.
        fn verify_then_load(
            root: Option<&Path>,
            package: &str,
            slug: &str,
            config_spec_sha256: &str,
            fill: impl FnOnce(&mut brenn_wasm::ProcessorLoadSpec<'_>),
        ) -> brenn_wasm::ProcessorComponent {
            let mut spec = load_spec(slug);
            fill(&mut spec);
            let roots: Vec<PathBuf> = root.map(Path::to_path_buf).into_iter().collect();
            super::load_verified_consumer(&roots, package, slug, config_spec_sha256, None, spec).0
        }

        const SPEC: &str = "component Demo {\n  abi = processor;\n}\n";

        /// A real built component's bytes, by artifact basename.
        ///
        /// The refusal cases below hand the loader bytes it rejects, which is
        /// what makes them proof of ordering; the two acceptance cases need the
        /// opposite — an artifact that loads — or a false refusal on a valid
        /// package would first be seen on a deploy target.
        fn fixture_bytes(basename: &str) -> Vec<u8> {
            crate::consumers::fixture_artifact(&format!("{basename}.wasm"))
        }

        #[test]
        fn a_consumer_whose_package_binds_it_loads() {
            let dir = tempfile::tempdir().expect("tempdir");
            package(
                dir.path(),
                "demo",
                &fixture_bytes("brenn_processor_demo"),
                Some(SPEC),
            );
            // Returning at all is the assertion: verification passed and the
            // loader instantiated the artifact behind it. Both would panic.
            let component = verify_then_load(
                Some(dir.path()),
                "demo",
                "demo",
                &brenn_lib::util::sha256_hex(SPEC.as_bytes()),
                // processor-demo imports `ports`; the load is a real one, so
                // the grant it needs is the real one too.
                |spec| spec.grants = [brenn_wasm::ComponentGrant::Ports].into_iter().collect(),
            );
            drop(component);
        }

        #[test]
        fn a_replay_endpoint_whose_package_binds_it_loads() {
            let dir = tempfile::tempdir().expect("tempdir");
            package(dir.path(), "replay", &fixture_bytes("brenn_replay"), None);
            // A real page budget, unlike the refusal cases below: this load
            // reaches the KV store, which cannot lay out its schema in one
            // page.
            let (component, _verified) = crate::load_verified_replay(
                "endpoint",
                &[dir.path().to_path_buf()],
                "replay",
                &dir.path().join("replay.sqlite"),
                brenn_wasm::store::DEFAULT_MAX_PAGE_COUNT,
                Default::default(),
            );
            drop(component);
        }

        #[test]
        #[should_panic(expected = "was configured against a specification that hashes to")]
        fn a_consumer_configured_against_no_specification_at_all_never_reaches_the_loader() {
            // The empty hash is what a lowering that stopped filling the field
            // would produce, and every hand-built fixture in the tree defaults
            // it to one. It must match nothing rather than match everything.
            let dir = tempfile::tempdir().expect("tempdir");
            package(dir.path(), "demo", b"not a component", Some(SPEC));
            verify_then_load(Some(dir.path()), "demo", "demo", "", |_| {});
        }

        #[test]
        #[should_panic(expected = "but its package record binds")]
        fn a_consumer_artifact_its_record_does_not_bind_never_reaches_the_loader() {
            let dir = tempfile::tempdir().expect("tempdir");
            let artifact = package(dir.path(), "demo", b"not a component", Some(SPEC));
            std::fs::write(&artifact, b"tampered").expect("tamper");
            verify_then_load(
                Some(dir.path()),
                "demo",
                "demo",
                &brenn_lib::util::sha256_hex(SPEC.as_bytes()),
                |_| {},
            );
        }

        #[test]
        #[should_panic(expected = "was configured against a specification that hashes to")]
        fn a_consumer_whose_config_spec_is_not_the_packaged_one_never_reaches_the_loader() {
            let dir = tempfile::tempdir().expect("tempdir");
            package(dir.path(), "demo", b"not a component", Some(SPEC));
            verify_then_load(
                Some(dir.path()),
                "demo",
                "demo",
                &brenn_lib::util::sha256_hex(b"component Demo {}\n"),
                |_| {},
            );
        }

        #[test]
        #[should_panic(expected = "has no readable record")]
        fn a_consumer_with_no_record_never_reaches_the_loader() {
            let dir = tempfile::tempdir().expect("tempdir");
            std::fs::create_dir(dir.path().join("demo")).expect("create package dir");
            std::fs::write(dir.path().join("demo/demo.wasm"), b"not a component")
                .expect("write artifact");
            verify_then_load(
                Some(dir.path()),
                "demo",
                "demo",
                &brenn_lib::util::sha256_hex(SPEC.as_bytes()),
                |_| {},
            );
        }

        #[test]
        #[should_panic(expected = "is not an installed package directory")]
        fn a_consumer_naming_a_package_that_is_not_installed_never_reaches_the_loader() {
            let dir = tempfile::tempdir().expect("tempdir");
            package(dir.path(), "demo", b"not a component", Some(SPEC));
            verify_then_load(
                Some(dir.path()),
                "panel",
                "demo",
                &brenn_lib::util::sha256_hex(SPEC.as_bytes()),
                |_| {},
            );
        }

        #[test]
        #[should_panic(expected = "no declared mount offers a `components/` tree")]
        fn a_consumer_configured_on_a_host_with_no_components_tree_never_reaches_the_loader() {
            verify_then_load(
                None,
                "demo",
                "demo",
                &brenn_lib::util::sha256_hex(SPEC.as_bytes()),
                |_| {},
            );
        }

        #[test]
        #[should_panic(expected = "but its package record binds")]
        fn a_replay_artifact_its_record_does_not_bind_never_reaches_the_loader() {
            let dir = tempfile::tempdir().expect("tempdir");
            let artifact = package(dir.path(), "replay", b"not a component", None);
            std::fs::write(&artifact, b"tampered").expect("tamper");
            crate::load_verified_replay(
                "endpoint",
                &[dir.path().to_path_buf()],
                "replay",
                &dir.path().join("replay.sqlite"),
                1,
                Default::default(),
            );
        }

        #[test]
        #[should_panic(expected = "declares world")]
        fn a_replay_endpoint_handed_a_processor_package_never_reaches_the_loader() {
            let dir = tempfile::tempdir().expect("tempdir");
            package(dir.path(), "replay", b"not a component", Some(SPEC));
            crate::load_verified_replay(
                "endpoint",
                &[dir.path().to_path_buf()],
                "replay",
                &dir.path().join("replay.sqlite"),
                1,
                Default::default(),
            );
        }
    }

    /// A resolved consumer with the given grant words and tool names, all
    /// other fields defaulted.
    fn tool_consumer(
        grants: &[brenn_lib::messaging::ComponentGrant],
        tools: &[&str],
    ) -> brenn_lib::messaging::config::ResolvedWasmConsumer {
        let mut policy = brenn_lib::access::AppPolicy::default();
        for tool in tools {
            policy.tool_grants.insert(
                (*tool).to_string(),
                brenn_lib::tools::ResolvedToolGrant {
                    acl: Vec::new(),
                    rate_limit: None,
                },
            );
        }
        brenn_lib::messaging::config::ResolvedWasmConsumer {
            slug: "tooler".to_string(),
            package: "tooler".to_string(),
            spec_sha256: String::new(),
            declared_out_ports: std::collections::BTreeSet::new(),
            port_parameters: Default::default(),
            mqtt_typed_ports: Default::default(),
            sync_ports: std::collections::BTreeSet::new(),
            call_ports: std::collections::BTreeSet::new(),
            grants: grants.iter().copied().collect(),
            store_path: None,
            max_page_count: 1,
            inputs: Vec::new(),
            outputs: Vec::new(),
            config: std::collections::HashMap::new(),
            policy,
            activation_pacing: brenn_lib::messaging::config::ActivationPacing {
                burst: 1,
                min_period: std::time::Duration::from_millis(1),
            },
            fuel: brenn_wasm::FuelFigures::STANDARD,
            mqtt_sinks: std::collections::HashMap::new(),
            calls: vec![],
            provides: vec![],
        }
    }

    #[test]
    fn a_granted_tools_word_with_a_named_tool_lowers_to_the_capability() {
        let parts = lower_consumer_load_parts(&tool_consumer(
            &[
                brenn_lib::messaging::ComponentGrant::Ports,
                brenn_lib::messaging::ComponentGrant::Tools,
            ],
            &["git-repo-pull"],
        ));
        assert!(parts.grants.contains(&brenn_wasm::ComponentGrant::Tools));
    }

    #[test]
    #[should_panic(expected = "granted iff the consumer names a tool")]
    fn a_tools_word_with_no_tool_statement_panics() {
        lower_consumer_load_parts(&tool_consumer(
            &[brenn_lib::messaging::ComponentGrant::Tools],
            &[],
        ));
    }

    #[test]
    #[should_panic(expected = "granted iff the consumer names a tool")]
    fn a_tool_statement_with_no_tools_word_panics() {
        lower_consumer_load_parts(&tool_consumer(
            &[brenn_lib::messaging::ComponentGrant::Ports],
            &["git-repo-pull"],
        ));
    }

    /// A consumer that provides a tool hands its dispatcher the shared provider
    /// runtime, so a failed activation answers its callers at once; one that
    /// provides nothing gets none.
    #[tokio::test]
    async fn only_a_providing_consumer_gets_the_provider_runtime() {
        let (alert_dispatcher, _drainer) = brenn_obs::alerting::noop_alert_dispatcher();
        let runtime = brenn_tool_registry::ProviderRuntime::new(alert_dispatcher);
        let plain = tool_consumer(&[brenn_lib::messaging::ComponentGrant::Ports], &[]);
        assert!(consumer_provider(&plain, &runtime).is_none());

        let mut consumer = tool_consumer(&[brenn_lib::messaging::ComponentGrant::Provides], &[]);
        consumer
            .provides
            .push(brenn_lib::messaging::config::ProvidedToolDecl {
                name: "echo-for-user".to_string(),
                mcp_name: "EchoForUser".to_string(),
                description: "Echo, for a user.".to_string(),
                input_schema: serde_json::json!({ "type": "object" }),
                max_concurrency: 1,
                auto_approve: false,
                accepts_attachments: false,
            });
        let provider = consumer_provider(&consumer, &runtime).expect("a providing consumer");
        assert!(Arc::ptr_eq(&provider, &runtime));
    }

    /// [`tool_consumer`] with one input port on `brenn:frames` and one output
    /// port on `brenn:digest`, each bound to a channel whose `non_text` is the
    /// one given.
    fn bound_consumer(
        input_non_text: bool,
        output_non_text: bool,
    ) -> brenn_lib::messaging::config::ResolvedWasmConsumer {
        use brenn_lib::messaging::config::{
            ResolvedSubscription, WasmInputPort, WasmOutputPort, WasmSinkBudget,
        };
        use brenn_lib::messaging::{Depth, NoiseLevel, Urgency, WakeMin};
        let mut consumer = tool_consumer(&[brenn_lib::messaging::ComponentGrant::Ports], &[]);
        consumer.inputs.push(WasmInputPort {
            port: "frames".to_string(),
            sub: ResolvedSubscription {
                channel_uuid: uuid::Uuid::from_u128(1),
                channel_address: "brenn:frames".to_string(),
                push_depth: Depth::Bounded(1),
                retain_depth: Depth::Bounded(1),
                noise: NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: input_non_text,
        });
        consumer.outputs.push(WasmOutputPort {
            port: "digest".to_string(),
            channel_uuid: uuid::Uuid::from_u128(2),
            channel_address: "brenn:digest".to_string(),
            default_urgency: Urgency::Normal,
            budget: WasmSinkBudget {
                fill_mt: 1000,
                capacity_mt: 1000,
            },
            non_text: output_non_text,
        });
        consumer
    }

    #[test]
    fn a_string_contract_component_on_text_only_channels_passes() {
        assert_contract_carries_bound_channels(
            &bound_consumer(false, false),
            brenn_wasm::ProcessorContract::V0_1,
        );
    }

    #[test]
    #[should_panic(
        expected = "its input port \"frames\" is bound to brenn:frames, a channel \
                               declared `non_text`, and the component is built against \
                               brenn:processor@0.1.0"
    )]
    fn a_string_contract_component_reading_a_non_text_channel_panics() {
        assert_contract_carries_bound_channels(
            &bound_consumer(true, false),
            brenn_wasm::ProcessorContract::V0_1,
        );
    }

    /// The deferred view hands a component its own parked bodies, so an
    /// output port is a reader too.
    #[test]
    #[should_panic(expected = "its output port \"digest\" is bound to brenn:digest")]
    fn a_string_contract_component_writing_a_non_text_channel_panics() {
        assert_contract_carries_bound_channels(
            &bound_consumer(false, true),
            brenn_wasm::ProcessorContract::V0_1,
        );
    }

    /// An ingress input carries non-text bodies whatever the endpoint's type,
    /// so a string-contract component loses it, with the ingress reason.
    #[test]
    #[should_panic(
        expected = "its input port \"frames\" is bound to webhook:scanner, a channel that \
                               carries its transport's payload, text or not, as the body"
    )]
    fn a_string_contract_component_reading_a_webhook_channel_panics() {
        let mut consumer = bound_consumer(true, false);
        consumer.inputs[0].sub.channel_address = "webhook:scanner".to_string();
        assert_contract_carries_bound_channels(&consumer, brenn_wasm::ProcessorContract::V0_1);
    }

    #[test]
    fn a_byte_contract_component_binds_any_channel() {
        assert_contract_carries_bound_channels(
            &bound_consumer(true, true),
            brenn_wasm::ProcessorContract::V0_2,
        );
    }

    #[test]
    fn the_string_contract_slugs_are_the_0_1_components_sorted() {
        use brenn_wasm::ProcessorContract::{V0_1, V0_2};
        assert_eq!(
            string_contract_slugs([("zeta", V0_1), ("frames", V0_2), ("alpha", V0_1)]),
            ["alpha", "zeta"],
        );
        assert!(string_contract_slugs([("frames", V0_2)]).is_empty());
        assert!(string_contract_slugs(std::iter::empty()).is_empty());
    }

    #[test]
    fn the_string_contract_surface_kinds_are_the_instantiated_0_1_kinds_sorted() {
        use brenn_surface_server::fixtures_config::SurfaceFixture;
        use brenn_wasm::ProcessorContract::{V0_1, V0_2};
        let root =
            |contract| brenn_surface_server::KindRoot::for_test_with_contract("/s", contract);
        let roots = brenn_surface_server::SurfaceRoots {
            kernel: None,
            withheld: Default::default(),
            skins: Default::default(),
            withheld_skins: Default::default(),
            kinds: [
                ("zeta".to_string(), root(V0_1)),
                ("frames".to_string(), root(V0_2)),
                ("alpha".to_string(), root(V0_1)),
                ("idle".to_string(), root(V0_1)),
            ]
            .into_iter()
            .collect(),
        };
        let surfaces = [
            SurfaceFixture::new("one", "zeta").build(),
            SurfaceFixture::new("two", "alpha").build(),
            SurfaceFixture::new("three", "frames").build(),
            SurfaceFixture::new("four", "zeta").build(),
        ];
        assert_eq!(
            string_contract_surface_kinds(&roots, &surfaces),
            ["alpha", "zeta"]
        );
        assert!(string_contract_surface_kinds(&roots, &surfaces[2..3]).is_empty());
        assert!(string_contract_surface_kinds(&roots, &[]).is_empty());
    }

    /// The host-side half of `store_path` resolution: an existing parent
    /// passes.
    #[test]
    fn a_store_path_under_an_existing_directory_passes() {
        let tmp = tempfile::TempDir::new().unwrap();
        assert_store_parent_exists("keeper", &tmp.path().join("store.sqlite"));
    }

    #[test]
    #[should_panic(expected = "parent directory does not exist")]
    fn a_store_path_under_a_missing_directory_panics() {
        assert_store_parent_exists(
            "keeper",
            std::path::Path::new("/nonexistent_dir_xyz_brenn_test/store.sqlite"),
        );
    }

    /// `load_consumer` checks the store parent before the package, so the
    /// operator sees the actionable refusal (missing state directory) first.
    #[tokio::test]
    #[should_panic(expected = "parent directory does not exist")]
    async fn a_load_of_a_consumer_whose_store_parent_is_missing_panics() {
        let (alert_dispatcher, _drainer) = brenn_obs::alerting::noop_alert_dispatcher();
        let tool_registry = brenn_tool_registry::ToolRegistryCell::from(
            brenn_tool_registry::ToolRegistry::new(vec![]),
        );
        let ctx = ConsumerLoadContext {
            components_roots: &[],
            alert_dispatcher: &alert_dispatcher,
            messenger: None,
            tool_registry: &tool_registry,
            provider_runtime: &brenn_tool_registry::ProviderRuntime::new(alert_dispatcher.clone()),
            max_payload_bytes: 1024,
            sync_router: None,
            blob_host: None,
        };
        let mut consumer = tool_consumer(&[brenn_lib::messaging::ComponentGrant::Ports], &[]);
        consumer.store_path = Some(std::path::PathBuf::from(
            "/nonexistent_dir_xyz_brenn_test/store.sqlite",
        ));
        load_consumer(&ctx, &consumer, None);
    }
}
