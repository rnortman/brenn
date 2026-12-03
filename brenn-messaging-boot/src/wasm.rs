use std::time::Duration;

use brenn_envelope::addressing::{PROVIDER_CONCURRENCY_CEILING, PROVIDER_CONCURRENCY_REFUSAL};
use brenn_envelope::tool_schema::{INPUT_SCHEMA_SHAPE_REFUSAL, check_input_schema};
use brenn_lib::messaging::config::{
    ActivationPacing, BACKEND_FATAL_NOISE_REFUSAL, DEFAULT_WASM_INPUT_AMPLIFICATION,
    DEFAULT_WASM_PUBLISH_CAPACITY, DEFAULT_WASM_PUBLISH_PER_ACTIVATION, Depth, ResolvedChannel,
    ResolvedSubscription, ResolvedWasmConsumer, WasmCallPort, WasmConsumerConfigRaw, WasmInputPort,
    WasmOutputPort, WasmSinkBudget, resolve_wasm_window_depth,
};
use brenn_lib::messaging::{
    ComponentGrant, ComponentHost, EntityKind, MessagingDirectory, Plane, bindable_schemes,
};
use indexmap::IndexMap;

/// Default activation-pacing burst (token-bucket capacity, in activations) when
/// `[[wasm_consumer]].activation_burst` is unset. Generous enough that legitimate
/// interactive/bursty consumers never trip the gate; only sustained pathological
/// rates hit it.
pub(crate) const DEFAULT_ACTIVATION_BURST: u32 = 60;
/// Default activation-pacing minimum period (one activation admitted per interval
/// under sustained load) when `[[wasm_consumer]].activation_min_period_ms` is
/// unset. With batched delivery this caps sustained throughput at clamp-cap rows
/// per second per port — far above any legitimate consumer today.
pub(crate) const DEFAULT_ACTIVATION_MIN_PERIOD: Duration = Duration::from_millis(1000);

use super::auto::AutoWiring;
use super::resolve_publish_millitokens;

/// Resolve `[[wasm_consumer]]` blocks against the channel directory,
/// applying the sub → channel depth/noise inheritance and validating output port
/// bindings.
///
/// Returns `Vec<ResolvedWasmConsumer>` in declaration order.
///
/// Panics on:
/// - unknown channel address in any subscription or output block
/// - duplicate subscription for the same channel within one consumer
/// - duplicate slug across two `[[wasm_consumer]]` blocks
/// - slug containing `:` or `@` (rejected by `ParticipantId::for_wasm` constructor)
/// - duplicate port name within a consumer (across inputs and outputs; an
///   io_port registers its one name once, for both of its directions, so
///   declaring that name again in either split list is the collision. One
///   input and one output naming the *same* channel are the exception: that
///   pair is one bidirectional port on an operator-declared channel)
/// - empty port name or port name containing non-unreserved chars
/// - output channel is not a pub/sub scheme (`brenn:`/`ephemeral:`/`local:`) —
///   `mqtt:`/`webhook:`/`pwa_push:` egress never rides the buffered path
/// - consumer has no subscriptions and no `sync` port but has ≥1 output (nothing can
///   activate it, so the outputs are dead config)
/// - duplicate grant entries in `grants` list
/// - `outputs` non-empty but `ports` not granted (dead config)
/// - `[wasm_consumer.config]` table present but `config` not granted (dead config)
/// - `store_path` or `store_size_limit` set without `store` grant; or `store` granted without `store_path`
/// - `activation_burst` or `activation_min_period_ms` present but zero
///
/// Identity-collision dedup: builds the set of all `wasm:<slug>`
/// identities and panics on any duplicate. Cross-kind collisions between `wasm:`
/// and `app:` are structurally impossible (prefix-disjoint namespaces).
pub(crate) fn resolve_wasm_consumers(
    raw_consumers: &[WasmConsumerConfigRaw],
    directory: &MessagingDirectory,
    global_store_size_limit: &str,
    mqtt_clients: &IndexMap<String, brenn_lib::mqtt::config::MqttClientIdentity>,
    bound_outputs: &[brenn_messaging::mqtt_outbound::MqttBoundOutput],
    auto_wiring: &AutoWiring,
) -> Vec<ResolvedWasmConsumer> {
    use brenn_lib::config::wasm::{byte_size_to_max_page_count, resolve_component_config};
    use std::collections::{BTreeSet, HashMap, HashSet};

    // Declared `[[mqtt_client]]` membership comes from the canonical client
    // identity map — the non-secret half of the same resolution the LLM-side
    // `validate_mqtt_client` reads, so this check is against the exact registry
    // `MqttService` is populated from, with no second independently-derived slug
    // set to drift out of sync. Identities rather than resolved clients because
    // this pass reads nothing but membership and must run where no broker
    // credential is on disk.

    // Identity-collision dedup: panic on duplicate wasm: slugs.
    let mut seen_slugs: HashSet<&str> = HashSet::new();
    for c in raw_consumers {
        assert!(
            seen_slugs.insert(c.slug.as_str()),
            "config: duplicate [[wasm_consumer]] slug {:?} — each slug must be unique \
             (bootstrap dedup)",
            c.slug,
        );
    }

    let mut result = Vec::with_capacity(raw_consumers.len());
    for consumer in raw_consumers {
        let slug = &consumer.slug;

        // --- Grant resolution ---

        // 1. Panic on duplicate grant entries; collect into BTreeSet.
        let mut grants: BTreeSet<ComponentGrant> = BTreeSet::new();
        for grant in &consumer.grants {
            assert!(
                grants.insert(*grant),
                "[[wasm_consumer]] {slug:?}: duplicate grant {:?} in grants list",
                grant,
            );
            // The placement-legality table, at the top-level end — the twin of
            // the surface's own check. Without it a word no backend host
            // implements reaches the linker mapping, which can only panic about
            // its own mechanics.
            if let Some(why) = grant.illegal_on(ComponentHost::TopLevel) {
                panic!(
                    "[[wasm_consumer]] {slug:?}: is granted {:?}, but {why}; remove it from the \
                     grants list",
                    grant.word(),
                );
            }
        }

        // 3. [wasm_consumer.config] table present but Config not granted → dead config.
        //    Run before resolve_component_config so grant error takes precedence.
        if consumer.config.is_some() && !grants.contains(&ComponentGrant::Config) {
            panic!(
                "[[wasm_consumer]] {slug:?}: [wasm_consumer.config] table is present but \
                 \"config\" is not in grants — the component cannot read its config; \
                 add \"config\" to grants or remove the config table",
            );
        }

        // 4a. store_path present but Store not granted.
        if consumer.store_path.is_some() && !grants.contains(&ComponentGrant::Store) {
            panic!(
                "[[wasm_consumer]] {slug:?}: store_path is set but \"store\" is not in grants — \
                 the component cannot access the store; add \"store\" to grants or remove store_path",
            );
        }
        // 4b. store_size_limit set but Store not granted.
        if consumer.store_size_limit.is_some() && !grants.contains(&ComponentGrant::Store) {
            panic!(
                "[[wasm_consumer]] {slug:?}: store_size_limit is set but \"store\" is not in grants — \
                 remove store_size_limit or add \"store\" to grants",
            );
        }
        // 4c. Store granted but store_path absent.
        if grants.contains(&ComponentGrant::Store) && consumer.store_path.is_none() {
            panic!(
                "[[wasm_consumer]] {slug:?}: \"store\" is in grants but store_path is not set — \
                 the store grant requires a store_path",
            );
        }

        // 4d. `provides` granted iff the class provides a tool, each with a
        //     concurrency of at least one, a schema of the checked shape and
        //     the sum within the ceiling — the class rules the config language
        //     refuses, held again for a hand-built config.
        assert_eq!(
            grants.contains(&ComponentGrant::Provides),
            !consumer.provides.is_empty(),
            "[[wasm_consumer]] {slug:?}: \"provides\" is granted iff the consumer provides \
             a tool — the word links the interface a provider answers through, and the \
             provided tools are what it consents to",
        );
        for tool in &consumer.provides {
            assert!(
                tool.max_concurrency >= 1,
                "[[wasm_consumer]] {slug:?}: provided tool {:?} has max_concurrency = 0; \
                 `max_concurrency` is a count of at least one",
                tool.name,
            );
            if let Err(error) = check_input_schema(&tool.input_schema) {
                panic!(
                    "[[wasm_consumer]] {slug:?}: provided tool {:?}: \
                     {INPUT_SCHEMA_SHAPE_REFUSAL}: {error}",
                    tool.name,
                );
            }
        }
        let provided_concurrency: u64 = consumer
            .provides
            .iter()
            .map(|tool| u64::from(tool.max_concurrency))
            .sum();
        assert!(
            provided_concurrency <= PROVIDER_CONCURRENCY_CEILING,
            "[[wasm_consumer]] {slug:?} declares Σ max_concurrency = {provided_concurrency} \
             across its provided tools; a provider may hold at most \
             {PROVIDER_CONCURRENCY_CEILING} requests in flight (`PROVIDER_CONCURRENCY_CEILING`): \
             {PROVIDER_CONCURRENCY_REFUSAL}",
        );

        // Validate and resolve store_path (only when Store is granted).
        // `std::path::absolute` consults the cwd and nothing on disk, so the
        // resolved consumer carries the absolute path a boot on any machine
        // would carry. Whether the parent directory exists is a fact about the
        // deployment host and is asked at load time, where the store is opened.
        let store_path: Option<std::path::PathBuf> = if let Some(ref raw_path) = consumer.store_path
        {
            let absolute = std::path::absolute(raw_path).unwrap_or_else(|e| {
                panic!(
                    "[[wasm_consumer]] {slug:?}: failed to resolve store_path {:?}: {e}",
                    raw_path,
                )
            });
            Some(absolute)
        } else {
            None
        };

        // Resolve store size limit (always compute max_page_count from the effective
        // limit; unused when store_path is None but kept non-optional on the resolved type).
        let effective_limit = consumer
            .store_size_limit
            .as_deref()
            .unwrap_or(global_store_size_limit);
        let size_field = format!("[[wasm_consumer]] {slug:?} store_size_limit");
        let max_page_count = byte_size_to_max_page_count(effective_limit, &size_field);

        // Resolve activation pacing. Both
        // knobs optional; absent ⇒ hardcoded defaults (no `[wasm]` global — the
        // per-consumer knob is the whole surface). Both must be ≥ 1
        // when present; a zero is rejected here — naming the slug — rather than
        // deferred to `TokenBucket::new`'s zero-interval panic. Fail-fast on bad
        // host-authored config per BETTER DEAD THAN WRONG.
        if let Some(burst) = consumer.activation_burst {
            assert!(
                burst >= 1,
                "[[wasm_consumer]] {slug:?}: activation_burst must be >= 1 (got {burst})",
            );
        }
        if let Some(ms) = consumer.activation_min_period_ms {
            assert!(
                ms >= 1,
                "[[wasm_consumer]] {slug:?}: activation_min_period_ms must be >= 1 (got {ms})",
            );
        }
        let activation_pacing = ActivationPacing {
            burst: consumer
                .activation_burst
                .unwrap_or(DEFAULT_ACTIVATION_BURST),
            min_period: consumer
                .activation_min_period_ms
                .map(Duration::from_millis)
                .unwrap_or(DEFAULT_ACTIVATION_MIN_PERIOD),
        };

        // Charset and reserved-name validation. Uniqueness is separate, because
        // an output half may legitimately repeat an input's name (below) and
        // that is only knowable once both have resolved their channel.
        let validate_port_name = |port: &str, context: &str| {
            crate::assert_port_name(
                &format!("[[wasm_consumer]] {slug:?}: {context} port name"),
                port,
            );
            for (reserved, inbox, holder) in [
                (
                    brenn_envelope::addressing::TOOL_RESULT_INPUT_PORT,
                    "async tool-result inbox",
                    "holding an async tool grant",
                ),
                (
                    brenn_envelope::addressing::TOOL_REQUEST_INPUT_PORT,
                    "provider request inbox",
                    "that provides a tool",
                ),
            ] {
                assert!(
                    port != reserved,
                    "[[wasm_consumer]] {slug:?}: {context} port name {port:?} is reserved for \
                     the {inbox}; a consumer {holder} has this port folded in automatically, \
                     so an operator-declared port of the same name would collide",
                );
            }
        };
        // A port bound onto a tool namespace is a hand-rolled path around
        // the substrate's wiring, refused here even though the executor
        // re-checks every dequeued request.
        let validate_bound_address = |address: &str, kind: &str, port: &str| {
            crate::assert_not_tool_namespace(
                &format!("[[wasm_consumer]] {slug:?}: {kind} port {port:?}"),
                address,
            );
        };
        let mut seen_port_names: HashSet<String> = HashSet::new();
        // An output repeating an input's port name is legal exactly when both
        // resolve to the same channel address — that pair is one bidirectional
        // port, which is what an `io` binding to an already-declared channel
        // lowers to. It is the only thing that lowers to it: two separately
        // authored bindings cannot wear one port name, because binding a port
        // twice is refused where the instance body is resolved. `remove` on
        // lookup (below) ensures at most one output per input.
        let mut input_addresses: HashMap<String, String> = HashMap::new();

        // Both halves of each io_port are channel-less and take the one address
        // the lowering pass assigned — the two directions cannot be wired apart.
        let (io_subscriptions, io_outputs) = super::auto::wasm_io_bindings(&consumer.io_ports);

        // Validate: outputs with nothing that can activate the consumer is dead
        // config. An io_port carries an input half, so a consumer whose only
        // subscription is one still activates — and so does a declared `sync`
        // port, whose activations a caller raises rather than a channel, which is
        // why a pure-RPC callee with outputs and no subscription is live config.
        assert!(
            !(consumer.subscriptions.is_empty()
                && io_subscriptions.is_empty()
                && consumer.sync_ports.is_empty())
                || consumer.outputs.is_empty(),
            "[[wasm_consumer]] {slug:?}: has output port(s) but no subscriptions and no sync \
             port — nothing can activate it, so its outputs are dead config",
        );

        // Resolve input ports.
        let mut inputs = Vec::with_capacity(consumer.subscriptions.len() + io_subscriptions.len());
        let mut seen_addresses: HashSet<String> = HashSet::new();
        // Ring delivery has no runtime ACL gate — ephemeral_subscribe /
        // local_subscribe coverage must be asserted at boot (below) or the input
        // is silently dead.
        let mut ephemeral_inputs: Vec<String> = Vec::new();
        let mut local_inputs: Vec<String> = Vec::new();
        // The authored input bindings: `(port, push-enabled)`. A free `io`
        // port's input half is the consumer's own writing to itself over its own
        // ring and is left out; an `io` port bound to a declared channel arrives
        // here as an ordinary subscription and is counted, because another
        // publisher can wake it.
        let mut authored_inputs: Vec<(String, bool)> = Vec::new();

        for (sub, kind, is_io_port) in consumer
            .subscriptions
            .iter()
            .map(|sub| (sub, "subscription", false))
            .chain(io_subscriptions.iter().map(|sub| (sub, "io_port", true)))
        {
            validate_port_name(&sub.port, kind);
            assert!(
                seen_port_names.insert(sub.port.clone()),
                "[[wasm_consumer]] {slug:?}: duplicate port name {:?} (port names must be \
                 unique across inputs and outputs)",
                sub.port,
            );

            let channel = super::bound_channel(
                &format!("[[wasm_consumer]] {slug:?}"),
                &format!("{kind} port {:?}", sub.port),
                sub.channel.as_deref(),
                auto_wiring.wasm_channel(slug, &sub.port),
            );
            let entry = directory.resolve(&channel).unwrap_or_else(|| {
                if let Some(user) = brenn_lib::messaging::device_location_user(&channel) {
                    panic!(
                        "[[wasm_consumer]] {slug:?}: subscription.channel {channel:?} is not a \
                         known channel address: no user named {user:?} — the channel is \
                         minted per registered user",
                    );
                }
                panic!(
                    "[[wasm_consumer]] {slug:?}: subscription.channel {channel:?} is not a known \
                     channel address (not a [[channel]] or [[webhook_endpoint]] declaration, \
                     nor an mqtt:<client>:<topic> address derived from a [[wasm_consumer]] or \
                     [[app.mqtt_subscription]] subscription)",
                )
            });

            // Non-durable inputs are ring-backed and carry no runtime delivery
            // ACL gate; their authorization is asserted at boot (below), keyed by
            // scheme.
            use brenn_lib::messaging::ChannelScheme;
            let in_scheme = ChannelScheme::of(&entry.address).unwrap_or_else(|| {
                panic!(
                    "[[wasm_consumer]] {slug:?}: {kind} channel {:?} carries no recognized \
                     scheme prefix",
                    entry.address,
                )
            });
            assert!(
                bindable_schemes(
                    EntityKind::Component(ComponentHost::TopLevel),
                    Plane::Subscribe
                )
                .contains(&in_scheme),
                "[[wasm_consumer]] {slug:?}: {kind} channel {:?} names a scheme a consumer \
                 does not subscribe through — a push target is an egress address a policy \
                 names, never one a port reads from",
                entry.address,
            );
            match in_scheme {
                ChannelScheme::Ephemeral => {
                    if let Some((_, bare)) = ChannelScheme::split(&entry.address) {
                        ephemeral_inputs.push(bare.to_string());
                    }
                }
                ChannelScheme::Local => {
                    if let Some((_, bare)) = ChannelScheme::split(&entry.address) {
                        local_inputs.push(bare.to_string());
                    }
                }
                _ => {}
            }
            validate_bound_address(&entry.address, kind, &sub.port);
            assert!(
                seen_addresses.insert(entry.address.clone()),
                "[[wasm_consumer]] {slug:?}: duplicate subscription for channel {:?}",
                entry.address,
            );
            // Only an ordinary subscription opens the pairing exception. An
            // io_port already holds both directions, so a split-list output
            // wearing its name would be a second output on one port name.
            if !is_io_port {
                input_addresses.insert(sub.port.clone(), entry.address.clone());
            }

            // The whole ladder: sub → the channel's own rung.
            let ch = &entry.resolved_channel;
            let depth_context = format!(
                "[[wasm_consumer]] {slug:?}: {kind} on channel {:?}",
                entry.address
            );
            let push_depth = resolve_wasm_window_depth(
                sub.push_depth.unwrap_or(ch.push_depth),
                "push_depth",
                &depth_context,
            );
            let retain_depth = resolve_wasm_window_depth(
                sub.retain_depth.unwrap_or(ch.retain_depth),
                "retain_depth",
                &depth_context,
            );
            if sub.noise.is_some() && push_depth == Depth::Bounded(0) {
                panic!(
                    "[[wasm_consumer]] {slug:?}: {kind} on channel {:?} has noise configured \
                     but push_depth = 0 (pull-only) — no push-overflow events are possible; \
                     remove the noise setting or set push_depth > 0",
                    entry.address,
                );
            }
            // Dead-port validation: push_depth=0 and retain_depth=0 — can never
            // trigger and never contributes context; dead config, fail-fast.
            if push_depth == Depth::Bounded(0) && retain_depth == Depth::Bounded(0) {
                panic!(
                    "[[wasm_consumer]] {slug:?}: {kind} on channel {:?} has \
                     push_depth = 0 AND retain_depth = 0 — this port can never trigger \
                     and never carries context (dead config); \
                     set push_depth > 0 to make it triggering, or retain_depth > 0 to make \
                     it a sampled/context-only port",
                    entry.address,
                );
            }
            let noise = sub.noise.unwrap_or(ch.noise);

            // The backend cannot enact `fatal`; the rule and its reason live on
            // `NoiseLevel::is_backend_enactable`.
            if !noise.is_backend_enactable() {
                panic!(
                    "[[wasm_consumer]] {slug:?}: {kind} on channel {:?} resolves to \
                     noise = fatal, but {BACKEND_FATAL_NOISE_REFUSAL}",
                    entry.address,
                );
            }

            // wake_min is meaningless on a WASM subscription: a parked WASM consumer
            // is cheap to wake, so it is always delivered eagerly (its registration
            // is `Eager`) and `wake_min` never gates its delivery. Setting it is a
            // config error at any push_depth — the honest way to say "don't push to
            // me" is push_depth = 0 (pull-only).
            if sub.wake_min.is_some() {
                panic!(
                    "[[wasm_consumer]] {slug:?}: {kind} on channel {:?} sets wake_min, \
                     but WASM consumers are always delivered eagerly — wake_min does not apply. \
                     Remove the wake_min setting; use push_depth = 0 for a pull-only subscription.",
                    entry.address,
                );
            }
            let wake_min = ch.wake_min;

            // amplification: same pattern as noise/wake_min — explicit on pull-only
            // is an error. A pull-only input produces no new envelopes, so its
            // amplification can never grant a publish token; an explicit setting is
            // meaningless. (An inherited/default amplification on a pull-only input is
            // fine — inert, like inherited noise.)
            if sub.amplification.is_some() && push_depth == Depth::Bounded(0) {
                panic!(
                    "[[wasm_consumer]] {slug:?}: {kind} on channel {:?} has \
                     amplification configured but push_depth = 0 (pull-only) — a pull-only \
                     input produces no new envelopes so amplification can never grant a \
                     publish token; remove the amplification setting or set push_depth > 0",
                    entry.address,
                );
            }

            let amplification_mt = resolve_publish_millitokens(
                sub.amplification,
                DEFAULT_WASM_INPUT_AMPLIFICATION,
                &format!(
                    "[[wasm_consumer]] {slug:?} {kind} port {:?} amplification",
                    sub.port
                ),
            );

            if !is_io_port {
                authored_inputs.push((sub.port.clone(), push_depth.is_push_enabled()));
            }
            inputs.push(WasmInputPort {
                port: sub.port.clone(),
                sub: ResolvedSubscription {
                    channel_uuid: entry.uuid,
                    channel_address: entry.address.clone(),
                    push_depth,
                    retain_depth,
                    noise,
                    wake_min,
                },
                amplification_mt,
                non_text: served_non_text(
                    slug,
                    kind,
                    &sub.port,
                    sub.non_text,
                    &entry.resolved_channel,
                    &entry.address,
                ),
            });
        }

        super::warn_when_nothing_can_activate(
            &format!("[[wasm_consumer]] {slug:?}"),
            "consumer",
            &authored_inputs,
        );

        // Resolve output ports. The addresses of the *address-bound* ones are
        // collected separately: the per-scheme empty-publish-ACL checks below
        // speak only about them, because an auto-bound output's coverage comes
        // from an injected matcher rather than an authored ACL.
        let mut outputs = Vec::with_capacity(consumer.outputs.len() + io_outputs.len());
        let mut address_bound_outputs: Vec<String> = Vec::new();
        // The port channels of the outputs bound to an MQTT topic. Binding the
        // port is the authorization, as a link is: each gets an injected exact
        // matcher below rather than an authored one.
        let mut mqtt_port_channels: Vec<String> = Vec::new();
        // An io_port's name was already registered by its input half, so
        // `is_io_port` skips the name checks that would reject the second
        // direction. An ordinary output repeating an input's name is checked
        // against that input's address instead.
        for (out, kind, is_io_port) in consumer
            .outputs
            .iter()
            .map(|out| (out, "output", false))
            .chain(io_outputs.iter().map(|out| (out, "io_port", true)))
        {
            if !is_io_port {
                validate_port_name(&out.port, kind);
            }

            let written = super::bound_channel(
                &format!("[[wasm_consumer]] {slug:?}"),
                &format!("{kind} port {:?}", out.port),
                out.channel.as_deref(),
                auto_wiring.wasm_channel(slug, &out.port),
            );
            // An output bound to an MQTT topic publishes into the port channel
            // the plan's record of its binding names; every check below that
            // judges what the operator wrote judges `written`.
            let mqtt_bound = brenn_lib::mqtt::address::is_mqtt_address(&written);
            let channel = if mqtt_bound {
                assert!(
                    !is_io_port && !seen_port_names.contains(&out.port),
                    "[[wasm_consumer]] {slug:?}: {kind} port {:?} is bound to {written:?} in \
                     both directions; an io port is one channel, and a topic published to is \
                     not the filter subscribed from",
                    out.port,
                );
                bound_outputs
                    .iter()
                    .find(|bound| bound.consumer == *slug && bound.port == out.port)
                    .unwrap_or_else(|| {
                        panic!(
                            "[[wasm_consumer]] {slug:?}: {kind} port {:?} is bound to \
                             {written:?}, and the plan holds no record of the binding",
                            out.port,
                        )
                    })
                    .address
                    .clone()
            } else {
                written.clone()
            };
            let entry = directory.resolve(&channel).unwrap_or_else(|| {
                panic!(
                    "[[wasm_consumer]] {slug:?}: output.channel {channel:?} is not a known \
                     channel address",
                )
            });
            validate_bound_address(&written, kind, &out.port);
            crate::assert_not_egress_output(
                &format!("[[wasm_consumer]] {slug:?}: {kind} port {:?}", out.port),
                &written,
            );
            // `remove` rather than `get`: the exception admits one output per
            // input, so a third binding on the name finds nothing and collides.
            // The addresses must match, not merely both exist: two halves on
            // different channels are two ports sharing a name, which is what the
            // guest's one port name cannot mean.
            if !is_io_port && !seen_port_names.insert(out.port.clone()) {
                assert_eq!(
                    input_addresses.remove(&out.port).as_deref(),
                    Some(entry.address.as_str()),
                    "[[wasm_consumer]] {slug:?}: duplicate port name {:?} (port names must be \
                     unique across inputs and outputs; the one exception is an input and an \
                     output naming the same channel, which is one bidirectional port)",
                    out.port,
                );
            }
            // The buffered `ports.publish` path commits to a pub/sub channel:
            // the bound channel itself, or the port channel of an output bound
            // to an MQTT topic. `webhook:` and `pwa_push:` never ride it.
            let out_scheme =
                brenn_lib::messaging::ChannelScheme::of(&written).unwrap_or_else(|| {
                    panic!(
                        "[[wasm_consumer]] {slug:?}: output.channel {written:?} carries no \
                         recognized scheme prefix",
                    )
                });
            assert!(
                bindable_schemes(
                    EntityKind::Component(ComponentHost::TopLevel),
                    Plane::Publish
                )
                .contains(&out_scheme),
                "[[wasm_consumer]] {slug:?}: output.channel {written:?} must be a pub/sub \
                 address (brenn:/ephemeral:/local:) or an MQTT topic (mqtt:); the buffered \
                 ports.publish path never carries webhook:/pwa_push: egress",
            );

            let fill_mt = resolve_publish_millitokens(
                out.publish_per_activation,
                DEFAULT_WASM_PUBLISH_PER_ACTIVATION,
                &format!(
                    "[[wasm_consumer]] {slug:?} {kind} port {:?} publish_per_activation",
                    out.port
                ),
            );
            let capacity_mt = resolve_publish_millitokens(
                out.publish_capacity,
                DEFAULT_WASM_PUBLISH_CAPACITY,
                &format!(
                    "[[wasm_consumer]] {slug:?} {kind} port {:?} publish_capacity",
                    out.port
                ),
            );

            if mqtt_bound {
                mqtt_port_channels.push(entry.address.clone());
            } else if out.channel.is_some() {
                address_bound_outputs.push(entry.address.clone());
            }
            outputs.push(WasmOutputPort {
                port: out.port.clone(),
                channel_uuid: entry.uuid,
                channel_address: entry.address.clone(),
                default_urgency: out.urgency.unwrap_or(brenn_lib::messaging::Urgency::Normal),
                budget: WasmSinkBudget {
                    fill_mt,
                    capacity_mt,
                },
                // A port channel carries any body; the port is held to what its
                // binding states.
                non_text: if mqtt_bound {
                    out.non_text
                } else {
                    served_non_text(
                        slug,
                        kind,
                        &out.port,
                        out.non_text,
                        &entry.resolved_channel,
                        &entry.address,
                    )
                },
            });
        }

        // 2. outputs non-empty but Ports not granted → dead config.
        if !outputs.is_empty() && !grants.contains(&ComponentGrant::Ports) {
            panic!(
                "[[wasm_consumer]] {slug:?}: has {} output port(s) but \"ports\" is not in grants \
                 — the component cannot publish; add \"ports\" to grants or remove the output bindings",
                outputs.len(),
            );
        }

        // 2b. Address-bound output + empty publish ACL for that scheme ⇒ every
        //      publish would deny at runtime. Panic now so the operator authors an
        //      explicit ACL. One check per pub/sub scheme (brenn:/ephemeral:/local:).
        //      An *auto-bound* output (bound by a link rather than by an address
        //      on the binding) legitimately leaves the list empty: its coverage is
        //      the matcher injected from the link, and the downstream coverage
        //      asserts still verify it.
        use brenn_lib::messaging::ChannelScheme;
        let has_brenn_output = address_bound_outputs
            .iter()
            .any(|a| ChannelScheme::of(a) == Some(ChannelScheme::Brenn));
        let has_ephemeral_output = address_bound_outputs
            .iter()
            .any(|a| ChannelScheme::of(a) == Some(ChannelScheme::Ephemeral));
        if has_brenn_output && consumer.publish_acl.is_empty() {
            panic!(
                "[[wasm_consumer]] {slug:?}: has a bound brenn: output port but publish_acl is \
                 empty — under deny-by-default the component could never publish to its own bound \
                 channels (every publish would return not-permitted at runtime); add a \
                 publish_acl matcher covering each bound channel (e.g. {{ exact = \"<name>\" }}) \
                 or remove the output bindings",
            );
        }
        if has_ephemeral_output && consumer.ephemeral_publish_acl.is_empty() {
            panic!(
                "[[wasm_consumer]] {slug:?}: has a bound ephemeral: output port but \
                 ephemeral_publish_acl is empty — under deny-by-default the component could never \
                 publish to its own bound channels; add an ephemeral_publish_acl matcher covering \
                 each bound channel (e.g. {{ exact = \"<name>\" }}) or remove the output bindings",
            );
        }
        let has_local_output = address_bound_outputs
            .iter()
            .any(|a| ChannelScheme::of(a) == Some(ChannelScheme::Local));
        if has_local_output && consumer.local_publish_acl.is_empty() {
            panic!(
                "[[wasm_consumer]] {slug:?}: has a bound local: output port but \
                 local_publish_acl is empty — under deny-by-default the component could never \
                 publish to its own bound channels; add a local_publish_acl matcher covering \
                 each bound channel (e.g. {{ exact = \"<name>\" }}) or remove the output bindings",
            );
        }

        // 2c. Non-empty publish ACL but Ports not granted → dead matchers.
        //      Without the `ports` interface the ACL can never authorize anything.
        if (!consumer.publish_acl.is_empty()
            || !consumer.ephemeral_publish_acl.is_empty()
            || !consumer.local_publish_acl.is_empty())
            && !grants.contains(&ComponentGrant::Ports)
        {
            panic!(
                "[[wasm_consumer]] {slug:?}: a publish ACL has matcher(s) but \"ports\" is not in \
                 grants — without the ports grant the matchers can never authorize any publish \
                 (the ports interface is unlinked); add \"ports\" to grants or remove the ACL",
            );
        }

        // 2d. Every `mqtt_publish` ACL matcher's `client` must name a declared
        //      `[[mqtt_client]]`. The client slug in the guest's `mqtt:` address
        //      selects the session; a matcher naming an undeclared client would
        //      authorize a publish that has no session to reach — a boot-time config
        //      error, fail-fast (parallel to the LLM-side `validate_mqtt_client`).
        for matcher in &consumer.mqtt_publish_acl {
            assert!(
                mqtt_clients.contains_key(matcher.client.as_str()),
                "[[wasm_consumer]] {slug:?}: mqtt_publish ACL matcher names mqtt client {:?}, \
                 but no [[mqtt_client]] with that slug is declared; declare the client or remove \
                 the matcher",
                matcher.client,
            );
        }

        // 2e. Every `mqtt_subscribe` ACL matcher's `client` must name a declared
        //      `[[mqtt_client]]`. The client slug in the subscribed `mqtt:` address
        //      selects the session; a matcher naming an undeclared client would
        //      authorize delivery from a session that has no broker connection to
        //      arrive on — a boot-time config error, fail-fast (parallel to check 2d
        //      for `mqtt_publish` and the LLM-side `validate_mqtt_client`).
        for matcher in &consumer.mqtt_subscribe_acl {
            assert!(
                mqtt_clients.contains_key(matcher.client.as_str()),
                "[[wasm_consumer]] {slug:?}: mqtt_subscribe ACL matcher names mqtt client {:?}, \
                 but no [[mqtt_client]] with that slug is declared; declare the client or remove \
                 the matcher",
                matcher.client,
            );
        }

        // 2f. Non-empty `mqtt_publish` ACL but `mqtt` not granted → dead matchers
        //      (same shape as the brenn `publish_acl` + `Ports`-grant check 2c). The
        //      `build_wasm_policy` mapping derives `MqttPublish` only from the `Mqtt`
        //      grant; without it `allows_mqtt_publish` is unconditionally false, so
        //      the authored matchers can never authorize any MQTT publish. The
        //      operator wrote an `mqtt_publish` ACL expecting it to grant egress
        //      access; silently dropping it is the same runtime-only landmine
        //      fail-fast rejects. Panic now so the misconfiguration is fixed at boot,
        //      not discovered as an unexplained not-permitted after the grant is
        //      added.
        if !consumer.mqtt_publish_acl.is_empty() && !grants.contains(&ComponentGrant::Mqtt) {
            panic!(
                "[[wasm_consumer]] {slug:?}: mqtt_publish ACL has {} matcher(s) but \"mqtt\" is not \
                 in grants — without the mqtt grant the matchers can never authorize any MQTT \
                 publish (MqttPublish capability absent); add \"mqtt\" to grants or remove the \
                 mqtt_publish ACL",
                consumer.mqtt_publish_acl.len(),
            );
        }

        // Sink budgets. A sink can never emit a token if its per-activation fill is
        // 0 and no input can grant amplification tokens — dead config, fail-fast. An
        // input can grant only if it has non-zero amplification AND can produce new
        // envelopes; a pull-only input (push_depth = 0) never produces new envelopes,
        // so its amplification is inert regardless of value and must not be counted as
        // keeping the sink alive.
        let no_input_can_grant = inputs
            .iter()
            .all(|inp| inp.amplification_mt == 0 || inp.sub.push_depth == Depth::Bounded(0));

        for out in &outputs {
            assert!(
                !(out.budget.fill_mt == 0 && no_input_can_grant),
                "[[wasm_consumer]] {slug:?}: output port {:?} has publish_per_activation = 0 \
                 and every input amplification is 0 (or there are no inputs) — this sink can \
                 never publish; remove the output binding or raise publish_per_activation / an \
                 input amplification",
                out.port,
            );
        }

        // Build the MQTT egress sink budget map: one sink per distinct
        // `mqtt_publish_acl` client (default budget), overridden by
        // `[[wasm_consumer.mqtt_output]]` blocks. Per-client, not per-topic (topics
        // are guest-controlled unbounded strings; client slugs are a small
        // boot-validated operator set).
        let default_fill_mt = resolve_publish_millitokens(
            None,
            DEFAULT_WASM_PUBLISH_PER_ACTIVATION,
            "mqtt sink default publish_per_activation",
        );
        let default_capacity_mt = resolve_publish_millitokens(
            None,
            DEFAULT_WASM_PUBLISH_CAPACITY,
            "mqtt sink default publish_capacity",
        );
        let mut mqtt_sinks: std::collections::HashMap<String, WasmSinkBudget> =
            std::collections::HashMap::new();
        for matcher in &consumer.mqtt_publish_acl {
            mqtt_sinks
                .entry(matcher.client.clone())
                .or_insert(WasmSinkBudget {
                    fill_mt: default_fill_mt,
                    capacity_mt: default_capacity_mt,
                });
        }

        // Apply per-client overrides. Each must name an ACL-covered client;
        // duplicate blocks for one client are dead config.
        let mut seen_mqtt_output: HashSet<&str> = HashSet::new();
        for mo in &consumer.mqtt_outputs {
            assert!(
                mqtt_sinks.contains_key(&mo.client),
                "[[wasm_consumer]] {slug:?}: [[mqtt_output]] names client {:?} which is not \
                 covered by mqtt_publish_acl — add an mqtt_publish ACL matcher for it or remove \
                 the block",
                mo.client,
            );
            assert!(
                seen_mqtt_output.insert(mo.client.as_str()),
                "[[wasm_consumer]] {slug:?}: duplicate [[mqtt_output]] block for client {:?}",
                mo.client,
            );
            let fill_mt = resolve_publish_millitokens(
                mo.publish_per_activation,
                DEFAULT_WASM_PUBLISH_PER_ACTIVATION,
                &format!(
                    "[[wasm_consumer]] {slug:?} mqtt_output client {:?} publish_per_activation",
                    mo.client
                ),
            );
            let capacity_mt = resolve_publish_millitokens(
                mo.publish_capacity,
                DEFAULT_WASM_PUBLISH_CAPACITY,
                &format!(
                    "[[wasm_consumer]] {slug:?} mqtt_output client {:?} publish_capacity",
                    mo.client
                ),
            );
            mqtt_sinks.insert(
                mo.client.clone(),
                WasmSinkBudget {
                    fill_mt,
                    capacity_mt,
                },
            );
        }

        for (client, budget) in &mqtt_sinks {
            assert!(
                !(budget.fill_mt == 0 && no_input_can_grant),
                "[[wasm_consumer]] {slug:?}: mqtt sink for client {:?} has \
                 publish_per_activation = 0 and every input amplification is 0 (or there are no \
                 inputs) — this sink can never publish; remove the mqtt_output override or raise \
                 publish_per_activation / an input amplification",
                client,
            );
        }

        // TODO(wasm-dead-subscribe-acl-check): no check rejects a non-empty
        // subscribe/mqtt_subscribe/webhook ACL whose matchers cover none of this
        // consumer's static subscriptions. For a WASM consumer such matchers are
        // provably dead (no ComponentGrant maps to DynamicSubscribe, so nothing can ever
        // exercise them), unlike the LLM side where an ACL without a static sub
        // legitimately pre-authorizes future dynamic subs. Adding a 2g check here
        // diverges WASM from the shared subscribe_acl convention, so it wants a
        // design decision before landing.

        let config_field_name = format!("[[wasm_consumer]] {slug:?} config");
        let config = resolve_component_config(consumer.config.as_ref(), &config_field_name);

        // Build the unified AppPolicy from the resolved grants + authored
        // subscribe_acl/publish_acl channel matchers. This maps each
        // ComponentGrant onto its unified AppCapability and validates+converts the
        // channel matchers (fail-fast on a malformed matcher). It is a *separate*
        // mapping from the WIT interface each grant links at the linker. The
        // `subscribe_acl` matchers (plus the derived `MessagingSubscribe` grant)
        // ARE enforced at delivery time over `Wasm` subscribers; the broader WASM
        // enforcement surface (linker-seam capabilities, publish_acl) is not yet
        // wired here.
        let mut policy = brenn_lib::access::resolve::build_wasm_policy(
            slug,
            grants.iter().copied(),
            brenn_lib::access::raw::WasmAclsRaw {
                subscribe: &consumer.subscribe_acl,
                ephemeral_subscribe: &consumer.ephemeral_subscribe_acl,
                local_subscribe: &consumer.local_subscribe_acl,
                publish: &consumer.publish_acl,
                ephemeral_publish: &consumer.ephemeral_publish_acl,
                local_publish: &consumer.local_publish_acl,
                mqtt_publish: &consumer.mqtt_publish_acl,
                mqtt_subscribe: &consumer.mqtt_subscribe_acl,
                webhook: &consumer.webhook_acl,
            },
        );
        // Resolve the consumer's `[[wasm_consumer.tool_grant]]` tables into the
        // same `tool_grants` map an LLM app carries (one grant vocabulary, both
        // participant kinds). The registry validates these against its descriptors
        // at the component-load site, and a non-empty map derives the `Tools`
        // capability + the real tool host there.
        policy.tool_grants = brenn_lib::tools::config::resolve_tool_grants(
            &format!("wasm consumer {slug:?}"),
            &consumer.tool_grants,
        );
        // Auto-channel grants, injected before every coverage assert below so all
        // of them hold for a consumer whose links are its only ACL: the link
        // declaration is the authorization signal, the way a tool grant is for the
        // async-tool substrate.
        auto_wiring.inject_wasm_grants(slug, &mut policy);
        for address in &mqtt_port_channels {
            crate::auto::inject_wasm_publish_grant(slug, address, &mut policy);
        }

        // Ring delivery has no runtime ACL gate, so an uncovered ephemeral:
        // subscription would be silently dead. Fail-fast.
        for bare in &ephemeral_inputs {
            assert!(
                policy.allows_ephemeral_delivery(bare),
                "[[wasm_consumer]] {slug:?}: subscription on ephemeral:{bare} is not covered by \
                 ephemeral_subscribe_acl — under deny-by-default the component could never receive \
                 from it (ring delivery is authorized only at boot); add an ephemeral_subscribe_acl \
                 matcher covering it (e.g. {{ exact = {bare:?} }}) or remove the subscription",
            );
        }
        // Same for confined local: inputs — ring delivery has no runtime gate, so
        // an uncovered subscription would be silently dead.
        for bare in &local_inputs {
            assert!(
                policy.allows_local_delivery(bare),
                "[[wasm_consumer]] {slug:?}: subscription on local:{bare} is not covered by \
                 local_subscribe_acl — under deny-by-default the component could never receive \
                 from it (ring delivery is authorized only at boot); add a local_subscribe_acl \
                 matcher covering it (e.g. {{ exact = {bare:?} }}) or remove the subscription",
            );
        }

        // The class's outbound vocabulary, as lowering carried it. Every name
        // in it is a name the component may publish to; a publish outside it
        // contradicts the specification the artifact is hash-bound to and traps
        // the activation, so a malformed entry here would trap a component that
        // did nothing wrong.
        let declared_out_ports = crate::port_vocabulary(
            &format!("[[wasm_consumer]] {slug:?}"),
            "out",
            &consumer.declared_out_ports,
        );
        // Belt and suspenders over the compiler: the resolver refuses a binding
        // naming a port the class does not declare, so a bound output outside
        // the vocabulary means lowering and resolution disagree about which
        // class this instance is an instance of.
        for out in &outputs {
            assert!(
                declared_out_ports.contains(&out.port),
                "[[wasm_consumer]] {slug:?}: output port {:?} is bound but is not in the \
                 class's declared out-port vocabulary {declared_out_ports:?} — the lowered \
                 vocabulary does not describe the lowered bindings",
                out.port,
            );
        }

        // The class's port parameters, as lowering carried them. The host holds
        // every publish on such a port to exactly the set, so a set the
        // resolver would have refused would trap a component that did nothing
        // wrong.
        for (port, params) in &consumer.port_parameters {
            assert!(
                declared_out_ports.contains(port),
                "[[wasm_consumer]] {slug:?}: port {port:?} declares parameters but is not in \
                 the class's declared out-port vocabulary {declared_out_ports:?}",
            );
            assert!(
                (1..=brenn_envelope::port_parameters::MAX_PORT_PARAMETERS).contains(&params.len()),
                "[[wasm_consumer]] {slug:?}: port {port:?} declares {} parameters; a port that \
                 declares any declares 1 to {}",
                params.len(),
                brenn_envelope::port_parameters::MAX_PORT_PARAMETERS,
            );
            for param in params {
                crate::assert_port_name(
                    &format!("[[wasm_consumer]] {slug:?}: parameter of port {port:?}"),
                    param,
                );
            }
        }

        // The class's typed ports, as lowering carried them. The host holds the
        // publish that states MQTT options to exactly this set, so a name the
        // resolver would have refused would trap a component that did nothing
        // wrong — or admit options on a port whose binding is not MQTT.
        for port in &consumer.mqtt_typed_ports {
            assert!(
                declared_out_ports.contains(port),
                "[[wasm_consumer]] {slug:?}: port {port:?} is declared `on mqtt` but is not in \
                 the class's declared out-port vocabulary {declared_out_ports:?}",
            );
            assert!(
                !consumer.io_ports.iter().any(|io| io.port == *port)
                    && !consumer.subscriptions.iter().any(|sub| sub.port == *port),
                "[[wasm_consumer]] {slug:?}: port {port:?} is declared `on mqtt` and is read as \
                 well as written; only an `out` port is typed",
            );
        }
        // Each typed port with where the reports about its messages arrive:
        // the input port bound to the channel its binding names as
        // `outcomes`. One channel is subscribed at most once per consumer, so
        // there is at most one such port.
        let mqtt_typed_ports: std::collections::BTreeMap<String, Option<String>> = consumer
            .mqtt_typed_ports
            .iter()
            .map(|port| {
                let outcomes = bound_outputs
                    .iter()
                    .find(|bound| bound.consumer == *slug && bound.port == *port)
                    .and_then(|bound| bound.outcomes.as_deref());
                let outcome_port = outcomes.and_then(|outcomes| {
                    let address = &directory
                        .resolve(outcomes)
                        .unwrap_or_else(|| {
                            panic!(
                                "[[wasm_consumer]] {slug:?}: port {port:?} reports outcomes to \
                                 {outcomes:?}, which the directory does not resolve",
                            )
                        })
                        .address;
                    inputs
                        .iter()
                        .find(|input| input.sub.channel_address == *address)
                        .map(|input| input.port.clone())
                });
                (port.clone(), outcome_port)
            })
            .collect();

        // The class's sync vocabulary, as lowering carried it: the names a
        // caller may raise a sync-call activation on. A caller naming anything
        // else is refused by the host, so a malformed entry here would refuse a
        // caller that did nothing wrong.
        let sync_ports = crate::port_vocabulary(
            &format!("[[wasm_consumer]] {slug:?}"),
            "sync",
            &consumer.sync_ports,
        );
        // Belt and suspenders over the compiler, the same shape as the bound-output
        // check above: a class may not declare one name twice, so a sync port
        // sharing a bound port's name means lowering and resolution disagree about
        // this class's vocabulary. Nothing downstream can tell the two apart — the
        // fabricated request window would carry a bound input's name, and the host
        // would read the collision as the sync window and grant the real input
        // nothing.
        for port in &sync_ports {
            assert!(
                !seen_port_names.contains(port),
                "[[wasm_consumer]] {slug:?}: declared sync-port name {port:?} is also a bound \
                 input or output port — a sync port names no binding, and one name cannot \
                 stand for both",
            );
        }

        // The class's call vocabulary, on the same terms: the names this
        // consumer may ask a peer through. A bound call port outside it, or a
        // name that is also a bound input or output, is lowering and resolution
        // disagreeing about the class.
        let call_ports = crate::port_vocabulary(
            &format!("[[wasm_consumer]] {slug:?}"),
            "call",
            &consumer.call_ports,
        );
        for port in &call_ports {
            assert!(
                !seen_port_names.contains(port),
                "[[wasm_consumer]] {slug:?}: declared call-port name {port:?} is also a bound \
                 input or output port — a call port names no channel, and one name cannot \
                 stand for both",
            );
            assert!(
                !sync_ports.contains(port),
                "[[wasm_consumer]] {slug:?}: port name {port:?} is declared both `call` and \
                 `sync` — one name cannot both ask and answer",
            );
        }

        let calls: Vec<WasmCallPort> = consumer
            .calls
            .iter()
            .map(|call| WasmCallPort {
                port: call.port.clone(),
                target_slug: call.target.clone(),
                target_port: call.target_port.clone(),
            })
            .collect();

        result.push(ResolvedWasmConsumer {
            slug: slug.clone(),
            package: consumer.package.clone(),
            spec_sha256: consumer.spec_sha256.clone(),
            declared_out_ports,
            port_parameters: consumer.port_parameters.clone(),
            mqtt_typed_ports,
            sync_ports,
            call_ports,
            calls,
            provides: consumer.provides.clone(),
            grants,
            store_path,
            max_page_count,
            inputs,
            outputs,
            config,
            policy,
            activation_pacing,
            mqtt_sinks,
        });
    }
    check_call_targets(&result);
    result
}

/// The bound channel's `non_text`, after holding a port's stated need to it.
///
/// A port that says it needs a channel that may carry non-text bodies is the
/// channel's declaration where the bindings synthesize the channel, and the
/// fold has already made it so. On a declared channel it is a check: a
/// configuration whose author stated the need is refused here, at plan,
/// rather than at the first publish the channel refuses.
fn served_non_text(
    slug: &str,
    kind: &str,
    port: &str,
    needs: bool,
    channel: &ResolvedChannel,
    address: &str,
) -> bool {
    let non_text = channel.non_text;
    assert!(
        !needs || non_text,
        "[[wasm_consumer]] {slug:?}: {kind} port {port:?} states non_text = true, but its \
         channel {:?} is declared text-only — declare the channel non_text = true, or drop \
         non_text from the port",
        address,
    );
    non_text
}

/// Hold every consumer's `call` bindings against the consumers the document
/// resolved beside it.
///
/// The rules and their refusals are [`crate::check_call_wiring`]'s, shared with
/// the surface placement; what is here is this placement's names for the things
/// the rules are about.
///
/// Panics if any call names a consumer this document does not declare, binds one
/// port twice, targets a port the callee does not declare `sync`, or closes a
/// call cycle.
fn check_call_targets(consumers: &[ResolvedWasmConsumer]) {
    let edges: Vec<crate::CallEdge<'_>> = consumers
        .iter()
        .flat_map(|consumer| {
            consumer.calls.iter().map(move |call| crate::CallEdge {
                label: format!(
                    "[[wasm_consumer]] {:?}: call port {:?}",
                    consumer.slug, call.port
                ),
                caller: &consumer.slug,
                port: &call.port,
                caller_call_ports: &consumer.call_ports,
                target: &call.target_slug,
                target_port: &call.target_port,
            })
        })
        .collect();
    crate::check_call_wiring(&edges, |slug| {
        consumers
            .iter()
            .find(|c| c.slug == slug)
            .map(|c| &c.sync_ports)
    });
}
