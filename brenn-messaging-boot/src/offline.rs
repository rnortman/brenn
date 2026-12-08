//! Resolve the config-pure slice of the messaging layer, with no environment.
//!
//! [`build_messaging`](super::build_messaging) is the boot-time lowering, and
//! most of what it refuses is refused by the planner, which reads nothing but
//! the configuration. This module runs the planner and throws its plan away, so
//! a config-checking tool on a workstation reaches the same verdict the service
//! reaches on the target host, for the gates that do not need the host.

use brenn_lib::config::BrennConfig;

use crate::{PlanInputs, plan_messaging};

/// Plan the messaging layer from `config` alone, and report what the planner
/// found worth saying that is not a refusal.
///
/// The value is the asserts firing: every pass panics on a refusal, in the same
/// words the service prints as it dies, so a caller that wants a report rather
/// than a death catches the unwind.
///
/// # The boundary rule
///
/// The planner reads only [`BrennConfig`] and the values a document determines,
/// so the whole of it runs here. What this pass therefore cannot see is exactly
/// what the planner is not handed: no resolved apps, no tool registry, no
/// replay store paths, and no environment anywhere.
///
/// - `validate_and_resolve` and everything downstream of it: container and
///   working-dir stats, the XDG runtime dir, the integration registry, the
///   webhook endpoints' and mqtt clients' secret files (a key's or token's
///   `secret_file`, a client's `password_file` / `ca_file`), the directory a
///   replay `store_path` lives in, and per-app subscription resolution.
/// - The async tool substrate: with no registry there are no request channels,
///   no result inboxes, no executor participant and no derived async grants, so
///   the `brenn:tools/` and `brenn:tool-results/` arms of the exact-tuning
///   cross-check have nothing to check against and per-consumer
///   `validate_grants` does not run.
/// - The description single-writer sweep, which reads the resolved app
///   policies.
/// - The per-instance import⊆grants assert and the per-instance specification
///   binding (`brenn_surface_server`'s `validate_surface_assets`): both read the
///   built surface asset tree — the component trees and the binding records that
///   state which specification each kind's artifacts were built against — which
///   a config checker does not have.
/// - Whether an installed surface tree offers the skin a `[[surface]]` wears.
///   Skins are packages in the installed trees, so a misspelt skin that keeps
///   to the name grammar passes here and is refused by the asset pass.
/// - `load_remote_token`, and only it: a `[[remote]]`'s bearer token is read off
///   the deployment host's disk, mode bits and all. Every other `[[remote]]`
///   gate is a fact about the document and runs here.
///
/// Each is a *missed* refusal, never a false one: boot runs the same planner
/// with those inputs supplied and stays authoritative.
///
/// # Advisories
///
/// The return is what the planner found worth saying that is not a refusal, in
/// the words boot would have logged. A caller with no `tracing` subscriber —
/// the config-check tool — prints it beside its verdict.
///
/// `replay_store_paths` are the webhook endpoints' replay stores, which the
/// planner holds the consumers' stores unique against. Callers must derive them
/// with [`brenn_lib::webhook::webhook_store_paths`].
///
/// # Panics
///
/// On any refusal the planner makes.
// TODO(config-check-offline-residue): the residue above is what a config check
// still cannot answer.
pub fn resolve_messaging_offline(
    config: &BrennConfig,
    replay_store_paths: &[std::path::PathBuf],
) -> Option<brenn_surface_server::SurfaceErrorAdvisory> {
    let device_location_users = device_location_users_named_in(config);
    let plan = plan_messaging(&PlanInputs {
        config,
        apps: None,
        mqtt_clients: &brenn_lib::mqtt::config::resolve_client_identities(&config.mqtt_clients),
        tool_registry: None,
        replay_store_paths,
        device_location_users: &device_location_users,
    });
    plan.and_then(|plan| plan.surface_error_advisory)
}

/// The usernames whose location channels the document's own ports bind,
/// sorted and duplicate-free.
///
/// A config check has no users table, so it plans with these: a top-level
/// consumer's `in` port at `brenn:device-location.<username>` resolves, and
/// whether that user is registered stays a question for boot. Only consumer
/// inputs are scanned because they are the only bindings the DSL admits at a
/// family address.
pub fn device_location_users_named_in(config: &BrennConfig) -> Vec<String> {
    let names: std::collections::BTreeSet<String> = config
        .wasm_consumers
        .iter()
        .flat_map(|consumer| &consumer.subscriptions)
        .filter_map(|sub| sub.channel.as_deref())
        .filter_map(brenn_lib::messaging::device_location_user)
        .map(str::to_string)
        .collect();
    names.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use brenn_lib::access::raw::ChannelMatcherRaw;
    use brenn_lib::config::BrennConfig;
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::Depth;
    use brenn_lib::messaging::remote::RemoteConfigRaw;

    use super::resolve_messaging_offline;
    use crate::test_fixtures::durable_channel;

    /// The pass runs the description set validator: a document that activates
    /// messaging owes boot `brenn:surface.index`, and the refusal is made here
    /// rather than at a service start.
    #[test]
    #[should_panic(expected = "brenn:surface.index")]
    fn a_messaging_document_without_the_index_is_refused() {
        let mut config = BrennConfig::default();
        config
            .channels
            .push(durable_channel("brenn:alerts", Depth::Bounded(1)));
        resolve_messaging_offline(&config, &[]);
    }

    /// The same document with the index declared passes, so the refusal above is
    /// about the missing declaration and not about running the validator at all.
    #[test]
    fn the_index_declaration_is_the_whole_of_what_that_document_owes() {
        let mut config = BrennConfig::default();
        config
            .channels
            .push(durable_channel("brenn:alerts", Depth::Bounded(1)));
        config
            .channels
            .push(durable_channel("brenn:surface.index", Depth::Bounded(1)));
        resolve_messaging_offline(&config, &[]);
    }

    /// The `None` arm: a document that activates no messaging is handed no
    /// directory, so the validator has no derived channel to require.
    #[test]
    fn a_document_with_no_messaging_is_handed_no_directory() {
        resolve_messaging_offline(&BrennConfig::default(), &[]);
    }

    /// A remote is a disjunct of its own: it attaches to the bus, so the
    /// document has activated messaging and owes boot the index, with no
    /// `[[channel]]` anywhere in it.
    #[test]
    #[should_panic(expected = "brenn:surface.index")]
    fn a_remote_only_document_owes_the_index_too() {
        let mut config = BrennConfig::default();
        config.remotes.push(remote("pod"));
        resolve_messaging_offline(&config, &[]);
    }

    /// And a consumer is another: the document has activated messaging, so the
    /// description set is required here.
    #[test]
    #[should_panic(expected = "brenn:surface.index")]
    fn a_consumer_only_document_owes_the_index_too() {
        let mut config = BrennConfig::default();
        config
            .wasm_consumers
            .push(crate::test_fixtures::minimal_wasm_consumer());
        resolve_messaging_offline(&config, &[]);
    }

    /// A remote that names a token file it never reads here: the file is an
    /// environment fact and this pass excludes it by name.
    fn remote(slug: &str) -> RemoteConfigRaw {
        RemoteConfigRaw {
            slug: slug.to_string(),
            token_file: std::path::PathBuf::from("/nonexistent/remote.token"),
            grants: vec![AttachGrant::Publish],
            subscribe_acl: vec![],
            ephemeral_subscribe_acl: vec![],
            publish_acl: vec![ChannelMatcherRaw::Prefix("brenn:reports.".to_string())],
            ephemeral_publish_acl: vec![],
            publish_burst: None,
            publish_per_sec: None,
            max_sessions: None,
            max_subscriptions: None,
        }
    }

    /// A consumer reading `user`'s location channel, granted it exactly.
    fn location_consumer(
        slug: &str,
        users: &[&str],
    ) -> brenn_lib::messaging::config::WasmConsumerConfigRaw {
        let addresses: Vec<String> = users
            .iter()
            .map(|user| brenn_lib::messaging::device_location_address(user))
            .collect();
        let refs: Vec<&str> = addresses.iter().map(String::as_str).collect();
        let mut consumer =
            brenn_lib::messaging::config::WasmConsumerConfigRaw::minimal(slug, slug, &refs);
        for (sub, user) in consumer.subscriptions.iter_mut().zip(users) {
            sub.port = format!("in-{user}");
            sub.retain_depth = Some(Depth::Bounded(16));
        }
        consumer.subscribe_acl = users
            .iter()
            .map(|user| {
                ChannelMatcherRaw::Exact(format!(
                    "{}{user}",
                    brenn_lib::messaging::DEVICE_LOCATION_PREFIX
                ))
            })
            .collect();
        consumer
    }

    /// The names come from consumers' input ports only, once each, sorted.
    #[test]
    fn the_users_a_document_binds_are_read_off_its_consumer_inputs() {
        let mut config = BrennConfig::default();
        config
            .wasm_consumers
            .push(location_consumer("first", &["bob", "alice"]));
        config
            .wasm_consumers
            .push(location_consumer("second", &["alice"]));
        config.wasm_consumers.push(
            brenn_lib::messaging::config::WasmConsumerConfigRaw::minimal(
                "other",
                "other",
                &["brenn:device-location", "brenn:alerts"],
            ),
        );
        assert_eq!(
            super::device_location_users_named_in(&config),
            vec!["alice".to_string(), "bob".to_string()]
        );
    }

    /// A document whose consumer binds a user's channel checks offline: the
    /// plan mints the channel for the name the document gives.
    #[test]
    fn a_document_binding_a_users_location_channel_checks_offline() {
        let mut config = BrennConfig::default();
        config
            .channels
            .push(durable_channel("brenn:surface.index", Depth::Unbounded));
        config
            .wasm_consumers
            .push(location_consumer("fixes", &["alice"]));
        assert!(resolve_messaging_offline(&config, &[]).is_none());
    }

    /// A document with one `[[webhook_endpoint]]` "scanner" declaring
    /// `content_type` and `ceiling`, no block tuning its channel, and the index
    /// the document owes.
    fn webhook_document(content_type: &str, ceiling: usize) -> BrennConfig {
        let mut config = BrennConfig::default();
        let mut endpoint = crate::test_fixtures::webhook_endpoint_raw("scanner");
        endpoint.content_type = content_type.to_string();
        endpoint.transport_ceiling_bytes = ceiling;
        config.webhook_endpoints.push(endpoint);
        config
            .channels
            .push(durable_channel("brenn:surface.index", Depth::Bounded(1)));
        config
    }

    /// An endpoint whose ceiling is within the body cap and whose type is a
    /// media type passes; the parameters of its declared type are stripped as
    /// endpoint resolution strips them.
    #[test]
    fn a_webhook_endpoint_within_the_cap_passes() {
        let config = webhook_document("Application/Octet-Stream; x=1", 65_536);
        resolve_messaging_offline(&config, &[]);
    }

    /// An endpoint whose ceiling is over the body cap and within the blob cap
    /// passes: a body between the two rides as a blob.
    #[test]
    fn a_webhook_endpoint_between_the_caps_passes() {
        let config = webhook_document("application/octet-stream", 1024 * 1024);
        resolve_messaging_offline(&config, &[]);
    }

    /// An endpoint whose ceiling exceeds the blob cap is refused, naming both
    /// numbers and both settings.
    #[test]
    #[should_panic(expected = "transport_ceiling_bytes = 67108865 exceeds \
                               messaging.max_blob_bytes = 67108864")]
    fn a_webhook_endpoint_over_the_blob_cap_is_refused() {
        let config = webhook_document("application/octet-stream", 64 * 1024 * 1024 + 1);
        resolve_messaging_offline(&config, &[]);
    }

    /// An endpoint whose content type is not a media type is refused.
    #[test]
    #[should_panic(expected = "content_type \"octet-stream\" cannot type a request body")]
    fn a_webhook_endpoint_with_a_malformed_type_is_refused() {
        let config = webhook_document("octet-stream", 65_536);
        resolve_messaging_offline(&config, &[]);
    }

    /// An endpoint whose declared `charset` makes its type non-text is refused:
    /// the parameterless type every body is judged by is text.
    #[test]
    #[should_panic(
        expected = "content_type \"text/plain; charset=iso-8859-1\" is not a text \
                               type by its parameters"
    )]
    fn a_webhook_endpoint_with_a_non_utf8_charset_is_refused() {
        let config = webhook_document("text/plain; charset=iso-8859-1", 65_536);
        resolve_messaging_offline(&config, &[]);
    }

    /// A declared `charset=utf-8` leaves the verdict as it is and passes.
    #[test]
    fn a_webhook_endpoint_with_a_utf8_charset_passes() {
        let config = webhook_document("text/csv; charset=utf-8", 65_536);
        resolve_messaging_offline(&config, &[]);
    }

    /// A block tuning the endpoint's channel with `non_text` is refused.
    #[test]
    #[should_panic(expected = "tunes an mqtt: or webhook: channel and must not set non_text")]
    fn a_webhook_tuning_stating_non_text_is_refused() {
        let mut config = webhook_document("application/json", 65_536);
        config
            .channels
            .push(brenn_lib::messaging::config::ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(1)),
                retain_depth: Some(Depth::Bounded(8)),
                standing_retain_depth: Some(Depth::Bounded(8)),
                non_text: true,
                ..brenn_lib::messaging::config::ChannelConfigRaw::minimal("webhook:scanner")
            });
        resolve_messaging_offline(&config, &[]);
    }
}
