//! The bootstrap side of the outcome document: turning a prepared reload's
//! delta into the shape the status body reports it in.
//!
//! The body itself — its fields, its version and the publish that carries it —
//! is `brenn_messaging::config_reload`, beside the address it goes to, because
//! it is a bus contract and its readers are not this crate. What is here is the
//! one piece that is: `PlanDelta` is the prepare phase's own vocabulary.

use brenn_messaging::Messenger;
use brenn_messaging::config_reload::{
    CONFIG_RELOAD_COMPONENT, ReloadStatus, StatusDelta, publish_status,
};
use brenn_messaging::system::{SystemInbox, SystemParticipantSpec};
use tracing::info;

use super::delta::PlanDelta;

/// Give the reload facility its position on the request channel and publish the
/// outcome boot has: this process now projects this document.
///
/// A no-op unless the document declared the pair, which is what puts the
/// participant in the plan — the facility is off in a deployment that never
/// asked for it, and publishing to a channel nobody declared would panic.
///
/// The attach comes first and the publish immediately after: the position has
/// to exist before anything can put a request into retention, or a request
/// released below it would never be served; and the retained body has to name
/// this process's document from the moment there is a process to ask about.
pub(crate) async fn attach_and_publish_booted(
    participants: &[SystemParticipantSpec],
    messenger: &std::sync::Arc<Messenger>,
    document_sha256: &str,
    root: Option<String>,
    mounts: &brenn_lib::config::MountsConfig,
) {
    if !participants
        .iter()
        .any(|spec| spec.component == CONFIG_RELOAD_COMPONENT)
    {
        return;
    }
    SystemInbox::attach_for(CONFIG_RELOAD_COMPONENT, messenger).await;
    publish_status(
        messenger,
        &ReloadStatus::booted(document_sha256.to_string(), root, mounts),
    )
    .await;
    info!(
        document_sha256 = %document_sha256,
        "reload facility declared; booted status published"
    );
}

impl From<&PlanDelta> for StatusDelta {
    fn from(delta: &PlanDelta) -> Self {
        Self {
            consumers_added: delta.consumers_added.clone(),
            consumers_removed: delta.consumers_removed.clone(),
            consumers_changed: delta.consumers_changed.clone(),
            channels_added: addresses(&delta.channels_added),
            channels_removed: addresses(&delta.channels_removed),
            channels_changed: delta
                .channels_changed
                .iter()
                .map(|change| change.new.address.clone())
                .collect(),
            channels_described: addresses(&delta.channels_described),
            mqtt_subscribed: delta.mqtt.subscribed(),
            mqtt_unsubscribed: delta.mqtt.unsubscribed(),
            // The worst case, which is what prepare has to measure: any of
            // these filters can come back deferred at commit, and commit
            // narrows the list to the ones that did. Narrowing only shrinks the
            // body, so the size prepare proved publishable stands.
            mqtt_deferred: delta.mqtt.subscribed(),
            mqtt_unsubscribe_deferred: delta.mqtt.unsubscribed(),
            // The same worst case for the list of filters no reconnect will
            // assert: only a joining filter can land there, and any of them
            // can. Commit sorts each moved filter into exactly one of the two.
            mqtt_failed: delta.mqtt.subscribed(),
            surfaces_added: slugs(&delta.surfaces.added),
            surfaces_removed: slugs(&delta.surfaces.removed),
            surfaces_changed: delta
                .surfaces
                .changed
                .iter()
                .map(|change| change.new.slug.clone())
                .collect(),
            kinds_changed: delta.kinds_changed.iter().cloned().collect(),
            skins_changed: delta.skins_changed.iter().cloned().collect(),
            webhook_endpoints_added: delta
                .webhook
                .added
                .iter()
                .map(|endpoint| endpoint.slug.clone())
                .collect(),
            webhook_endpoints_removed: delta.webhook.removed_slugs(),
            webhook_endpoints_changed: delta
                .webhook
                .changed
                .iter()
                .map(|change| change.new.slug.clone())
                .collect(),
            mqtt_clients_added: super::mqtt::slugs(&delta.mqtt_clients.added),
            mqtt_clients_removed: delta.mqtt_clients.removed.iter().cloned().collect(),
            mqtt_clients_changed: super::mqtt::slugs(&delta.mqtt_clients.changed),
            api_key_providers_added: delta.api_keys.added.clone(),
            api_key_providers_removed: delta.api_keys.removed.clone(),
            api_key_providers_changed: delta.api_keys.changed.clone(),
            agents_changed: delta
                .agents_changed
                .iter()
                .map(|change| change.slug.clone())
                .collect(),
            subscriptions_added: subscriptions(&delta.agents_changed, |change| &change.subs_added),
            subscriptions_removed: subscriptions(&delta.agents_changed, |change| {
                &change.subs_removed
            }),
            dynamic_revoked: dynamic(&delta.agents_changed, |change| {
                change
                    .dynamic
                    .revoke
                    .iter()
                    .map(|revoked| &revoked.moved)
                    .collect()
            }),
            dynamic_revived: dynamic(&delta.agents_changed, |change| {
                change.dynamic.revive.iter().collect()
            }),
            dynamic_pruned: dynamic(&delta.agents_changed, |change| {
                change.dynamic.prune.iter().collect()
            }),
            // Commit's, like the two mqtt lists above: which live sessions were
            // killable at the swap is a question about the process a moment
            // later, not about the two documents.
            sessions_retired: Vec::new(),
            sessions_retire_pending: Vec::new(),
        }
    }
}

/// One side of every changed agent's static subscriptions, as the status body
/// spells them: the agent's slug and the channel address, one string per pair.
fn subscriptions(
    changes: &[super::agents::AgentChange],
    side: impl Fn(&super::agents::AgentChange) -> &[(uuid::Uuid, String)],
) -> Vec<String> {
    changes
        .iter()
        .flat_map(|change| {
            side(change)
                .iter()
                .map(|(_, address)| format!("{} {address}", change.slug))
        })
        .collect()
}

/// One arm of every changed agent's dynamic re-merge, as the status body
/// spells it: the agent's slug and the channel address, one string per pair.
fn dynamic(
    changes: &[super::agents::AgentChange],
    arm: impl Fn(&super::agents::AgentChange) -> Vec<&super::dynamic::DynamicMove>,
) -> Vec<String> {
    changes
        .iter()
        .flat_map(|change| {
            arm(change)
                .into_iter()
                .map(|moved| format!("{} {}", change.slug, moved.address))
        })
        .collect()
}

fn slugs(surfaces: &[brenn_lib::messaging::config::ResolvedSurface]) -> Vec<String> {
    surfaces
        .iter()
        .map(|surface| surface.slug.clone())
        .collect()
}

fn addresses(entries: &[std::sync::Arc<brenn_lib::messaging::ChannelEntry>]) -> Vec<String> {
    entries.iter().map(|entry| entry.address.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use brenn_messaging::{PublishResult, Urgency};

    #[test]
    fn a_plan_delta_projects_to_addresses_and_slugs() {
        use brenn_lib::messaging::ChannelEntry;
        use brenn_lib::messaging::test_support::test_channel_entry;
        use std::sync::Arc;

        fn entry(address: &str) -> Arc<ChannelEntry> {
            let mut entry = test_channel_entry(address, Vec::new());
            entry.address = address.to_string();
            Arc::new(entry)
        }

        fn surface(slug: &str) -> brenn_lib::messaging::config::ResolvedSurface {
            brenn_surface_server::fixtures_config::SurfaceFixture::new(slug, "chart").build()
        }

        fn endpoint(slug: &str) -> Arc<brenn_lib::webhook::config::ResolvedWebhookEndpoint> {
            Arc::new(brenn_lib::webhook::config::ResolvedWebhookEndpoint {
                slug: slug.to_string(),
                mount: format!("/webhooks/{slug}"),
                description: None,
                transport_ceiling_bytes: 1024,
                content_type: "application/json".to_string(),
                scheme: brenn_lib::webhook::scheme::SignatureScheme::BearerToken {
                    header: "authorization".parse().expect("a header name"),
                    token_id_header: None,
                    tokens: std::collections::HashMap::new(),
                },
                owner: brenn_lib::webhook::config::WebhookOwner::App("reader".into()),
                urgency: brenn_lib::messaging::Urgency::Normal,
                replay_protection: None,
            })
        }

        let changed = entry("brenn:moved");
        let plan_delta = PlanDelta {
            agents_changed: Vec::new(),
            channels_added: vec![entry("brenn:new")],
            channels_removed: vec![entry("brenn:gone")],
            channels_changed: vec![super::super::delta::ChannelChange {
                old: Arc::clone(&changed),
                new: Arc::clone(&changed),
            }],
            channels_described: vec![entry("brenn:notes")],
            consumers_added: vec!["watcher".to_string()],
            consumers_removed: vec!["old".to_string()],
            consumers_changed: vec!["rewired".to_string()],
            mqtt: super::super::mqtt::MqttDelta {
                clients: vec![super::super::mqtt::MqttClientDelta {
                    client: "chef".to_string(),
                    subscribe: vec!["a/b".to_string()],
                    ..Default::default()
                }],
                ..Default::default()
            },
            mqtt_bound: Default::default(),
            surfaces: super::super::surfaces::SurfaceDelta {
                added: vec![surface("wall")],
                removed: vec![surface("kiosk")],
                changed: vec![super::super::surfaces::SurfaceChange {
                    old: surface("deskbar"),
                    new: surface("deskbar"),
                }],
            },
            kinds_changed: ["chart".to_string()].into_iter().collect(),
            skins_changed: ["foundry".to_string()].into_iter().collect(),
            webhook: super::super::webhook::WebhookDelta {
                added: vec![endpoint("inbox")],
                removed: vec![brenn_webhook::EndpointRuntime::new(
                    endpoint("retired"),
                    None,
                )],
                changed: vec![super::super::webhook::WebhookChange {
                    old: brenn_webhook::EndpointRuntime::new(endpoint("rotated"), None),
                    new: endpoint("rotated"),
                }],
                releases: Default::default(),
            },
            mqtt_clients: super::super::mqtt::MqttClientsDelta {
                added: vec![std::sync::Arc::new(
                    brenn_lib::mqtt::test_support::test_client_config("spare"),
                )],
                removed: ["retired".to_string()].into_iter().collect(),
                changed: vec![std::sync::Arc::new(
                    brenn_lib::mqtt::test_support::test_client_config("rotated"),
                )],
                qos_moved: Default::default(),
            },
            api_keys: super::super::api_keys::ApiKeyDelta {
                added: vec!["maps".to_string()],
                removed: vec!["weather".to_string()],
                changed: vec!["mail".to_string()],
                candidate: Default::default(),
            },
            tools: Default::default(),
            dynamic_observed: Default::default(),
        };
        let status: StatusDelta = (&plan_delta).into();
        assert_eq!(status.channels_added, vec!["brenn:new".to_string()]);
        assert_eq!(status.channels_removed, vec!["brenn:gone".to_string()]);
        // A changed entry is reported at the address it will have, which is the
        // candidate's — the side the process is converging to.
        assert_eq!(status.channels_changed, vec!["brenn:moved".to_string()]);
        assert_eq!(status.channels_described, vec!["brenn:notes".to_string()]);
        assert_eq!(status.consumers_added, vec!["watcher".to_string()]);
        assert_eq!(status.consumers_removed, vec!["old".to_string()]);
        assert_eq!(status.consumers_changed, vec!["rewired".to_string()]);
        assert_eq!(status.mqtt_subscribed, vec!["mqtt:chef:a/b".to_string()]);
        assert!(status.mqtt_unsubscribed.is_empty());
        // Prepare's worst case: every moved filter could come back deferred,
        // or — a joining one — on a client that has stopped retrying, and
        // commit narrows each list to the filters that landed there.
        assert_eq!(status.mqtt_deferred, vec!["mqtt:chef:a/b".to_string()]);
        assert!(status.mqtt_unsubscribe_deferred.is_empty());
        assert_eq!(status.mqtt_failed, vec!["mqtt:chef:a/b".to_string()]);
        assert_eq!(status.mqtt_clients_added, vec!["spare".to_string()]);
        assert_eq!(status.mqtt_clients_removed, vec!["retired".to_string()]);
        assert_eq!(status.mqtt_clients_changed, vec!["rotated".to_string()]);
        assert_eq!(status.api_key_providers_added, vec!["maps".to_string()]);
        assert_eq!(
            status.api_key_providers_removed,
            vec!["weather".to_string()]
        );
        assert_eq!(status.api_key_providers_changed, vec!["mail".to_string()]);
        // A changed surface is named by the slug the candidate runs it under,
        // which is the slug an operator reads in the document.
        assert_eq!(status.surfaces_added, vec!["wall".to_string()]);
        assert_eq!(status.surfaces_removed, vec!["kiosk".to_string()]);
        assert_eq!(status.surfaces_changed, vec!["deskbar".to_string()]);
        assert_eq!(status.kinds_changed, vec!["chart".to_string()]);
        assert_eq!(status.skins_changed, vec!["foundry".to_string()]);
        // Endpoints are reported by slug, a changed one at the slug it keeps.
        assert_eq!(status.webhook_endpoints_added, vec!["inbox".to_string()]);
        assert_eq!(
            status.webhook_endpoints_removed,
            vec!["retired".to_string()]
        );
        assert_eq!(
            status.webhook_endpoints_changed,
            vec!["rotated".to_string()]
        );
    }

    /// The facility's own identity publishes onto the operator's status
    /// channel, and nowhere else. The reachability half is the risk: the ACL is
    /// exact-scoped and code-built, so a bare-name mismatch would leave every
    /// outcome `AclDenied` with nothing but a panic at the first boot to say so.
    #[tokio::test]
    async fn the_facility_publishes_its_outcome_and_reaches_nothing_else() {
        use brenn_lib::config::BrennConfig;
        use brenn_lib::messaging::config::{ChannelConfigRaw, Depth};
        use brenn_messaging::config_reload::{RELOAD_ADDRESS, STATUS_ADDRESS};
        use brenn_messaging::query::MessageQuery;
        use brenn_messaging_boot::test_fixtures::durable_channel;
        use brenn_obs::alerting::AlertDispatcher;
        use brenn_server::test_support::init_db_memory;
        use std::sync::Arc;

        fn channel(address: &str) -> ChannelConfigRaw {
            ChannelConfigRaw {
                retain_depth: Some(Depth::Bounded(4)),
                ..durable_channel(address, Depth::Bounded(4))
            }
        }

        let mut config = BrennConfig::default();
        config.channels.push(channel("brenn:surface.index"));
        config.channels.push(channel(RELOAD_ADDRESS));
        config.channels.push(channel(STATUS_ADDRESS));
        // A reader holding channel access, so the retained body can be pulled
        // back out through the ordinary read gate.
        let mut reader =
            brenn_server::test_support::app_config::minimal_app_config("some-reader", None, vec![]);
        reader.policy = std::sync::Arc::new(
            brenn_lib::access::test_fixtures::delivery_policy_for_addresses([STATUS_ADDRESS]),
        );
        let mut apps_map: indexmap::IndexMap<String, brenn_lib::config::AppConfig> =
            indexmap::IndexMap::new();
        apps_map.insert("some-reader".to_string(), reader);
        let apps = Arc::new(apps_map);
        let (alert_dispatcher, _alert_join) = AlertDispatcher::noop();

        let result = brenn_messaging_boot::test_fixtures::boot_messaging_with(
            &config,
            init_db_memory(),
            &apps,
            alert_dispatcher,
            "brenn://test",
        )
        .await;
        let messenger = result.messenger.as_ref().expect("messaging must be up");

        let status = ReloadStatus::booted(
            "abc123".to_string(),
            None,
            &brenn_lib::config::MountsConfig::default(),
        );
        publish_status(messenger, &status).await;

        let envelopes = messenger
            .query(&MessageQuery {
                channel: STATUS_ADDRESS.to_string(),
                limit: 10,
                before: None,
                after: None,
                sender: None,
                search: None,
                calling_app_slug: "some-reader".to_string(),
            })
            .await
            .expect("the status channel is declared and readable");
        assert_eq!(envelopes.len(), 1);
        assert_eq!(envelopes[0].sender, "system:config-reload");
        let read: ReloadStatus = serde_json::from_str(envelopes[0].body.as_text().unwrap())
            .expect("the retained body is the schema");
        assert_eq!(read, status);

        // The facility may report; it may not manufacture the request it
        // reports on.
        let denied = messenger
            .publish_from_system(
                CONFIG_RELOAD_COMPONENT,
                RELOAD_ADDRESS,
                "{}".into(),
                Urgency::Normal,
                None,
            )
            .await;
        assert!(
            matches!(denied, PublishResult::AclDenied(..)),
            "the reload identity's publish ACL covers the status channel alone; got {denied:?}"
        );
    }

    /// Boot's own half: with the pair declared the participant is in the plan,
    /// so the inbox is attached and the retained body names the document boot
    /// loaded. Without it nothing is attached and nothing is published — a
    /// publish there would panic on an undeclared channel, which would be a
    /// hard boot failure for every deployment that never asked for the
    /// facility.
    #[tokio::test]
    async fn boot_publishes_the_booted_outcome_only_where_the_facility_is_declared() {
        use brenn_lib::config::BrennConfig;
        use brenn_lib::messaging::config::{ChannelConfigRaw, Depth};
        use brenn_messaging::config_reload::{Outcome, RELOAD_ADDRESS, STATUS_ADDRESS};
        use brenn_messaging::query::MessageQuery;
        use brenn_messaging_boot::test_fixtures::durable_channel;
        use brenn_obs::alerting::AlertDispatcher;
        use brenn_server::test_support::init_db_memory;
        use std::sync::Arc;

        fn channel(address: &str) -> ChannelConfigRaw {
            ChannelConfigRaw {
                retain_depth: Some(Depth::Bounded(4)),
                ..durable_channel(address, Depth::Bounded(4))
            }
        }

        async fn boot_and_read(declare_the_pair: bool) -> Vec<String> {
            let mut config = BrennConfig::default();
            config.channels.push(channel("brenn:surface.index"));
            config.channels.push(channel("brenn:work"));
            if declare_the_pair {
                config.channels.push(channel(RELOAD_ADDRESS));
                config.channels.push(channel(STATUS_ADDRESS));
            }
            let mut reader = brenn_server::test_support::app_config::minimal_app_config(
                "some-reader",
                None,
                vec![],
            );
            reader.policy = std::sync::Arc::new(
                brenn_lib::access::test_fixtures::delivery_policy_for_addresses([
                    STATUS_ADDRESS,
                    "brenn:work",
                ]),
            );
            let mut apps_map: indexmap::IndexMap<String, brenn_lib::config::AppConfig> =
                indexmap::IndexMap::new();
            apps_map.insert("some-reader".to_string(), reader);
            let apps = Arc::new(apps_map);
            let (alert_dispatcher, _alert_join) = AlertDispatcher::noop();

            let result = brenn_messaging_boot::test_fixtures::boot_messaging_with(
                &config,
                init_db_memory(),
                &apps,
                alert_dispatcher,
                "brenn://test",
            )
            .await;
            let messenger = result.messenger.clone().expect("messaging must be up");

            attach_and_publish_booted(
                &result.system_participants,
                &messenger,
                "d0cd0c",
                Some("/etc/brenn/main.brenn".to_string()),
                &brenn_lib::config::MountsConfig::default(),
            )
            .await;

            if !declare_the_pair {
                // Nothing to read: the channel does not exist. That the call
                // above returned at all is the assertion.
                return Vec::new();
            }
            messenger
                .query(&MessageQuery {
                    channel: STATUS_ADDRESS.to_string(),
                    limit: 10,
                    before: None,
                    after: None,
                    sender: None,
                    search: None,
                    calling_app_slug: "some-reader".to_string(),
                })
                .await
                .expect("the status channel is declared and readable")
                .into_iter()
                .map(|envelope| envelope.body.as_text().unwrap().to_owned())
                .collect()
        }

        let bodies = boot_and_read(true).await;
        assert_eq!(bodies.len(), 1);
        let read: ReloadStatus =
            serde_json::from_str(&bodies[0]).expect("the retained body is the schema");
        assert_eq!(read.outcome, Outcome::Booted);
        assert_eq!(read.generation, 0);
        assert_eq!(read.running_document_sha256, "d0cd0c");
        assert_eq!(read.document_sha256.as_deref(), Some("d0cd0c"));
        assert_eq!(read.root.as_deref(), Some("/etc/brenn/main.brenn"));

        assert!(boot_and_read(false).await.is_empty());
    }
}
