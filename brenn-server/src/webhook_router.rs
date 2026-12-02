//! `WebhookEventRouterImpl` — inbound webhook delivery adapter.
//!
//! Implements `brenn_webhook::WebhookEventRouter` against `AppState` + `Db`.
//! Uses the same deferred-state pattern as `MqttEventRouterImpl`:
//! the `AppState` is not yet constructed when the webhook service is created, so
//! we stash a `OnceCell<RouterState>` and call `set_state` after `AppState`
//! construction, before any webhook request can arrive.
//!
//! Delivery path:
//! 1. Build the transport metadata from the threaded HTTP metadata, masking
//!    credential-bearing header values using `SignatureScheme::credential_header_names`.
//! 2. Resolve the `webhook:<slug>` channel from the `MessagingDirectory`.
//! 3. Classify the verified body under the endpoint's content type: a message
//!    body, or a blob when it is over the body cap.
//! 4. Call `Messenger::publish_transport_ingress` — durably enqueues +
//!    dispatches to channel subscribers via the standard bus publish path.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::SystemTime;

use axum::http::HeaderMap;
use brenn_lib::messaging::{
    SubscriberEntryKind, TransportMeta, WEBHOOK_ADDRESS_PREFIX, WebhookTransport,
};
use brenn_lib::webhook::config::{ResolvedWebhookEndpoint, WebhookOwner};
use brenn_lib::webhook::scheme::SignatureScheme;
use brenn_messaging::{BlobRefusal, IngressAppend, IngressOutcome};
use brenn_webhook::service::{DeliveryFailure, WebhookEventRouter};
use bytes::Bytes;
use tokio::sync::OnceCell;

use crate::state::AppState;

/// State bundle stored in `WebhookEventRouterImpl`'s inner `OnceCell`.
struct RouterState {
    app_state: AppState,
}

/// Concrete `WebhookEventRouter` impl. Closes over `AppState` (via `OnceCell`).
pub struct WebhookEventRouterImpl {
    inner: OnceCell<RouterState>,
}

impl Default for WebhookEventRouterImpl {
    fn default() -> Self {
        Self::new()
    }
}

impl WebhookEventRouterImpl {
    pub fn new() -> Self {
        Self {
            inner: OnceCell::new(),
        }
    }

    /// Fill in the `AppState`.
    /// Must be called before any webhook request can arrive.
    pub fn set_state(&self, state: AppState) {
        self.inner
            .set(RouterState { app_state: state })
            .map_err(|_| ())
            .expect("WebhookEventRouterImpl state already set");
    }
}

/// Build the transport metadata a webhook message carries, applying
/// scheme-driven credential-header masking.
///
/// All headers from the `HeaderMap` are captured as ordered `(name, value)`
/// pairs (lowercased names, as axum exposes them). Header values for the
/// scheme's credential-bearing header names are replaced with `"[redacted]"`.
/// Non-UTF-8 header values are skipped and logged: they cannot be carried as
/// JSON strings, and the admission path already refuses them for
/// replay-protected endpoints.
///
/// `received_at` is converted from `SystemTime` to `DateTime<Utc>`. A
/// `SystemTime` before UNIX_EPOCH panics — that is a host clock misconfiguration,
/// not a transient error.
fn build_webhook_transport(
    endpoint_slug: &str,
    key_id: &str,
    headers: HeaderMap,
    client_ip: IpAddr,
    received_at: SystemTime,
    scheme: &SignatureScheme,
) -> WebhookTransport {
    use chrono::{DateTime, Utc};

    let credential_names = scheme.credential_header_names();

    let mut skipped_non_utf8_headers: Vec<&str> = Vec::new();
    let headers_vec: Vec<(String, String)> = headers
        .iter()
        .filter_map(|(name, value)| {
            let name_str = name.as_str().to_owned();
            let value_str = match value.to_str() {
                Ok(s) => s.to_owned(),
                Err(_) => {
                    // Non-UTF-8 header value: skip but record for logging.
                    skipped_non_utf8_headers.push(name.as_str());
                    return None;
                }
            };
            // Mask credential-bearing header values.
            let masked = if credential_names
                .iter()
                .any(|cred| cred.as_str() == name.as_str())
            {
                "[redacted]".to_owned()
            } else {
                value_str
            };
            Some((name_str, masked))
        })
        .collect();

    if !skipped_non_utf8_headers.is_empty() {
        tracing::warn!(
            endpoint = %endpoint_slug,
            skipped_count = skipped_non_utf8_headers.len(),
            skipped_header_names = ?skipped_non_utf8_headers,
            "build_webhook_transport: skipped non-UTF-8 header value(s); \
             these headers are absent from the stored message"
        );
    }

    let duration_since_epoch = received_at
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_else(|_| {
            panic!(
                "SystemTime before UNIX_EPOCH at envelope construction for \
                 endpoint={endpoint_slug} — clock misconfigured"
            )
        });
    let received_at_chrono = DateTime::<Utc>::from(std::time::UNIX_EPOCH + duration_since_epoch);

    WebhookTransport {
        headers: headers_vec,
        key_id: key_id.to_owned(),
        client_ip: client_ip.to_string(),
        received_at: received_at_chrono,
        endpoint_slug: endpoint_slug.to_owned(),
    }
}

/// The failure a refused payload blob is answered with: 503 for a spent
/// budget, which a later retry may pass, and 500 otherwise. Logged here.
fn blob_refusal_failure(
    endpoint_slug: &str,
    channel_address: &str,
    size: usize,
    refusal: &BlobRefusal,
) -> DeliveryFailure {
    let msg = format!(
        "webhook_router: the blob store refused endpoint '{endpoint_slug}''s {size}-byte body \
         for channel '{channel_address}' ({refusal}); nothing stored"
    );
    match refusal {
        BlobRefusal::BudgetExhausted { .. } => {
            tracing::warn!(endpoint = endpoint_slug, "{msg}");
            DeliveryFailure::Unavailable(msg)
        }
        BlobRefusal::TooLarge { .. } => {
            tracing::warn!(endpoint = endpoint_slug, "{msg}");
            DeliveryFailure::Internal(msg)
        }
        BlobRefusal::Io { .. } => {
            tracing::error!(endpoint = endpoint_slug, "{msg}");
            DeliveryFailure::Internal(msg)
        }
    }
}

#[async_trait::async_trait]
impl WebhookEventRouter for WebhookEventRouterImpl {
    async fn deliver_inbound(
        &self,
        endpoint: &Arc<ResolvedWebhookEndpoint>,
        key_id: &str,
        headers: HeaderMap,
        client_ip: IpAddr,
        received_at: SystemTime,
        body: Bytes,
    ) -> Result<(), DeliveryFailure> {
        let endpoint_slug = endpoint.slug.as_str();
        let owner = &endpoint.owner;
        // Returns Err for the startup race, an unknown owning app, a channel retired
        // mid-request, a WASM owner missing from the channel's subscribers, and an
        // endpoint whose content type a reload's commit has made unacceptable; the HTTP layer
        // answers each with 5xx so the sender does not take the drop for success.
        //
        // Use `get()` rather than `expect()` to distinguish a startup race from
        // a configuration bug.
        let router_state = match self.inner.get() {
            Some(s) => s,
            None => {
                tracing::error!(
                    endpoint = endpoint_slug,
                    owner = %owner,
                    "webhook_router: AppState not yet initialized. \
                     This is a startup race; if it persists after the process is up, it is a bug."
                );
                return Err(DeliveryFailure::Internal(
                    "AppState not yet initialized".to_string(),
                ));
            }
        };
        let state = &router_state.app_state;

        // Guard (app owners): the owning app must exist in the apps map
        // (config-invariant). WASM owners have no app entry — their existence is
        // checked against the messaging directory after channel resolution below.
        let apps = state.apps.load();
        if let WebhookOwner::App(app_slug) = owner
            && apps.get(app_slug.as_ref()).is_none()
        {
            let msg = format!(
                "webhook_router: unknown owning app '{app_slug}' for endpoint \
                 '{endpoint_slug}' — config-invariant violation; returning 500 to caller"
            );
            tracing::error!(endpoint = endpoint_slug, owner = %owner, "{msg}");
            return Err(DeliveryFailure::Internal(msg));
        }

        // Build the transport metadata with credential-header masking. The
        // scheme is the one on the handed-over endpoint, which is the one the
        // request was verified against — a reload may have replaced the table
        // entry since, and masking under the new scheme's header set would
        // mask the wrong headers.
        let transport = build_webhook_transport(
            endpoint_slug,
            key_id,
            headers,
            client_ip,
            received_at,
            &endpoint.scheme,
        );

        // Resolve the webhook: channel from the messaging directory.
        // The channel must exist — it was derived from this endpoint at startup and upserted.
        // An unresolvable channel is a config-invariant violation: panic (fail-fast).
        let channel_address = format!("{WEBHOOK_ADDRESS_PREFIX}{endpoint_slug}");
        let messenger = state.messenger.as_ref().unwrap_or_else(|| {
            panic!(
                "webhook_router: Messenger not present in AppState for endpoint \
                     '{endpoint_slug}' — startup invariant violated (messenger required when \
                     webhook endpoints exist)"
            )
        });
        // The channel is minted from the endpoint and upserted with it, so a
        // miss means this endpoint left the document while the request was in
        // flight and a reload's commit removed its channel. That is a runtime
        // outcome for a request that arrived before the swap, not an invariant
        // violation: 500 and let the sender retry into the 404 the retired
        // mount now answers.
        let Some(channel) = messenger.directory().resolve(&channel_address) else {
            let msg = format!(
                "webhook_router: webhook channel '{channel_address}' is no longer in the \
                 directory — endpoint '{endpoint_slug}' was retired mid-request; returning 500 \
                 to caller"
            );
            tracing::warn!(endpoint = endpoint_slug, owner = %owner, "{msg}");
            return Err(DeliveryFailure::Internal(msg));
        };

        // Guard (WASM owners): the resolved channel must carry a matching
        // `Wasm(<owner slug>)` subscriber. `AppState` holds no wasm-consumer map,
        // so the directory — populated at boot from the same config the owner was
        // derived from — is the authoritative runtime set. A miss is a
        // config-invariant violation (500, sender retries).
        if let WebhookOwner::Wasm(wasm_slug) = owner {
            let present = channel.subscribers.iter().any(|s| {
                matches!(&s.kind, SubscriberEntryKind::Wasm(slug) if slug == wasm_slug.as_ref())
            });
            if !present {
                let msg = format!(
                    "webhook_router: WASM owner '{wasm_slug}' for endpoint '{endpoint_slug}' \
                     is not a subscriber on channel '{channel_address}' — config-invariant \
                     violation; returning 500 to caller"
                );
                tracing::error!(endpoint = endpoint_slug, owner = %owner, "{msg}");
                return Err(DeliveryFailure::Internal(msg));
            }
        }

        // The endpoint was verified under the document it arrived with; a
        // reload's commit may since have installed rules its content type no
        // longer passes. Nothing is stored; the sender retries into the new
        // endpoint.
        let payload = messenger
            .ingress_payload(Some(&endpoint.content_type), body)
            .map_err(|refusal| {
                let msg = format!(
                    "webhook_router: endpoint '{endpoint_slug}' content_type {:?} cannot type \
                     this body for channel '{channel_address}' ({refusal}); returning 500 to \
                     caller",
                    endpoint.content_type,
                );
                tracing::warn!(endpoint = endpoint_slug, channel = %channel_address, "{msg}");
                DeliveryFailure::Internal(msg)
            })?;

        // source == "webhook:<slug>", sender == key_id (envelope identifier).
        let source = channel_address.clone();
        let sender = key_id;

        // Publish via the real bus publish path. This durably enqueues the message +
        // pending-push rows and dispatches to all channel subscribers.
        // `204` is returned by the HTTP handler only after this returns (durable enqueue
        // has completed). Never 204 if enqueue failed — the handler maps Err to 5xx.
        let outcome = messenger
            .publish_transport_ingress(
                channel,
                &source,
                sender,
                &payload,
                TransportMeta::Webhook(transport),
                endpoint.urgency,
                IngressAppend::Always,
            )
            .await;
        match outcome {
            IngressOutcome::Appended => Ok(()),
            IngressOutcome::Repeat => unreachable!("an unconditional append is never a repeat"),
            IngressOutcome::BlobRefused(refusal) => Err(blob_refusal_failure(
                endpoint_slug,
                &channel_address,
                payload.len(),
                &refusal,
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;
    use std::sync::Arc;
    use std::time::SystemTime;

    use axum::http::HeaderMap;
    use brenn_lib::messaging::{
        ChannelEntry, ChannelScheme, MessagingDirectory, MessagingGlobalConfig, NoiseLevel,
        ResolvedChannel, SubscriberEntry, SubscriberEntryKind, WEBHOOK_ADDRESS_PREFIX, WakeMin,
        webhook_channel_uuid_from_slug,
    };
    use brenn_lib::webhook::config::ResolvedWebhookEndpoint;
    use brenn_lib::webhook::scheme::{HexFormat, SignatureAlgorithm, SignatureScheme};
    use brenn_messaging::config::{Depth, Sink};
    use brenn_messaging_store::db::upsert_channels;
    use brenn_webhook::service::WebhookService;
    use indexmap::IndexMap;

    use super::*;
    use crate::test_support::state::test_state_with_user_and_app;

    /// Build a `WebhookService` with a `HmacRawBody` endpoint that has the
    /// given `sig_header` as its credential header.
    fn test_webhook_svc_with_scheme(
        endpoint_slug: &str,
        app_slug: &str,
        scheme: SignatureScheme,
    ) -> Arc<WebhookService> {
        let endpoint = Arc::new(ResolvedWebhookEndpoint {
            slug: endpoint_slug.to_string(),
            mount: format!("/webhooks/{endpoint_slug}"),
            description: None,
            transport_ceiling_bytes: 1024 * 1024,
            content_type: "application/json".to_string(),
            scheme,
            owner: WebhookOwner::App(Arc::from(app_slug)),
            urgency: brenn_lib::messaging::Urgency::Normal,
            replay_protection: None,
        });
        WebhookService::for_test(vec![endpoint])
    }

    /// The endpoint a delivery is handed: the entity the handler looked up and
    /// held.
    fn test_endpoint(endpoint_slug: &str, owner: WebhookOwner) -> Arc<ResolvedWebhookEndpoint> {
        let mut keys = std::collections::HashMap::new();
        keys.insert("k1".to_string(), b"secret".to_vec());
        Arc::new(ResolvedWebhookEndpoint {
            slug: endpoint_slug.to_string(),
            mount: format!("/webhooks/{endpoint_slug}"),
            description: None,
            transport_ceiling_bytes: 1024 * 1024,
            content_type: "application/json".to_string(),
            scheme: SignatureScheme::HmacRawBody {
                algorithm: SignatureAlgorithm::HmacSha256,
                header: "x-sig".parse().unwrap(),
                format: HexFormat::V1Hex,
                key_id_header: None,
                keys,
            },
            owner,
            urgency: brenn_lib::messaging::Urgency::Normal,
            replay_protection: None,
        })
    }

    /// Build a minimal `WebhookService` with a no-credential `HmacRawBody`
    /// endpoint for the given slug.
    fn test_webhook_svc(endpoint_slug: &str, app_slug: &str) -> Arc<WebhookService> {
        let mut keys = std::collections::HashMap::new();
        keys.insert("k1".to_string(), b"secret".to_vec());
        test_webhook_svc_with_scheme(
            endpoint_slug,
            app_slug,
            SignatureScheme::HmacRawBody {
                algorithm: SignatureAlgorithm::HmacSha256,
                header: "x-sig".parse().unwrap(),
                format: HexFormat::V1Hex,
                key_id_header: None,
                keys,
            },
        )
    }

    /// Build a `Messenger` with one `webhook:` channel derived from `endpoint_slug`.
    /// The channel has no subscribers (zero push targets — used for envelope-level tests).
    fn messenger_with_webhook_channel(
        db: brenn_db::Db,
        endpoint_slug: &str,
    ) -> Arc<brenn_messaging::Messenger> {
        messenger_with_capped_webhook_channel(db, endpoint_slug, 65_536)
    }

    /// [`messenger_with_webhook_channel`] with the bus's body cap stated.
    fn messenger_with_capped_webhook_channel(
        db: brenn_db::Db,
        endpoint_slug: &str,
        max_body_bytes: usize,
    ) -> Arc<brenn_messaging::Messenger> {
        let channel_uuid = webhook_channel_uuid_from_slug(endpoint_slug);
        let address = format!("{WEBHOOK_ADDRESS_PREFIX}{endpoint_slug}");
        let entry = ChannelEntry {
            uuid: channel_uuid,
            address: address.clone(),
            description: None,
            resolved_channel: ResolvedChannel {
                send_rate: Default::default(),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                standing_retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                sink: Sink::Drop,
                wake_min: WakeMin::Normal,
                non_text: true,
                untyped_content_type: None,
            },
            subscribers: vec![],
            transport_type: ChannelScheme::Webhook,
            mount: Some(format!("/webhooks/{endpoint_slug}")),
        };
        {
            let conn = db.try_lock().expect("db lock for channel upsert");
            upsert_channels(&conn, std::slice::from_ref(&entry));
        }
        let directory = Arc::new(MessagingDirectory::with_entries(vec![entry]));
        brenn_messaging::Messenger::new(
            db,
            directory,
            Arc::from("webhook-test"),
            Arc::new(IndexMap::new()),
            Arc::new(brenn_messaging::query::NoopWakeRouter)
                as Arc<dyn brenn_messaging::WakeRouter>,
            MessagingGlobalConfig {
                max_body_bytes,
                ..MessagingGlobalConfig::default()
            },
        )
    }

    /// Build a `Messenger` with one `webhook:` channel and one subscriber conversation.
    fn messenger_with_webhook_channel_and_subscriber(
        db: brenn_db::Db,
        endpoint_slug: &str,
        app_slug: &str,
        allowed_users: Vec<String>,
    ) -> Arc<brenn_messaging::Messenger> {
        use brenn_lib::messaging::config::{ResolvedMessagingConfig, ResolvedSubscription};

        let channel_uuid = webhook_channel_uuid_from_slug(endpoint_slug);
        let address = format!("{WEBHOOK_ADDRESS_PREFIX}{endpoint_slug}");
        let entry = ChannelEntry {
            uuid: channel_uuid,
            address: address.clone(),
            description: None,
            resolved_channel: ResolvedChannel {
                send_rate: Default::default(),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                standing_retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                sink: Sink::Drop,
                wake_min: WakeMin::Normal,
                non_text: true,
                untyped_content_type: None,
            },
            subscribers: vec![SubscriberEntry {
                kind: SubscriberEntryKind::App(app_slug.to_string()),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                wake_min: Some(WakeMin::Normal),
            }],
            transport_type: ChannelScheme::Webhook,
            mount: Some(format!("/webhooks/{endpoint_slug}")),
        };
        {
            let conn = db.try_lock().expect("db lock for channel upsert");
            upsert_channels(&conn, std::slice::from_ref(&entry));
        }
        let directory = Arc::new(MessagingDirectory::with_entries(vec![entry]));

        // Build apps map so the subscriber's policy and owner resolve.
        let mut app_cfg =
            crate::test_support::app_config::default_test_app_config(app_slug, app_slug);
        app_cfg.allowed_users = allowed_users;
        // Delivery-time ACL gate: cover the webhook channel.
        app_cfg.policy = std::sync::Arc::new(
            brenn_lib::access::test_fixtures::delivery_policy_for_addresses([address.as_str()]),
        );
        app_cfg.messaging = Some(ResolvedMessagingConfig {
            send_budget: 100,
            subscriptions: vec![ResolvedSubscription {
                channel_uuid,
                channel_address: address.clone(),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            }],
        });
        let mut apps_raw: IndexMap<String, brenn_lib::config::AppConfig> = IndexMap::new();
        apps_raw.insert(app_slug.to_string(), app_cfg);
        brenn_messaging::Messenger::new(
            db,
            directory,
            Arc::from("webhook-test"),
            Arc::new(apps_raw),
            Arc::new(brenn_messaging::query::NoopWakeRouter)
                as Arc<dyn brenn_messaging::WakeRouter>,
            MessagingGlobalConfig::default(),
        )
    }

    /// Build a `Messenger` with one `webhook:` channel whose sole subscriber is a
    /// WASM consumer (`wasm:<wasm_slug>`), plus a `wasm_policies` entry for it.
    /// `covering` builds the policy from a `webhook_acl` naming the endpoint (which
    /// derives the grant and a covering matcher — the exact prod block shape), so the
    /// delivery gate admits it; `false` leaves `webhook_acl` empty so the gate denies
    /// at runtime (the operator-forgot-the-ACL case, exercised post-boot).
    fn messenger_with_webhook_channel_and_wasm_subscriber(
        db: brenn_db::Db,
        endpoint_slug: &str,
        wasm_slug: &str,
        covering: bool,
    ) -> Arc<brenn_messaging::Messenger> {
        let channel_uuid = webhook_channel_uuid_from_slug(endpoint_slug);
        let address = format!("{WEBHOOK_ADDRESS_PREFIX}{endpoint_slug}");
        let entry = crate::test_support::wasm::wasm_subscriber_channel_entry(
            channel_uuid,
            &address,
            ChannelScheme::Webhook,
            Some(format!("/webhooks/{endpoint_slug}")),
            wasm_slug,
        );

        // Derive the WASM consumer's delivery policy through the real
        // `build_wasm_policy` path so this exercises the identical grant/ACL math
        // that boot resolution runs for the prod `[[wasm_consumer]]` block.
        let webhook_acl: Vec<brenn_lib::access::raw::WebhookMatcherRaw> = if covering {
            vec![brenn_lib::access::raw::WebhookMatcherRaw {
                endpoint: endpoint_slug.to_string(),
            }]
        } else {
            vec![]
        };
        let policy = brenn_lib::access::resolve::build_wasm_policy(
            wasm_slug,
            [],
            brenn_lib::access::raw::WasmAclsRaw {
                webhook: &webhook_acl,
                ..Default::default()
            },
        );
        crate::test_support::wasm::messenger_with_wasm_policy(
            db,
            vec![entry],
            "webhook-test",
            wasm_slug,
            policy,
        )
    }

    /// End-to-end webhook receive for a WASM consumer: a real inbound webhook
    /// delivered through the router reaches the `wasm:` subscriber's push window
    /// when its policy carries a covering `webhook_acl`.
    #[tokio::test]
    async fn deliver_inbound_reaches_wasm_subscriber_when_covered() {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        state.messenger = Some(messenger_with_webhook_channel_and_wasm_subscriber(
            db.clone(),
            "push-alice",
            "consume-demo",
            true,
        ));
        state.webhook = test_webhook_svc("push-alice", "myapp");
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        router
            .deliver_inbound(
                &test_endpoint("push-alice", WebhookOwner::App(Arc::from("myapp"))),
                "primary",
                test_headers(),
                test_ip(),
                SystemTime::now(),
                Bytes::from_static(b"hello"),
            )
            .await
            .expect("delivery should succeed");

        // The message commits onto the subscribed channel carrying the webhook
        // envelope (envelope_type='webhook'), where the consumer's position reads it.
        let (retained, envelope_type) =
            crate::test_support::wasm::retained_on_channel(&db, "webhook:push-alice").await;
        assert_eq!(
            retained, 1,
            "the inbound message must commit onto the subscribed channel"
        );
        assert_eq!(
            envelope_type.as_deref(),
            Some("webhook"),
            "the committed message must carry the webhook envelope"
        );
    }

    /// End-to-end webhook receive denial: with no covering `webhook_acl`, the
    /// delivery-time ACL gate at the activation read serves the WASM consumer an
    /// empty window and emits a denial warn. Deny-by-default at the runtime gate
    /// (the boot half of the fail-fast posture panics; this is the post-boot
    /// runtime half).
    ///
    /// The message still commits — a commit is target-blind — so the assertion
    /// that matters is what the consumer is *served*, not what retention holds.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn deliver_inbound_denies_uncovered_wasm_subscriber() {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        let messenger = messenger_with_webhook_channel_and_wasm_subscriber(
            db.clone(),
            "push-alice",
            "consume-demo",
            false,
        );
        let entry = messenger
            .directory()
            .resolve("webhook:push-alice")
            .expect("the webhook channel must be in the directory");
        crate::test_support::wasm::attach_wasm_consumer(&messenger, &entry, "consume-demo").await;
        state.messenger = Some(Arc::clone(&messenger));
        state.webhook = test_webhook_svc("push-alice", "myapp");
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        router
            .deliver_inbound(
                &test_endpoint("push-alice", WebhookOwner::App(Arc::from("myapp"))),
                "primary",
                test_headers(),
                test_ip(),
                SystemTime::now(),
                Bytes::from_static(b"hello"),
            )
            .await
            .expect("delivery itself succeeds; the subscriber is denied, not the ingress");

        let served =
            crate::test_support::wasm::activation_new_messages(&messenger, &entry, "consume-demo")
                .await;
        assert!(
            served.is_empty(),
            "an uncovered WASM consumer must be served nothing, got {served:?}"
        );
        assert!(
            logs_contain("subscription delivery denied"),
            "the delivery gate must emit a denial warn for the uncovered subscriber"
        );
    }

    /// The restore half: the denial skipped the read without advancing the
    /// consumer's position, so a policy that covers the channel again serves the
    /// backlog that accumulated under the revocation rather than stepping past
    /// it. Same database, same position — only the policy differs.
    #[tokio::test]
    async fn a_restored_webhook_acl_serves_the_denied_backlog() {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        let denied = messenger_with_webhook_channel_and_wasm_subscriber(
            db.clone(),
            "push-alice",
            "consume-demo",
            false,
        );
        let entry = denied
            .directory()
            .resolve("webhook:push-alice")
            .expect("the webhook channel must be in the directory");
        crate::test_support::wasm::attach_wasm_consumer(&denied, &entry, "consume-demo").await;
        state.messenger = Some(Arc::clone(&denied));
        state.webhook = test_webhook_svc("push-alice", "myapp");
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        for body in ["first", "second"] {
            router
                .deliver_inbound(
                    &test_endpoint("push-alice", WebhookOwner::App(Arc::from("myapp"))),
                    "primary",
                    test_headers(),
                    test_ip(),
                    SystemTime::now(),
                    Bytes::from(body),
                )
                .await
                .expect("delivery itself succeeds while the subscriber is denied");
        }
        assert!(
            crate::test_support::wasm::activation_new_messages(&denied, &entry, "consume-demo")
                .await
                .is_empty(),
            "nothing may be served while the ACL is revoked"
        );

        let restored = messenger_with_webhook_channel_and_wasm_subscriber(
            db.clone(),
            "push-alice",
            "consume-demo",
            true,
        );
        crate::test_support::wasm::attach_wasm_consumer(&restored, &entry, "consume-demo").await;

        let served =
            crate::test_support::wasm::activation_new_messages(&restored, &entry, "consume-demo")
                .await;
        assert_eq!(
            served.len(),
            2,
            "both messages published under the revocation must be served once it is restored, \
             got {served:?}"
        );
    }

    fn test_headers() -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("content-type", "application/json".parse().unwrap());
        h.insert("x-test-header", "test-value".parse().unwrap());
        h
    }

    fn test_ip() -> IpAddr {
        "127.0.0.1".parse().unwrap()
    }

    /// Unknown `owning_app_slug` returns `Err` (config-invariant violation).
    /// The HTTP handler returns 500 so the sender can retry.
    #[tokio::test]
    async fn unknown_app_slug_returns_err() {
        let (state, _db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        let result = router
            .deliver_inbound(
                &test_endpoint("ep", WebhookOwner::App(Arc::from("no_such_app"))),
                "k",
                test_headers(),
                test_ip(),
                SystemTime::now(),
                Bytes::from_static(b"x"),
            )
            .await;

        assert!(
            result.is_err(),
            "unknown owning_app_slug must return Err so the HTTP handler returns 500"
        );
    }

    /// A `WebhookOwner::Wasm` owner whose slug matches a `Wasm(...)` subscriber
    /// on the resolved channel delivers successfully (the wasm-ownership guard
    /// passes) and the WASM consumer receives its push row.
    #[tokio::test]
    async fn wasm_owner_present_delivers() {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        state.messenger = Some(messenger_with_webhook_channel_and_wasm_subscriber(
            db.clone(),
            "push-alice",
            "consume-demo",
            true,
        ));
        state.webhook = test_webhook_svc("push-alice", "myapp");
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        router
            .deliver_inbound(
                &test_endpoint("push-alice", WebhookOwner::Wasm(Arc::from("consume-demo"))),
                "primary",
                test_headers(),
                test_ip(),
                SystemTime::now(),
                Bytes::from_static(b"hello"),
            )
            .await
            .expect("delivery should succeed for a present wasm owner");

        let (retained, _) =
            crate::test_support::wasm::retained_on_channel(&db, "webhook:push-alice").await;
        assert_eq!(
            retained, 1,
            "the inbound message must commit onto the owning consumer's channel"
        );
    }

    /// A `WebhookOwner::Wasm` owner whose slug is absent from the channel's
    /// subscriber set returns `Err` (config-invariant violation → 500). The
    /// channel here carries `consume-demo`, but the owner claims `ghost`.
    #[tokio::test]
    async fn wasm_owner_missing_from_subscribers_returns_err() {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        state.messenger = Some(messenger_with_webhook_channel_and_wasm_subscriber(
            db.clone(),
            "push-alice",
            "consume-demo",
            true,
        ));
        state.webhook = test_webhook_svc("push-alice", "myapp");
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        let result = router
            .deliver_inbound(
                &test_endpoint("push-alice", WebhookOwner::Wasm(Arc::from("ghost"))),
                "primary",
                test_headers(),
                test_ip(),
                SystemTime::now(),
                Bytes::from_static(b"hello"),
            )
            .await;

        let err = result
            .expect_err("a wasm owner absent from the channel subscribers must return Err (500)");
        assert!(
            err.to_string().contains("is not a subscriber on channel"),
            "the Err must be the wasm-owner-guard rejection, not an unrelated \
             delivery failure; got: {err}"
        );
    }

    /// Delivery stores the request body, typed with the endpoint's content
    /// type, with `envelope_type='webhook'`, a non-NULL `channel_uuid` for the
    /// `webhook:<slug>` channel, and the request's metadata in `transport`.
    #[tokio::test]
    async fn deliver_inbound_stores_the_body_with_its_transport() {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        state.messenger = Some(messenger_with_webhook_channel(db.clone(), "ep-test"));
        state.webhook = test_webhook_svc("ep-test", "myapp");
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        headers.insert("x-custom-header", "custom-value".parse().unwrap());

        router
            .deliver_inbound(
                &test_endpoint("ep-test", WebhookOwner::App(Arc::from("myapp"))),
                "primary",
                headers,
                "192.168.1.1".parse().unwrap(),
                SystemTime::now(),
                Bytes::from_static(b"raw-body-content"),
            )
            .await
            .expect("delivery should succeed");

        let (envelope_type, channel_uuid_is_not_null): (String, bool) = {
            let conn = db.lock().await;
            conn.query_row(
                "SELECT envelope_type, channel_uuid IS NOT NULL \
                 FROM messaging_messages ORDER BY id DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get::<_, bool>(1)?)),
            )
            .expect("message must have been inserted")
        };
        assert_eq!(
            envelope_type, "webhook",
            "must be stored as envelope_type='webhook'"
        );
        assert!(
            channel_uuid_is_not_null,
            "webhook message must have a non-NULL channel_uuid"
        );

        let rows = stored_rows(&db, "ep-test").await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, b"raw-body-content");
        assert_eq!(rows[0].1.as_deref(), Some("application/json"));
        let transport = stored_transport(&db, "ep-test").await;
        assert_eq!(transport.endpoint_slug, "ep-test");
        assert_eq!(transport.key_id, "primary");
        assert_eq!(transport.client_ip, "192.168.1.1");
        let header_names: Vec<&str> = transport.headers.iter().map(|(n, _)| n.as_str()).collect();
        assert!(
            header_names.contains(&"content-type"),
            "content-type header must be in the transport"
        );
        assert!(
            header_names.contains(&"x-custom-header"),
            "x-custom-header must be in the transport"
        );
    }

    /// Inbound webhook delivery inserts a pending-push row for the subscribing
    /// conversation (end-to-end channel publish path).
    #[tokio::test]
    async fn deliver_inbound_enqueues_pending_push_for_subscriber() {
        let (mut state, db, _user_id) =
            test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        state.messenger = Some(messenger_with_webhook_channel_and_subscriber(
            db.clone(),
            "ep-test",
            "myapp",
            vec!["alice".to_string()],
        ));
        state.webhook = test_webhook_svc("ep-test", "myapp");
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        router
            .deliver_inbound(
                &test_endpoint("ep-test", WebhookOwner::App(Arc::from("myapp"))),
                "primary",
                test_headers(),
                test_ip(),
                SystemTime::now(),
                Bytes::from_static(b"hello"),
            )
            .await
            .expect("delivery should succeed");

        // Verify the webhook channel message committed into retention.
        let retained: i64 = {
            let conn = db.lock().await;
            conn.query_row(
                "SELECT COUNT(*) FROM messaging_messages \
                 WHERE envelope_type = 'webhook' AND retained_seq IS NOT NULL",
                [],
                |r| r.get(0),
            )
            .expect("query must succeed")
        };
        assert_eq!(retained, 1, "exactly one committed message");
    }

    /// Credential-header redaction: the scheme-named credential header value
    /// is masked to "[redacted]" in the stored transport; other headers survive verbatim.
    #[tokio::test]
    async fn credential_header_value_is_masked_in_transport() {
        // Build a state with an HmacRawBody endpoint that has x-sig as credential header
        // and x-key-id as identifier header.
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        state.messenger = Some(messenger_with_webhook_channel(db.clone(), "ep-test"));

        let mut keys = std::collections::HashMap::new();
        keys.insert("k1".to_string(), b"secret".to_vec());
        let endpoint = Arc::new(ResolvedWebhookEndpoint {
            slug: "ep-test".to_string(),
            mount: "/webhooks/ep-test".to_string(),
            description: None,
            transport_ceiling_bytes: 1024 * 1024,
            content_type: "application/json".to_string(),
            scheme: SignatureScheme::HmacRawBody {
                algorithm: SignatureAlgorithm::HmacSha256,
                header: "x-sig".parse().unwrap(),
                format: HexFormat::V1Hex,
                key_id_header: Some("x-key-id".parse().unwrap()),
                keys,
            },
            owner: WebhookOwner::App(Arc::from("myapp")),
            urgency: brenn_lib::messaging::Urgency::Normal,
            replay_protection: None,
        });
        state.webhook =
            brenn_webhook::service::WebhookService::for_test(vec![Arc::clone(&endpoint)]);

        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        headers.insert("x-sig", "v1=abcdef1234".parse().unwrap()); // credential header
        headers.insert("x-key-id", "k1".parse().unwrap()); // identifier, NOT credential

        router
            .deliver_inbound(
                &endpoint,
                "k1",
                headers,
                "127.0.0.1".parse().unwrap(),
                SystemTime::now(),
                Bytes::from_static(b"{}"),
            )
            .await
            .expect("delivery should succeed");

        let envelope = stored_transport(&db, "ep-test").await;

        // x-sig is the credential header — its value must be masked.
        let sig_entry = envelope
            .headers
            .iter()
            .find(|(n, _)| n == "x-sig")
            .expect("x-sig header must be present in envelope");
        assert_eq!(
            sig_entry.1, "[redacted]",
            "credential header value must be masked"
        );

        // x-key-id is the identifier header — must survive verbatim.
        let kid_entry = envelope
            .headers
            .iter()
            .find(|(n, _)| n == "x-key-id")
            .expect("x-key-id header must be present in envelope");
        assert_eq!(
            kid_entry.1, "k1",
            "identifier header value must NOT be masked"
        );

        // key_id field itself is not masked.
        assert_eq!(envelope.key_id, "k1");
    }

    /// `publish_transport_ingress` bypasses the send-budget gate: even if the
    /// subscribing app has `send_budget = 0`, a webhook delivery still enqueues
    /// the message. Pins the invariant that host-originated ingress is never
    /// blocked by a CC-facing budget limit.
    #[tokio::test]
    async fn publish_transport_ingress_bypasses_send_budget() {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);

        // Build a messenger where the subscribing app has send_budget=0.
        let channel_uuid = webhook_channel_uuid_from_slug("ep-budget");
        let address = format!("{WEBHOOK_ADDRESS_PREFIX}ep-budget");
        let entry = ChannelEntry {
            uuid: channel_uuid,
            address: address.clone(),
            description: None,
            resolved_channel: ResolvedChannel {
                send_rate: Default::default(),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                standing_retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                sink: Sink::Drop,
                wake_min: WakeMin::Normal,
                non_text: true,
                untyped_content_type: None,
            },
            subscribers: vec![SubscriberEntry {
                kind: SubscriberEntryKind::App("myapp".to_string()),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                wake_min: Some(WakeMin::Normal),
            }],
            transport_type: ChannelScheme::Webhook,
            mount: Some("/webhooks/ep-budget".to_string()),
        };
        {
            let conn = db.try_lock().expect("db lock for channel upsert");
            upsert_channels(&conn, std::slice::from_ref(&entry));
        }
        let directory = Arc::new(MessagingDirectory::with_entries(vec![entry]));

        use brenn_lib::messaging::config::{ResolvedMessagingConfig, ResolvedSubscription};
        let mut app_cfg =
            crate::test_support::app_config::default_test_app_config("myapp", "myapp");
        app_cfg.allowed_users = vec!["alice".to_string()];
        // Delivery-time ACL gate: cover the webhook channel.
        app_cfg.policy = std::sync::Arc::new(
            brenn_lib::access::test_fixtures::delivery_policy_for_addresses([address.as_str()]),
        );
        app_cfg.messaging = Some(ResolvedMessagingConfig {
            send_budget: 0, // zero budget — must not block host-originated ingress
            subscriptions: vec![ResolvedSubscription {
                channel_uuid,
                channel_address: address.clone(),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            }],
        });
        let mut apps_raw: IndexMap<String, brenn_lib::config::AppConfig> = IndexMap::new();
        apps_raw.insert("myapp".to_string(), app_cfg);
        let messenger = brenn_messaging::Messenger::new(
            db.clone(),
            directory,
            Arc::from("webhook-test"),
            Arc::new(apps_raw),
            Arc::new(brenn_messaging::query::NoopWakeRouter)
                as Arc<dyn brenn_messaging::WakeRouter>,
            MessagingGlobalConfig::default(),
        );
        state.messenger = Some(messenger);
        state.webhook = test_webhook_svc("ep-budget", "myapp");

        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        router
            .deliver_inbound(
                &test_endpoint("ep-budget", WebhookOwner::App(Arc::from("myapp"))),
                "k1",
                test_headers(),
                test_ip(),
                SystemTime::now(),
                Bytes::from_static(b"body"),
            )
            .await
            .expect("delivery must succeed even with send_budget=0");

        // Verify the message was inserted despite zero budget.
        let count: i64 = {
            let conn = db.lock().await;
            conn.query_row(
                "SELECT COUNT(*) FROM messaging_messages WHERE envelope_type='webhook'",
                [],
                |r| r.get(0),
            )
            .expect("query must succeed")
        };
        assert_eq!(count, 1, "message must be enqueued even when send_budget=0");
    }

    /// BearerToken scheme: the bearer header value is masked; a non-credential
    /// header survives verbatim. Distinct from the HmacRawBody test above —
    /// `BearerToken::credential_header_names()` has its own implementation.
    #[tokio::test]
    async fn bearer_token_credential_header_masked_in_transport() {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        state.messenger = Some(messenger_with_webhook_channel(db.clone(), "ep-bearer"));

        let mut tokens = std::collections::HashMap::new();
        tokens.insert("t1".to_string(), b"supersecret".to_vec());
        let endpoint = Arc::new(ResolvedWebhookEndpoint {
            slug: "ep-bearer".to_string(),
            mount: "/webhooks/ep-bearer".to_string(),
            description: None,
            transport_ceiling_bytes: 1024 * 1024,
            content_type: "application/json".to_string(),
            scheme: SignatureScheme::BearerToken {
                header: "authorization".parse().unwrap(),
                token_id_header: Some("x-token-id".parse().unwrap()),
                tokens,
            },
            owner: WebhookOwner::App(Arc::from("myapp")),
            urgency: brenn_lib::messaging::Urgency::Normal,
            replay_protection: None,
        });
        state.webhook =
            brenn_webhook::service::WebhookService::for_test(vec![Arc::clone(&endpoint)]);

        let router = WebhookEventRouterImpl::new();
        router.set_state(state);

        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        headers.insert("authorization", "supersecret".parse().unwrap()); // credential header
        headers.insert("x-token-id", "t1".parse().unwrap()); // identifier, NOT credential

        router
            .deliver_inbound(
                &endpoint,
                "t1",
                headers,
                "127.0.0.1".parse().unwrap(),
                SystemTime::now(),
                Bytes::from_static(b"{}"),
            )
            .await
            .expect("delivery should succeed");

        let envelope = stored_transport(&db, "ep-bearer").await;

        // `authorization` is the credential header — its value must be masked.
        let auth_entry = envelope
            .headers
            .iter()
            .find(|(n, _)| n == "authorization")
            .expect("authorization header must be present in envelope");
        assert_eq!(
            auth_entry.1, "[redacted]",
            "bearer token value must be masked in envelope"
        );

        // `x-token-id` is the identifier header — must survive verbatim.
        let tid_entry = envelope
            .headers
            .iter()
            .find(|(n, _)| n == "x-token-id")
            .expect("x-token-id header must be present in envelope");
        assert_eq!(tid_entry.1, "t1", "identifier header must NOT be masked");
    }

    // -----------------------------------------------------------------------
    // Stored rows
    // -----------------------------------------------------------------------

    /// The webhook transport of the newest row on `endpoint_slug`'s channel.
    async fn stored_transport(db: &brenn_db::Db, endpoint_slug: &str) -> WebhookTransport {
        let rows = stored_rows(db, endpoint_slug).await;
        let (_, _, transport) = rows.last().expect("a webhook message was inserted");
        let transport: TransportMeta =
            serde_json::from_str(transport.as_deref().expect("transport is stored")).unwrap();
        let TransportMeta::Webhook(meta) = transport else {
            panic!("expected webhook transport, got {transport:?}");
        };
        meta
    }

    /// One stored row on a webhook channel: body bytes, content type, transport.
    type StoredRow = (Vec<u8>, Option<String>, Option<String>);

    async fn stored_rows(db: &brenn_db::Db, endpoint_slug: &str) -> Vec<StoredRow> {
        let uuid = webhook_channel_uuid_from_slug(endpoint_slug);
        let conn = db.lock().await;
        let mut stmt = conn
            .prepare(
                "SELECT body, content_type, transport FROM messaging_messages \
                 WHERE channel_uuid = ?1 ORDER BY id",
            )
            .unwrap();
        stmt.query_map([uuid.as_bytes().to_vec()], |r| {
            let body = match r.get::<_, rusqlite::types::Value>(0)? {
                rusqlite::types::Value::Blob(b) => b,
                rusqlite::types::Value::Text(t) => t.into_bytes(),
                other => panic!("unexpected body column {other:?}"),
            };
            Ok((body, r.get(1)?, r.get(2)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    /// An endpoint `ep-raw` owned by `myapp`, with the given content type and
    /// transport ceiling, signing with the credential header `x-sig`.
    fn typed_endpoint(content_type: &str, ceiling: usize) -> Arc<ResolvedWebhookEndpoint> {
        let mut endpoint = test_endpoint("ep-raw", WebhookOwner::App(Arc::from("myapp")));
        let ep = Arc::get_mut(&mut endpoint).expect("sole reference");
        ep.content_type = content_type.to_string();
        ep.transport_ceiling_bytes = ceiling;
        endpoint
    }

    /// A router over one `webhook:ep-raw` channel under the given body cap.
    fn capped_router(max_body_bytes: usize) -> (WebhookEventRouterImpl, brenn_db::Db) {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        state.messenger = Some(messenger_with_capped_webhook_channel(
            db.clone(),
            "ep-raw",
            max_body_bytes,
        ));
        state.webhook = test_webhook_svc("ep-raw", "myapp");
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);
        (router, db)
    }

    async fn deliver(
        router: &WebhookEventRouterImpl,
        endpoint: &Arc<ResolvedWebhookEndpoint>,
        body: Bytes,
    ) -> Result<(), DeliveryFailure> {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/octet-stream".parse().unwrap());
        headers.insert("x-sig", "v1=secret-bearing".parse().unwrap());
        headers.insert("x-device", "cam-1".parse().unwrap());
        router
            .deliver_inbound(
                endpoint,
                "k1",
                headers,
                "192.0.2.7".parse().unwrap(),
                SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000),
                body,
            )
            .await
    }

    /// A non-text body is the stored body, byte-exact, typed with the
    /// endpoint's content type, with the masked metadata in `transport`.
    #[tokio::test]
    async fn a_non_text_body_is_stored_byte_exact_with_the_endpoint_type_and_transport() {
        let (router, db) = capped_router(65_536);
        let endpoint = typed_endpoint("application/octet-stream", 1024);
        let bytes = vec![0xff, 0x00, 0xfe, 0x80];
        deliver(&router, &endpoint, Bytes::from(bytes.clone()))
            .await
            .expect("a body within the cap is published");

        let rows = stored_rows(&db, "ep-raw").await;
        assert_eq!(rows.len(), 1);
        let (body, content_type, transport) = &rows[0];
        assert_eq!(body, &bytes);
        assert_eq!(content_type.as_deref(), Some("application/octet-stream"));
        let transport: TransportMeta =
            serde_json::from_str(transport.as_deref().expect("transport is stored")).unwrap();
        let TransportMeta::Webhook(meta) = transport else {
            panic!("expected webhook transport, got {transport:?}");
        };
        assert_eq!(meta.endpoint_slug, "ep-raw");
        assert_eq!(meta.key_id, "k1");
        assert_eq!(meta.client_ip, "192.0.2.7");
        assert_eq!(meta.received_at.timestamp(), 1_700_000_000);
        assert_eq!(
            meta.headers,
            vec![
                (
                    "content-type".to_string(),
                    "application/octet-stream".to_string()
                ),
                ("x-sig".to_string(), "[redacted]".to_string()),
                ("x-device".to_string(), "cam-1".to_string()),
            ],
            "the credential header is masked, the rest kept in order"
        );
    }

    /// A router over one `webhook:ep-raw` channel of body cap 8 whose
    /// messenger has a blob store of `limits`.
    async fn router_with_blobs(
        limits: brenn_messaging_store::blob::BlobLimits,
    ) -> (
        WebhookEventRouterImpl,
        Arc<brenn_messaging::Messenger>,
        brenn_messaging::testutils::TempBlobDir,
    ) {
        let (mut state, db, _) = test_state_with_user_and_app("myapp", vec!["alice".to_string()]);
        let messenger = messenger_with_capped_webhook_channel(db, "ep-raw", 8);
        let (messenger, dir) =
            brenn_messaging::testutils::install_blob_store_with(messenger, limits).await;
        state.messenger = Some(Arc::clone(&messenger));
        state.webhook = test_webhook_svc("ep-raw", "myapp");
        let router = WebhookEventRouterImpl::new();
        router.set_state(state);
        (router, messenger, dir)
    }

    /// A body over the bus's cap is stored as an empty text body with the
    /// `payload` attachment, typed with the endpoint's content type.
    #[tokio::test]
    async fn a_body_over_the_cap_rides_as_a_blob() {
        let (router, messenger, _dir) =
            router_with_blobs(brenn_messaging::testutils::TEST_BLOB_LIMITS).await;
        let endpoint = typed_endpoint("application/octet-stream", 1024 * 1024);
        let bytes: Vec<u8> = (0..100u8).collect();
        deliver(&router, &endpoint, Bytes::from(bytes.clone()))
            .await
            .expect("a body over the cap is published as a blob");
        let conn = messenger.db().lock().await;
        let envelopes = brenn_messaging_store::db::load_channel_retained_tail(
            &conn,
            webhook_channel_uuid_from_slug("ep-raw"),
            Depth::Unbounded,
        );
        drop(conn);
        assert_eq!(envelopes.len(), 1);
        let envelope = &envelopes[0].1;
        assert_eq!(envelope.body, brenn_lib::messaging::MessageBody::text(""));
        let (name, reference) = envelope.attachments.iter().next().expect("one attachment");
        assert_eq!(name.as_str(), brenn_messaging::PAYLOAD_ATTACHMENT);
        assert_eq!(reference.content_type, "application/octet-stream");
        let hold = messenger.retain_blob(&reference.id).await.unwrap();
        assert_eq!(hold.read(0, bytes.len()).unwrap(), bytes);
    }

    /// A blob refused for a spent budget answers 503; one over the blob cap
    /// answers 500. Nothing is stored either way.
    #[tokio::test]
    async fn a_refused_payload_blob_is_unavailable_or_internal() {
        let (router, messenger, _dir) =
            router_with_blobs(brenn_messaging_store::blob::BlobLimits {
                max_blob_bytes: 1 << 20,
                budget_bytes: 16,
            })
            .await;
        let endpoint = typed_endpoint("application/octet-stream", 1024 * 1024);
        let err = deliver(&router, &endpoint, Bytes::from(vec![0u8; 64]))
            .await
            .expect_err("a spent budget refuses the body");
        assert!(matches!(err, DeliveryFailure::Unavailable(_)), "{err:?}");
        assert_eq!(messenger.blob_store().unwrap().usage().charged_bytes, 0);

        let (router, messenger, _dir) =
            router_with_blobs(brenn_messaging_store::blob::BlobLimits {
                max_blob_bytes: 32,
                budget_bytes: 1 << 20,
            })
            .await;
        let err = deliver(&router, &endpoint, Bytes::from(vec![0u8; 64]))
            .await
            .expect_err("a body over the blob cap is refused");
        assert!(matches!(err, DeliveryFailure::Internal(_)), "{err:?}");
        assert!(stored_rows(messenger.db(), "ep-raw").await.is_empty());
    }

    /// An endpoint of another plan whose content type the bus refuses, and a
    /// text type over bytes that are not UTF-8: each refused, nothing stored.
    #[tokio::test]
    async fn a_body_the_bus_cannot_type_is_refused() {
        let (router, db) = capped_router(65_536);
        let err = deliver(
            &router,
            &typed_endpoint("not a media type", 1024),
            Bytes::from(vec![1, 2, 3]),
        )
        .await
        .expect_err("a malformed endpoint type is refused");
        assert!(err.to_string().contains("\"not a media type\""), "{err}");

        let err = deliver(
            &router,
            &typed_endpoint("application/json", 1024),
            Bytes::from(vec![0xff, 0xfe]),
        )
        .await
        .expect_err("non-UTF-8 under a text type is refused");
        assert!(err.to_string().contains("\"application/json\""), "{err}");
        assert!(stored_rows(&db, "ep-raw").await.is_empty());
    }

    /// Under the same mismatched endpoint, a body the pair admits is stored,
    /// typed with the endpoint's type.
    #[tokio::test]
    async fn a_body_within_the_cap_under_a_mismatched_endpoint_is_stored() {
        let (router, db) = capped_router(8);
        let endpoint = typed_endpoint("text/plain", 1024 * 1024);
        deliver(&router, &endpoint, Bytes::from_static(b"abcdefgh"))
            .await
            .expect("a body at the cap is published");
        let rows = stored_rows(&db, "ep-raw").await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, b"abcdefgh");
        assert_eq!(rows[0].1.as_deref(), Some("text/plain"));
    }
}
