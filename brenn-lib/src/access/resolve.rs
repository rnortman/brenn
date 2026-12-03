//! Resolution: build a resolved `AppPolicy` from an LLM app's operator-authored
//! explicit `grants` + `[app.acl.*]` config.
//!
//! This is the **explicit-config build**: the policy is constructed *solely* from
//! the operator's `grants`/`acl` — no legacy-signal projection from
//! other resolved fields. Operator-authored config is validated fail-fast: a
//! duplicate grant, an invalid client slug, or a malformed topic filter **panics**
//! (CLAUDE.md robustness), mirroring WASM grant resolution
//! (`brenn-messaging-boot`).
//!
//! Backend-only, like the rest of `access`.

use indexmap::IndexMap;

use crate::access::acl::{AclSet, ChannelMatcher, MqttMatcher, WebhookMatcher};
use crate::access::raw::{AppAclRaw, ChannelMatcherRaw, MqttMatcherRaw};
use crate::access::{AppPolicy, GrantSet};
use crate::mqtt::config::MqttClientIdentity;
use brenn_envelope::grants::AppCapability;

/// Build the resolved `AppPolicy` for an LLM app from its authored `grants` and
/// `[app.acl.*]` block.
///
/// MQTT `client` slugs in ACL matchers are cross-checked against
/// `mqtt_clients` so a nonexistent client fails fast at resolution rather than
/// silently never-matching at runtime.
///
/// # Panics
///
/// Panics (operator-authored config — fail-fast) on:
/// - a WASM-host (`Wasm*`) or `Integration` token in an LLM app's `grants` — these
///   are not part of the LLM-authorable grant vocabulary (authored
///   as `ComponentGrant` on WASM components and mapped internally),
/// - a duplicate capability in `grants` (each grant must appear at most once),
/// - an MQTT subscribe/publish matcher with an invalid client slug or a slug that
///   does not name a configured MQTT client,
/// - an MQTT subscribe matcher with a malformed topic filter (bad wildcard
///   placement per `mqtt::address::validate_topic_filter_str`),
/// - a `brenn_subscribe`/`brenn_publish` channel matcher with an empty exact value
///   or empty/non-segment-boundary prefix,
/// - a `webhook` matcher with an empty endpoint slug.
///
/// `app_slug` is used only for diagnostic messages on panic.
pub fn build_app_policy(
    app_slug: &str,
    grants: &[AppCapability],
    acl: &AppAclRaw,
    mqtt_clients: &IndexMap<String, MqttClientIdentity>,
) -> AppPolicy {
    let mut grant_set = GrantSet::default();
    for &cap in grants {
        // Pin the LLM-authorable grant vocabulary: the unified `AppCapability`
        // enum derives `Deserialize` over the whole enum (so `grants =
        // ["wasm_store"]` parses), but not every variant is authorable on an
        // LLM app. `AppCapability::llm_authorable` is the single authority on
        // which and why; refusing here is this boundary's decision, fail-fast
        // like every other operator-config error.
        cap.llm_authorable().unwrap_or_else(|reason| {
            panic!(
                "app {app_slug:?}: grant {cap:?} is not authorable on an LLM app's `grants` \
                 ({reason})",
            )
        });
        let newly_inserted = grant_set.insert(cap);
        assert!(
            newly_inserted,
            "app {app_slug:?}: duplicate grant {cap:?} in `grants`",
        );
    }

    let owner = format!("app {app_slug:?}");
    // One MQTT list resolved: each client checked against the configured
    // clients, each filter validated; `list` names the list in diagnostics.
    let mqtt_matchers = |list: &str, raw: &[MqttMatcherRaw]| -> Vec<MqttMatcher> {
        raw.iter()
            .map(|m| {
                validate_mqtt_client(app_slug, list, &m.client, mqtt_clients);
                MqttMatcher {
                    client: m.client.clone(),
                    topic_filter: validated_topic_filter(&owner, list, &m.topic_filter),
                }
            })
            .collect()
    };
    let acls = AclSet {
        mqtt_subscribe: mqtt_matchers("mqtt_subscribe", &acl.mqtt_subscribe),
        mqtt_publish: mqtt_matchers("mqtt_publish", &acl.mqtt_publish),
        brenn_subscribe: acl
            .brenn_subscribe
            .iter()
            .map(|m| resolve_channel(&owner, "brenn_subscribe", m))
            .collect(),
        brenn_publish: acl
            .brenn_publish
            .iter()
            .map(|m| resolve_brenn_publish(&owner, "brenn_publish", m))
            .collect(),
        // Ephemeral ACL lists resolve from their raw fields exactly like
        // `brenn_publish` — same `resolve_channel` validation, bare-name matcher
        // values.
        ephemeral_subscribe: acl
            .ephemeral_subscribe
            .iter()
            .map(|m| resolve_channel(&owner, "ephemeral_subscribe", m))
            .collect(),
        ephemeral_publish: acl
            .ephemeral_publish
            .iter()
            .map(|m| resolve_channel(&owner, "ephemeral_publish", m))
            .collect(),
        local_publish: acl
            .local_publish
            .iter()
            .map(|m| resolve_channel(&owner, "local_publish", m))
            .collect(),
        local_subscribe: Vec::new(),
        webhook: acl
            .webhook
            .iter()
            .map(|m| {
                assert!(
                    !m.endpoint.is_empty(),
                    "app {app_slug:?}: webhook matcher has an empty endpoint slug",
                );
                WebhookMatcher {
                    endpoint: m.endpoint.clone(),
                }
            })
            .collect(),
    };

    AppPolicy {
        grants: grant_set,
        acls,
        tool_grants: Default::default(),
    }
}

/// An MQTT matcher's topic filter, validated: a malformed filter panics,
/// naming `owner`, the matcher `list` and the filter.
fn validated_topic_filter(owner: &str, list: &str, filter: &str) -> String {
    crate::mqtt::address::validate_topic_filter_str(filter).unwrap_or_else(|e| {
        panic!("{owner}: {list} matcher has invalid topic filter {filter:?}: {e}")
    });
    filter.to_string()
}

/// Build the resolved `AppPolicy` for a WASM component from its resolved
/// `ComponentGrant` set and its authored `subscribe_acl`/`publish_acl` channel
/// matchers + `mqtt_publish_acl` `(client, topic_filter)` matchers.
///
/// The grant layer maps each `ComponentGrant` onto its unified `AppCapability`
/// (`Ports → MessagingPublish`, `Store → WasmStore`, `Log → WasmLog`,
/// `Alert → WasmAlert`, `Config → WasmConfig`, `Mqtt → MqttPublish`).
/// This is a **separate** mapping from the WIT interface each grant links at the
/// bootstrap linker seam (which Phase 0–1 do not touch); it exists so the
/// unified policy model spans both app kinds. WASM publishes to / subscribes from
/// `brenn:` channels (`brenn_subscribe`/`brenn_publish`, validated identically to
/// the LLM side via `resolve_channel`); with the `mqtt` grant, publishes MQTT
/// (`mqtt_publish`, the same `(client, topic_filter)` `MqttMatcher` as the LLM
/// side);
/// and subscribes to inbound `mqtt:`/`webhook:`
/// channels (`mqtt_subscribe`/`webhook`, the same matcher types the LLM side
/// resolves into).
///
/// Like `subscribe_acl` (which derives `MessagingSubscribe`), a non-empty
/// `mqtt_subscribe_acl` derives the `MqttSubscribe` grant and a non-empty
/// `webhook_acl` derives the `Webhook` grant: there is no "subscribe" WIT
/// interface for these transports and therefore no `ComponentGrant` token that maps to
/// them — a WASM consumer's inbound subscriptions are declared statically in
/// config, not exercised through a host function, so the presence of the ACL list
/// is the operator's statement that the consumer may hold such a subscription.
/// Empty list ⇒ no grant ⇒ deny-by-default at delivery.
///
/// `mqtt_publish_acl` and `mqtt_subscribe_acl` matcher client slugs are
/// charset-validated here (`is_valid_client_slug`); the cross-check that each slug
/// names a configured `[[mqtt_client]]` is a boot-time validation in `bootstrap`,
/// where the resolved client set is in scope — `build_wasm_policy` does not take a
/// client identity map. `mqtt_subscribe_acl` topic filters are validated here
/// (`validate_topic_filter_str`).
///
/// The resolved policy backs **delivery-time ACL enforcement** over `Wasm(slug)`
/// subscribers: it is threaded into the `Messenger` (`wasm_policies`) and consulted
/// via `Messenger::subscriber_policy` at delivery. The broader WASM enforcement
/// surface (linker-seam capabilities, etc.) remains Phase 3 and is unaffected;
/// only the delivery-time ACL gate consumes this policy today.
///
/// The production caller (`brenn_messaging_boot::resolve_wasm_consumers`)
/// iterates an already-deduplicated `BTreeSet<ComponentGrant>`, so a duplicate grant
/// cannot reach this function via the in-tree path. The duplicate check below is
/// nonetheless asserted (not silently absorbed) because this is a `pub`
/// `brenn-lib` API: an out-of-tree caller could pass a non-deduplicated iterator,
/// and silent idempotent insertion would mask the misconfiguration.
///
/// # Panics
///
/// Panics (operator-authored config — fail-fast) on:
/// - a duplicate `ComponentGrant` in the supplied iterator (see above),
/// - a `brenn_subscribe`/`brenn_publish` channel matcher with an empty exact
///   value, an empty prefix, or a prefix that does not end at a segment boundary
///   (`/` or `.`) — same validation as the LLM channel matchers
///   (`resolve_channel`),
/// - an `mqtt_publish_acl` matcher with an invalid client slug (charset check,
///   same `is_valid_client_slug` rule the LLM side applies),
/// - an `mqtt_subscribe_acl` matcher with an invalid client slug (charset check)
///   or a malformed topic filter (`validate_topic_filter_str`),
/// - a `webhook_acl` matcher with an empty endpoint slug.
///
/// `slug` is used only for diagnostic messages on panic.
pub fn build_wasm_policy(
    slug: &str,
    grants: impl IntoIterator<Item = crate::messaging::ComponentGrant>,
    acls: crate::access::raw::WasmAclsRaw<'_>,
) -> AppPolicy {
    let crate::access::raw::WasmAclsRaw {
        subscribe: subscribe_acl,
        ephemeral_subscribe: ephemeral_subscribe_acl,
        publish: publish_acl,
        ephemeral_publish: ephemeral_publish_acl,
        local_publish: local_publish_acl,
        local_subscribe: local_subscribe_acl,
        mqtt_publish: mqtt_publish_acl,
        mqtt_subscribe: mqtt_subscribe_acl,
        webhook: webhook_acl,
    } = acls;

    let mut grant_set = GrantSet::default();
    for grant in grants {
        // Eight grants name no capability. `tools` is authority the resolved
        // tool-grant map carries key by key; `calls` reaches a peer of the
        // consumer's own placement, wired by the document; `provides` answers
        // requests the host delivers to a system-minted inbox; `blobs` reads
        // what the host delivered and publishes under `ports`; `mqtt-port`
        // publishes under `ports` on a port whose binding is the authority for
        // its topic. None of the five has anything to insert here. `takeover`,
        // `dom` and `page-dom` are page capabilities and this is the backend
        // consumer path, which has no page; the DSL refuses all three on a
        // top-level instance, so reaching here means that refusal was bypassed.
        let Some(cap) = grant.app_capability() else {
            use crate::messaging::ComponentGrant::{Blobs, Calls, MqttPort, Provides, Tools};
            if matches!(grant, Tools | Calls | Provides | Blobs | MqttPort) {
                continue;
            }
            panic!(
                "wasm component {slug:?}: granted `{}`, which is a page capability — \
                 a top-level consumer has no page, and the config front end refuses the word",
                grant.word(),
            )
        };
        // Fail-fast on a duplicate grant, mirroring `build_app_policy` above. The
        // production caller (`resolve_wasm_consumers`) iterates an already-deduped
        // `BTreeSet<ComponentGrant>` and the grant→capability map is injective, so this
        // never fires on the in-tree path. It exists because this is a `pub`
        // `brenn-lib` API taking `impl IntoIterator` — an out-of-tree caller
        // (CLAUDE.md: out-of-tree components are first-class) could pass a
        // non-deduped iterator, and silent absorption would violate the project's
        // fail-fast posture.
        let newly_inserted = grant_set.insert(cap);
        assert!(
            newly_inserted,
            "wasm component {slug:?}: duplicate ComponentGrant {grant:?} (maps to {cap:?}) \
             in grants iterator",
        );
    }

    // Imply the `MessagingSubscribe` transport grant when the operator authored any
    // `subscribe_acl` matcher. Unlike publish (which has the `Ports` ComponentGrant →
    // `MessagingPublish`), there is no "subscribe" WIT interface and therefore no
    // `ComponentGrant` that maps to `MessagingSubscribe`: a WASM consumer's input
    // subscriptions are declared statically in config, not exercised through a host
    // function. The delivery-time ACL gate (`allows_brenn_delivery`) requires
    // *both* the `MessagingSubscribe`
    // grant *and* a covering `brenn_subscribe` matcher; without deriving the grant
    // here, every operator-blessed `[[wasm_consumer.subscription]]` would be denied
    // at delivery (no `ComponentGrant` could ever satisfy the gate). The presence of a
    // `subscribe_acl` matcher is exactly the operator's statement that this consumer
    // may hold a subscription, so it is the right signal to derive the grant from.
    // Empty `subscribe_acl` ⇒ no grant ⇒ deny-by-default (a consumer with no declared
    // subscribe ACL has no subscription authorization).
    if !subscribe_acl.is_empty() {
        grant_set.insert(AppCapability::MessagingSubscribe);
    }
    // Same derivation for the two inbound external transports: no `ComponentGrant`
    // token maps to `MqttSubscribe`/`Webhook` (a WASM consumer's inbound
    // subscriptions are static config, not host-function calls), so the presence
    // of the ACL list is the operator's authorization signal — exactly as
    // `subscribe_acl` derives `MessagingSubscribe` above. Empty ⇒ no grant ⇒
    // deny-by-default at delivery.
    if !mqtt_subscribe_acl.is_empty() {
        grant_set.insert(AppCapability::MqttSubscribe);
    }
    if !webhook_acl.is_empty() {
        grant_set.insert(AppCapability::Webhook);
    }
    // Same derivation for ephemeral publish: ACL presence is the authorization
    // signal. Empty ⇒ no grant ⇒ deny-by-default.
    if !ephemeral_publish_acl.is_empty() {
        grant_set.insert(AppCapability::EphemeralPublish);
    }
    if !local_publish_acl.is_empty() {
        grant_set.insert(AppCapability::LocalPublish);
    }
    // No `ComponentGrant` maps to `EphemeralSubscribe` (inputs are static config,
    // not host calls); the non-empty ACL is the authorization signal.
    if !ephemeral_subscribe_acl.is_empty() {
        grant_set.insert(AppCapability::EphemeralSubscribe);
    }
    // No `ComponentGrant` maps to `LocalSubscribe`; the non-empty ACL is the
    // authorization signal.
    if !local_subscribe_acl.is_empty() {
        grant_set.insert(AppCapability::LocalSubscribe);
    }

    let owner = format!("wasm consumer {slug:?}");
    let mqtt_matchers = |list: &str, raw: &[MqttMatcherRaw]| resolve_mqtt(&owner, list, raw);
    let acls = AclSet {
        brenn_subscribe: subscribe_acl
            .iter()
            .map(|m| resolve_channel(&owner, "subscribe_acl", m))
            .collect(),
        ephemeral_subscribe: ephemeral_subscribe_acl
            .iter()
            .map(|m| resolve_channel(&owner, "ephemeral_subscribe_acl", m))
            .collect(),
        brenn_publish: publish_acl
            .iter()
            .map(|m| resolve_brenn_publish(&owner, "publish_acl", m))
            .collect(),
        ephemeral_publish: ephemeral_publish_acl
            .iter()
            .map(|m| resolve_channel(&owner, "ephemeral_publish_acl", m))
            .collect(),
        local_publish: local_publish_acl
            .iter()
            .map(|m| resolve_channel(&owner, "local_publish_acl", m))
            .collect(),
        local_subscribe: local_subscribe_acl
            .iter()
            .map(|m| resolve_channel(&owner, "local_subscribe_acl", m))
            .collect(),
        mqtt_publish: mqtt_matchers("mqtt_publish_acl", mqtt_publish_acl),
        mqtt_subscribe: mqtt_matchers("mqtt_subscribe_acl", mqtt_subscribe_acl),
        // Webhook subscribe ACL: the same endpoint-slug `WebhookMatcher` the LLM
        // side resolves into. Validate non-emptiness (parity with the LLM side).
        webhook: webhook_acl
            .iter()
            .map(|m| {
                assert!(
                    !m.endpoint.is_empty(),
                    "wasm component {slug:?}: webhook_acl matcher has an empty endpoint slug",
                );
                WebhookMatcher {
                    endpoint: m.endpoint.clone(),
                }
            })
            .collect(),
    };

    AppPolicy {
        grants: grant_set,
        acls,
        tool_grants: Default::default(),
    }
}

/// Which attach-route principal a policy is being built for, and its slug.
///
/// Rendered by [`Display`](std::fmt::Display) into the prefix every panic in
/// [`build_attach_policy`] carries (`surface "deskbar"` / `remote
/// "pod-kitchen"`). A kind and a slug rather than a pre-rendered string, so no
/// caller can spell the prefix a second way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachOwner<'a> {
    /// A browser surface, by slug.
    Surface(&'a str),
    /// A native remote daemon, by slug.
    Remote(&'a str),
}

impl std::fmt::Display for AttachOwner<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Surface(slug) => write!(f, "surface {slug:?}"),
            Self::Remote(slug) => write!(f, "remote {slug:?}"),
        }
    }
}

/// Build the resolved `AppPolicy` for an attach-route principal — a
/// `[[surface]]` or a `[[remote]]` — from its authored [`AttachGrant`] set and
/// its four channel-matcher ACL lists and its MQTT subscribe list.
///
/// One function for both, because there is one vocabulary for both: a browser
/// page and a native daemon differ in how they authenticate and in what they
/// are deployed beside, not in which transport rights a wire can carry.
///
/// This mirrors `build_wasm_policy` in placement and panic style but differs in
/// two deliberate ways:
///
/// - **Explicit grants, not derived.** `build_wasm_policy` derives
///   `MessagingSubscribe` from `subscribe_acl` presence because no
///   `ComponentGrant` token maps to it. The attach vocabulary names all four
///   transport rights directly (`Subscribe → MessagingSubscribe`,
///   `Publish → MessagingPublish`, `EphemeralSubscribe → EphemeralSubscribe`,
///   `EphemeralPublish → EphemeralPublish`), so there is no missing-token gap
///   to paper over: a right is held iff its grant is authored, and
///   deny-by-default reads straight off the config.
/// - **Four ACL classes.** An attacher may hold durable *and* ephemeral
///   subscribe/publish ACLs, so all four lists (`subscribe`/`publish` →
///   `brenn_subscribe`/`brenn_publish`; `ephemeral_subscribe`/`ephemeral_publish`
///   → the matching `AclSet` fields) resolve here, each via `resolve_channel`.
///
/// Whether grant/ACL inconsistency is refused is the caller's to decide, and
/// the two callers decide differently: a surface's is not a boot panic (it
/// matches LLM-app behavior, where the two-factor check simply denies, and the
/// checks that matter are binding coverage in surface boot-resolution), while a
/// remote's is refused in `messaging::remote::resolve_remotes`. This function is
/// the lowering, and the policy shape alone cannot say which direction an
/// operator meant to authorize.
///
/// # Panics
///
/// Panics (operator-authored config — fail-fast) on:
/// - a duplicate [`AttachGrant`] in the supplied iterator (each grant at most
///   once; mirrors `build_wasm_policy`, and this is a `pub` API an out-of-tree
///   caller could feed a non-deduplicated iterator),
/// - any of the four channel ACL lists containing a matcher with an empty
///   exact value, an empty prefix, or a non-segment-boundary prefix (same
///   `resolve_channel` validation as every other channel ACL),
/// - an `mqtt_subscribe` matcher with an invalid client slug or a malformed
///   topic filter (the validation `build_wasm_policy` applies; that the client
///   is declared is boot's to assert).
///
/// `owner` names the principal and prefixes every panic; it is rendered here, so
/// the one spelling lives with the panics that use it.
pub fn build_attach_policy(
    owner: AttachOwner<'_>,
    grants: impl IntoIterator<Item = crate::messaging::AttachGrant>,
    acls: crate::access::raw::AttachAclsRaw<'_>,
) -> AppPolicy {
    let crate::access::raw::AttachAclsRaw {
        subscribe: subscribe_acl,
        publish: publish_acl,
        ephemeral_subscribe: ephemeral_subscribe_acl,
        ephemeral_publish: ephemeral_publish_acl,
        mqtt_subscribe: mqtt_subscribe_acl,
    } = acls;
    let owner = owner.to_string();
    let owner = owner.as_str();

    let mut grant_set = GrantSet::default();
    for grant in grants {
        let cap = grant.app_capability();
        // Fail-fast on a duplicate grant, mirroring `build_wasm_policy`. The
        // grant→capability map is injective, so a resolved (deduplicated) grant
        // set never trips this on the in-tree path; it exists because this is a
        // `pub` `brenn-lib` API taking `impl IntoIterator` — an out-of-tree
        // caller could pass a non-deduplicated iterator, and silent absorption
        // would violate the project's fail-fast posture.
        let newly_inserted = grant_set.insert(cap);
        assert!(
            newly_inserted,
            "{owner}: duplicate AttachGrant {grant:?} (maps to {cap:?}) in grants iterator",
        );
    }

    let resolved = AclSet {
        brenn_subscribe: subscribe_acl
            .iter()
            .map(|m| resolve_channel(owner, "subscribe_acl", m))
            .collect(),
        brenn_publish: publish_acl
            .iter()
            .map(|m| resolve_brenn_publish(owner, "publish_acl", m))
            .collect(),
        ephemeral_subscribe: ephemeral_subscribe_acl
            .iter()
            .map(|m| resolve_channel(owner, "ephemeral_subscribe_acl", m))
            .collect(),
        ephemeral_publish: ephemeral_publish_acl
            .iter()
            .map(|m| resolve_channel(owner, "ephemeral_publish_acl", m))
            .collect(),
        mqtt_subscribe: resolve_mqtt(owner, "mqtt_subscribe_acl", mqtt_subscribe_acl),
        // An attach-route principal publishes to no broker by an ACL and
        // receives from no webhook endpoint.
        ..AclSet::default()
    };

    AppPolicy {
        grants: grant_set,
        acls: resolved,
        tool_grants: Default::default(),
    }
}

/// One MQTT list resolved into the same `(client, topic_filter)` `MqttMatcher`
/// the LLM side resolves into: the client slug charset-validated, the filter
/// validated; `list` names the list in diagnostics. The configured-client
/// cross-check is a boot validation where the resolved client set is in scope.
fn resolve_mqtt(owner: &str, list: &str, raw: &[MqttMatcherRaw]) -> Vec<MqttMatcher> {
    raw.iter()
        .map(|m| {
            assert!(
                crate::mqtt::config::is_valid_client_slug(&m.client),
                "{owner}: {list} matcher has invalid client slug {:?}",
                m.client,
            );
            MqttMatcher {
                client: m.client.clone(),
                topic_filter: validated_topic_filter(owner, list, &m.topic_filter),
            }
        })
        .collect()
}

/// Validate an MQTT matcher's client slug: correct charset **and** names a
/// configured MQTT client. Panics (operator-config, fail-fast) on either failure.
/// `list` names the ACL list for the diagnostic message.
fn validate_mqtt_client(
    app_slug: &str,
    list: &str,
    client: &str,
    mqtt_clients: &IndexMap<String, MqttClientIdentity>,
) {
    assert!(
        crate::mqtt::config::is_valid_client_slug(client),
        "app {app_slug:?}: {list} matcher has invalid client slug {client:?}",
    );
    assert!(
        mqtt_clients.contains_key(client),
        "app {app_slug:?}: {list} matcher names unconfigured MQTT client {client:?} \
         (no matching [[mqtt_client]])",
    );
}

/// [`resolve_channel`] for a `brenn:` publish list, which may also not reach
/// into the egress namespace: only the host's admission writes a channel there
/// (`AppPolicy::allows_brenn_publish`), so such a matcher could never match and
/// is a configuration error rather than a silent no-op. A subscribe list may
/// name the namespace; reading it is by ACL like any channel.
///
/// Nor into the MQTT connection-state family: the host acts on a client's
/// state channel at boot, so no configuration may grant a write there. A
/// prefix matcher must end at `.` or `/` and the family prefix has no earlier
/// boundary, so the only matchers that cover the family start with it.
fn resolve_brenn_publish(owner: &str, list: &str, raw: &ChannelMatcherRaw) -> ChannelMatcher {
    let (kind, value) = match raw {
        ChannelMatcherRaw::Exact(s) => ("exact", s),
        ChannelMatcherRaw::Prefix(p) => ("prefix", p),
    };
    assert!(
        !crate::messaging::in_the_egress_namespace(value),
        "{owner}: {list} {kind} matcher {value:?} reaches into the reserved `egress/` \
         namespace — a channel there holds messages bound off the bus and only the host's \
         admission writes it; publish to an MQTT topic through its `mqtt:` address",
    );
    assert!(
        !crate::messaging::is_mqtt_connection_prefix(value),
        "{owner}: {list} {kind} matcher {value:?} reaches into the MQTT connection-state \
         family — only the host writes a client's connection state, and no configuration \
         may grant a publish there",
    );
    resolve_channel(owner, list, raw)
}

/// Convert a raw `brenn:` channel matcher into its resolved form, validating the
/// matcher string. `list` names the ACL list for the diagnostic message.
///
/// Panics (operator-config, fail-fast) on:
/// - an empty exact value (matches only the empty channel — never useful),
/// - an empty prefix (a universal match — silent over-grant on the
///   attacker-influenceable subscribe path),
/// - a prefix that does not end at a segment boundary (`/` or `.`) — a bare
///   byte-prefix like `"alert"` would match `"alerts"`, over-granting beyond the
///   intended `alert/…`/`alert.…` namespace.
///
/// The `owner` argument is a pre-formatted participant label such as
/// `app "home"`, `wasm consumer "filter"`, or `surface "deskbar"`. The fail-fast
/// diagnostic embeds it so the panic points the operator at the exact config
/// block that owns the offending matcher, rather than a hardcoded `app` that
/// would mislead surface and wasm callers.
///
/// Also rejects any matcher reaching into the `auto` namespace, exact or prefix.
/// An auto channel's endpoint set is its ACL — an operator-written matcher
/// reaching into the namespace would silently attach a third party. The
/// sanctioned way to let others in is to give the channel a name.
///
/// And any matcher reaching into the app result-inbox namespace: no policy
/// covers it (`AppPolicy::brenn_acl_covers`), so such a matcher could never
/// match and is a configuration error rather than a silent no-op. A prefix must
/// end at `/` or `.` and the segment holds neither, so the only prefixes that
/// cover the namespace start with it.
fn resolve_channel(owner: &str, list: &str, raw: &ChannelMatcherRaw) -> ChannelMatcher {
    let refuse_app_inbox = |kind: &str, value: &str| {
        assert!(
            !crate::messaging::in_app_tool_results_namespace(value),
            "{owner}: {list} {kind} matcher {value:?} reaches into the reserved \
             `app-tool-results/` namespace — an app's tool-result inbox holds every one of \
             its conversations' results and no policy may reach it; a conversation names a \
             result's attachments only by having been handed the result",
        );
    };
    match raw {
        ChannelMatcherRaw::Exact(s) => {
            assert!(!s.is_empty(), "{owner}: {list} exact matcher is empty",);
            refuse_app_inbox("exact", s);
            assert!(
                !crate::messaging::is_auto_channel_name(s),
                "{owner}: {list} exact matcher {s:?} reaches into the reserved auto \
                 namespace — an auto channel's endpoints are its ACL; to let another \
                 participant in, give the channel a name on its io_port declaration",
            );
            ChannelMatcher::Exact(s.clone())
        }
        ChannelMatcherRaw::Prefix(p) => {
            assert!(
                !p.is_empty(),
                "{owner}: {list} prefix matcher is empty (would match every channel)",
            );
            assert!(
                crate::messaging::ends_at_matcher_boundary(p),
                "{owner}: {list} prefix matcher {p:?} must end at a segment boundary ({}) so \
                 it cannot over-match a sibling namespace",
                crate::messaging::matcher_boundary_list(),
            );
            refuse_app_inbox("prefix", p);
            assert!(
                !crate::messaging::is_auto_channel_name(p),
                "{owner}: {list} prefix matcher {p:?} reaches into the reserved auto \
                 namespace — an auto channel's endpoints are its ACL; to let another \
                 participant in, give the channel a name on its io_port declaration",
            );
            ChannelMatcher::Prefix(p.clone())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::raw::{AttachAclsRaw, MqttMatcherRaw, WasmAclsRaw, WebhookMatcherRaw};

    /// A minimal client identity for the given slug, for the matcher-client
    /// cross-check (only the map key matters).
    fn test_client(slug: &str) -> MqttClientIdentity {
        crate::mqtt::test_support::test_client_config(slug).identity
    }

    /// A client identity map containing the given slugs.
    fn clients(slugs: &[&str]) -> IndexMap<String, MqttClientIdentity> {
        slugs
            .iter()
            .map(|s| (s.to_string(), test_client(s)))
            .collect()
    }

    #[test]
    fn builds_grants_and_every_matcher_kind() {
        let grants = vec![
            AppCapability::DynamicSubscribe,
            AppCapability::MqttSubscribe,
            AppCapability::MessagingSubscribe,
            AppCapability::Webhook,
        ];
        let acl = AppAclRaw {
            mqtt_subscribe: vec![MqttMatcherRaw {
                client: "home".to_string(),
                topic_filter: "sensors/+/temp".to_string(),
            }],
            mqtt_publish: vec![MqttMatcherRaw {
                client: "office".to_string(),
                topic_filter: "lights/+/set".to_string(),
            }],
            brenn_subscribe: vec![
                ChannelMatcherRaw::Prefix("alerts.".to_string()),
                ChannelMatcherRaw::Exact("status.ready".to_string()),
            ],
            brenn_publish: vec![ChannelMatcherRaw::Exact("outbox".to_string())],
            ephemeral_publish: vec![ChannelMatcherRaw::Exact("protobar-demo".to_string())],
            ephemeral_subscribe: vec![ChannelMatcherRaw::Prefix("chatter.".to_string())],
            local_publish: vec![],
            webhook: vec![WebhookMatcherRaw {
                endpoint: "github".to_string(),
            }],
        };

        let policy = build_app_policy("home", &grants, &acl, &clients(&["home", "office"]));

        // Grants round-trip.
        assert!(policy.has_grant(AppCapability::DynamicSubscribe));
        assert!(policy.has_grant(AppCapability::MqttSubscribe));
        assert!(policy.has_grant(AppCapability::MessagingSubscribe));
        assert!(policy.has_grant(AppCapability::Webhook));
        assert!(!policy.has_grant(AppCapability::MqttPublish));

        // Matchers convert to their resolved forms.
        assert_eq!(
            policy.acls.mqtt_subscribe,
            vec![MqttMatcher {
                client: "home".to_string(),
                topic_filter: "sensors/+/temp".to_string(),
            }]
        );
        assert_eq!(
            policy.acls.mqtt_publish,
            vec![MqttMatcher {
                client: "office".to_string(),
                topic_filter: "lights/+/set".to_string(),
            }]
        );
        assert_eq!(
            policy.acls.brenn_subscribe,
            vec![
                ChannelMatcher::Prefix("alerts.".to_string()),
                ChannelMatcher::Exact("status.ready".to_string()),
            ]
        );
        assert_eq!(
            policy.acls.brenn_publish,
            vec![ChannelMatcher::Exact("outbox".to_string())]
        );
        assert_eq!(
            policy.acls.ephemeral_subscribe,
            vec![ChannelMatcher::Prefix("chatter.".to_string())]
        );
        assert_eq!(
            policy.acls.webhook,
            vec![WebhookMatcher {
                endpoint: "github".to_string(),
            }]
        );

        // End-to-end: the built policy makes the right ALLOW decisions.
        assert!(policy.allows_mqtt_dynamic_subscribe("home", "sensors/kitchen/temp"));
        assert!(policy.allows_brenn_dynamic_subscribe("alerts.high"));
        assert!(policy.allows_webhook_dynamic_subscribe("github"));
        // The ephemeral matcher resolved, but the transport grant is absent, so
        // the ephemeral dynamic-subscribe decision still denies.
        assert!(!policy.allows_ephemeral_dynamic_subscribe("chatter.room"));

        // ...and the right DENY decisions, so a regression that flips a decision
        // to always-allow (or ignores the client/filter scope) is caught at the
        // resolution-round-trip level, not only in the isolated model tests.
        // Wrong client (matcher is for `home`).
        assert!(!policy.allows_mqtt_dynamic_subscribe("other", "sensors/kitchen/temp"));
        // Requested filter broader than the allowed `sensors/+/temp`.
        assert!(!policy.allows_mqtt_dynamic_subscribe("home", "sensors/#"));
        // Brenn channel matching neither the `alerts.` prefix nor the exact entry.
        assert!(!policy.allows_brenn_dynamic_subscribe("noalerts.x"));
        // Webhook endpoint with no matcher.
        assert!(!policy.allows_webhook_dynamic_subscribe("gitlab"));
    }

    #[test]
    fn empty_grants_and_acl_yields_default_deny() {
        let policy = build_app_policy("home", &[], &AppAclRaw::default(), &clients(&["home"]));
        assert!(!policy.has_grant(AppCapability::DynamicSubscribe));
        assert!(policy.acls.mqtt_subscribe.is_empty());
        assert!(policy.acls.brenn_subscribe.is_empty());
        // Deny-by-default holds for every transport, not just MQTT.
        assert!(!policy.allows_mqtt_dynamic_subscribe("home", "sensors/temp"));
        assert!(!policy.allows_brenn_dynamic_subscribe("anything"));
        assert!(!policy.allows_webhook_dynamic_subscribe("anything"));
    }

    #[test]
    #[should_panic(expected = "duplicate grant")]
    fn duplicate_grant_panics() {
        let grants = vec![
            AppCapability::DynamicSubscribe,
            AppCapability::DynamicSubscribe,
        ];
        build_app_policy("home", &grants, &AppAclRaw::default(), &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "not authorable on an LLM app")]
    fn wasm_host_grant_token_in_llm_grants_panics() {
        // A WASM-host capability token deserializes from an LLM `grants` list (the
        // whole `AppCapability` enum derives Deserialize), but it is not part of
        // the LLM-authorable vocabulary — resolution must reject it.
        let grants = vec![AppCapability::WasmStore];
        build_app_policy("home", &grants, &AppAclRaw::default(), &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "not authorable on an LLM app")]
    fn integration_grant_token_in_llm_grants_panics() {
        // The reserved `Integration` placeholder likewise has no LLM-app
        // enforcement and must be rejected at the resolution boundary.
        let grants = vec![AppCapability::Integration];
        build_app_policy("home", &grants, &AppAclRaw::default(), &clients(&[]));
    }

    #[test]
    fn ephemeral_subscribe_grant_token_in_llm_grants_is_authorable() {
        // An LLM app may hold a subscription on an `ephemeral:` channel and read
        // its retained window, so the grant has an enforcement point and resolves
        // like any other. Paired with its matcher list, it authorizes access.
        let grants = vec![AppCapability::EphemeralSubscribe];
        let acl = AppAclRaw {
            ephemeral_subscribe: vec![ChannelMatcherRaw::Exact("chatter".to_string())],
            ..Default::default()
        };
        let policy = build_app_policy("home", &grants, &acl, &clients(&[]));
        assert!(policy.has_grant(AppCapability::EphemeralSubscribe));
        assert!(policy.allows_ephemeral_delivery("chatter"));
        assert!(policy.allows_channel_access("ephemeral:chatter"));
        assert!(!policy.allows_channel_access("ephemeral:other"));
    }

    #[test]
    #[should_panic(expected = "not authorable on an LLM app")]
    fn surface_alert_grant_token_in_llm_grants_panics() {
        // `SurfaceAlert` deserializes from an LLM `grants` list (whole enum derives
        // Deserialize) but is an attach-route capability authored as `AttachGrant`
        // on a `[[surface]]` or `[[remote]]`; it has no LLM-app enforcement point
        // and must be rejected at the resolution boundary.
        let grants = vec![AppCapability::SurfaceAlert];
        build_app_policy("home", &grants, &AppAclRaw::default(), &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "not authorable on an LLM app")]
    fn mint_impetus_grant_token_in_llm_grants_panics() {
        // `mint_impetus` deserializes from an LLM `grants` list but nothing an
        // LLM can reach sets the envelope field, so the grant would be dead
        // config surface. Rejected at the resolution boundary.
        let grants = vec![AppCapability::MintImpetus];
        build_app_policy("home", &grants, &AppAclRaw::default(), &clients(&[]));
    }

    #[test]
    fn ephemeral_publish_grant_token_in_llm_grants_is_authorable() {
        // `ephemeral_publish` IS authorable on an LLM app (a demo publisher
        // depends on it): resolution must accept it without panicking.
        // The `ephemeral_publish` ACL *matcher* list resolves separately; the grant
        // alone (no matchers) simply denies by default — accepted here.
        let grants = vec![AppCapability::EphemeralPublish];
        let policy = build_app_policy("home", &grants, &AppAclRaw::default(), &clients(&[]));
        assert!(policy.has_grant(AppCapability::EphemeralPublish));
    }

    #[test]
    #[should_panic(expected = "invalid client slug")]
    fn invalid_mqtt_subscribe_client_slug_panics() {
        let acl = AppAclRaw {
            mqtt_subscribe: vec![MqttMatcherRaw {
                // Spaces are not in the valid slug charset.
                client: "not a slug".to_string(),
                topic_filter: "sensors/#".to_string(),
            }],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "unconfigured MQTT client")]
    fn mqtt_subscribe_matcher_names_unconfigured_client_panics() {
        // Syntactically valid slug, but no matching [[mqtt_client]]: a silent
        // never-match (deny where the operator intended allow) at runtime, so
        // reject at resolution.
        let acl = AppAclRaw {
            mqtt_subscribe: vec![MqttMatcherRaw {
                client: "nonexistent".to_string(),
                topic_filter: "sensors/#".to_string(),
            }],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&["home"]));
    }

    #[test]
    #[should_panic(expected = "invalid topic filter")]
    fn malformed_mqtt_subscribe_filter_panics() {
        let acl = AppAclRaw {
            mqtt_subscribe: vec![MqttMatcherRaw {
                client: "home".to_string(),
                // `#` must be terminal — this is malformed.
                topic_filter: "sensors/#/extra".to_string(),
            }],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&["home"]));
    }

    #[test]
    #[should_panic(expected = "invalid client slug")]
    fn invalid_mqtt_publish_client_slug_panics() {
        let acl = AppAclRaw {
            mqtt_publish: vec![MqttMatcherRaw {
                client: "bad slug".to_string(),
                topic_filter: "#".to_string(),
            }],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "unconfigured MQTT client")]
    fn mqtt_publish_matcher_names_unconfigured_client_panics() {
        let acl = AppAclRaw {
            mqtt_publish: vec![MqttMatcherRaw {
                client: "nonexistent".to_string(),
                topic_filter: "#".to_string(),
            }],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&["home"]));
    }

    #[test]
    #[should_panic(expected = "prefix matcher is empty")]
    fn empty_brenn_prefix_panics() {
        // An empty prefix is a universal match (every channel `starts_with ""`):
        // a silent over-grant on the attacker-influenceable subscribe path.
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Prefix(String::new())],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "must end at a segment boundary")]
    fn non_boundary_brenn_prefix_panics() {
        // `Prefix("alert")` byte-matches `"alerts"` — over-grants beyond the
        // intended `alert.`/`alert/` namespace. Require a trailing separator.
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Prefix("alert".to_string())],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    fn boundary_brenn_prefix_resolves() {
        // A prefix ending at a `/` or `.` boundary is accepted on both lists.
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Prefix("alerts.".to_string())],
            brenn_publish: vec![ChannelMatcherRaw::Prefix("outbox/".to_string())],
            ..AppAclRaw::default()
        };
        let policy = build_app_policy("home", &[], &acl, &clients(&[]));
        assert_eq!(
            policy.acls.brenn_subscribe,
            vec![ChannelMatcher::Prefix("alerts.".to_string())]
        );
        assert_eq!(
            policy.acls.brenn_publish,
            vec![ChannelMatcher::Prefix("outbox/".to_string())]
        );
    }

    #[test]
    #[should_panic(expected = "exact matcher is empty")]
    fn empty_brenn_exact_panics() {
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Exact(String::new())],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "reaches into the reserved auto namespace")]
    fn auto_namespace_exact_matcher_panics() {
        // Auto cids are deterministic, so a hand-computed `auto.<cid>` would
        // otherwise attach a third party to a channel whose endpoint set is its
        // whole ACL.
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Exact(
                "auto.9c1f4a4e-6d38-4a2e-9f1a-2f7c0d5b8e31".to_string(),
            )],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "reaches into the reserved auto namespace")]
    fn auto_namespace_prefix_matcher_panics() {
        // The boundary-ending prefix that would sweep the whole namespace.
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Prefix("auto.".to_string())],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "reaches into the reserved `app-tool-results/` namespace")]
    fn app_tool_results_exact_matcher_panics_for_an_app() {
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Exact(
                "app-tool-results/home".to_string(),
            )],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "reaches into the reserved `app-tool-results/` namespace")]
    fn app_tool_results_prefix_matcher_panics_for_an_app() {
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Prefix("app-tool-results/".to_string())],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "wasm consumer \"watcher\": subscribe_acl prefix matcher \
                               \"app-tool-results/\" reaches into the reserved")]
    fn app_tool_results_prefix_matcher_panics_for_a_wasm_consumer() {
        let acl = [ChannelMatcherRaw::Prefix("app-tool-results/".to_string())];
        build_wasm_policy(
            "watcher",
            [],
            WasmAclsRaw {
                subscribe: &acl,
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(expected = "reaches into the reserved `app-tool-results/` namespace")]
    fn app_tool_results_exact_matcher_panics_for_a_surface() {
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::Subscribe],
            AttachAclsRaw {
                subscribe: &[ChannelMatcherRaw::Exact(
                    "app-tool-results/home".to_string(),
                )],
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(
        expected = "app \"home\": brenn_publish exact matcher \"egress/mqtt\" \
                               reaches into the reserved `egress/` namespace"
    )]
    fn egress_exact_publish_matcher_panics_for_an_app() {
        let acl = AppAclRaw {
            brenn_publish: vec![ChannelMatcherRaw::Exact("egress/mqtt".to_string())],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(
        expected = "wasm consumer \"etl\": publish_acl prefix matcher \"egress/\" \
                               reaches into the reserved `egress/` namespace"
    )]
    fn egress_prefix_publish_matcher_panics_for_a_wasm_consumer() {
        let acl = [ChannelMatcherRaw::Prefix("egress/".to_string())];
        build_wasm_policy(
            "etl",
            [],
            WasmAclsRaw {
                publish: &acl,
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(
        expected = "publish_acl exact matcher \"egress/mqtt\" reaches into the \
                               reserved `egress/` namespace"
    )]
    fn egress_publish_matcher_panics_for_a_surface() {
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::Publish],
            AttachAclsRaw {
                publish: &[ChannelMatcherRaw::Exact("egress/mqtt".to_string())],
                ..Default::default()
            },
        );
    }

    /// No publish list reaches the connection-state family, exact or prefix,
    /// for any owner kind.
    #[test]
    fn mqtt_connection_publish_matchers_panic_for_every_owner() {
        let refusal = |f: &mut dyn FnMut()| -> String {
            let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
                .expect_err("a publish matcher into the family is refused");
            *refused
                .downcast::<String>()
                .expect("the refusal is a formatted message")
        };
        for raw in [
            ChannelMatcherRaw::Exact("mqtt-connection.home".to_string()),
            ChannelMatcherRaw::Prefix("mqtt-connection.".to_string()),
            ChannelMatcherRaw::Prefix("mqtt-connection.home.".to_string()),
        ] {
            let acl = AppAclRaw {
                brenn_publish: vec![raw.clone()],
                ..AppAclRaw::default()
            };
            let wasm_acl = [raw.clone()];
            let attach_acl = [raw.clone()];
            let messages = [
                refusal(&mut || {
                    build_app_policy("home", &[], &acl, &clients(&[]));
                }),
                refusal(&mut || {
                    build_wasm_policy(
                        "etl",
                        [],
                        WasmAclsRaw {
                            publish: &wasm_acl,
                            ..Default::default()
                        },
                    );
                }),
                refusal(&mut || {
                    build_attach_policy(
                        AttachOwner::Surface("deskbar"),
                        [AttachGrant::Publish],
                        AttachAclsRaw {
                            publish: &attach_acl,
                            ..Default::default()
                        },
                    );
                }),
            ];
            for message in messages {
                assert!(
                    message.contains("reaches into the MQTT connection-state family"),
                    "{raw:?}: {message}"
                );
            }
        }
    }

    #[test]
    fn mqtt_connection_subscribe_matchers_resolve() {
        // Reading a client's state is by ordinary ACL.
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Exact("mqtt-connection.home".to_string())],
            ..AppAclRaw::default()
        };
        let policy = build_app_policy(
            "home",
            &[AppCapability::MessagingSubscribe],
            &acl,
            &clients(&[]),
        );
        assert!(policy.allows_brenn_delivery("mqtt-connection.home"));
        assert!(!policy.allows_brenn_delivery("mqtt-connection.away"));
    }

    #[test]
    fn egress_subscribe_matchers_resolve() {
        // Reading the outbound channel is by ACL like any channel.
        let acl = AppAclRaw {
            brenn_subscribe: vec![
                ChannelMatcherRaw::Exact("egress/mqtt".to_string()),
                ChannelMatcherRaw::Prefix("egress/".to_string()),
            ],
            ..AppAclRaw::default()
        };
        let policy = build_app_policy(
            "home",
            &[AppCapability::MessagingSubscribe],
            &acl,
            &clients(&[]),
        );
        assert!(policy.allows_brenn_delivery("egress/mqtt"));
    }

    #[test]
    fn tool_results_matchers_still_resolve() {
        // The component inbox namespace keeps its authored reach.
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Prefix("tool-results/".to_string())],
            ..AppAclRaw::default()
        };
        let policy = build_app_policy("home", &[], &acl, &clients(&[]));
        assert_eq!(
            policy.acls.brenn_subscribe,
            vec![ChannelMatcher::Prefix("tool-results/".to_string())]
        );
    }

    #[test]
    fn auto_namespace_sibling_matchers_resolve() {
        // The reservation is segment-bounded: names that merely share the prefix
        // are ordinary channels.
        let acl = AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Exact("autobahn".to_string())],
            brenn_publish: vec![ChannelMatcherRaw::Prefix("autopilot.".to_string())],
            ..AppAclRaw::default()
        };
        let policy = build_app_policy("home", &[], &acl, &clients(&[]));
        assert_eq!(
            policy.acls.brenn_subscribe,
            vec![ChannelMatcher::Exact("autobahn".to_string())]
        );
        assert_eq!(
            policy.acls.brenn_publish,
            vec![ChannelMatcher::Prefix("autopilot.".to_string())]
        );
    }

    #[test]
    fn ephemeral_publish_acl_resolves_and_authorizes() {
        // The LLM-authorable `ephemeral_publish` ACL list resolves through the same
        // `resolve_channel` path as `brenn_publish`, into `AclSet.ephemeral_publish`
        // with bare-name matcher values. Grant + covering matcher
        // authorize; deny-by-default holds for an unlisted channel.
        let grants = vec![AppCapability::EphemeralPublish];
        let acl = AppAclRaw {
            ephemeral_publish: vec![
                ChannelMatcherRaw::Exact("protobar-demo".to_string()),
                ChannelMatcherRaw::Prefix("bar.".to_string()),
            ],
            ..AppAclRaw::default()
        };
        let policy = build_app_policy("home", &grants, &acl, &clients(&[]));
        assert_eq!(
            policy.acls.ephemeral_publish,
            vec![
                ChannelMatcher::Exact("protobar-demo".to_string()),
                ChannelMatcher::Prefix("bar.".to_string()),
            ]
        );
        // The `ephemeral_subscribe` list stays empty (no raw field).
        assert!(policy.acls.ephemeral_subscribe.is_empty());
        // Grant + covering matcher ⇒ ALLOW; bare-name values match against the
        // scheme-stripped channel.
        assert!(policy.allows_ephemeral_publish("protobar-demo"));
        assert!(policy.allows_ephemeral_publish("bar.high"));
        // Unlisted channel ⇒ deny-by-default.
        assert!(!policy.allows_ephemeral_publish("other"));
    }

    #[test]
    fn local_publish_acl_resolves_and_authorizes() {
        let grants = vec![AppCapability::LocalPublish];
        let acl = AppAclRaw {
            local_publish: vec![
                ChannelMatcherRaw::Exact("tick".to_string()),
                ChannelMatcherRaw::Prefix("timer.".to_string()),
            ],
            ..AppAclRaw::default()
        };
        let policy = build_app_policy("home", &grants, &acl, &clients(&[]));
        assert_eq!(
            policy.acls.local_publish,
            vec![
                ChannelMatcher::Exact("tick".to_string()),
                ChannelMatcher::Prefix("timer.".to_string()),
            ]
        );
        assert!(policy.allows_local_publish("tick"));
        assert!(policy.allows_local_publish("timer.fire"));
        assert!(!policy.allows_local_publish("other"));
    }

    #[test]
    fn wasm_local_publish_acl_derives_grant_and_resolves() {
        let local_acl = [ChannelMatcherRaw::Exact("tick".to_string())];
        let policy = build_wasm_policy(
            "ticker",
            [ComponentGrant::Ports],
            WasmAclsRaw {
                local_publish: &local_acl,
                ..Default::default()
            },
        );
        assert!(policy.has_grant(AppCapability::LocalPublish));
        assert!(policy.allows_local_publish("tick"));
        assert!(!policy.allows_local_publish("other"));
    }

    #[test]
    fn wasm_ephemeral_subscribe_acl_derives_grant_and_resolves() {
        let eph_acl = [ChannelMatcherRaw::Exact("sensors".to_string())];
        let policy = build_wasm_policy(
            "watcher",
            [],
            WasmAclsRaw {
                ephemeral_subscribe: &eph_acl,
                ..Default::default()
            },
        );
        assert!(policy.has_grant(AppCapability::EphemeralSubscribe));
        assert!(policy.allows_ephemeral_delivery("sensors"));
        assert!(!policy.allows_ephemeral_delivery("other"));
    }

    #[test]
    fn wasm_empty_ephemeral_subscribe_acl_holds_no_grant() {
        let policy = build_wasm_policy("watcher", [], WasmAclsRaw::default());
        assert!(!policy.has_grant(AppCapability::EphemeralSubscribe));
        assert!(policy.acls.ephemeral_subscribe.is_empty());
        assert!(!policy.allows_ephemeral_delivery("sensors"));
    }

    #[test]
    fn wasm_local_subscribe_acl_derives_grant_and_resolves() {
        let loc_acl = [ChannelMatcherRaw::Exact("tick".to_string())];
        let policy = build_wasm_policy(
            "ticker",
            [],
            WasmAclsRaw {
                local_subscribe: &loc_acl,
                ..Default::default()
            },
        );
        assert!(policy.has_grant(AppCapability::LocalSubscribe));
        assert!(policy.allows_local_delivery("tick"));
        assert!(!policy.allows_local_delivery("other"));
        assert!(policy.allows_channel_access("local:tick"));
        assert!(!policy.allows_channel_access("local:other"));
    }

    #[test]
    fn wasm_empty_local_subscribe_acl_holds_no_grant() {
        let policy = build_wasm_policy("watcher", [], WasmAclsRaw::default());
        assert!(!policy.has_grant(AppCapability::LocalSubscribe));
        assert!(policy.acls.local_subscribe.is_empty());
        assert!(!policy.allows_local_delivery("tick"));
        assert!(!policy.allows_channel_access("local:tick"));
    }

    #[test]
    #[should_panic(expected = "not authorable on an LLM app")]
    fn local_subscribe_grant_token_in_llm_grants_panics() {
        let grants = vec![AppCapability::LocalSubscribe];
        build_app_policy("home", &grants, &AppAclRaw::default(), &clients(&[]));
    }

    #[test]
    fn ephemeral_publish_grant_without_matchers_denies_by_default() {
        // Grant held, empty matcher list ⇒ every channel denied (`.any` over empty
        // = false). An `ephemeral_publish` grant with no matchers is deny-by-default,
        // deliberately not a boot panic (grant/ACL inconsistency is denied, not
        // rejected — the two-factor policy check handles it at delivery/publish time).
        let grants = vec![AppCapability::EphemeralPublish];
        let policy = build_app_policy("home", &grants, &AppAclRaw::default(), &clients(&[]));
        assert!(policy.has_grant(AppCapability::EphemeralPublish));
        assert!(policy.acls.ephemeral_publish.is_empty());
        assert!(!policy.allows_ephemeral_publish("protobar-demo"));
    }

    #[test]
    #[should_panic(expected = "must end at a segment boundary")]
    fn non_boundary_ephemeral_publish_prefix_panics() {
        // The same channel-matcher validation `resolve_channel` applies to the
        // brenn lists applies to `ephemeral_publish`: a non-boundary
        // prefix over-matches a sibling namespace and must panic.
        let acl = AppAclRaw {
            ephemeral_publish: vec![ChannelMatcherRaw::Prefix("bar".to_string())],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "exact matcher is empty")]
    fn empty_ephemeral_publish_exact_panics() {
        let acl = AppAclRaw {
            ephemeral_publish: vec![ChannelMatcherRaw::Exact(String::new())],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    #[test]
    #[should_panic(expected = "empty endpoint slug")]
    fn empty_webhook_endpoint_panics() {
        let acl = AppAclRaw {
            webhook: vec![WebhookMatcherRaw {
                endpoint: String::new(),
            }],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&[]));
    }

    // --- WASM policy build ---

    use crate::messaging::ComponentGrant;

    #[test]
    fn wasm_grants_map_to_unified_capabilities() {
        // Every ComponentGrant maps to one unified AppCapability; a grant not in
        // the set is denied (deny-by-default).
        let policy = build_wasm_policy(
            "proc",
            [
                ComponentGrant::Ports,
                ComponentGrant::Store,
                ComponentGrant::Log,
                ComponentGrant::Alert,
                ComponentGrant::Config,
                ComponentGrant::Mqtt,
            ],
            WasmAclsRaw::default(),
        );
        assert!(policy.has_grant(AppCapability::MessagingPublish)); // Ports
        assert!(policy.has_grant(AppCapability::WasmStore));
        assert!(policy.has_grant(AppCapability::WasmLog));
        assert!(policy.has_grant(AppCapability::WasmAlert));
        assert!(policy.has_grant(AppCapability::WasmConfig));
        assert!(policy.has_grant(AppCapability::MqttPublish)); // Mqtt
        // An ungranted capability is denied.
        assert!(!policy.has_grant(AppCapability::MessagingSubscribe));
        assert!(!policy.has_grant(AppCapability::DynamicSubscribe));
    }

    #[test]
    fn wasm_tools_calls_provides_blobs_and_mqtt_port_insert_no_capability() {
        // All five are legal on a top-level consumer and name no capability;
        // the policy carries none of them and the build does not refuse them.
        let policy = build_wasm_policy(
            "proc",
            [
                ComponentGrant::Tools,
                ComponentGrant::Calls,
                ComponentGrant::Provides,
                ComponentGrant::Blobs,
                ComponentGrant::MqttPort,
            ],
            WasmAclsRaw::default(),
        );
        for cap in AppCapability::ALL {
            assert!(!policy.has_grant(cap), "{cap:?} granted from no word");
        }
    }

    #[test]
    #[should_panic(expected = "granted `dom`, which is a page capability")]
    fn wasm_page_capability_is_refused() {
        build_wasm_policy("proc", [ComponentGrant::Dom], WasmAclsRaw::default());
    }

    #[test]
    fn wasm_subset_of_grants_only_sets_those() {
        // A partial grant set maps only the granted variants.
        let policy = build_wasm_policy("proc", [ComponentGrant::Log], WasmAclsRaw::default());
        assert!(policy.has_grant(AppCapability::WasmLog));
        assert!(!policy.has_grant(AppCapability::MessagingPublish));
        assert!(!policy.has_grant(AppCapability::WasmStore));
        assert!(!policy.has_grant(AppCapability::WasmAlert));
        assert!(!policy.has_grant(AppCapability::WasmConfig));
    }

    #[test]
    fn wasm_channel_acls_resolve_to_brenn_lists() {
        // subscribe_acl/publish_acl land on brenn_subscribe/brenn_publish; with no
        // mqtt_subscribe_acl/webhook_acl authored, those lists stay empty (the
        // separate mqtt_subscribe/webhook derivation is exercised below).
        let subscribe_acl = vec![
            ChannelMatcherRaw::Exact("inbox".to_string()),
            ChannelMatcherRaw::Prefix("alerts.".to_string()),
        ];
        let publish_acl = vec![ChannelMatcherRaw::Exact("outbox".to_string())];
        let policy = build_wasm_policy(
            "proc",
            [ComponentGrant::Ports],
            WasmAclsRaw {
                subscribe: &subscribe_acl,
                publish: &publish_acl,
                ..Default::default()
            },
        );
        assert_eq!(
            policy.acls.brenn_subscribe,
            vec![
                ChannelMatcher::Exact("inbox".to_string()),
                ChannelMatcher::Prefix("alerts.".to_string()),
            ]
        );
        assert_eq!(
            policy.acls.brenn_publish,
            vec![ChannelMatcher::Exact("outbox".to_string())]
        );
        assert!(policy.acls.mqtt_subscribe.is_empty());
        assert!(policy.acls.mqtt_publish.is_empty());
        assert!(policy.acls.webhook.is_empty());
    }

    #[test]
    fn wasm_subscribe_acl_derives_messaging_subscribe_grant_and_passes_delivery() {
        // Production-path regression guard (security-2): a WASM consumer's policy
        // is built ONLY via `build_wasm_policy`. There is no `ComponentGrant` that maps
        // to `MessagingSubscribe`, so before this fix a subscribed consumer could
        // never pass `allows_channel_access` and every `[[wasm_consumer.subscription]]`
        // silently stopped delivering. A non-empty `subscribe_acl` now derives the
        // `MessagingSubscribe` grant, and the delivery gate passes for a covered
        // channel.
        let subscribe_acl = vec![ChannelMatcherRaw::Exact("inbox".to_string())];
        let policy = build_wasm_policy(
            "proc",
            [],
            WasmAclsRaw {
                subscribe: &subscribe_acl,
                ..Default::default()
            },
        );
        assert!(
            policy.has_grant(AppCapability::MessagingSubscribe),
            "non-empty subscribe_acl must derive the MessagingSubscribe grant"
        );
        // The delivery gate (transport grant + covering matcher) now passes for a
        // brenn: channel the matcher covers, and denies one it does not.
        assert!(policy.allows_channel_access("brenn:inbox"));
        assert!(!policy.allows_channel_access("brenn:other"));
    }

    #[test]
    fn wasm_empty_yields_default_deny() {
        let policy = build_wasm_policy("proc", [], WasmAclsRaw::default());
        assert!(!policy.has_grant(AppCapability::MessagingPublish));
        // Empty subscribe_acl ⇒ no derived MessagingSubscribe grant ⇒ no
        // subscription authorization (deny-by-default at delivery, security-2).
        assert!(!policy.has_grant(AppCapability::MessagingSubscribe));
        assert!(!policy.allows_channel_access("brenn:anything"));
        assert!(policy.acls.brenn_subscribe.is_empty());
        assert!(policy.acls.brenn_publish.is_empty());
    }

    #[test]
    #[should_panic(expected = "duplicate ComponentGrant")]
    fn wasm_duplicate_grant_panics() {
        // The in-tree caller passes a deduped BTreeSet, but this `pub` API also
        // accepts a raw iterator; a duplicate must fail fast rather than be
        // silently absorbed (mirrors build_app_policy's duplicate check).
        build_wasm_policy(
            "proc",
            [ComponentGrant::Log, ComponentGrant::Log],
            WasmAclsRaw::default(),
        );
    }

    #[test]
    #[should_panic(expected = "a top-level consumer has no page")]
    fn wasm_page_capability_grant_panics() {
        // Same reasoning as the duplicate check above: the DSL refuses `takeover`
        // on a top-level instance and boot refuses it again, so the in-tree path
        // never reaches this arm — but an out-of-tree caller of this `pub` API
        // must be told which of its words has no meaning here, rather than
        // getting a policy that silently drops one.
        build_wasm_policy("proc", [ComponentGrant::Takeover], WasmAclsRaw::default());
    }

    #[test]
    #[should_panic(expected = "must end at a segment boundary")]
    fn wasm_non_boundary_subscribe_prefix_panics() {
        // The same channel-matcher validation as the LLM side applies to WASM ACLs.
        build_wasm_policy(
            "proc",
            [],
            WasmAclsRaw {
                subscribe: &[ChannelMatcherRaw::Prefix("alert".to_string())],
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(expected = "exact matcher is empty")]
    fn wasm_empty_publish_exact_panics() {
        build_wasm_policy(
            "proc",
            [],
            WasmAclsRaw {
                publish: &[ChannelMatcherRaw::Exact(String::new())],
                ..Default::default()
            },
        );
    }

    #[test]
    fn wasm_mqtt_publish_acl_resolves_to_mqtt_publish_list() {
        // A WASM consumer's `mqtt_publish_acl` resolves into the same
        // `AppPolicy.acls.mqtt_publish` list, with the same `(client,
        // topic_filter)` `MqttMatcher`, that the LLM `[[app.acl.mqtt_publish]]`
        // block does.
        let mqtt_publish_acl = vec![
            MqttMatcherRaw {
                client: "home".to_string(),
                topic_filter: "lights/+/set".to_string(),
            },
            MqttMatcherRaw {
                client: "office".to_string(),
                topic_filter: "#".to_string(),
            },
        ];
        let policy = build_wasm_policy(
            "proc",
            [ComponentGrant::Mqtt],
            WasmAclsRaw {
                mqtt_publish: &mqtt_publish_acl,
                ..Default::default()
            },
        );
        assert_eq!(
            policy.acls.mqtt_publish,
            vec![
                MqttMatcher {
                    client: "home".to_string(),
                    topic_filter: "lights/+/set".to_string(),
                },
                MqttMatcher {
                    client: "office".to_string(),
                    topic_filter: "#".to_string(),
                },
            ]
        );
        // Both MQTT lists hold the same type: a transposition would land the
        // entries in the subscribe list instead.
        assert!(policy.acls.mqtt_subscribe.is_empty());
        // The grant + a matcher whose filter matches the topic authorize it;
        // deny-by-default holds for an unlisted topic or client.
        assert!(policy.allows_mqtt_publish("home", "lights/hall/set"));
        assert!(!policy.allows_mqtt_publish("home", "lights/hall/get"));
        assert!(policy.allows_mqtt_publish("office", "anything/at/all"));
        assert!(!policy.allows_mqtt_publish("garage", "lights/hall/set"));
    }

    #[test]
    #[should_panic(expected = "mqtt_publish_acl matcher has invalid topic filter")]
    fn wasm_mqtt_publish_acl_invalid_topic_filter_panics() {
        build_wasm_policy(
            "proc",
            [ComponentGrant::Mqtt],
            WasmAclsRaw {
                mqtt_publish: &[MqttMatcherRaw {
                    client: "home".to_string(),
                    topic_filter: "lights/#/set".to_string(),
                }],
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(expected = "mqtt_publish matcher has invalid topic filter")]
    fn invalid_mqtt_publish_topic_filter_panics() {
        let acl = AppAclRaw {
            mqtt_publish: vec![MqttMatcherRaw {
                client: "home".to_string(),
                topic_filter: "lights/#/set".to_string(),
            }],
            ..AppAclRaw::default()
        };
        build_app_policy("home", &[], &acl, &clients(&["home"]));
    }

    #[test]
    fn wasm_mqtt_publish_acl_empty_denies_by_default() {
        // Grant held, empty matcher list ⇒ every client denied (`.any` over empty
        // = false), the deny-by-default invariant.
        let policy = build_wasm_policy("proc", [ComponentGrant::Mqtt], WasmAclsRaw::default());
        assert!(policy.has_grant(AppCapability::MqttPublish));
        assert!(policy.acls.mqtt_publish.is_empty());
        assert!(!policy.allows_mqtt_publish("home", "a/b"));
    }

    #[test]
    #[should_panic(expected = "invalid client slug")]
    fn wasm_mqtt_publish_acl_invalid_client_slug_panics() {
        // Charset validation at resolution, mirroring the LLM side's
        // `validate_mqtt_client` charset check.
        build_wasm_policy(
            "proc",
            [ComponentGrant::Mqtt],
            WasmAclsRaw {
                mqtt_publish: &[MqttMatcherRaw {
                    client: "bad:slug".to_string(),
                    topic_filter: "#".to_string(),
                }],
                ..Default::default()
            },
        );
    }

    #[test]
    fn wasm_mqtt_subscribe_acl_derives_grant_resolves_and_gates_delivery() {
        // A non-empty `mqtt_subscribe_acl` derives the `MqttSubscribe` grant (no
        // ComponentGrant maps to it) and resolves into the same `(client, topic_filter)`
        // `MqttMatcher` the LLM side uses. The delivery gate passes for a covered
        // `mqtt:` channel and denies wrong-client / broader-filter requests.
        let mqtt_subscribe_acl = vec![MqttMatcherRaw {
            client: "home".to_string(),
            topic_filter: "sensors/+/temp".to_string(),
        }];
        let policy = build_wasm_policy(
            "proc",
            [],
            WasmAclsRaw {
                mqtt_subscribe: &mqtt_subscribe_acl,
                ..Default::default()
            },
        );
        assert!(
            policy.has_grant(AppCapability::MqttSubscribe),
            "non-empty mqtt_subscribe_acl must derive the MqttSubscribe grant"
        );
        assert_eq!(
            policy.acls.mqtt_subscribe,
            vec![MqttMatcher {
                client: "home".to_string(),
                topic_filter: "sensors/+/temp".to_string(),
            }]
        );
        // Both MQTT lists hold the same type: a transposition would land the
        // entry in the publish list instead.
        assert!(policy.acls.mqtt_publish.is_empty());
        // Covered inbound channel delivers; wrong client / broader filter deny.
        assert!(policy.allows_channel_access("mqtt:home:sensors/kitchen/temp"));
        assert!(!policy.allows_channel_access("mqtt:other:sensors/kitchen/temp"));
        assert!(!policy.allows_channel_access("mqtt:home:sensors/kitchen/humidity"));
    }

    /// An LLM app's two MQTT lists hold the same type, so only the field names
    /// keep them apart: each raw list resolves into its own `AclSet` list.
    #[test]
    fn app_mqtt_lists_resolve_each_into_its_own_list() {
        let acl = AppAclRaw {
            mqtt_subscribe: vec![MqttMatcherRaw {
                client: "home".to_string(),
                topic_filter: "sensors/#".to_string(),
            }],
            mqtt_publish: vec![MqttMatcherRaw {
                client: "home".to_string(),
                topic_filter: "lights/+/set".to_string(),
            }],
            ..AppAclRaw::default()
        };
        let policy = build_app_policy("alice", &[], &acl, &clients(&["home"]));
        assert_eq!(
            policy.acls.mqtt_subscribe,
            vec![MqttMatcher {
                client: "home".to_string(),
                topic_filter: "sensors/#".to_string(),
            }]
        );
        assert_eq!(
            policy.acls.mqtt_publish,
            vec![MqttMatcher {
                client: "home".to_string(),
                topic_filter: "lights/+/set".to_string(),
            }]
        );
    }

    #[test]
    fn wasm_mqtt_subscribe_acl_empty_yields_no_grant_and_default_deny() {
        // Empty list ⇒ no derived grant ⇒ deny-by-default at delivery.
        let policy = build_wasm_policy("proc", [], WasmAclsRaw::default());
        assert!(!policy.has_grant(AppCapability::MqttSubscribe));
        assert!(policy.acls.mqtt_subscribe.is_empty());
        assert!(!policy.allows_channel_access("mqtt:home:sensors/kitchen/temp"));
    }

    #[test]
    #[should_panic(expected = "invalid client slug")]
    fn wasm_mqtt_subscribe_acl_invalid_client_slug_panics() {
        build_wasm_policy(
            "proc",
            [],
            WasmAclsRaw {
                mqtt_subscribe: &[MqttMatcherRaw {
                    client: "bad:slug".to_string(),
                    topic_filter: "sensors/#".to_string(),
                }],
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(expected = "invalid topic filter")]
    fn wasm_mqtt_subscribe_acl_malformed_filter_panics() {
        build_wasm_policy(
            "proc",
            [],
            WasmAclsRaw {
                mqtt_subscribe: &[MqttMatcherRaw {
                    client: "home".to_string(),
                    // `#` must be terminal — malformed.
                    topic_filter: "sensors/#/extra".to_string(),
                }],
                ..Default::default()
            },
        );
    }

    #[test]
    fn wasm_webhook_acl_derives_grant_resolves_and_gates_delivery() {
        // A non-empty `webhook_acl` derives the `Webhook` grant (no ComponentGrant maps
        // to it) and resolves into the same endpoint-slug `WebhookMatcher` the LLM
        // side uses. The delivery gate passes for a covered `webhook:` channel and
        // denies an uncovered endpoint.
        let webhook_acl = vec![WebhookMatcherRaw {
            endpoint: "push-alice".to_string(),
        }];
        let policy = build_wasm_policy(
            "proc",
            [],
            WasmAclsRaw {
                webhook: &webhook_acl,
                ..Default::default()
            },
        );
        assert!(
            policy.has_grant(AppCapability::Webhook),
            "non-empty webhook_acl must derive the Webhook grant"
        );
        assert_eq!(
            policy.acls.webhook,
            vec![WebhookMatcher {
                endpoint: "push-alice".to_string(),
            }]
        );
        assert!(policy.allows_channel_access("webhook:push-alice"));
        assert!(!policy.allows_channel_access("webhook:other"));
    }

    #[test]
    fn wasm_webhook_acl_empty_yields_no_grant_and_default_deny() {
        // Empty list ⇒ no derived grant ⇒ deny-by-default at delivery.
        let policy = build_wasm_policy("proc", [], WasmAclsRaw::default());
        assert!(!policy.has_grant(AppCapability::Webhook));
        assert!(policy.acls.webhook.is_empty());
        assert!(!policy.allows_channel_access("webhook:push-alice"));
    }

    #[test]
    #[should_panic(expected = "empty endpoint slug")]
    fn wasm_webhook_acl_empty_endpoint_panics() {
        build_wasm_policy(
            "proc",
            [],
            WasmAclsRaw {
                webhook: &[WebhookMatcherRaw {
                    endpoint: String::new(),
                }],
                ..Default::default()
            },
        );
    }

    // ---- build_attach_policy: surface ----------------------------------------

    use crate::messaging::AttachGrant;

    #[test]
    fn surface_grants_map_to_unified_capabilities() {
        let policy = build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [
                AttachGrant::Subscribe,
                AttachGrant::Publish,
                AttachGrant::EphemeralSubscribe,
                AttachGrant::EphemeralPublish,
            ],
            AttachAclsRaw::default(),
        );
        assert!(policy.has_grant(AppCapability::MessagingSubscribe));
        assert!(policy.has_grant(AppCapability::MessagingPublish));
        assert!(policy.has_grant(AppCapability::EphemeralSubscribe));
        assert!(policy.has_grant(AppCapability::EphemeralPublish));
        // Ungranted capabilities remain denied.
        assert!(!policy.has_grant(AppCapability::DynamicSubscribe));
        assert!(!policy.has_grant(AppCapability::MqttPublish));
    }

    #[test]
    fn surface_alert_grant_maps_to_surface_alert_capability() {
        let policy = build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::Alert],
            AttachAclsRaw::default(),
        );
        assert!(policy.has_grant(AppCapability::SurfaceAlert));
        assert!(!policy.has_grant(AppCapability::WasmAlert));
        assert!(!policy.has_grant(AppCapability::MessagingPublish));
    }

    #[test]
    #[should_panic(expected = "duplicate AttachGrant")]
    fn surface_duplicate_alert_grant_panics() {
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::Alert, AttachGrant::Alert],
            AttachAclsRaw::default(),
        );
    }

    #[test]
    fn surface_subset_of_grants_only_sets_those() {
        // Explicit grants (not derived): granting only EphemeralSubscribe sets
        // exactly that capability, even though an ephemeral_subscribe_acl is
        // present — presence of a matcher list does NOT imply the grant (unlike
        // build_wasm_policy's subscribe_acl derivation).
        let policy = build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::EphemeralSubscribe],
            AttachAclsRaw {
                ephemeral_subscribe: &[ChannelMatcherRaw::Exact("protobar-demo".to_string())],
                ..Default::default()
            },
        );
        assert!(policy.has_grant(AppCapability::EphemeralSubscribe));
        assert!(!policy.has_grant(AppCapability::MessagingSubscribe));
        assert!(!policy.has_grant(AppCapability::MessagingPublish));
        assert!(!policy.has_grant(AppCapability::EphemeralPublish));
    }

    #[test]
    fn surface_acls_resolve_to_matching_lists_and_authorize() {
        let policy = build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [
                AttachGrant::Subscribe,
                AttachGrant::Publish,
                AttachGrant::EphemeralSubscribe,
                AttachGrant::EphemeralPublish,
            ],
            AttachAclsRaw {
                subscribe: &[ChannelMatcherRaw::Exact("alerts.high".to_string())],
                publish: &[ChannelMatcherRaw::Exact("outbox".to_string())],
                ephemeral_subscribe: &[ChannelMatcherRaw::Exact("protobar-demo".to_string())],
                ephemeral_publish: &[ChannelMatcherRaw::Exact("telemetry".to_string())],
                mqtt_subscribe: &[],
            },
        );
        assert_eq!(
            policy.acls.brenn_subscribe,
            vec![ChannelMatcher::Exact("alerts.high".to_string())]
        );
        assert_eq!(
            policy.acls.brenn_publish,
            vec![ChannelMatcher::Exact("outbox".to_string())]
        );
        assert_eq!(
            policy.acls.ephemeral_subscribe,
            vec![ChannelMatcher::Exact("protobar-demo".to_string())]
        );
        assert_eq!(
            policy.acls.ephemeral_publish,
            vec![ChannelMatcher::Exact("telemetry".to_string())]
        );
        // No MQTT list was written, and an attacher has no MQTT publish or
        // webhook list at all.
        assert!(policy.acls.mqtt_subscribe.is_empty());
        assert!(policy.acls.mqtt_publish.is_empty());
        assert!(policy.acls.webhook.is_empty());
        // Two-factor checks: grant + covering matcher authorize; miss denies.
        assert!(policy.allows_channel_access("brenn:alerts.high"));
        assert!(!policy.allows_channel_access("brenn:alerts.low"));
        assert!(policy.allows_brenn_publish("outbox"));
        assert!(!policy.allows_brenn_publish("other"));
        assert!(policy.allows_ephemeral_delivery("protobar-demo"));
        assert!(!policy.allows_ephemeral_delivery("other-demo"));
        assert!(policy.allows_ephemeral_publish("telemetry"));
        assert!(!policy.allows_ephemeral_publish("other"));
    }

    #[test]
    fn surface_mqtt_subscribe_resolves_and_gates_delivery() {
        let policy = build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::MqttSubscribe],
            AttachAclsRaw {
                mqtt_subscribe: &[MqttMatcherRaw {
                    client: "home".to_string(),
                    topic_filter: "lamp/+/state".to_string(),
                }],
                ..Default::default()
            },
        );
        assert!(policy.has_grant(AppCapability::MqttSubscribe));
        assert_eq!(
            policy.acls.mqtt_subscribe,
            vec![MqttMatcher {
                client: "home".to_string(),
                topic_filter: "lamp/+/state".to_string(),
            }]
        );
        assert!(policy.allows_channel_access("mqtt:home:lamp/+/state"));
        assert!(!policy.allows_channel_access("mqtt:home:lamp/#"));
    }

    #[test]
    #[should_panic(
        expected = "surface \"deskbar\": mqtt_subscribe_acl matcher has invalid client slug"
    )]
    fn surface_mqtt_subscribe_bad_client_slug_panics() {
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::MqttSubscribe],
            AttachAclsRaw {
                mqtt_subscribe: &[MqttMatcherRaw {
                    client: "no spaces".to_string(),
                    topic_filter: "lamp".to_string(),
                }],
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(expected = "mqtt_subscribe_acl")]
    fn surface_mqtt_subscribe_malformed_filter_panics() {
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::MqttSubscribe],
            AttachAclsRaw {
                mqtt_subscribe: &[MqttMatcherRaw {
                    client: "home".to_string(),
                    topic_filter: "lamp/#/state".to_string(),
                }],
                ..Default::default()
            },
        );
    }

    #[test]
    fn surface_empty_yields_default_deny() {
        let policy = build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [],
            AttachAclsRaw::default(),
        );
        assert!(!policy.has_grant(AppCapability::MessagingSubscribe));
        assert!(!policy.has_grant(AppCapability::MessagingPublish));
        assert!(!policy.has_grant(AppCapability::EphemeralSubscribe));
        assert!(!policy.has_grant(AppCapability::EphemeralPublish));
        assert!(!policy.allows_channel_access("brenn:anything"));
        assert!(!policy.allows_ephemeral_delivery("anything"));
        assert!(policy.acls.brenn_subscribe.is_empty());
        assert!(policy.acls.ephemeral_subscribe.is_empty());
        assert!(policy.acls.ephemeral_publish.is_empty());
    }

    #[test]
    fn surface_grant_without_matchers_denies_by_default() {
        // Grant/ACL inconsistency is not a boot panic for a surface — the
        // two-factor check simply denies.
        let policy = build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::EphemeralSubscribe],
            AttachAclsRaw::default(),
        );
        assert!(policy.has_grant(AppCapability::EphemeralSubscribe));
        assert!(policy.acls.ephemeral_subscribe.is_empty());
        assert!(!policy.allows_ephemeral_delivery("protobar-demo"));
    }

    #[test]
    #[should_panic(expected = "duplicate AttachGrant")]
    fn surface_duplicate_grant_panics() {
        // Mirrors build_wasm_policy: this `pub` API accepts a raw iterator, so a
        // duplicate must fail fast rather than be silently absorbed.
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [AttachGrant::Subscribe, AttachGrant::Subscribe],
            AttachAclsRaw::default(),
        );
    }

    #[test]
    #[should_panic(expected = "subscribe_acl prefix matcher")]
    fn surface_non_boundary_subscribe_prefix_panics() {
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [],
            AttachAclsRaw {
                subscribe: &[ChannelMatcherRaw::Prefix("alert".to_string())],
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(expected = "publish_acl exact matcher is empty")]
    fn surface_empty_publish_exact_panics() {
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [],
            AttachAclsRaw {
                publish: &[ChannelMatcherRaw::Exact(String::new())],
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(expected = "ephemeral_subscribe_acl prefix matcher")]
    fn surface_non_boundary_ephemeral_subscribe_prefix_panics() {
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [],
            AttachAclsRaw {
                ephemeral_subscribe: &[ChannelMatcherRaw::Prefix("proto".to_string())],
                ..Default::default()
            },
        );
    }

    #[test]
    #[should_panic(expected = "ephemeral_publish_acl exact matcher is empty")]
    fn surface_empty_ephemeral_publish_exact_panics() {
        build_attach_policy(
            AttachOwner::Surface("deskbar"),
            [],
            AttachAclsRaw {
                ephemeral_publish: &[ChannelMatcherRaw::Exact(String::new())],
                ..Default::default()
            },
        );
    }

    // ---- build_attach_policy: remote -----------------------------------------

    #[test]
    fn remote_grants_map_to_the_same_attach_capabilities() {
        let policy = build_attach_policy(
            AttachOwner::Remote("pod-kitchen"),
            [
                AttachGrant::Subscribe,
                AttachGrant::Publish,
                AttachGrant::EphemeralSubscribe,
                AttachGrant::EphemeralPublish,
                AttachGrant::Alert,
            ],
            AttachAclsRaw {
                subscribe: &[ChannelMatcherRaw::Prefix("chat.app.home.out.".to_string())],
                publish: &[ChannelMatcherRaw::Prefix("chat.app.home.in.".to_string())],
                ..Default::default()
            },
        );
        assert!(policy.has_grant(AppCapability::MessagingSubscribe));
        assert!(policy.has_grant(AppCapability::MessagingPublish));
        assert!(policy.has_grant(AppCapability::EphemeralSubscribe));
        assert!(policy.has_grant(AppCapability::EphemeralPublish));
        assert!(policy.has_grant(AppCapability::SurfaceAlert));
        assert!(policy.allows_channel_access("brenn:chat.app.home.out.42"));
        assert!(policy.allows_brenn_publish("chat.app.home.in.42"));
        // Directions do not leak into each other.
        assert!(!policy.allows_brenn_publish("chat.app.home.out.42"));
    }

    #[test]
    #[should_panic(expected = "remote \"pod-kitchen\": duplicate AttachGrant Publish")]
    fn remote_duplicate_grant_panics_naming_the_remote() {
        build_attach_policy(
            AttachOwner::Remote("pod-kitchen"),
            [AttachGrant::Publish, AttachGrant::Publish],
            AttachAclsRaw::default(),
        );
    }

    #[test]
    #[should_panic(expected = "remote \"pod-kitchen\": subscribe_acl prefix matcher")]
    fn remote_non_boundary_subscribe_prefix_panics() {
        build_attach_policy(
            AttachOwner::Remote("pod-kitchen"),
            [],
            AttachAclsRaw {
                subscribe: &[ChannelMatcherRaw::Prefix("chat".to_string())],
                ..Default::default()
            },
        );
    }
}
