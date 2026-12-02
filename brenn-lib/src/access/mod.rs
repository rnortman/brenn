//! Unified access-control policy data model (backend-only).
//!
//! This module hosts the shared `AppPolicy` capability-grant + ACL model that
//! spans LLM conversations and WASM components (both modeled as "apps"). It is
//! operator-authored config consumed by backend enforcement; it never crosses the
//! backend↔frontend boundary, so it carries **no** `ts-rs` derive.
//!
//! The `AppPolicy` decision API (`allows_*`) is the live gate the enforcement
//! sites call. MQTT topic-filter coverage is decided by
//! [`crate::mqtt::topic_filter::covers`].

pub mod acl;
pub mod raw;
pub mod resolve;
#[cfg(any(test, feature = "testutils"))]
pub mod test_fixtures;

use std::collections::{BTreeMap, BTreeSet};

use brenn_envelope::grants::AppCapability;

use crate::access::acl::AclSet;
use crate::messaging::ChannelScheme;
use crate::mqtt::topic_filter;
use crate::tools::ResolvedToolGrant;

/// The unified, app-kind-independent record of "what an app may do": a layer-1
/// `GrantSet` (coarse capabilities) plus a layer-2 `AclSet` (per-capability
/// scope). Both LLM conversations and WASM components resolve their authoring
/// config *into* this one type, so enforcement is written once.
///
/// Deny-by-default end to end: a default (empty) policy grants nothing and
/// matches no ACL list. Backend-only — no `ts-rs` derive.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AppPolicy {
    /// Layer 1: coarse capability grants.
    pub grants: GrantSet,
    /// Layer 2: per-capability ACL allowlists narrowing each granted capability.
    pub acls: AclSet,
    /// Per-tool grants: which registry tools this participant may address, keyed
    /// by canonical tool name, each with its resolved ACL clauses and optional
    /// rate limit. Empty ⇒ no tool authorization (deny-by-default). Resolved from
    /// `[[*.tool_grant]]` config (plus an app's mount-derived `git-repo-pull`
    /// grant).
    pub tool_grants: BTreeMap<String, ResolvedToolGrant>,
}

impl AppPolicy {
    /// Test-only constructor: an `AppPolicy` holding exactly `grants` (each
    /// inserted into the `GrantSet`) and a default (empty) `AclSet`. Collapses
    /// the `default()` + repeated `.grants.insert(...)` idiom that test fixtures
    /// across `automation`/`messaging`/`integration`/`active_bridge` would
    /// otherwise hand-roll; a single-point edit if the construction convention
    /// changes.
    #[cfg(any(test, feature = "testutils"))]
    pub fn with_grants(grants: &[AppCapability]) -> Self {
        let mut gs = GrantSet::default();
        for &cap in grants {
            gs.insert(cap);
        }
        AppPolicy {
            grants: gs,
            acls: AclSet::default(),
            tool_grants: BTreeMap::new(),
        }
    }

    /// Test-only constructor: a "messaging sender" policy that can publish to any
    /// `brenn:` channel — the `MessagingPublish` grant plus a universal
    /// `brenn_publish` matcher (`Prefix("")`). The grant alone does not
    /// authorize a publish; the publish path also needs a covering
    /// `brenn_publish` matcher. Automation fire/create fixtures that
    /// just want "this app may publish" use this instead of bare
    /// `with_grants(&[MessagingPublish])` so they exercise the happy path rather
    /// than the deny-by-default ACL gate.
    #[cfg(any(test, feature = "testutils"))]
    pub fn messaging_sender_policy() -> Self {
        let mut p = AppPolicy::with_grants(&[AppCapability::MessagingPublish]);
        p.acls
            .brenn_publish
            .push(crate::access::acl::ChannelMatcher::Prefix(String::new()));
        p
    }

    /// Layer-1 grant check only: is `cap` granted, ignoring any ACL scope?
    ///
    /// Named `has_grant` (not `grants`) to avoid shadowing the same-named
    /// `grants` field: a method and a field both called `grants` would read as
    /// two things at call sites (`p.grants(cap)` vs `p.grants.iter()`).
    pub fn has_grant(&self, cap: AppCapability) -> bool {
        self.grants.has(cap)
    }

    /// The resolved grant for registry tool `tool`, or `None` if this
    /// participant may not address it (deny-by-default). The presence of a grant
    /// is the authorization gate; its ACL clauses narrow which resources.
    pub fn tool_grant(&self, tool: &str) -> Option<&ResolvedToolGrant> {
        self.tool_grants.get(tool)
    }

    /// Does some `mqtt_subscribe` matcher cover `(client, requested_filter)`?
    ///
    /// The ACL-matcher half shared by `allows_mqtt_dynamic_subscribe` and
    /// `allows_mqtt_delivery`: the two differ only in whether they additionally
    /// require the `DynamicSubscribe` grant. With no matcher
    /// the `.any(...)` is `false` — deny-by-default.
    fn mqtt_acl_covers(&self, client: &str, requested_filter: &str) -> bool {
        self.acls
            .mqtt_subscribe
            .iter()
            .any(|m| m.client == client && topic_filter::covers(&m.topic_filter, requested_filter))
    }

    /// Does some matcher in `list` cover `channel`? The single covering-matcher
    /// primitive behind every channel-family two-factor decision (brenn +
    /// ephemeral, subscribe + publish). Centralized so matcher semantics live in
    /// one place (quality-4); an empty list is deny-by-default (`.any(...)` over
    /// an empty slice is `false`).
    fn acl_covers(list: &[crate::access::acl::ChannelMatcher], channel: &str) -> bool {
        list.iter().any(|m| m.matches(channel))
    }

    /// Does some `brenn_subscribe` matcher cover `channel`? Shared ACL-matcher
    /// half of the brenn dynamic-subscribe and delivery decisions.
    ///
    /// Never for a name in the app result-inbox namespace, whatever the
    /// matchers say: an app's result inbox holds every one of its
    /// conversations' tool results, and a conversation may name one only by
    /// having been handed it. Reach by policy would let a conversation read
    /// another's results and, through its read record, name their attachments.
    fn brenn_acl_covers(&self, channel: &str) -> bool {
        !crate::messaging::in_app_tool_results_namespace(channel)
            && Self::acl_covers(&self.acls.brenn_subscribe, channel)
    }

    /// Does some `webhook` matcher exactly match `endpoint`? Shared ACL-matcher
    /// half of the webhook dynamic-subscribe and delivery decisions.
    fn webhook_acl_covers(&self, endpoint: &str) -> bool {
        self.acls.webhook.iter().any(|m| m.endpoint == endpoint)
    }

    /// May this app dynamically subscribe to `requested_filter` on MQTT `client`?
    ///
    /// Both layers must agree: the `DynamicSubscribe` grant (the runtime
    /// `MessageSubscribe` tool) **and** the `MqttSubscribe` transport grant
    /// **and** at least one `mqtt_subscribe` matcher whose `(client,
    /// allowed_filter)` covers the request ([`topic_filter::covers`], `$` rule
    /// included). With
    /// no matcher the `.any(...)` is `false` — deny-by-default.
    ///
    /// Precondition: `requested_filter` is a *validated* MQTT topic filter; the
    /// enforcement site validates it before calling.
    pub fn allows_mqtt_dynamic_subscribe(&self, client: &str, requested_filter: &str) -> bool {
        self.grants.has(AppCapability::DynamicSubscribe)
            && self.grants.has(AppCapability::MqttSubscribe)
            && self.mqtt_acl_covers(client, requested_filter)
    }

    /// May this app dynamically subscribe to `brenn:` `channel`? Requires the
    /// `DynamicSubscribe` grant, the `MessagingSubscribe` transport grant, and a
    /// `brenn_subscribe` matcher covering the channel.
    pub fn allows_brenn_dynamic_subscribe(&self, channel: &str) -> bool {
        self.grants.has(AppCapability::DynamicSubscribe)
            && self.grants.has(AppCapability::MessagingSubscribe)
            && self.brenn_acl_covers(channel)
    }

    /// May this app dynamically subscribe to webhook `endpoint`? Requires the
    /// `DynamicSubscribe` grant, the `Webhook` transport grant, and a `webhook`
    /// matcher for the endpoint (exact match).
    pub fn allows_webhook_dynamic_subscribe(&self, endpoint: &str) -> bool {
        self.grants.has(AppCapability::DynamicSubscribe)
            && self.grants.has(AppCapability::Webhook)
            && self.webhook_acl_covers(endpoint)
    }

    /// May this app dynamically subscribe to `ephemeral:` `channel`? Requires the
    /// `DynamicSubscribe` grant, the `EphemeralSubscribe` transport grant, and a
    /// covering `ephemeral_subscribe` matcher. `channel` is the
    /// `ephemeral:`-stripped bare channel name.
    pub fn allows_ephemeral_dynamic_subscribe(&self, channel: &str) -> bool {
        self.grants.has(AppCapability::DynamicSubscribe) && self.allows_ephemeral_delivery(channel)
    }

    /// May this app dynamically subscribe to a confined `local:` `channel`?
    /// Requires the `DynamicSubscribe` grant, the `LocalSubscribe` transport
    /// grant, and a covering `local_subscribe` matcher. `LocalSubscribe` is not
    /// authorable on an LLM app, so this denies for every app today; it is
    /// written as the `local:` arm of the dynamic-subscribe family so the
    /// enforcement point lives where the other schemes' do rather than as a
    /// special case at the call site.
    pub fn allows_local_dynamic_subscribe(&self, channel: &str) -> bool {
        self.grants.has(AppCapability::DynamicSubscribe) && self.allows_local_delivery(channel)
    }

    /// May this app still *receive a delivery* on MQTT `(client, filter)`, where
    /// `filter` is a channel's validated topic filter?
    ///
    /// The subscription-**holding** decision: the `MqttSubscribe`
    /// transport grant **plus** a covering `mqtt_subscribe` matcher, but **not**
    /// the `DynamicSubscribe` grant — `DynamicSubscribe` governs the runtime
    /// `MessageSubscribe` *tool*, not holding a subscription, so a static
    /// subscriber (operator config) that never holds it must still be authorized to
    /// receive. This is the per-transport piece `allows_channel_access` composes.
    pub fn allows_mqtt_delivery(&self, client: &str, filter: &str) -> bool {
        self.grants.has(AppCapability::MqttSubscribe) && self.mqtt_acl_covers(client, filter)
    }

    /// May this app still receive a delivery on `brenn:` `channel`? The
    /// `MessagingSubscribe` transport grant + a covering `brenn_subscribe`
    /// matcher, **without** `DynamicSubscribe`.
    pub fn allows_brenn_delivery(&self, channel: &str) -> bool {
        self.grants.has(AppCapability::MessagingSubscribe) && self.brenn_acl_covers(channel)
    }

    /// May this app still receive a delivery on `ephemeral:` `channel`? The
    /// `EphemeralSubscribe` transport grant + a covering `ephemeral_subscribe`
    /// matcher. Deliberate asymmetry with the brenn family: the
    /// gating grant is `EphemeralSubscribe`, not `MessagingSubscribe` — the two
    /// delivery classes carry distinct transport grants. `channel` is
    /// the `ephemeral:`-stripped bare channel name (matcher values carry no
    /// scheme). The dynamic-subscribe analogue is
    /// `allows_ephemeral_dynamic_subscribe`.
    pub fn allows_ephemeral_delivery(&self, channel: &str) -> bool {
        self.grants.has(AppCapability::EphemeralSubscribe)
            && Self::acl_covers(&self.acls.ephemeral_subscribe, channel)
    }

    /// May this app still receive a delivery on a confined `local:` `channel`?
    /// The `LocalSubscribe` transport grant + a covering `local_subscribe`
    /// matcher. Same deliberate asymmetry as the ephemeral family: the gating
    /// grant is `LocalSubscribe`, not `MessagingSubscribe`. `channel` is the
    /// `local:`-stripped bare channel name (matcher values carry no scheme). No
    /// dynamic-subscribe analogue.
    pub fn allows_local_delivery(&self, channel: &str) -> bool {
        self.grants.has(AppCapability::LocalSubscribe)
            && Self::acl_covers(&self.acls.local_subscribe, channel)
    }

    /// May this app still receive a delivery on webhook `endpoint`? The `Webhook`
    /// transport grant + an exact `webhook` matcher, **without** `DynamicSubscribe`.
    pub fn allows_webhook_delivery(&self, endpoint: &str) -> bool {
        self.grants.has(AppCapability::Webhook) && self.webhook_acl_covers(endpoint)
    }

    // --- Publish-side decisions: the send analogue of the delivery family.
    //     Layer-1 grant AND a covering layer-2 matcher; an empty matcher list is
    //     deny-by-default (`.any(...)` over an empty `Vec` is `false`). These are
    //     publish analogues, so they deliberately do NOT carry the `_delivery`
    //     suffix nor compose into `allows_channel_access`.

    /// May this app publish to `brenn:` `channel`? Requires the `MessagingPublish`
    /// grant **and** a covering `brenn_publish` matcher (`Exact`/`Prefix` via
    /// `ChannelMatcher::matches`). `channel` is the `brenn:`-stripped channel name,
    /// matching how `allows_brenn_delivery` treats it.
    ///
    /// In the egress namespace, only a port channel, and only by an `Exact`
    /// matcher equal to it: a client's egress channel is written by the host's
    /// admission of an `mqtt:` publish alone, a `Prefix` matcher never reaches
    /// the namespace, and the one exact entry naming a port channel is the one
    /// boot writes for the consumer whose binding created it (the resolver
    /// refuses every operator-written matcher in the namespace).
    pub fn allows_brenn_publish(&self, channel: &str) -> bool {
        if !self.grants.has(AppCapability::MessagingPublish) {
            return false;
        }
        if crate::messaging::in_the_egress_namespace(channel) {
            return crate::messaging::mqtt_port_channel(channel).is_some()
                && self.acls.brenn_publish.iter().any(
                    |m| matches!(m, crate::access::acl::ChannelMatcher::Exact(e) if e == channel),
                );
        }
        Self::acl_covers(&self.acls.brenn_publish, channel)
    }

    /// May this app publish to `ephemeral:` `channel`? Requires the
    /// `EphemeralPublish` grant **and** a covering `ephemeral_publish` matcher
    /// grant. `channel` is the `ephemeral:`-stripped bare channel name
    /// (matcher values carry no scheme). Publish analogue, so — like
    /// `allows_brenn_publish` — it does NOT compose into `allows_channel_access`.
    pub fn allows_ephemeral_publish(&self, channel: &str) -> bool {
        self.grants.has(AppCapability::EphemeralPublish)
            && Self::acl_covers(&self.acls.ephemeral_publish, channel)
    }

    /// May this app publish to `local:` `channel`? Requires the `LocalPublish`
    /// grant **and** a covering `local_publish` matcher. `channel` is the
    /// `local:`-stripped bare channel name (matcher values carry no scheme).
    /// Publish analogue, so — like `allows_brenn_publish` — it does NOT compose
    /// into `allows_channel_access`.
    pub fn allows_local_publish(&self, channel: &str) -> bool {
        self.grants.has(AppCapability::LocalPublish)
            && Self::acl_covers(&self.acls.local_publish, channel)
    }

    /// May this app publish to the concrete MQTT topic `topic` through `client`?
    /// Requires the `MqttPublish` grant **and** a `mqtt_publish` matcher for the
    /// client whose topic filter matches `topic`. One decision for conversations
    /// and components alike.
    ///
    /// `topic` is a topic *name*, wildcard-free; the caller parses it. Matching is
    /// [`topic_filter::covers`] with `topic` as the inner filter, so an entry of `#` or `+/…` admits no topic whose
    /// first level starts with `$`: such a topic is admitted only by a filter that
    /// spells its first level.
    pub fn allows_mqtt_publish(&self, client: &str, topic: &str) -> bool {
        self.grants.has(AppCapability::MqttPublish)
            && self
                .acls
                .mqtt_publish
                .iter()
                .any(|m| m.client == client && topic_filter::covers(&m.topic_filter, topic))
    }

    /// May `self` (any subscriber — static or dynamic) access this channel — hold
    /// a subscription, receive a delivery, discover it, or read its history? The
    /// one access-class decision the whole spec collapses read/see/subscribe/
    /// deliver into: classify the address with `ChannelScheme::split` and dispatch
    /// to the matching per-transport *subscription-holding* decision — the
    /// transport grant plus a covering ACL matcher, WITHOUT the `DynamicSubscribe`
    /// grant (which governs the runtime tool, not access). Used at delivery time,
    /// at discovery, and at read time (the `MessageChannelGet` gate).
    ///
    /// The match is exhaustive on `ChannelScheme`, so a future scheme variant
    /// fails compilation here rather than defaulting to allow — that is the "can't
    /// forget the match arm" guarantee. A malformed / unrecognized address returns
    /// `false` (deny-by-default; an address we cannot classify cannot be
    /// authorized).
    ///
    /// On a security delivery path reached by attacker-influenceable inbound
    /// traffic, a parse/validate failure denies rather than panics.
    pub fn allows_channel_access(&self, channel_address: &str) -> bool {
        match ChannelScheme::split(channel_address) {
            Some((ChannelScheme::Mqtt, _)) => {
                // The channel's own stored `mqtt:<client>:<topic>` address. Parse it
                // and re-validate the filter; `topic` is by construction covered by
                // itself, so `mqtt_acl_covers` re-confirms the operator's *current*
                // allowed matcher still covers it. A parse/validate failure is host
                // corruption, but on the delivery/read path we deny rather than panic.
                let Ok(addr) = crate::mqtt::address::parse_mqtt_address(channel_address) else {
                    return false;
                };
                if crate::mqtt::address::validate_topic_filter_str(&addr.topic).is_err() {
                    return false;
                }
                self.allows_mqtt_delivery(&addr.client, &addr.topic)
            }
            Some((ChannelScheme::Brenn, channel)) => self.allows_brenn_delivery(channel),
            // Strip-only, like the `brenn:` arm: ephemeral names share the brenn
            // charset and the same trust argument, so no re-validation. Distinct
            // transport grant inside (design asymmetry).
            Some((ChannelScheme::Ephemeral, channel)) => self.allows_ephemeral_delivery(channel),
            Some((ChannelScheme::Webhook, endpoint)) => self.allows_webhook_delivery(endpoint),
            // pwa_push is an egress-only protocol: nothing subscribes to it, nothing
            // is delivered from it, and there is no bus history to read. Its live
            // tool surfaces (PwaPushChannelGet / list_targets) are authorized
            // separately on the app's pwa_push config. A deliberate policy deny, not
            // a missing case.
            Some((ChannelScheme::PwaPush, _)) => false,
            // `LocalSubscribe` is not LLM-authorable, so an LLM app's read of
            // a `local:` address always denies.
            Some((ChannelScheme::Local, channel)) => self.allows_local_delivery(channel),
            // Unclassifiable address — cannot classify, therefore cannot authorize.
            None => false,
        }
    }
}

/// Layer-1 grant set. Deny-by-default: a capability not in the set is denied.
///
/// Backed by a `BTreeSet` so a later phase's logging can iterate grants in a
/// stable order. Only `has` and `insert` are exposed; `iter`/`is_empty` are
/// added with their first consumer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GrantSet(BTreeSet<AppCapability>);

impl GrantSet {
    /// Is `cap` granted?
    pub fn has(&self, cap: AppCapability) -> bool {
        self.0.contains(&cap)
    }

    /// Insert `cap`; returns `true` if it was newly inserted (mirrors
    /// `BTreeSet::insert`, used by resolution to detect duplicate grants).
    pub fn insert(&mut self, cap: AppCapability) -> bool {
        self.0.insert(cap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::acl::{ChannelMatcher, MqttMatcher, WebhookMatcher};

    #[test]
    fn empty_grant_set_denies_everything() {
        let g = GrantSet::default();
        for cap in AppCapability::ALL {
            assert!(!g.has(cap), "empty GrantSet must deny {cap:?}");
        }
    }

    #[test]
    fn insert_then_has_round_trip() {
        let mut g = GrantSet::default();
        assert!(g.insert(AppCapability::DynamicSubscribe));
        assert!(g.has(AppCapability::DynamicSubscribe));
        // A different capability is still denied.
        assert!(!g.has(AppCapability::MqttSubscribe));
        // Re-inserting the same capability reports "not newly inserted".
        assert!(!g.insert(AppCapability::DynamicSubscribe));
    }

    #[test]
    fn two_grants_are_independently_queryable() {
        // Directly exercises the two-grant pattern Phase 1's enforcement depends
        // on (e.g. `allows_mqtt_dynamic_subscribe` requires both
        // `DynamicSubscribe` and `MqttSubscribe`): inserting two distinct
        // capabilities leaves both present and an unrelated third absent.
        let mut g = GrantSet::default();
        assert!(g.insert(AppCapability::DynamicSubscribe));
        assert!(g.insert(AppCapability::MqttSubscribe));
        assert!(g.has(AppCapability::DynamicSubscribe));
        assert!(g.has(AppCapability::MqttSubscribe));
        assert!(!g.has(AppCapability::MessagingPublish));
    }

    #[test]
    fn deserializes_snake_case_tokens() {
        // The operator-facing `grants` token vocabulary (the LLM-authorable
        // subset). Pin every token so an accidental rename is caught.
        //
        // The WASM-host variants (`wasm_store`/`wasm_log`/`wasm_alert`/
        // `wasm_config`), `integration`, and `local_subscribe` are deliberately
        // *absent* from this table: they are not part of the LLM
        // `grants` vocabulary. The WASM/integration caps and `local_subscribe`
        // have no LLM enforcement point (no confined `local:` path to a
        // conversation in v1, so the grant would be dead config). They still
        // deserialize (the derive covers the whole enum); the LLM-authorable
        // subset is enforced at the resolution boundary by `build_app_policy`
        // (`access/resolve.rs`), which panics if such a token appears in an LLM
        // app's `grants`.
        let cases = [
            ("messaging_publish", AppCapability::MessagingPublish),
            ("messaging_subscribe", AppCapability::MessagingSubscribe),
            ("dynamic_subscribe", AppCapability::DynamicSubscribe),
            ("ephemeral_publish", AppCapability::EphemeralPublish),
            ("ephemeral_subscribe", AppCapability::EphemeralSubscribe),
            ("local_publish", AppCapability::LocalPublish),
            ("mqtt_publish", AppCapability::MqttPublish),
            ("mqtt_subscribe", AppCapability::MqttSubscribe),
            ("webhook", AppCapability::Webhook),
            ("pwa_push", AppCapability::PwaPush),
        ];
        for (token, expected) in cases {
            let parsed: AppCapability =
                serde_json::from_str(&format!("\"{token}\"")).expect("token parses");
            assert_eq!(parsed, expected, "token {token:?}");
        }
    }

    /// Build a policy with the given grants and ACL block. Helper for the
    /// decision tests below.
    fn policy(grants: &[AppCapability], acls: AclSet) -> AppPolicy {
        let mut gs = GrantSet::default();
        for &cap in grants {
            gs.insert(cap);
        }
        AppPolicy {
            grants: gs,
            acls,
            tool_grants: BTreeMap::new(),
        }
    }

    #[test]
    fn default_policy_denies_all_dynamic_subscribes() {
        let p = AppPolicy::default();
        assert!(!p.has_grant(AppCapability::DynamicSubscribe));
        assert!(!p.allows_mqtt_dynamic_subscribe("home", "sensors/temp"));
        assert!(!p.allows_brenn_dynamic_subscribe("alerts"));
        assert!(!p.allows_webhook_dynamic_subscribe("hook"));
    }

    #[test]
    fn mqtt_dynamic_subscribe_requires_both_grants() {
        let acls = AclSet {
            mqtt_subscribe: vec![MqttMatcher {
                client: "home".to_string(),
                topic_filter: "sensors/+/temp".to_string(),
            }],
            ..AclSet::default()
        };
        // Matcher covers the request, but missing the DynamicSubscribe grant.
        let only_transport = policy(&[AppCapability::MqttSubscribe], acls.clone());
        assert!(!only_transport.allows_mqtt_dynamic_subscribe("home", "sensors/kitchen/temp"));
        // Matcher covers the request, but missing the MqttSubscribe transport grant.
        let only_dynamic = policy(&[AppCapability::DynamicSubscribe], acls.clone());
        assert!(!only_dynamic.allows_mqtt_dynamic_subscribe("home", "sensors/kitchen/temp"));
        // Both grants + covering matcher ⇒ allowed.
        let both = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::MqttSubscribe,
            ],
            acls,
        );
        assert!(both.allows_mqtt_dynamic_subscribe("home", "sensors/kitchen/temp"));
    }

    #[test]
    fn mqtt_dynamic_subscribe_empty_acl_denies() {
        // Both grants held, but no matcher on the list ⇒ deny-by-default.
        let p = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::MqttSubscribe,
            ],
            AclSet::default(),
        );
        assert!(!p.allows_mqtt_dynamic_subscribe("home", "sensors/temp"));
    }

    #[test]
    fn mqtt_dynamic_subscribe_matcher_scoping() {
        let p = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::MqttSubscribe,
            ],
            AclSet {
                mqtt_subscribe: vec![MqttMatcher {
                    client: "home".to_string(),
                    topic_filter: "sensors/+/temp".to_string(),
                }],
                ..AclSet::default()
            },
        );
        // Covered request on the right client.
        assert!(p.allows_mqtt_dynamic_subscribe("home", "sensors/kitchen/temp"));
        // Same request, wrong client ⇒ deny.
        assert!(!p.allows_mqtt_dynamic_subscribe("office", "sensors/kitchen/temp"));
        // Right client, broader request not covered by the allowed filter ⇒ deny
        // (the canonical over-grant trap: allow `sensors/+/temp`, request `#`).
        assert!(!p.allows_mqtt_dynamic_subscribe("home", "#"));
        assert!(!p.allows_mqtt_dynamic_subscribe("home", "sensors/+/humidity"));
    }

    #[test]
    fn brenn_dynamic_subscribe_grants_and_acl() {
        // Both matcher arms are exercised through the decision path: a
        // `Prefix` and an `Exact` entry on the same list. The arms are not
        // behaviorally equivalent (`Exact` requires equality, `Prefix` does not),
        // so an inverted dispatch in `ChannelMatcher::matches` would be caught
        // here, not only in the acl.rs unit test of `matches` in isolation.
        let acls = AclSet {
            brenn_subscribe: vec![
                ChannelMatcher::Prefix("alerts".to_string()),
                ChannelMatcher::Exact("status.ready".to_string()),
            ],
            ..AclSet::default()
        };
        // Missing MessagingSubscribe transport grant.
        let only_dynamic = policy(&[AppCapability::DynamicSubscribe], acls.clone());
        assert!(!only_dynamic.allows_brenn_dynamic_subscribe("alerts.high"));
        // Missing DynamicSubscribe grant.
        let only_transport = policy(&[AppCapability::MessagingSubscribe], acls.clone());
        assert!(!only_transport.allows_brenn_dynamic_subscribe("alerts.high"));
        // Both grants present: each arm's happy path and its deny path.
        let both = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::MessagingSubscribe,
            ],
            acls,
        );
        // Prefix arm: covered ⇒ allow; uncovered ⇒ deny.
        assert!(both.allows_brenn_dynamic_subscribe("alerts.high"));
        assert!(!both.allows_brenn_dynamic_subscribe("nope"));
        // Exact arm: exact channel ⇒ allow; a string merely sharing the prefix
        // of the Exact matcher ⇒ deny (proves Exact is not treated as Prefix).
        assert!(both.allows_brenn_dynamic_subscribe("status.ready"));
        assert!(!both.allows_brenn_dynamic_subscribe("status.ready.extra"));
    }

    #[test]
    fn brenn_dynamic_subscribe_empty_acl_denies() {
        let p = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::MessagingSubscribe,
            ],
            AclSet::default(),
        );
        assert!(!p.allows_brenn_dynamic_subscribe("alerts"));
    }

    #[test]
    fn webhook_dynamic_subscribe_grants_and_acl() {
        let acls = AclSet {
            webhook: vec![WebhookMatcher {
                endpoint: "github".to_string(),
            }],
            ..AclSet::default()
        };
        // Missing Webhook transport grant.
        let only_dynamic = policy(&[AppCapability::DynamicSubscribe], acls.clone());
        assert!(!only_dynamic.allows_webhook_dynamic_subscribe("github"));
        // Missing DynamicSubscribe grant.
        let only_transport = policy(&[AppCapability::Webhook], acls.clone());
        assert!(!only_transport.allows_webhook_dynamic_subscribe("github"));
        // Both grants + exact endpoint ⇒ allowed; other endpoint ⇒ deny (exact).
        let both = policy(
            &[AppCapability::DynamicSubscribe, AppCapability::Webhook],
            acls,
        );
        assert!(both.allows_webhook_dynamic_subscribe("github"));
        assert!(!both.allows_webhook_dynamic_subscribe("gitlab"));
    }

    #[test]
    fn webhook_dynamic_subscribe_empty_acl_denies() {
        let p = policy(
            &[AppCapability::DynamicSubscribe, AppCapability::Webhook],
            AclSet::default(),
        );
        assert!(!p.allows_webhook_dynamic_subscribe("github"));
    }

    #[test]
    fn ephemeral_dynamic_subscribe_grants_and_acl() {
        let acls = AclSet {
            ephemeral_subscribe: vec![ChannelMatcher::Prefix("chatter.".to_string())],
            ..AclSet::default()
        };
        // Missing EphemeralSubscribe transport grant — and note the asymmetry:
        // MessagingSubscribe does not stand in for it.
        let only_dynamic = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::MessagingSubscribe,
            ],
            acls.clone(),
        );
        assert!(!only_dynamic.allows_ephemeral_dynamic_subscribe("chatter.room"));
        // Missing DynamicSubscribe grant: the app may hold the subscription but
        // may not create one with the runtime tool.
        let only_transport = policy(&[AppCapability::EphemeralSubscribe], acls.clone());
        assert!(!only_transport.allows_ephemeral_dynamic_subscribe("chatter.room"));
        assert!(only_transport.allows_ephemeral_delivery("chatter.room"));
        // Both grants + covering matcher ⇒ allowed; uncovered channel ⇒ deny.
        let both = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::EphemeralSubscribe,
            ],
            acls,
        );
        assert!(both.allows_ephemeral_dynamic_subscribe("chatter.room"));
        assert!(!both.allows_ephemeral_dynamic_subscribe("secrets"));
        // Empty matcher list denies even with both grants.
        let no_matcher = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::EphemeralSubscribe,
            ],
            AclSet::default(),
        );
        assert!(!no_matcher.allows_ephemeral_dynamic_subscribe("chatter.room"));
    }

    #[test]
    fn local_dynamic_subscribe_needs_the_local_transport_grant() {
        let acls = AclSet {
            local_subscribe: vec![ChannelMatcher::Prefix(String::new())],
            ..AclSet::default()
        };
        // `LocalSubscribe` is not authorable on an LLM app, so this combination is
        // unreachable through config today; the decision still requires it, so no
        // other grant opens the confined class.
        let without = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::EphemeralSubscribe,
            ],
            acls.clone(),
        );
        assert!(!without.allows_local_dynamic_subscribe("ticker"));
        let with = policy(
            &[
                AppCapability::DynamicSubscribe,
                AppCapability::LocalSubscribe,
            ],
            acls,
        );
        assert!(with.allows_local_dynamic_subscribe("ticker"));
    }

    // --- Delivery-time decisions: subscription-holding authorization —
    //     transport grant + covering matcher, NO DynamicSubscribe.

    #[test]
    fn mqtt_delivery_requires_grant_and_matcher_not_dynamic() {
        let acls = AclSet {
            mqtt_subscribe: vec![MqttMatcher {
                client: "home".to_string(),
                topic_filter: "sensors/+/temp".to_string(),
            }],
            ..AclSet::default()
        };
        // Transport grant + covering matcher, WITHOUT DynamicSubscribe ⇒ allow.
        // This is the load-bearing assertion: delivery authorization must not
        // depend on the runtime-tool grant, or every static subscriber is denied.
        let no_dynamic = policy(&[AppCapability::MqttSubscribe], acls.clone());
        assert!(no_dynamic.allows_mqtt_delivery("home", "sensors/kitchen/temp"));
        // Missing the MqttSubscribe transport grant ⇒ deny (even with matcher).
        let no_grant = policy(&[AppCapability::DynamicSubscribe], acls.clone());
        assert!(!no_grant.allows_mqtt_delivery("home", "sensors/kitchen/temp"));
        // Grant held but matcher removed (empty ACL) ⇒ deny-by-default.
        let no_matcher = policy(&[AppCapability::MqttSubscribe], AclSet::default());
        assert!(!no_matcher.allows_mqtt_delivery("home", "sensors/kitchen/temp"));
        // Wrong client / over-broad request not covered ⇒ deny.
        let scoped = policy(&[AppCapability::MqttSubscribe], acls);
        assert!(!scoped.allows_mqtt_delivery("office", "sensors/kitchen/temp"));
        assert!(!scoped.allows_mqtt_delivery("home", "#"));
    }

    #[test]
    fn brenn_delivery_requires_grant_and_matcher_not_dynamic() {
        let acls = AclSet {
            brenn_subscribe: vec![ChannelMatcher::Prefix("alerts".to_string())],
            ..AclSet::default()
        };
        // Transport grant + matcher, no DynamicSubscribe ⇒ allow.
        let no_dynamic = policy(&[AppCapability::MessagingSubscribe], acls.clone());
        assert!(no_dynamic.allows_brenn_delivery("alerts.high"));
        // Missing MessagingSubscribe transport grant ⇒ deny.
        let no_grant = policy(&[AppCapability::DynamicSubscribe], acls.clone());
        assert!(!no_grant.allows_brenn_delivery("alerts.high"));
        // Grant held, matcher removed ⇒ deny.
        let no_matcher = policy(&[AppCapability::MessagingSubscribe], AclSet::default());
        assert!(!no_matcher.allows_brenn_delivery("alerts.high"));
        // Uncovered channel ⇒ deny.
        let scoped = policy(&[AppCapability::MessagingSubscribe], acls);
        assert!(!scoped.allows_brenn_delivery("status"));
    }

    #[test]
    fn webhook_delivery_requires_grant_and_matcher_not_dynamic() {
        let acls = AclSet {
            webhook: vec![WebhookMatcher {
                endpoint: "github".to_string(),
            }],
            ..AclSet::default()
        };
        // Transport grant + exact matcher, no DynamicSubscribe ⇒ allow.
        let no_dynamic = policy(&[AppCapability::Webhook], acls.clone());
        assert!(no_dynamic.allows_webhook_delivery("github"));
        // Missing Webhook transport grant ⇒ deny.
        let no_grant = policy(&[AppCapability::DynamicSubscribe], acls.clone());
        assert!(!no_grant.allows_webhook_delivery("github"));
        // Grant held, matcher removed ⇒ deny.
        let no_matcher = policy(&[AppCapability::Webhook], AclSet::default());
        assert!(!no_matcher.allows_webhook_delivery("github"));
        // Different endpoint ⇒ deny (exact match).
        let scoped = policy(&[AppCapability::Webhook], acls);
        assert!(!scoped.allows_webhook_delivery("gitlab"));
    }

    #[test]
    fn ephemeral_delivery_requires_grant_and_matcher_not_dynamic() {
        // Both matcher arms (Prefix + Exact) on the ephemeral_subscribe list,
        // exercised through the decision path. Bare-name matcher values, no scheme.
        let acls = AclSet {
            ephemeral_subscribe: vec![
                ChannelMatcher::Prefix("protobar".to_string()),
                ChannelMatcher::Exact("status.ready".to_string()),
            ],
            ..AclSet::default()
        };
        // Transport grant + covering matcher ⇒ allow.
        let granted = policy(&[AppCapability::EphemeralSubscribe], acls.clone());
        assert!(granted.allows_ephemeral_delivery("protobar-demo"));
        assert!(granted.allows_ephemeral_delivery("status.ready"));
        // Deliberate asymmetry: the gating grant is EphemeralSubscribe, NOT
        // MessagingSubscribe — the brenn-delivery grant must not authorize
        // ephemeral delivery.
        let wrong_grant = policy(&[AppCapability::MessagingSubscribe], acls.clone());
        assert!(!wrong_grant.allows_ephemeral_delivery("protobar-demo"));
        // Grant held, matcher removed ⇒ deny-by-default.
        let no_matcher = policy(&[AppCapability::EphemeralSubscribe], AclSet::default());
        assert!(!no_matcher.allows_ephemeral_delivery("protobar-demo"));
        // Covered vs uncovered, Exact-not-Prefix.
        let scoped = policy(&[AppCapability::EphemeralSubscribe], acls);
        assert!(!scoped.allows_ephemeral_delivery("nope"));
        assert!(!scoped.allows_ephemeral_delivery("status.ready.extra"));
    }

    #[test]
    fn local_delivery_requires_grant_and_matcher() {
        let acls = AclSet {
            local_subscribe: vec![
                ChannelMatcher::Prefix("timer.".to_string()),
                ChannelMatcher::Exact("tick".to_string()),
            ],
            ..AclSet::default()
        };
        let granted = policy(&[AppCapability::LocalSubscribe], acls.clone());
        assert!(granted.allows_local_delivery("tick"));
        assert!(granted.allows_local_delivery("timer.fire"));
        assert!(granted.allows_channel_access("local:tick"));
        // Deliberate asymmetry: neither the brenn nor the ephemeral subscribe
        // grant authorizes confined delivery.
        let wrong_grant = policy(&[AppCapability::EphemeralSubscribe], acls.clone());
        assert!(!wrong_grant.allows_local_delivery("tick"));
        assert!(!wrong_grant.allows_channel_access("local:tick"));
        let no_matcher = policy(&[AppCapability::LocalSubscribe], AclSet::default());
        assert!(!no_matcher.allows_local_delivery("tick"));
        let scoped = policy(&[AppCapability::LocalSubscribe], acls);
        assert!(!scoped.allows_local_delivery("nope"));
        assert!(!scoped.allows_channel_access("local:nope"));
    }

    #[test]
    fn ephemeral_publish_requires_grant_and_matcher() {
        let acls = AclSet {
            ephemeral_publish: vec![
                ChannelMatcher::Prefix("protobar".to_string()),
                ChannelMatcher::Exact("status.ready".to_string()),
            ],
            ..AclSet::default()
        };
        // Covering matcher present, but missing the EphemeralPublish grant ⇒ deny.
        // A different publish grant must not authorize ephemeral publish.
        let wrong_grant = policy(&[AppCapability::MessagingPublish], acls.clone());
        assert!(!wrong_grant.allows_ephemeral_publish("protobar-demo"));
        // Grant held but empty publish list ⇒ deny-by-default.
        let no_matcher = policy(&[AppCapability::EphemeralPublish], AclSet::default());
        assert!(!no_matcher.allows_ephemeral_publish("protobar-demo"));
        // Grant + covering matcher ⇒ allow; each arm's happy and deny path.
        let granted = policy(&[AppCapability::EphemeralPublish], acls);
        assert!(granted.allows_ephemeral_publish("protobar-demo"));
        assert!(!granted.allows_ephemeral_publish("nope"));
        assert!(granted.allows_ephemeral_publish("status.ready"));
        assert!(!granted.allows_ephemeral_publish("status.ready.extra"));
    }

    #[test]
    fn local_publish_requires_grant_and_matcher() {
        let acls = AclSet {
            local_publish: vec![
                ChannelMatcher::Prefix("tick".to_string()),
                ChannelMatcher::Exact("timer.fire".to_string()),
            ],
            ..AclSet::default()
        };
        // Covering matcher present, but missing the LocalPublish grant ⇒ deny.
        // A different publish grant must not authorize local publish.
        let wrong_grant = policy(&[AppCapability::EphemeralPublish], acls.clone());
        assert!(!wrong_grant.allows_local_publish("tick.a"));
        // Grant held but empty publish list ⇒ deny-by-default.
        let no_matcher = policy(&[AppCapability::LocalPublish], AclSet::default());
        assert!(!no_matcher.allows_local_publish("tick.a"));
        // Grant + covering matcher ⇒ allow; each arm's happy and deny path.
        let granted = policy(&[AppCapability::LocalPublish], acls);
        assert!(granted.allows_local_publish("tick.a"));
        assert!(!granted.allows_local_publish("nope"));
        assert!(granted.allows_local_publish("timer.fire"));
        assert!(!granted.allows_local_publish("timer.fire.extra"));
    }

    #[test]
    fn allows_channel_access_dispatches_by_prefix() {
        // One policy carrying a covering matcher + transport grant for each
        // transport; `allows_channel_access` must route each address to the right one.
        let acls = AclSet {
            mqtt_subscribe: vec![MqttMatcher {
                client: "home".to_string(),
                topic_filter: "sensors/+/temp".to_string(),
            }],
            brenn_subscribe: vec![ChannelMatcher::Prefix("alerts".to_string())],
            ephemeral_subscribe: vec![ChannelMatcher::Prefix("protobar".to_string())],
            webhook: vec![WebhookMatcher {
                endpoint: "github".to_string(),
            }],
            ..AclSet::default()
        };
        let p = policy(
            &[
                AppCapability::MqttSubscribe,
                AppCapability::MessagingSubscribe,
                AppCapability::EphemeralSubscribe,
                AppCapability::Webhook,
            ],
            acls,
        );
        // mqtt: routes through allows_mqtt_delivery (covered ⇒ allow, uncovered ⇒ deny).
        assert!(p.allows_channel_access("mqtt:home:sensors/kitchen/temp"));
        assert!(!p.allows_channel_access("mqtt:home:sensors/kitchen/humidity"));
        assert!(!p.allows_channel_access("mqtt:office:sensors/kitchen/temp"));
        // brenn: routes through allows_brenn_delivery.
        assert!(p.allows_channel_access("brenn:alerts.high"));
        assert!(!p.allows_channel_access("brenn:status"));
        // ephemeral: routes through allows_ephemeral_delivery (scheme stripped,
        // bare-name match; covered ⇒ allow, uncovered ⇒ deny).
        assert!(p.allows_channel_access("ephemeral:protobar-demo"));
        assert!(!p.allows_channel_access("ephemeral:status"));
        // webhook: routes through allows_webhook_delivery (exact).
        assert!(p.allows_channel_access("webhook:github"));
        assert!(!p.allows_channel_access("webhook:gitlab"));
    }

    #[test]
    fn no_matcher_grants_a_publish_into_the_egress_namespace() {
        // Built in code, past the resolver that refuses such matchers.
        for matcher in [
            ChannelMatcher::Exact("egress/mqtt".to_string()),
            ChannelMatcher::Prefix("egress/".to_string()),
        ] {
            let p = policy(
                &[AppCapability::MessagingPublish],
                AclSet {
                    brenn_publish: vec![matcher, ChannelMatcher::Exact("alerts".to_string())],
                    ..AclSet::default()
                },
            );
            assert!(!p.allows_brenn_publish("egress/mqtt"));
            assert!(p.allows_brenn_publish("alerts"));
        }
    }

    #[test]
    fn a_port_channel_is_published_to_only_by_its_exact_entry() {
        let port = "egress/mqtt/home/port/etl/out";
        let exact = |name: &str| ChannelMatcher::Exact(name.to_string());
        let with = |grants: &[AppCapability], brenn_publish: Vec<ChannelMatcher>| {
            policy(
                grants,
                AclSet {
                    brenn_publish,
                    ..AclSet::default()
                },
            )
        };
        let p = with(&[AppCapability::MessagingPublish], vec![exact(port)]);
        assert!(p.allows_brenn_publish(port));
        assert!(!p.allows_brenn_publish("egress/mqtt/home/port/etl/other"));
        assert!(!p.allows_brenn_publish("egress/mqtt/home"));
        // The grant is still required.
        assert!(!with(&[], vec![exact(port)]).allows_brenn_publish(port));
        // A prefix entry never reaches the namespace, however it is spelled.
        for prefix in ["egress/", "egress/mqtt/home/", "egress/mqtt/home/port/etl/"] {
            let p = with(
                &[AppCapability::MessagingPublish],
                vec![ChannelMatcher::Prefix(prefix.to_string())],
            );
            assert!(!p.allows_brenn_publish(port), "{prefix}");
        }
        // An exact entry naming a client's own egress channel admits nothing.
        let client = with(
            &[AppCapability::MessagingPublish],
            vec![exact("egress/mqtt/home")],
        );
        assert!(!client.allows_brenn_publish("egress/mqtt/home"));
    }

    #[test]
    fn no_matcher_covers_an_app_result_inbox() {
        // Built in code, past the resolver that refuses such matchers: the rule
        // holds at the decision itself, for exact and prefix matchers alike.
        let acls = AclSet {
            brenn_subscribe: vec![
                ChannelMatcher::Exact("app-tool-results/pfin".to_string()),
                ChannelMatcher::Prefix("app-tool-results/".to_string()),
                ChannelMatcher::Prefix("tool-results/".to_string()),
            ],
            ..AclSet::default()
        };
        let p = policy(
            &[
                AppCapability::MessagingSubscribe,
                AppCapability::DynamicSubscribe,
            ],
            acls,
        );
        assert!(!p.allows_channel_access("brenn:app-tool-results/pfin"));
        assert!(!p.allows_channel_access("brenn:app-tool-results/graf"));
        assert!(!p.allows_brenn_dynamic_subscribe("app-tool-results/pfin"));
        assert!(!p.allows_brenn_delivery("app-tool-results/pfin"));
        // A component's result inbox stays reachable by its own prefix.
        assert!(p.allows_channel_access("brenn:tool-results/mailer"));
        assert!(p.allows_brenn_dynamic_subscribe("tool-results/mailer"));
    }

    #[test]
    fn allows_channel_access_denies_pwa_push_even_with_grant() {
        // pwa_push is egress-only: the access gate denies it unconditionally, even
        // for a policy that holds the PwaPush grant. Its tool surfaces are
        // authorized on the app's pwa_push config, not through this decision.
        let p = policy(&[AppCapability::PwaPush], AclSet::default());
        assert!(!p.allows_channel_access("pwa_push:alice"));
        assert!(!p.allows_channel_access("pwa_push:alice@laptop"));
    }

    #[test]
    fn allows_channel_access_denies_malformed_and_unknown_address() {
        // A policy that would grant broadly if the address parsed — proves the
        // deny comes from classification failure, not from a missing grant.
        let acls = AclSet {
            mqtt_subscribe: vec![MqttMatcher {
                client: "home".to_string(),
                topic_filter: "#".to_string(),
            }],
            brenn_subscribe: vec![ChannelMatcher::Prefix(String::new())],
            ephemeral_subscribe: vec![ChannelMatcher::Prefix(String::new())],
            ..AclSet::default()
        };
        let p = policy(
            &[
                AppCapability::MqttSubscribe,
                AppCapability::MessagingSubscribe,
                AppCapability::EphemeralSubscribe,
                AppCapability::Webhook,
            ],
            acls,
        );
        // Unknown / no prefix ⇒ deny.
        assert!(!p.allows_channel_access(""));
        assert!(!p.allows_channel_access("pwa:device"));
        assert!(!p.allows_channel_access("sensors/kitchen/temp"));
        // Malformed mqtt address (no client:topic separator) ⇒ deny, not panic.
        assert!(!p.allows_channel_access("mqtt:home-only-no-topic"));
        // Malformed mqtt address (empty topic) ⇒ deny.
        assert!(!p.allows_channel_access("mqtt:home:"));
        // A recognized `ephemeral:` prefix DOES classify and (with the broad
        // matcher + grant) is authorized — proving the denies above come from
        // classification failure, not a blanket deny of everything unlisted.
        assert!(p.allows_channel_access("ephemeral:anything"));
    }

    // --- Publish-side decisions: grant + covering matcher, the send
    //     analogue of the delivery family.

    #[test]
    fn brenn_publish_requires_grant_and_matcher() {
        // Both matcher arms (Exact + Prefix) on the same list, exercised through
        // the decision path — an inverted `ChannelMatcher::matches` dispatch would
        // be caught here, not only in the acl.rs unit test.
        let acls = AclSet {
            brenn_publish: vec![
                ChannelMatcher::Prefix("alerts".to_string()),
                ChannelMatcher::Exact("status.ready".to_string()),
            ],
            ..AclSet::default()
        };
        // Covering matcher present, but missing the MessagingPublish grant ⇒ deny.
        let no_grant = policy(&[AppCapability::MessagingSubscribe], acls.clone());
        assert!(!no_grant.allows_brenn_publish("alerts.high"));
        // Grant held but empty publish list ⇒ deny-by-default.
        let no_matcher = policy(&[AppCapability::MessagingPublish], AclSet::default());
        assert!(!no_matcher.allows_brenn_publish("alerts.high"));
        // Grant + covering matcher ⇒ allow; each arm's happy and deny path.
        let granted = policy(&[AppCapability::MessagingPublish], acls);
        // Prefix arm: covered ⇒ allow, uncovered ⇒ deny.
        assert!(granted.allows_brenn_publish("alerts.high"));
        assert!(!granted.allows_brenn_publish("status"));
        // Exact arm: exact channel ⇒ allow; a longer string sharing the prefix of
        // the Exact matcher ⇒ deny (proves Exact is not treated as Prefix).
        assert!(granted.allows_brenn_publish("status.ready"));
        assert!(!granted.allows_brenn_publish("status.ready.extra"));
    }

    fn mqtt_matcher(client: &str, topic_filter: &str) -> MqttMatcher {
        MqttMatcher {
            client: client.to_string(),
            topic_filter: topic_filter.to_string(),
        }
    }

    #[test]
    fn mqtt_publish_requires_grant_and_matcher() {
        let acls = AclSet {
            mqtt_publish: vec![mqtt_matcher("home", "a/+/set")],
            ..AclSet::default()
        };
        // Listed client and topic, but missing the MqttPublish grant ⇒ deny.
        let no_grant = policy(&[AppCapability::MqttSubscribe], acls.clone());
        assert!(!no_grant.allows_mqtt_publish("home", "a/x/set"));
        // Grant held but empty publish list ⇒ deny-by-default.
        let no_matcher = policy(&[AppCapability::MqttPublish], AclSet::default());
        assert!(!no_matcher.allows_mqtt_publish("home", "a/x/set"));
        // Grant + a matcher whose filter matches the topic ⇒ allow.
        let granted = policy(&[AppCapability::MqttPublish], acls);
        assert!(granted.allows_mqtt_publish("home", "a/x/set"));
        // Same client, topic outside the filter ⇒ deny.
        assert!(!granted.allows_mqtt_publish("home", "a/x/get"));
        assert!(!granted.allows_mqtt_publish("home", "a/x/set/more"));
        // Topic the filter would admit, but on another client ⇒ deny.
        assert!(!granted.allows_mqtt_publish("office", "a/x/set"));
    }

    #[test]
    fn mqtt_publish_multi_level_wildcard_skips_dollar_topics() {
        let hash = policy(
            &[AppCapability::MqttPublish],
            AclSet {
                mqtt_publish: vec![mqtt_matcher("home", "#")],
                ..AclSet::default()
            },
        );
        assert!(hash.allows_mqtt_publish("home", "a/b"));
        assert!(!hash.allows_mqtt_publish("home", "$SYS/x"));

        let plus = policy(
            &[AppCapability::MqttPublish],
            AclSet {
                mqtt_publish: vec![mqtt_matcher("home", "+/x")],
                ..AclSet::default()
            },
        );
        assert!(plus.allows_mqtt_publish("home", "a/x"));
        assert!(!plus.allows_mqtt_publish("home", "$SYS/x"));

        let sys = policy(
            &[AppCapability::MqttPublish],
            AclSet {
                mqtt_publish: vec![mqtt_matcher("home", "$SYS/#")],
                ..AclSet::default()
            },
        );
        assert!(sys.allows_mqtt_publish("home", "$SYS/x"));
        assert!(!sys.allows_mqtt_publish("home", "a/b"));
    }

    /// A subscribe entry whose first level is `#` or `+` covers no filter whose
    /// first level starts with `$`, for a dynamic subscribe and for channel
    /// access alike; an entry that spells the `$` first level does.
    #[test]
    fn mqtt_subscribe_leading_wildcard_skips_dollar_filters() {
        let subscriber = |filter: &str| {
            policy(
                &[
                    AppCapability::DynamicSubscribe,
                    AppCapability::MqttSubscribe,
                ],
                AclSet {
                    mqtt_subscribe: vec![mqtt_matcher("home", filter)],
                    ..AclSet::default()
                },
            )
        };

        let hash = subscriber("#");
        for denied in ["$SYS/#", "$SYS/broker", "$share/g/a"] {
            assert!(
                !hash.allows_mqtt_dynamic_subscribe("home", denied),
                "`#` must not cover {denied:?}",
            );
        }
        for admitted in ["#", "a/#", "a/b"] {
            assert!(
                hash.allows_mqtt_dynamic_subscribe("home", admitted),
                "`#` must cover {admitted:?}",
            );
        }
        assert!(!hash.allows_channel_access("mqtt:home:$SYS/#"));
        assert!(hash.allows_channel_access("mqtt:home:#"));
        assert!(hash.allows_channel_access("mqtt:home:a/#"));

        let plus = subscriber("+/x");
        assert!(!plus.allows_mqtt_dynamic_subscribe("home", "$SYS/x"));
        assert!(plus.allows_mqtt_dynamic_subscribe("home", "a/x"));

        let sys = subscriber("$SYS/#");
        assert!(sys.allows_mqtt_dynamic_subscribe("home", "$SYS/#"));
        assert!(sys.allows_mqtt_dynamic_subscribe("home", "$SYS/broker"));
        assert!(!sys.allows_mqtt_dynamic_subscribe("home", "a/b"));
    }

    #[test]
    fn mqtt_publish_entries_for_one_client_are_a_union() {
        let granted = policy(
            &[AppCapability::MqttPublish],
            AclSet {
                mqtt_publish: vec![
                    mqtt_matcher("home", "lights/+/set"),
                    mqtt_matcher("home", "blinds/cmd"),
                    mqtt_matcher("office", "door/open"),
                ],
                ..AclSet::default()
            },
        );
        assert!(granted.allows_mqtt_publish("home", "lights/hall/set"));
        assert!(granted.allows_mqtt_publish("home", "blinds/cmd"));
        assert!(!granted.allows_mqtt_publish("home", "door/open"));
        assert!(granted.allows_mqtt_publish("office", "door/open"));
        assert!(!granted.allows_mqtt_publish("office", "blinds/cmd"));
    }
}
