//! Shared publish-gate building blocks.
//!
//! Each helper is one gate the durable and ephemeral publish pipelines both
//! apply; they are composed separately per pipeline (no merged result enum) so
//! each maps to its own outcome type. The helpers hold no orchestration — they
//! answer one question apiece (well-formed? sender resolves? ACL covers? body
//! within cap?) and leave sequencing and result mapping to the caller.

use indexmap::IndexMap;

use crate::access::AppPolicy;
use crate::config::AppConfig;
use crate::messaging::{AttachKind, AttachScope, ChannelScheme, MessageBody, is_unreserved_name};
use brenn_envelope::grants::AppCapability;

/// Strip `scheme`'s prefix from `addr` and validate the bare name: the prefix
/// must be present and the remainder a well-formed name
/// (`is_unreserved_name`). Returns the bare name on success.
pub fn well_formed_name(addr: &str, scheme: ChannelScheme) -> Option<&str> {
    let name = addr.strip_prefix(scheme.prefix())?;
    if !is_unreserved_name(name) {
        return None;
    }
    Some(name)
}

/// The bare name of `addr` as `attacher` may publish it: a well-formed name
/// ([`well_formed_name`]), or, for a surface's session, the name of a port
/// channel one of that surface's instances owns, every part of it
/// well-formed. A remote's session, and a publisher that is no attacher
/// (`None`), get [`well_formed_name`]'s answer.
///
/// The one exception to the attach plane's shape gate: every other name with
/// a `/` stays refused, so no attacher reaches another surface's port channel,
/// a consumer's, or a client's egress channel by spelling it.
pub fn attach_publishable_name<'a>(
    addr: &'a str,
    scheme: ChannelScheme,
    attacher: Option<AttachScope<'_>>,
) -> Option<&'a str> {
    if let Some(name) = well_formed_name(addr, scheme) {
        return Some(name);
    }
    let surface = match attacher? {
        AttachScope {
            kind: AttachKind::Surface,
            slug,
        } => slug,
        AttachScope {
            kind: AttachKind::Remote,
            ..
        } => return None,
    };
    let name = addr.strip_prefix(ChannelScheme::Brenn.prefix())?;
    if scheme != ChannelScheme::Brenn {
        return None;
    }
    let (client, owner, port) = crate::messaging::mqtt_port_channel(name)?;
    let crate::messaging::PortOwner::Surface {
        surface: owner_surface,
        instance,
    } = &owner
    else {
        return None;
    };
    (owner_surface == surface
        && [client, owner_surface.as_str(), instance.as_str(), port]
            .iter()
            .all(|part| is_unreserved_name(part)))
    .then_some(name)
}

/// Layer-1 sender gate: the app named `slug` must exist and hold `grant`.
/// Returns the resolved `AppConfig` so the caller can read its policy/budget.
pub fn resolve_publish_sender<'a>(
    apps: &'a IndexMap<String, AppConfig>,
    slug: &str,
    grant: AppCapability,
) -> Option<&'a AppConfig> {
    apps.get(slug).filter(|app| app.policy.has_grant(grant))
}

/// Layer-2 policy gate: dispatch on `scheme` to the matching publish-ACL check
/// against the bare channel `name`. The pub/sub schemes each carry a per-scheme
/// publish ACL (`brenn_publish`, `ephemeral_publish`, `local_publish`);
/// `mqtt:`/`webhook:`/`pwa_push:` are not publishable through this gate and deny
/// here. A publish to an `mqtt:` topic is decided by the bus's MQTT admission
/// (`Messenger::admit_mqtt` in `brenn-messaging`), which reads
/// `AppPolicy::allows_mqtt_publish` and never asks this function; the `mqtt:`
/// arm answers `false` so that a reply target or a component output is never
/// admitted here by an MQTT ACL. `webhook:` and `pwa_push:` are not pub/sub
/// targets.
pub fn publish_acl_allows(policy: &AppPolicy, scheme: ChannelScheme, name: &str) -> bool {
    match scheme {
        ChannelScheme::Brenn => policy.allows_brenn_publish(name),
        ChannelScheme::Ephemeral => policy.allows_ephemeral_publish(name),
        ChannelScheme::Local => policy.allows_local_publish(name),
        ChannelScheme::Mqtt | ChannelScheme::Webhook | ChannelScheme::PwaPush => false,
    }
}

/// Reply-target visibility gate: is `addr` (bare name `name`, scheme `scheme`)
/// within the sender's legitimate visibility — the union of its publish
/// allowlist and its delivery scope? A reply target is a channel the sender may
/// name in `to` or may legitimately receive deliveries on. Every reply_to gate
/// (durable publish, message edit, automation create/edit) composes visibility
/// through this one predicate so the rule has a single definition and the
/// oracle-closure invariant cannot drift between the create-time pre-checks and
/// the publish-time gate.
pub fn reply_to_visible(policy: &AppPolicy, scheme: ChannelScheme, name: &str, addr: &str) -> bool {
    publish_acl_allows(policy, scheme, name) || policy.allows_channel_access(addr)
}

/// The body exceeded the size cap. Carries the observed and permitted lengths
/// for the caller's outcome mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodySizeExceeded {
    pub len: usize,
    pub max: usize,
}

/// Body-size cap on the body's raw byte count, for every kind of body:
/// `body.len() > max` is rejected (`len == max` is allowed). The content type
/// does not count toward the cap.
pub fn check_body_size(body: &MessageBody, max: usize) -> Result<(), BodySizeExceeded> {
    let len = body.len();
    if len > max {
        return Err(BodySizeExceeded { len, max });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::acl::ChannelMatcher;
    use crate::messaging::test_support::test_app_config;

    #[test]
    fn well_formed_name_brenn_strips_prefix() {
        assert_eq!(
            well_formed_name("brenn:orders.new", ChannelScheme::Brenn),
            Some("orders.new")
        );
    }

    #[test]
    fn well_formed_name_ephemeral_strips_prefix() {
        assert_eq!(
            well_formed_name("ephemeral:protobar", ChannelScheme::Ephemeral),
            Some("protobar")
        );
    }

    #[test]
    fn well_formed_name_rejects_wrong_scheme() {
        assert_eq!(well_formed_name("brenn:x", ChannelScheme::Ephemeral), None);
        assert_eq!(well_formed_name("ephemeral:x", ChannelScheme::Brenn), None);
    }

    #[test]
    fn well_formed_name_rejects_missing_prefix() {
        assert_eq!(well_formed_name("orders", ChannelScheme::Brenn), None);
    }

    #[test]
    fn well_formed_name_rejects_empty_name() {
        assert_eq!(well_formed_name("brenn:", ChannelScheme::Brenn), None);
        assert_eq!(
            well_formed_name("ephemeral:", ChannelScheme::Ephemeral),
            None
        );
    }

    #[test]
    fn well_formed_name_rejects_disallowed_chars() {
        // Space, slash, and colon are outside the unreserved set.
        assert_eq!(well_formed_name("brenn:a b", ChannelScheme::Brenn), None);
        assert_eq!(well_formed_name("brenn:a/b", ChannelScheme::Brenn), None);
        assert_eq!(
            well_formed_name("ephemeral:a:b", ChannelScheme::Ephemeral),
            None
        );
    }

    #[test]
    fn well_formed_name_accepts_full_unreserved_set() {
        assert_eq!(
            well_formed_name("brenn:A-Za-z0-9._~", ChannelScheme::Brenn),
            Some("A-Za-z0-9._~")
        );
    }

    #[test]
    fn address_scheme_prefix() {
        assert_eq!(ChannelScheme::Brenn.prefix(), "brenn:");
        assert_eq!(ChannelScheme::Ephemeral.prefix(), "ephemeral:");
    }

    #[test]
    fn an_attacher_publishes_its_own_surfaces_port_channel_only() {
        let own = "brenn:egress/mqtt/home/surface/desk/lamp/command";
        let brenn = ChannelScheme::Brenn;
        assert_eq!(
            attach_publishable_name(own, brenn, Some(AttachScope::surface("desk"))),
            Some("egress/mqtt/home/surface/desk/lamp/command")
        );
        assert_eq!(
            attach_publishable_name(own, brenn, Some(AttachScope::surface("hall"))),
            None
        );
        assert_eq!(attach_publishable_name(own, brenn, None), None);
        assert_eq!(
            attach_publishable_name(own, brenn, Some(AttachScope::remote("desk"))),
            None
        );
        for refused in [
            "brenn:egress/mqtt/home/port/desk/command",
            "brenn:egress/mqtt/home",
            "brenn:egress/mqtt/home/surface/desk/la mp/command",
            "brenn:egress/mqtt/home/surface/desk/lamp/command\n",
            "brenn:a/b",
        ] {
            assert_eq!(
                attach_publishable_name(refused, brenn, Some(AttachScope::surface("desk"))),
                None,
                "{refused:?}"
            );
        }
        assert_eq!(
            attach_publishable_name(
                "ephemeral:egress/mqtt/home/surface/desk/lamp/command",
                ChannelScheme::Ephemeral,
                Some(AttachScope::surface("desk"))
            ),
            None
        );
        for attacher in [
            None,
            Some(AttachScope::remote("peer")),
            Some(AttachScope::surface("desk")),
        ] {
            assert_eq!(
                attach_publishable_name("brenn:orders", brenn, attacher),
                Some("orders")
            );
        }
    }

    fn app_with_policy(slug: &str, policy: AppPolicy) -> (String, AppConfig) {
        let mut app = test_app_config(slug, None, vec![]);
        app.policy = std::sync::Arc::new(policy);
        (slug.to_string(), app)
    }

    #[test]
    fn resolve_publish_sender_requires_grant() {
        let mut apps = IndexMap::new();
        let (slug, cfg) = app_with_policy(
            "publisher",
            AppPolicy::with_grants(&[AppCapability::EphemeralPublish]),
        );
        apps.insert(slug, cfg);

        // Present with the grant → resolved.
        assert!(
            resolve_publish_sender(&apps, "publisher", AppCapability::EphemeralPublish).is_some()
        );
        // Present without the requested grant → None (grant filtering).
        assert!(
            resolve_publish_sender(&apps, "publisher", AppCapability::MessagingPublish).is_none()
        );
        // Absent slug → None.
        assert!(
            resolve_publish_sender(&apps, "missing", AppCapability::EphemeralPublish).is_none()
        );
    }

    #[test]
    fn publish_acl_allows_dispatches_by_scheme() {
        let mut policy = AppPolicy::with_grants(&[
            AppCapability::MessagingPublish,
            AppCapability::EphemeralPublish,
        ]);
        policy.acls.brenn_publish = vec![ChannelMatcher::Exact("orders".to_string())];
        policy.acls.ephemeral_publish = vec![ChannelMatcher::Exact("protobar".to_string())];

        assert!(publish_acl_allows(&policy, ChannelScheme::Brenn, "orders"));
        assert!(!publish_acl_allows(
            &policy,
            ChannelScheme::Brenn,
            "protobar"
        ));
        assert!(publish_acl_allows(
            &policy,
            ChannelScheme::Ephemeral,
            "protobar"
        ));
        assert!(!publish_acl_allows(
            &policy,
            ChannelScheme::Ephemeral,
            "orders"
        ));
        // Non-bus schemes are never publishable through this gate, regardless of ACL.
        assert!(!publish_acl_allows(&policy, ChannelScheme::Mqtt, "orders"));
        assert!(!publish_acl_allows(
            &policy,
            ChannelScheme::Webhook,
            "orders"
        ));
        assert!(!publish_acl_allows(
            &policy,
            ChannelScheme::PwaPush,
            "orders"
        ));
    }

    #[test]
    fn check_body_size_boundary() {
        // len == max is allowed.
        assert_eq!(check_body_size(&"abcd".into(), 4), Ok(()));
        // len < max is allowed.
        assert_eq!(check_body_size(&"ab".into(), 4), Ok(()));
        // len == max + 1 is rejected (mirrors the durable `>` comparison).
        assert_eq!(
            check_body_size(&"abcde".into(), 4),
            Err(BodySizeExceeded { len: 5, max: 4 })
        );
    }

    /// A non-text body is measured by its raw bytes; its content type, however
    /// long, is not counted.
    #[test]
    fn check_body_size_counts_raw_bytes_of_a_non_text_body() {
        let ct = "application/x-a-rather-long-content-type-name-that-exceeds-the-cap";
        let at_cap = MessageBody::from_parts(Some(ct), &[0xff, 0x00, 0xfe, 0x80])
            .expect("a well-formed binary body");
        assert_eq!(check_body_size(&at_cap, 4), Ok(()));
        let over = MessageBody::from_parts(Some(ct), &[0xff, 0x00, 0xfe, 0x80, 0x01])
            .expect("a well-formed binary body");
        assert_eq!(
            check_body_size(&over, 4),
            Err(BodySizeExceeded { len: 5, max: 4 })
        );
    }
}
