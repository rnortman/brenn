//! `RemoteProfile` lowering tests, driven off real resolved `remote` blocks so
//! the authoring shape and the authority answers are proved together.

use std::path::Path;

use brenn_lib::access::raw::ChannelMatcherRaw;
use brenn_lib::config::{remote_exact_ceiling, remote_fleet, remote_prefix_ceiling, remote_raw};
use brenn_lib::messaging::AttachGrant;
use brenn_lib::messaging::config::MessagingGlobalConfig;
use brenn_lib::messaging::remote::{
    DEFAULT_REMOTE_MAX_SESSIONS, DEFAULT_REMOTE_MAX_SUBSCRIPTIONS, RemoteConfigRaw, resolve_remotes,
};

use super::*;

/// A 0600 token file, written fresh per fixture so resolution exercises the real
/// mode-checked load rather than a stubbed token.
fn write_token() -> tempfile::NamedTempFile {
    use std::io::Write as _;
    let mut f = tempfile::NamedTempFile::new().unwrap();
    f.write_all(b"s3cret-token\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(f.path(), std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    f
}

/// Resolve one `remote` and lower it. The block is built around a freshly
/// written token file, whose handle is returned alongside so the caller holds it
/// open for the length of the test.
fn build(block: impl FnOnce(&Path) -> RemoteConfigRaw) -> (RemoteProfile, tempfile::NamedTempFile) {
    let token = write_token();
    let raw = block(token.path());
    let resolved = resolve_remotes(&[raw], &MessagingGlobalConfig::default());
    (RemoteProfile::build(&resolved[0]), token)
}

fn fleet() -> (RemoteProfile, tempfile::NamedTempFile) {
    build(remote_fleet)
}

fn facts(push_depth: u64, retain_depth: u64) -> SubscriptionFacts {
    SubscriptionFacts {
        push_depth,
        retain_depth,
    }
}

/// **The matcher is the authority, not an enumeration.** A conversation id the
/// operator never wrote — and could not have, since the conversation is created
/// at runtime — is admitted at the prefix entry's ceilings, on both schemes.
#[test]
fn a_prefix_grant_admits_a_channel_no_operator_enumerated() {
    let (profile, _token) = fleet();
    assert_eq!(
        profile.subscribable("brenn:chat.app.home.out.4271"),
        Some(facts(8, 64))
    );
    assert_eq!(
        profile.subscribable("ephemeral:chat.app.home.stream.4271"),
        Some(facts(32, 32))
    );
    assert_eq!(
        profile.subscribable("brenn:chat.app.home.roster"),
        Some(facts(1, 1))
    );
}

/// **The scheme is half the question.** The ephemeral prefix and the durable
/// prefix are separate ACLs, so naming one scheme's channel under the other's
/// address answers the same "not yours" as an address nobody granted.
#[test]
fn the_two_subscribe_acls_do_not_leak_across_schemes() {
    let (profile, _token) = fleet();
    assert_eq!(profile.subscribable("ephemeral:chat.app.home.out.1"), None);
    assert_eq!(profile.subscribable("brenn:chat.app.home.stream.1"), None);
    assert_eq!(profile.subscribable("brenn:chat.app.other.out.1"), None);
    // The inbound leaves are publish rights only; nothing may subscribe them.
    assert_eq!(profile.subscribable("brenn:chat.app.home.in.1"), None);
}

/// **A confined channel is nobody's over the network.** `local:` belongs to the
/// host that holds it, and neither direction admits one however the matchers
/// read — nor does an address carrying no scheme at all.
#[test]
fn confined_and_unschemed_addresses_are_refused_in_both_directions() {
    let (profile, _token) = build(|token| RemoteConfigRaw {
        subscribe_acl: vec![remote_prefix_ceiling("a.", 4, 4)],
        publish_acl: vec![ChannelMatcherRaw::Prefix("a.".to_string())],
        ..remote_raw(
            "greedy",
            token,
            &[AttachGrant::Subscribe, AttachGrant::Publish],
        )
    });
    for address in ["local:a.confined", "a.bare", "mqtt:a.x", "webhook:a.x", ""] {
        assert_eq!(profile.subscribable(address), None, "subscribe {address}");
        assert!(!profile.publishable(None, address), "publish {address}");
    }
}

/// **Overlapping entries fold by max, per knob.** An operator who writes a broad
/// prefix and a deeper exact entry under it means the deeper number for that one
/// channel, and the two knobs fold independently.
#[test]
fn overlapping_entries_fold_by_max_per_knob() {
    let (profile, _token) = build(|token| RemoteConfigRaw {
        subscribe_acl: vec![
            remote_prefix_ceiling("chat.", 4, 128),
            remote_exact_ceiling("chat.deep", 32, 8),
        ],
        ..remote_raw("folder", token, &[AttachGrant::Subscribe])
    });
    assert_eq!(
        profile.subscribable("brenn:chat.deep"),
        Some(facts(32, 128))
    );
    assert_eq!(
        profile.subscribable("brenn:chat.other"),
        Some(facts(4, 128))
    );
}

/// **One principal, no sub-identities.** A remote publishes as itself; a named
/// attribution is refused on a channel it would otherwise be allowed, so the
/// refusal is the attribution's and not the channel's.
#[test]
fn a_named_attribution_is_refused_on_a_granted_channel() {
    let (profile, _token) = fleet();
    assert!(profile.publishable(None, "brenn:chat.app.home.in.9"));
    assert!(!profile.publishable(Some("brain"), "brenn:chat.app.home.in.9"));
    assert_eq!(
        profile
            .admit_attribution(None)
            .map(|id| id.as_str().to_string()),
        Some("remote:pod-kitchen".to_string())
    );
    assert!(profile.admit_attribution(Some("brain")).is_none());
    assert_eq!(profile.attacher().as_str(), "remote:pod-kitchen");
}

/// **Publish rights are ACL-shaped too.** Both schemes' publish ACLs answer from
/// the resolved policy, and a channel outside them is refused.
#[test]
fn publish_answers_come_from_the_resolved_policy() {
    let (profile, _token) = fleet();
    assert!(profile.publishable(None, "ephemeral:chat.app.home.wake.9"));
    assert!(!profile.publishable(None, "brenn:chat.app.home.wake.9"));
    assert!(!profile.publishable(None, "ephemeral:chat.app.home.in.9"));
    assert!(!profile.publishable(None, "brenn:chat.app.other.in.9"));
    // The subscribe side grants this one; publishing onto it is a separate right
    // the operator did not write.
    assert!(!profile.publishable(None, "brenn:chat.app.home.roster"));
}

/// **A remote owns no port.** Every channel it may publish, and every one it
/// may not, answers no form, so a parameter, a stated option and an id seed
/// are each a violation on its session.
#[test]
fn no_channel_is_a_remotes_port() {
    let (profile, _token) = fleet();
    for channel in [
        "ephemeral:chat.app.home.wake.9",
        "brenn:chat.app.home.roster",
        "brenn:egress/mqtt/home/port/lamp/command",
    ] {
        assert!(profile.port_forms(None, channel).is_none(), "{channel}");
        assert!(
            profile.port_forms(Some("brain"), channel).is_none(),
            "{channel}"
        );
    }
}

/// **A deprovision race is never a broken invariant.** Every channel a remote
/// touches is runtime-provisioned, so the posture is `Diagnostic` throughout —
/// there is no channel whose refusal should take the process down.
#[test]
fn every_channel_carries_the_diagnostic_posture() {
    let (profile, _token) = fleet();
    for channel in [
        "brenn:chat.app.home.in.1",
        "ephemeral:chat.app.home.wake.1",
        "brenn:nothing-granted",
    ] {
        assert_eq!(profile.publish_posture(channel), PublishPosture::Diagnostic);
    }
}

/// **The runtime entry carries the profile's ceilings, not the wire's.** Two
/// sessions of one remote must mint the same entry, so the depths come off the
/// ACL and the kind names the slug.
#[test]
fn the_runtime_entry_is_minted_from_the_acl_ceilings() {
    let (profile, _token) = fleet();
    let entry = profile
        .runtime_entry("brenn:chat.app.home.out.4271")
        .expect("a granted channel mints an entry");
    assert!(matches!(
        &entry.kind,
        SubscriberEntryKind::Remote(slug) if slug == "pod-kitchen"
    ));
    assert_eq!(entry.push_depth, Depth::Bounded(8));
    assert_eq!(entry.retain_depth, Depth::Bounded(64));
    assert_eq!(entry.noise, NoiseLevel::Metered);
    assert!(entry.wake_min.is_none(), "an attacher is eagerly woken");

    let ephemeral = profile
        .runtime_entry("ephemeral:chat.app.home.stream.7")
        .expect("a granted ephemeral channel mints an entry");
    assert_eq!(ephemeral.push_depth, Depth::Bounded(32));
    assert_eq!(ephemeral.retain_depth, Depth::Bounded(32));
}

/// **No entry without a grant.** The entry hook answers exactly where
/// `subscribable` does, so nothing the attacher may not hold can reach the
/// directory through it.
#[test]
fn an_ungranted_channel_mints_no_entry() {
    let (profile, _token) = fleet();
    assert!(
        profile
            .runtime_entry("brenn:chat.app.other.out.1")
            .is_none()
    );
    assert!(profile.runtime_entry("local:secret").is_none());
    // Publish-only channels are not subscriptions and mint nothing.
    assert!(profile.runtime_entry("brenn:chat.app.home.in.1").is_none());
}

/// **The caps are the operator's numbers, and the two session grains collapse.**
/// The account behind a remote attachment is the remote, so per-account and
/// per-attacher are one number.
#[test]
fn the_caps_come_from_config_and_the_session_grains_collapse() {
    let (profile, _token) = fleet();
    assert_eq!(
        profile.session_caps(),
        SessionCaps {
            per_attacher: DEFAULT_REMOTE_MAX_SESSIONS as usize,
            per_account: DEFAULT_REMOTE_MAX_SESSIONS as usize,
        }
    );
    assert_eq!(
        profile.max_active_subscriptions(),
        DEFAULT_REMOTE_MAX_SUBSCRIPTIONS as usize
    );

    let (tight, _token) = build(|token| RemoteConfigRaw {
        subscribe_acl: vec![remote_prefix_ceiling("a.", 1, 1)],
        max_sessions: Some(1),
        max_subscriptions: Some(3),
        ..remote_raw("strict", token, &[AttachGrant::Subscribe])
    });
    assert_eq!(
        tight.session_caps(),
        SessionCaps {
            per_attacher: 1,
            per_account: 1,
        }
    );
    assert_eq!(tight.max_active_subscriptions(), 3);
}

/// **The subscribe burst holds a full reconcile.** A remote at its subscription
/// cap that swaps its whole set — every held channel unsubscribed, every new one
/// subscribed — must not be killed for doing exactly what the roster told it to.
#[test]
fn the_subscribe_burst_admits_a_whole_reconcile() {
    let (profile, _token) = build(|token| RemoteConfigRaw {
        subscribe_acl: vec![remote_prefix_ceiling("a.", 1, 1)],
        max_subscriptions: Some(40),
        ..remote_raw("churner", token, &[AttachGrant::Subscribe])
    });
    assert_eq!(profile.subscribe_burst(), 80);
    assert!(profile.subscribe_burst() as usize >= 2 * profile.max_active_subscriptions());
}

/// **The alert plane and the publish bucket are grants, and deny-by-default.**
#[test]
fn the_alert_grant_and_publish_bucket_are_the_operators() {
    let (granted, _token) = build(|token| RemoteConfigRaw {
        publish_acl: vec![ChannelMatcherRaw::Prefix("a.".to_string())],
        publish_burst: Some(7),
        publish_per_sec: Some(3),
        ..remote_raw("pager", token, &[AttachGrant::Alert, AttachGrant::Publish])
    });
    assert!(granted.alert_granted());
    assert_eq!(
        granted.publish_rate(),
        PublishRate {
            burst: 7,
            per_sec: 3
        }
    );

    let (silent, _token) = build(|token| RemoteConfigRaw {
        publish_acl: vec![ChannelMatcherRaw::Prefix("a.".to_string())],
        ..remote_raw("quiet", token, &[AttachGrant::Publish])
    });
    assert!(!silent.alert_granted());
}

/// **A remote has the blob door; it may create blobs only with publish
/// authority of either scheme.**
#[test]
fn the_blob_grant_uploads_only_with_publish_authority() {
    let (publisher, _token) = fleet();
    assert_eq!(publisher.blob_grant(), Some(BlobGrant { upload: true }));

    let (ephemeral, _token) = build(|token| RemoteConfigRaw {
        ephemeral_publish_acl: vec![ChannelMatcherRaw::Prefix("cam.".to_string())],
        ..remote_raw("camera", token, &[AttachGrant::EphemeralPublish])
    });
    assert_eq!(ephemeral.blob_grant(), Some(BlobGrant { upload: true }));

    let (reader, _token) = build(|token| RemoteConfigRaw {
        subscribe_acl: vec![remote_prefix_ceiling("cam.", 4, 4)],
        ..remote_raw("viewer", token, &[AttachGrant::Subscribe])
    });
    assert_eq!(reader.blob_grant(), Some(BlobGrant { upload: false }));
}

/// **No parked-set mirrors without an attribution to hold one.** The seeding
/// sequence walks an empty list, and the budget scope is the operator's slug.
#[test]
fn a_remote_seeds_no_deferred_views() {
    let (profile, _token) = fleet();
    assert!(profile.deferred_view_targets().is_empty());
    assert_eq!(
        profile.attach_scope(),
        brenn_lib::messaging::AttachScope::remote("pod-kitchen")
    );
}

/// **A deprovision race may never take the server down on this route.** A
/// remote's targets are minted at runtime, so a flush entry naming one that
/// vanished under it is the operator's own topology moving, not the server
/// disagreeing with itself. This is the answer the batch path reads to choose
/// between dropping the entry and panicking.
#[test]
fn a_vanished_target_is_a_race_for_a_remote() {
    let (profile, _token) = fleet();
    assert_eq!(
        profile.missing_channel_posture(),
        MissingChannelPosture::Race
    );
}
