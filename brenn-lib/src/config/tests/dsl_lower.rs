//! Lowering a derived `.brenn` document to a [`BrennConfig`].
//!
//! The shape of every test here is the same claim: a `.brenn` document lowers to
//! the `BrennConfig` written out beside it. The expected value is stated as a
//! Rust literal, so the assertion runs against what the runtime will actually
//! see — everything downstream of `load_config` is provenance-blind.
//!
//! Whole-struct equality is the default, and deliberately so: it is what catches
//! a lowering arm setting a field the document never stated.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;

use brenn_dsl::diag::{Diagnostic, render_all};
use brenn_dsl::{processor_needs, surface_any};
use brenn_envelope::fuel::FuelFigures;
use brenn_surface_schema::LogLevel;

use crate::access::raw::{AppAclRaw, ChannelMatcherRaw, MqttMatcherRaw, WebhookMatcherRaw};
use crate::config::alerting::{AlertingConfig, MailConfig, NtfyConfig, default_subject_label};
use crate::config::api_key_provider::{ApiKeyAccountRaw, ApiKeyProviderRaw, ApiKeySourceRaw};
use crate::config::app::AppConfigRaw;
use crate::config::attachment::{
    AttachmentHandlerConfig, AttachmentTargetRaw, default_timeout_secs,
};
use crate::config::automation::AutomationGlobalConfig;
use crate::config::claude_defaults::ClaudeDefaultsConfig;
use crate::config::claude_profile::{
    AppClaudeProfiles, ClaudeCredentialFile, ClaudeProfileRaw, KeyProfileSettings,
};
use crate::config::container::{ContainerConfig, default_container_home};
use crate::config::context_facts::ContextFactsConfig;
use crate::config::events::EventsConfig;
use crate::config::hooks::{PostPullHooksConfig, StartHooksConfig, StartupHooksConfig};
use crate::config::llm_chat::LlmChatConfig;
use crate::config::logging::{LevelFilter, LoggingConfig};
use crate::config::mcp::McpServerConfig;
use crate::config::oauth_provider::{DEFAULT_MAX_RESPONSE_BYTES, OAuthProviderRaw};
use crate::config::observability::{ObservabilityConfig, UsageObservabilityConfig};
use crate::config::repo::{AccessLevel, MountConfigRaw, RepoDeclRaw, RepoSyncConfig, default_true};
use crate::config::security::SecurityConfig;
use crate::config::server::{DatabaseConfig, ServerConfig};
use crate::config::surface_description::SurfaceDescriptionConfig;
use crate::config::wasm::WasmConfig;
use crate::config::watchdog::WatchdogConfig;
use crate::config::{
    BrennConfig, CLAUDE_CODE_ENTRYPOINT_VAR, CLAUDE_OAUTH_TOKEN_VAR, OUTRANKING_CREDENTIAL_VARS,
    PACKAGED_MODULE, config_from_dsl, lower_document, lower_tree, sole_refusal,
};
use crate::messaging::AttachGrant;
use crate::messaging::ComponentGrant;
use crate::messaging::Urgency;
use crate::messaging::WakeMin;
use crate::messaging::config::{
    ChannelConfigRaw, Depth, LinkConfigRaw, LinkEndpointRaw, LinkHostRaw, MessagingConfigRaw,
    MessagingGlobalConfig, MessagingSubscriptionRaw, NoiseLevel, ProvidedToolDecl, SendRate, Sink,
    SurfaceCallRaw, SurfaceComponentRaw, SurfaceConfigRaw, SurfaceIoPortRaw, SurfaceOutputRaw,
    SurfaceSubscriptionRaw, WasmConsumerCallRaw, WasmConsumerConfigRaw, WasmConsumerIoPortRaw,
    WasmConsumerMqttOutputRaw, WasmConsumerOutputRaw, WasmConsumerSubscriptionRaw,
};
use crate::messaging::remote::{RemoteConfigRaw, RemoteSubscribeAclRaw};
use crate::mqtt::config::{
    MqttClientConfigRaw, default_backoff_initial, default_backoff_max, default_client_urgency,
    default_inbound_payload_cap, default_outbound_payload_cap, default_stop_wait,
    default_subscription_qos, default_tls_version_min,
};
use crate::pwa_push::config::PwaPushGlobalConfig;
use crate::webhook::config::{
    AppWebhookSubscriptionRaw, ReplayProtectionConfigRaw, WebhookEndpointConfigRaw,
    WebhookKeyConfigRaw, WebhookSignatureConfigRaw, WebhookTokenConfigRaw, default_content_type,
    default_hmac_algorithm, default_transport_ceiling,
};
use brenn_envelope::grants::AppCapability;

/// The document lowers, and to exactly `expected`.
///
/// Every consumer's `spec_sha256` is checked against the document's own hash
/// first and then cleared, so the structural comparison below is written
/// against `expected` literals that state nothing about content hashes. A
/// document that fences no packaged module declares its classes in itself, so
/// the document's own hash is what every class in it carries.
fn assert_lowers(document: &str, expected: BrennConfig) {
    let mut actual = config_from_dsl(document);
    let document_hash = brenn_dsl::source_sha256(&crate::config::declaring_text(document));
    for consumer in &mut actual.wasm_consumers {
        assert_eq!(
            consumer.spec_sha256, document_hash,
            "consumer {:?} carries the hash of the file its class was declared in",
            consumer.slug
        );
        consumer.spec_sha256 = String::new();
    }
    for surface in &mut actual.surfaces {
        for component in &mut surface.components {
            assert_eq!(
                component.spec_sha256, document_hash,
                "surface {:?} component {:?} carries the hash of the file its class was declared in",
                surface.slug, component.instance
            );
            component.spec_sha256 = String::new();
        }
    }
    assert_eq!(actual, expected);
}

/// The one diagnostic the document produces.
fn refusal(document: &str) -> Diagnostic {
    sole_refusal(document)
}

/// Every diagnostic the document produces, for the few tests whose subject is
/// more than one of them.
fn refusals(document: &str) -> Vec<Diagnostic> {
    lower_document(document).expect_err("the document must be refused")
}

/// A channel block's lowered form with nothing stated but its address: what the
/// tests below start from and then fill in.
fn channel_at(address: &str) -> ChannelConfigRaw {
    ChannelConfigRaw {
        uuid: None,
        address: Some(address.to_string()),
        address_prefix: None,
        description: None,
        push_depth: None,
        retain_depth: None,
        standing_retain_depth: None,
        noise: None,
        sink: None,
        wake_min: None,
        send_rate: None,
        non_text: false,
        untyped_content_type: None,
    }
}

/// The same, for a tuning block keyed by an address prefix.
fn channel_at_prefix(prefix: &str) -> ChannelConfigRaw {
    ChannelConfigRaw {
        address: None,
        address_prefix: Some(prefix.to_string()),
        ..channel_at("unused")
    }
}

fn mqtt_client_at(slug: &str, url: &str) -> MqttClientConfigRaw {
    MqttClientConfigRaw {
        slug: slug.to_string(),
        url: url.to_string(),
        username: None,
        password_file: None,
        ca_file: None,
        tls_version_min: default_tls_version_min(),
        keepalive_secs: None,
        inbound_payload_cap_bytes: default_inbound_payload_cap(),
        outbound_payload_cap_bytes: default_outbound_payload_cap(),
        last_will: None,
        reconnect_backoff_initial_secs: default_backoff_initial(),
        reconnect_backoff_max_secs: default_backoff_max(),
        qos: default_subscription_qos(),
        urgency: default_client_urgency(),
        session_expiry_secs: 0,
        stop_wait_secs: default_stop_wait(),
    }
}

fn alice_cmd_channel() -> ChannelConfigRaw {
    ChannelConfigRaw {
        uuid: Some("c88e5596-574b-53d1-9b55-6e612b8f3d49".to_string()),
        push_depth: Some(Depth::Bounded(8)),
        retain_depth: Some(Depth::Bounded(32)),
        standing_retain_depth: Some(Depth::Bounded(64)),
        ..channel_at("brenn:alice.cmd")
    }
}

fn cmd_subscriber(subscribe: MessagingSubscriptionRaw) -> AppConfigRaw {
    AppConfigRaw {
        slug: "alice".to_string(),
        grants: vec![AppCapability::MessagingSubscribe],
        messaging: Some(MessagingConfigRaw {
            subscribe: vec![subscribe],
            send_budget: None,
        }),
        acl: AppAclRaw {
            brenn_subscribe: vec![ChannelMatcherRaw::Exact("alice.cmd".to_string())],
            ..Default::default()
        },
        ..Default::default()
    }
}

fn bearer_token_endpoint(slug: &str) -> WebhookEndpointConfigRaw {
    WebhookEndpointConfigRaw {
        slug: slug.to_string(),
        mount: Some(format!("/webhooks/{slug}")),
        description: None,
        transport_ceiling_bytes: default_transport_ceiling(),
        content_type: default_content_type(),
        signature: WebhookSignatureConfigRaw::BearerToken {
            header: "authorization".to_string(),
            token_id_header: None,
        },
        keys: vec![],
        tokens: vec![WebhookTokenConfigRaw {
            token_id: "phone".to_string(),
            secret_file: PathBuf::from(format!("/home/alice/.secrets/{slug}.token")),
        }],
        replay_protection: None,
        urgency: None,
    }
}

/// A raw consumer expectation. Every consumer fixture here declares its class
/// in the fenced packaged half, so the package the lowering carries is that
/// module's name for all of them.
fn consumer(slug: &str) -> WasmConsumerConfigRaw {
    WasmConsumerConfigRaw::minimal(slug, PACKAGED_MODULE, &[])
}

/// The same, for a consumer whose class declares outbound ports: the `out` and
/// `io` names lowering carries beside the bindings, sorted.
fn consumer_declaring(slug: &str, out_ports: &[&str]) -> WasmConsumerConfigRaw {
    WasmConsumerConfigRaw {
        declared_out_ports: out_ports.iter().map(|port| port.to_string()).collect(),
        ..consumer(slug)
    }
}

fn attrless_subscription(port: &str, channel: &str) -> WasmConsumerSubscriptionRaw {
    WasmConsumerSubscriptionRaw {
        port: port.to_string(),
        channel: Some(channel.to_string()),
        push_depth: None,
        retain_depth: None,
        noise: None,
        wake_min: None,
        amplification: None,
        non_text: false,
    }
}

fn tick_io_port() -> WasmConsumerIoPortRaw {
    WasmConsumerIoPortRaw {
        port: "tick".to_string(),
        channel: None,
        push_depth: Some(Depth::Bounded(1)),
        retain_depth: Some(Depth::Bounded(2)),
        noise: None,
        amplification: None,
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
    }
}

/// A surface block's lowered form with nothing stated but its wire slug and its
/// grants: no ACL entry, no component, no binding, no ceiling.
fn surface(slug: &str, grants: Vec<AttachGrant>) -> SurfaceConfigRaw {
    SurfaceConfigRaw {
        slug: slug.to_string(),
        grants,
        subscribe_acl: vec![],
        publish_acl: vec![],
        ephemeral_subscribe_acl: vec![],
        ephemeral_publish_acl: vec![],
        mqtt_subscribe_acl: vec![],
        components: vec![],
        subscriptions: vec![],
        outputs: vec![],
        io_ports: vec![],
        skin: None,
        allowed_users: vec![],
        publish_burst: None,
        publish_per_sec: None,
        calls: vec![],
    }
}

/// A surface-placed component instance whose instance id is its kind — what a
/// `new` handle that matches the class's lowercased name lowers to.
fn placed_component(kind: &str) -> SurfaceComponentRaw {
    // The hash `minimal` leaves empty is cleared by `assert_lowers` after it
    // checks the real one, like every consumer's.
    SurfaceComponentRaw {
        instance: Some(kind.to_string()),
        ..SurfaceComponentRaw::minimal(kind)
    }
}

/// The same, for the instance a fixture's surface holds as its chrome.
fn chrome_component(kind: &str) -> SurfaceComponentRaw {
    SurfaceComponentRaw {
        chrome: true,
        ..placed_component(kind)
    }
}

/// The same, for an instance whose class declares outbound ports: the `out` and
/// `io` names lowering carries beside the bindings, sorted.
fn placed_component_declaring(kind: &str, out_ports: &[&str]) -> SurfaceComponentRaw {
    SurfaceComponentRaw {
        declared_out_ports: out_ports.iter().map(|port| port.to_string()).collect(),
        ..placed_component(kind)
    }
}

/// An input binding stating nothing but the channel it reads and the port it
/// feeds.
fn surface_input(instance: &str, port: &str, channel: &str) -> SurfaceSubscriptionRaw {
    SurfaceSubscriptionRaw {
        channel: Some(channel.to_string()),
        instance: instance.to_string(),
        port: port.to_string(),
        push_depth: None,
        retain_depth: None,
        noise: None,
        wake_min: None,
        non_text: false,
        fetch_bytes: None,
    }
}

/// An output binding stating nothing but the port and the channel it writes.
fn surface_output(instance: &str, port: &str, channel: &str) -> SurfaceOutputRaw {
    SurfaceOutputRaw {
        instance: instance.to_string(),
        port: port.to_string(),
        channel: Some(channel.to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: Default::default(),
    }
}

/// An `io` port on the surface's own auto channel: no address, no attr.
fn surface_io_port(instance: &str, port: &str) -> SurfaceIoPortRaw {
    SurfaceIoPortRaw {
        instance: instance.to_string(),
        port: port.to_string(),
        channel: None,
        push_depth: None,
        retain_depth: None,
        noise: None,
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
    }
}

/// A remote block's lowered form with nothing stated but its slug and the token
/// file it authenticates against.
fn remote(slug: &str, token_file: &str) -> RemoteConfigRaw {
    RemoteConfigRaw {
        slug: slug.to_string(),
        token_file: PathBuf::from(token_file),
        grants: vec![],
        subscribe_acl: vec![],
        ephemeral_subscribe_acl: vec![],
        publish_acl: vec![],
        ephemeral_publish_acl: vec![],
        publish_burst: None,
        publish_per_sec: None,
        max_sessions: None,
        max_subscriptions: None,
    }
}

/// An exact subscribe entry with both ceilings, which a remote's entries always
/// carry.
fn remote_exact(channel: &str, push_depth: u64, retain_depth: u64) -> RemoteSubscribeAclRaw {
    RemoteSubscribeAclRaw {
        exact: Some(channel.to_string()),
        prefix: None,
        push_depth,
        retain_depth,
    }
}

/// The same, keyed by prefix.
fn remote_prefix(prefix: &str, push_depth: u64, retain_depth: u64) -> RemoteSubscribeAclRaw {
    RemoteSubscribeAclRaw {
        exact: None,
        prefix: Some(prefix.to_string()),
        push_depth,
        retain_depth,
    }
}

/// A webhook endpoint with no signature block yet: every optional attr absent
/// and the two defaulted scalars at their defaults. The caller supplies the
/// `signature` and whichever of `keys`/`tokens` its scheme reads.
fn webhook_endpoint(slug: &str) -> WebhookEndpointConfigRaw {
    WebhookEndpointConfigRaw {
        slug: slug.to_string(),
        mount: None,
        description: None,
        transport_ceiling_bytes: default_transport_ceiling(),
        content_type: default_content_type(),
        signature: WebhookSignatureConfigRaw::BearerToken {
            header: "unused".to_string(),
            token_id_header: None,
        },
        keys: vec![],
        tokens: vec![],
        replay_protection: None,
        urgency: None,
    }
}

fn webhook_key(key_id: &str, secret_file: &str) -> WebhookKeyConfigRaw {
    WebhookKeyConfigRaw {
        key_id: key_id.to_string(),
        secret_file: PathBuf::from(secret_file),
    }
}

fn webhook_token(token_id: &str, secret_file: &str) -> WebhookTokenConfigRaw {
    WebhookTokenConfigRaw {
        token_id: token_id.to_string(),
        secret_file: PathBuf::from(secret_file),
    }
}

/// A command handler with no `cc_instructions`, no file roles and the default
/// timeout: the shape a minimal `handler` block lowers to.
fn command_handler(program: &str, args: &[&str]) -> AttachmentHandlerConfig {
    AttachmentHandlerConfig::Command {
        program: program.to_string(),
        args: args.iter().map(|arg| arg.to_string()).collect(),
        file_roles: HashMap::new(),
        timeout_secs: default_timeout_secs(),
        cc_instructions: None,
    }
}

/// A config whose only content is its channel blocks.
fn config_with_channels(channels: Vec<ChannelConfigRaw>) -> BrennConfig {
    BrennConfig {
        channels,
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// Channels and tunings
// ---------------------------------------------------------------------------

/// A durable channel carries a configured identity, and the DSL derives it from
/// the address rather than making the operator mint one. The literal below is
/// that derivation's answer, pinned here so a seed change in `brenn-dsl` breaks
/// a test outside `brenn-dsl` too — the row name of every persisted channel a
/// lowered config created depends on it.
#[test]
fn a_durable_channel_lowers_with_its_derived_uuid() {
    assert_lowers(
        r#"
channel alerts at "brenn:alice-alerts" {
    description = "Where alice's alerts land.";
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = unbounded;
    noise = metered;
    sink = archive;
    wake_min = low;
    send_rate = { burst = 4, refill_interval_secs = 60, refill = 2 };
}
"#,
        config_with_channels(vec![ChannelConfigRaw {
            uuid: Some("85a5cf7e-6874-5766-9d69-712784754a1f".to_string()),
            description: Some("Where alice's alerts land.".to_string()),
            push_depth: Some(Depth::Bounded(8)),
            retain_depth: Some(Depth::Bounded(128)),
            standing_retain_depth: Some(Depth::Unbounded),
            noise: Some(NoiseLevel::Metered),
            sink: Some(Sink::Archive),
            wake_min: Some(WakeMin::Low),
            send_rate: Some(SendRate {
                burst: 4,
                refill_interval_secs: 60,
                refill: 2,
            }),
            ..channel_at("brenn:alice-alerts")
        }]),
    );
}

/// A non-durable channel carries no configured identity — the runtime derives
/// one from its address — and states only the two depths it has.
#[test]
fn an_ephemeral_channel_lowers_without_a_uuid() {
    assert_lowers(
        r#"
channel presence at "ephemeral:alice-desk.presence" {
    push_depth = 4;
    retain_depth = 16;
}
"#,
        config_with_channels(vec![ChannelConfigRaw {
            push_depth: Some(Depth::Bounded(4)),
            retain_depth: Some(Depth::Bounded(16)),
            ..channel_at("ephemeral:alice-desk.presence")
        }]),
    );
}

/// The minimal body: every optional attr omitted. An omitted attr must stay
/// `None` in the lowered block — inheriting from the global defaults is the
/// runtime's job, not lowering's.
#[test]
fn a_local_channel_with_a_minimal_body_states_only_its_depths() {
    assert_lowers(
        r#"
channel scratch at "local:alice-scratch" {
    push_depth = 1;
    retain_depth = 1;
}
"#,
        config_with_channels(vec![ChannelConfigRaw {
            push_depth: Some(Depth::Bounded(1)),
            retain_depth: Some(Depth::Bounded(1)),
            ..channel_at("local:alice-scratch")
        }]),
    );
}

/// A doctype is a compile-time expectation checked against the component ports
/// bound to the channel, so it reaches no runtime field: a channel stating one
/// lowers exactly as the same channel without it.
#[test]
fn a_channel_doctype_reaches_no_lowered_field() {
    assert_lowers(
        r#"
channel scratch at "local:alice-scratch" {
    push_depth = 1;
    retain_depth = 1;
    doctype = "alice.scratch@1";
}
"#,
        config_with_channels(vec![ChannelConfigRaw {
            push_depth: Some(Depth::Bounded(1)),
            retain_depth: Some(Depth::Bounded(1)),
            ..channel_at("local:alice-scratch")
        }]),
    );
}

/// A tuning block keyed by a whole address tunes the one channel the system
/// mints at it; it is not a declaration, so it carries no uuid.
#[test]
fn a_tuning_at_an_address_lowers_to_an_address_keyed_entry() {
    assert_lowers(
        r#"
channel at "brenn:tool-results/alice" {
    push_depth = 2;
    retain_depth = 32;
    standing_retain_depth = 32;
}
"#,
        config_with_channels(vec![ChannelConfigRaw {
            push_depth: Some(Depth::Bounded(2)),
            retain_depth: Some(Depth::Bounded(32)),
            standing_retain_depth: Some(Depth::Bounded(32)),
            ..channel_at("brenn:tool-results/alice")
        }]),
    );
}

/// A tuning keyed by a prefix covers a whole family of dynamically named
/// channels, and lands in `address_prefix` rather than `address`.
#[test]
fn a_tuning_at_a_prefix_lowers_to_a_prefix_keyed_entry() {
    assert_lowers(
        r#"
channel at prefix "brenn:tool-results/" {
    push_depth = 2;
    retain_depth = 32;
    standing_retain_depth = 32;
}
"#,
        config_with_channels(vec![ChannelConfigRaw {
            push_depth: Some(Depth::Bounded(2)),
            retain_depth: Some(Depth::Bounded(32)),
            standing_retain_depth: Some(Depth::Bounded(32)),
            ..channel_at_prefix("brenn:tool-results/")
        }]),
    );
}

// ---------------------------------------------------------------------------
// Refusals
// ---------------------------------------------------------------------------

/// A word that spells no variant of the target enum is refused at the word
/// itself, with the legal spellings named. The spellings come from the enum's
/// own `Deserialize`, so there is no second table here to drift.
#[test]
fn a_word_spelling_no_noise_level_is_refused_at_the_word() {
    let refusal = refusal(
        r#"
channel alerts at "brenn:alice-alerts" {
    push_depth = 1;
    retain_depth = 1;
    standing_retain_depth = 1;
    noise = loud;
}
"#,
    );
    let message = refusal.render();
    assert!(message.contains("`noise`"), "{message}");
    assert!(message.contains("silent"), "{message}");
    assert!(message.contains("metered"), "{message}");
    assert!(
        message.contains("main.brenn:6:13:"),
        "the span is the offending word's own: {message}"
    );
}

/// A depth is a non-negative count or the word `unbounded`; a negative count is
/// neither, and the refusal says so where it was written.
#[test]
fn a_negative_depth_is_refused() {
    let refusal = refusal(
        r#"
channel presence at "ephemeral:alice-desk.presence" {
    push_depth = -1;
    retain_depth = 1;
}
"#,
    );
    let message = refusal.render();
    assert!(message.contains("`push_depth`"), "{message}");
    assert!(message.contains("unbounded"), "{message}");
}

/// A depth written as a name lowers to the count the name held.
///
/// The claim the parameterised description vocabulary rests on: a table field of
/// a constant and an `Int` parameter are both replaced by the count they name
/// before lowering sees them, so the stamped document and the literal one are
/// one `BrennConfig`. Whole-config equality rather than a field read — a
/// resolution step that dropped a key would otherwise pass.
#[test]
fn depths_written_as_names_lower_to_the_counts_they_name() {
    let named = r#"
const depths = { push = 4, retain = 16 };

assembly Commons(slug: String, retain: Int = 16) {
    channel messages at f"ephemeral:{slug}.messages" {
        push_depth = depths.push;
        retain_depth = retain;
    }
}

new alice: Commons(slug = "alice");
new bob: Commons(slug = "bob", retain = 7);
"#;
    let literal = r#"
channel alice_messages at "ephemeral:alice.messages" {
    push_depth = 4;
    retain_depth = 16;
}

channel bob_messages at "ephemeral:bob.messages" {
    push_depth = 4;
    retain_depth = 7;
}
"#;
    assert_eq!(config_from_dsl(named), config_from_dsl(literal));
}

/// A negative count reached through a name is the same refusal a negative
/// literal is, positioned at the name.
#[test]
fn a_negative_constant_in_a_depth_is_refused_at_the_name() {
    let refusal = refusal(
        r#"
const window = -1;

channel presence at "ephemeral:alice-desk.presence" {
    push_depth = window;
    retain_depth = 1;
}
"#,
    );
    let message = refusal.render();
    assert!(message.contains("`push_depth`"), "{message}");
    assert!(message.contains("got -1"), "{message}");
    assert_eq!(refusal.line_col(), Some((5, 18)), "{message}");
}

/// A word other than `unbounded` in a depth position is a *name*, and is
/// refused at resolution as an undeclared one rather than reaching lowering.
///
/// The arm lowering keeps for a reference it cannot read is its own statement of
/// what it admits; nothing produces one.
#[test]
fn a_word_other_than_unbounded_is_refused_in_a_depth_position() {
    let refusal = refusal(
        r#"
channel presence at "ephemeral:alice-desk.presence" {
    push_depth = infinite;
    retain_depth = 1;
}
"#,
    );
    let message = refusal.render();
    assert!(message.contains("infinite"), "{message}");
    assert!(!message.contains("`push_depth`"), "{message}");
}

/// `send_rate` is a table with no vocabulary behind it, so its keys are read
/// through a `Body` — and a stray key is refused at its own token, naming the
/// keys the readers asked for, so a typo inside the table is caught where it
/// was written.
#[test]
fn a_stray_send_rate_key_is_refused_with_the_legal_set() {
    let refusal = refusal(
        r#"
channel presence at "ephemeral:alice-desk.presence" {
    push_depth = 1;
    retain_depth = 1;
    send_rate = { burst = 4, refil = 2 };
}
"#,
    );
    assert_eq!(
        refusal.message,
        "`refil` is not a key of a `send_rate` table; expected `burst`, \
         `refill_interval_secs` or `refill`"
    );
    assert_eq!(
        refusal.line_col(),
        Some((5, 38)),
        "the span is the refused key's own value: {}",
        refusal.render()
    );
}

/// `default_send_rate` is validated like a channel's `send_rate`, and its
/// refusals name the attr that was written.
#[test]
fn a_stray_default_send_rate_key_names_default_send_rate() {
    let refusal = refusal(
        r#"
messaging {
    default_send_rate = { refil = 2 };
}
"#,
    );
    assert_eq!(
        refusal.message,
        "`refil` is not a key of a `default_send_rate` table; expected `burst`, \
         `refill_interval_secs` or `refill`"
    );
}

/// A `send_rate` that is not a table is refused at the value.
#[test]
fn a_send_rate_that_is_not_a_table_is_refused() {
    let refusal = refusal(
        r#"
channel presence at "ephemeral:alice-desk.presence" {
    push_depth = 1;
    retain_depth = 1;
    send_rate = 4;
}
"#,
    );
    assert_eq!(
        refusal.message,
        "`send_rate`: expected a table, got an integer"
    );
    assert_eq!(refusal.line_col(), Some((5, 17)), "{}", refusal.render());
}

/// A bad value and a stray key in one `send_rate` table are both reported:
/// every reader runs before the stray keys are refused.
#[test]
fn a_send_rate_table_reports_a_bad_value_and_a_stray_key_together() {
    let refusals = refusals(
        r#"
channel presence at "ephemeral:alice-desk.presence" {
    push_depth = 1;
    retain_depth = 1;
    send_rate = { burst = "x", refil = 1 };
}
"#,
    );
    let messages: Vec<&str> = refusals.iter().map(|d| d.message.as_str()).collect();
    assert_eq!(
        messages,
        [
            "`burst`: expected an integer, got a string",
            "`refil` is not a key of a `send_rate` table; expected `burst`, \
             `refill_interval_secs` or `refill`",
        ]
    );
}

/// A `send_rate` that states only some of its keys gets `SendRate::default()`
/// for the rest.
#[test]
fn a_partial_send_rate_table_keeps_the_defaults_for_the_rest() {
    assert_lowers(
        r#"
channel presence at "ephemeral:alice-desk.presence" {
    push_depth = 1;
    retain_depth = 1;
    send_rate = { burst = 4 };
}
"#,
        config_with_channels(vec![ChannelConfigRaw {
            push_depth: Some(Depth::Bounded(1)),
            retain_depth: Some(Depth::Bounded(1)),
            send_rate: Some(SendRate {
                burst: 4,
                ..SendRate::default()
            }),
            ..channel_at("ephemeral:alice-desk.presence")
        }]),
    );
}

/// Every refusal in a document is reported, not just the first: lowering
/// accumulates and fails at the end.
#[test]
fn every_bad_value_in_a_document_is_reported() {
    let errors = refusals(
        r#"
channel presence at "ephemeral:alice-desk.presence" {
    push_depth = -1;
    retain_depth = -2;
    noise = loud;
}
"#,
    );
    // The identity of the three refusals is the substance; a count alone would
    // pass on one refusal reported three times.
    let mut keys: Vec<&str> = errors
        .iter()
        .map(|error| match &error.message {
            message if message.starts_with("`push_depth`") => "push_depth",
            message if message.starts_with("`retain_depth`") => "retain_depth",
            message if message.starts_with("`noise`") => "noise",
            message => panic!("unexpected refusal: {message}"),
        })
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        ["noise", "push_depth", "retain_depth"],
        "{}",
        render_all(&errors)
    );
}

/// A path that is not a `.brenn` file is not this module's concern, but a
/// document that compiles to nothing lowers to the default config — the empty
/// case has to be the identity, or every equivalence test above is measuring
/// the wrong thing.
#[test]
fn an_empty_document_lowers_to_the_default_config() {
    assert_eq!(config_from_dsl(""), BrennConfig::default());
}

// ---------------------------------------------------------------------------
// Configuration sections
// ---------------------------------------------------------------------------

/// Every scalar section, every key stated, each value chosen away from its
/// default so a lowering line that dropped its value could not pass.
#[test]
fn every_section_lowers_with_every_key_stated() {
    assert_lowers(
        r#"
server {
    bind_address = "127.0.0.1:3100";
    static_dir = "/opt/brenn/frontend/dist";
    secure_cookies = false;
    trusted_proxy_hops = 1;
    pid_file = "/run/brenn/brenn.pid";
    public_url = "https://brenn.example.com";
    vault_dir = "/var/lib/brenn/vault";
}

database { path = "/var/lib/brenn/alice.db"; }

logging {
    log_dir = "/var/log/brenn";
    console_level = info;
    file_level = trace;
}

security {
    auth_rate_interval_secs = 7;
    auth_rate_burst = 11;
    global_rate_interval_secs = 2;
    global_rate_burst = 101;
    asset_rate_interval_secs = 3;
    asset_rate_burst = 2001;
    auth_body_limit = 4097;
    global_body_limit = 1048577;
    upload_body_limit = 26214401;
    max_image_long_edge = 2577;
}

alerting {
    max_alerts = 11;
    window_secs = 3601;
    ntfy { url = "https://ntfy.example.com/alice-alerts"; }
    mail {
        to = "alice@example.com";
        subject_label = "Alice's Brenn";
    }
}

claude_defaults {
    mcp_script_path = "/opt/brenn/alice_mcp.py";
    tool_cli_path = "/opt/brenn/alice-tool";
    model = "opus";
    profile_token_dir = "/home/alice/.secrets";
}

claude_profile main;

claude_profile spare { expires = "2027-09-01"; }

claude_profile legacy { token_file = "/srv/old-secrets/claude-legacy.token"; }

claude_profile work-key {
    api_key_file = "/home/alice/.secrets/claude-profile-work-key.key";
    expires = "2027-10-01";
    budget_usd = 50.5;
    reset_tz = "America/Chicago";
    exhausted_markers = ["credit balance is too low", "billing"];
}

oauth_provider google {
    app_name = "Alice's Brenn";
    client_secret_file = "/etc/brenn/google/client_secret.json";
    authorize_url = "https://accounts.example.com/o/oauth2/v2/auth";
    token_url = "https://oauth2.example.com/token";
    revoke_url = "https://oauth2.example.com/revoke";
    userinfo_url = "https://openid.example.com/v1/userinfo";
    account_field = "email";
    base_scopes = ["openid", "email"];
    scope_sets = {
        mail_readonly = ["https://mail.example.com/auth/readonly"],
        calendar_events = ["https://calendar.example.com/auth/events", "https://calendar.example.com/auth/read"],
    };
    extra_authorize_params = { access_type = "offline", prompt = "consent" };
    api_hosts = ["https://mail.example.com", "https://calendar.example.com"];
    max_response_bytes = 131072;
}

api_key_provider maps {
    key_file = "/etc/brenn/maps/api-key";
    header = "X-Api-Key";
    api_hosts = ["https://weather.example.com", "https://places.example.com"];
    max_response_bytes = 65536;
}

api_key_provider mail {
    header = "Authorization";
    api_hosts = ["https://api.mail.example.com"];
    max_response_bytes = 32768;
    account alice {
        user = "alice";
        key_file = "/etc/brenn/mail/alice";
        default = true;
    }
}

repo_sync {
    repo_dir = "/home/alice/repos";
    poll_interval_secs = 301;
    stale_conversation_days = 8;
}

messaging {
    default_send_budget = 101;
    max_body_bytes = 65537;
    default_noise = metered;
    default_sink = archive;
    default_wake_min = high;
    default_send_rate = { burst = 5, refill_interval_secs = 61, refill = 3 };
    archive_path = "/var/lib/brenn/archive";
    max_blob_bytes = 1048577;
    blob_budget_bytes = 2097153;
    blob_dir = "/var/lib/brenn/blobs";
}

observability {
    surface_error_channel = "brenn:alice-surface-errors";
    surface_error_publish_floor = error;
    usage { session_gap_minutes = 45; }
}

surface_description {
    prefix = "alice-surface";
    status_interval_secs = 61;
}

llm_chat {
    prefix = "alice-chat";
    retained_window = 1001;
    wake_min = low;
    idle_timeout_secs = 301;
}

pwa_push {
    keypair_file = "/var/lib/brenn/vapid.json";
    subject = "mailto:alice@example.com";
    endpoint_host_allowlist = ["push.example.com", "push.example.org"];
    endpoint_host_allowlist_enforce = false;
}

automation {
    max_fires_per_hour_per_job = 61;
    max_error_reports_per_hour_per_job = 4;
    consecutive_failures_to_disable = 6;
    max_jobs_per_app = 51;
    max_fires_per_day_per_app = 501;
}

events { delivered_retention_days = 8; }

context_facts {
    remote = "ssh://git@git.example.com/alice/brenn-facts.git";
    commit_idle_secs = 601;
    commit_max_secs = 3601;
}

wasm { store_size_limit = "128MiB"; }

watchdog {
    sweep_interval_secs = 31;
    wedge_grace_secs = 61;
}

container cc {
    image = "brenn-cc:latest";
    home_dir = "/home/alice/container-home";
    container_home = "/home/bob";
    extra_mounts = ["/srv/shared:/srv/shared"];
    extra_args = ["--pids-limit", "512"];
    tool_socket_selinux_context = "system_u:system_r:container_t:s0";
}
"#,
        BrennConfig {
            server: ServerConfig {
                bind_address: "127.0.0.1:3100".parse().expect("a socket address"),
                static_dir: PathBuf::from("/opt/brenn/frontend/dist"),
                secure_cookies: false,
                trusted_proxy_hops: 1,
                pid_file: Some(PathBuf::from("/run/brenn/brenn.pid")),
                public_url: Some("https://brenn.example.com".to_string()),
                vault_dir: Some(PathBuf::from("/var/lib/brenn/vault")),
            },
            database: DatabaseConfig {
                path: PathBuf::from("/var/lib/brenn/alice.db"),
            },
            context_facts: ContextFactsConfig {
                remote: Some("ssh://git@git.example.com/alice/brenn-facts.git".to_string()),
                commit_idle_secs: 601,
                commit_max_secs: 3601,
            },
            logging: LoggingConfig {
                log_dir: PathBuf::from("/var/log/brenn"),
                console_level: LevelFilter::INFO,
                file_level: LevelFilter::TRACE,
            },
            security: SecurityConfig {
                auth_rate_interval_secs: 7,
                auth_rate_burst: 11,
                global_rate_interval_secs: 2,
                global_rate_burst: 101,
                asset_rate_interval_secs: 3,
                asset_rate_burst: 2001,
                auth_body_limit: 4097,
                global_body_limit: 1048577,
                upload_body_limit: 26214401,
                max_image_long_edge: 2577,
            },
            alerting: Some(AlertingConfig {
                max_alerts: 11,
                window_secs: 3601,
                ntfy: Some(NtfyConfig {
                    url: "https://ntfy.example.com/alice-alerts".to_string(),
                }),
                mail: Some(MailConfig {
                    to: "alice@example.com".to_string(),
                    subject_label: "Alice's Brenn".to_string(),
                }),
            }),
            claude_defaults: ClaudeDefaultsConfig {
                mcp_script_path: PathBuf::from("/opt/brenn/alice_mcp.py"),
                tool_cli_path: PathBuf::from("/opt/brenn/alice-tool"),
                model: "opus".to_string(),
                profile_token_dir: Some(PathBuf::from("/home/alice/.secrets")),
            },
            oauth_providers: BTreeMap::from([(
                "google".to_string(),
                OAuthProviderRaw {
                    app_name: "Alice's Brenn".to_string(),
                    client_secret_file: PathBuf::from("/etc/brenn/google/client_secret.json"),
                    authorize_url: "https://accounts.example.com/o/oauth2/v2/auth".to_string(),
                    token_url: "https://oauth2.example.com/token".to_string(),
                    revoke_url: Some("https://oauth2.example.com/revoke".to_string()),
                    userinfo_url: "https://openid.example.com/v1/userinfo".to_string(),
                    account_field: "email".to_string(),
                    base_scopes: vec!["openid".to_string(), "email".to_string()],
                    scope_sets: BTreeMap::from([
                        (
                            "mail_readonly".to_string(),
                            vec!["https://mail.example.com/auth/readonly".to_string()],
                        ),
                        (
                            "calendar_events".to_string(),
                            vec![
                                "https://calendar.example.com/auth/events".to_string(),
                                "https://calendar.example.com/auth/read".to_string(),
                            ],
                        ),
                    ]),
                    extra_authorize_params: BTreeMap::from([
                        ("access_type".to_string(), "offline".to_string()),
                        ("prompt".to_string(), "consent".to_string()),
                    ]),
                    api_hosts: vec![
                        "https://mail.example.com".to_string(),
                        "https://calendar.example.com".to_string(),
                    ],
                    max_response_bytes: 131072,
                },
            )]),
            api_key_providers: BTreeMap::from([
                (
                    "maps".to_string(),
                    ApiKeyProviderRaw {
                        source: ApiKeySourceRaw::Deployment {
                            key_file: PathBuf::from("/etc/brenn/maps/api-key"),
                        },
                        header: "X-Api-Key".to_string(),
                        api_hosts: vec![
                            "https://weather.example.com".to_string(),
                            "https://places.example.com".to_string(),
                        ],
                        max_response_bytes: 65536,
                    },
                ),
                (
                    "mail".to_string(),
                    ApiKeyProviderRaw {
                        source: ApiKeySourceRaw::Accounts(vec![ApiKeyAccountRaw {
                            name: "alice".to_string(),
                            user: "alice".to_string(),
                            key_file: PathBuf::from("/etc/brenn/mail/alice"),
                            default: true,
                        }]),
                        header: "Authorization".to_string(),
                        api_hosts: vec!["https://api.mail.example.com".to_string()],
                        max_response_bytes: 32768,
                    },
                ),
            ]),
            claude_profiles: BTreeMap::from([
                (
                    "main".to_string(),
                    token_profile("/home/alice/.secrets/claude-profile-main.token", None),
                ),
                (
                    "spare".to_string(),
                    token_profile(
                        "/home/alice/.secrets/claude-profile-spare.token",
                        Some("2027-09-01"),
                    ),
                ),
                (
                    "legacy".to_string(),
                    token_profile("/srv/old-secrets/claude-legacy.token", None),
                ),
                (
                    "work-key".to_string(),
                    ClaudeProfileRaw {
                        credential: ClaudeCredentialFile::ApiKey {
                            path: PathBuf::from("/home/alice/.secrets/claude-profile-work-key.key"),
                            settings: KeyProfileSettings {
                                budget_usd: Some(50.5),
                                reset_tz: chrono_tz::America::Chicago,
                                exhausted_markers: vec![
                                    "credit balance is too low".to_string(),
                                    "billing".to_string(),
                                ],
                            },
                        },
                        expires: Some("2027-10-01".parse().expect("an ISO date")),
                    },
                ),
            ]),
            repo_sync: RepoSyncConfig {
                repo_dir: Some(PathBuf::from("/home/alice/repos")),
                poll_interval_secs: 301,
                stale_conversation_days: 8,
            },
            messaging: MessagingGlobalConfig {
                default_send_budget: 101,
                max_body_bytes: 65537,
                default_noise: NoiseLevel::Metered,
                default_sink: Sink::Archive,
                default_wake_min: WakeMin::High,
                default_send_rate: SendRate {
                    burst: 5,
                    refill_interval_secs: 61,
                    refill: 3,
                },
                archive_path: Some(PathBuf::from("/var/lib/brenn/archive")),
                max_blob_bytes: 1_048_577,
                blob_budget_bytes: 2_097_153,
                blob_dir: Some(PathBuf::from("/var/lib/brenn/blobs")),
            },
            observability: ObservabilityConfig {
                usage: UsageObservabilityConfig {
                    session_gap_minutes: 45,
                },
                surface_error_channel: Some("brenn:alice-surface-errors".to_string()),
                surface_error_publish_floor: LogLevel::Error,
            },
            surface_description: SurfaceDescriptionConfig {
                prefix: "alice-surface".to_string(),
                status_interval_secs: 61,
            },
            llm_chat: LlmChatConfig {
                prefix: "alice-chat".to_string(),
                retained_window: 1001,
                wake_min: WakeMin::Low,
                idle_timeout_secs: 301,
            },
            pwa_push: PwaPushGlobalConfig {
                keypair_file: Some(PathBuf::from("/var/lib/brenn/vapid.json")),
                subject: Some("mailto:alice@example.com".to_string()),
                endpoint_host_allowlist: vec![
                    "push.example.com".to_string(),
                    "push.example.org".to_string(),
                ],
                endpoint_host_allowlist_enforce: false,
            },
            automation: AutomationGlobalConfig {
                max_fires_per_hour_per_job: 61,
                max_error_reports_per_hour_per_job: 4,
                consecutive_failures_to_disable: 6,
                max_jobs_per_app: 51,
                max_fires_per_day_per_app: 501,
            },
            events: EventsConfig {
                delivered_retention_days: 8,
            },
            wasm: WasmConfig {
                store_size_limit: "128MiB".to_string(),
            },
            watchdog: WatchdogConfig {
                sweep_interval_secs: 31,
                wedge_grace_secs: 61,
            },
            container: HashMap::from([(
                "cc".to_string(),
                ContainerConfig {
                    image: "brenn-cc:latest".to_string(),
                    home_dir: PathBuf::from("/home/alice/container-home"),
                    container_home: PathBuf::from("/home/bob"),
                    extra_mounts: vec!["/srv/shared:/srv/shared".to_string()],
                    extra_args: vec!["--pids-limit".to_string(), "512".to_string()],
                    tool_socket_selinux_context: Some(
                        "system_u:system_r:container_t:s0".to_string(),
                    ),
                },
            )]),
            ..Default::default()
        },
    );
}

/// The minimal body of every section that has one: only the keys the target
/// requires. What the omitted keys get must be the target's own `Default`, which
/// is what pins lowering to the default impls rather than to restated literals.
#[test]
fn minimal_sections_take_their_targets_defaults() {
    assert_lowers(
        r#"
server { public_url = "https://brenn.example.com"; }
alerting {
    max_alerts = 5;
    window_secs = 60;
    mail { to = "alice@example.com"; }
}
observability { surface_error_channel = "brenn:alice-surface-errors"; }
pwa_push { subject = "mailto:alice@example.com"; }
container cc {
    image = "brenn-cc:latest";
    home_dir = "/home/alice/container-home";
}
"#,
        BrennConfig {
            server: ServerConfig {
                public_url: Some("https://brenn.example.com".to_string()),
                ..Default::default()
            },
            alerting: Some(AlertingConfig {
                max_alerts: 5,
                window_secs: 60,
                ntfy: None,
                mail: Some(MailConfig {
                    to: "alice@example.com".to_string(),
                    subject_label: default_subject_label(),
                }),
            }),
            observability: ObservabilityConfig {
                surface_error_channel: Some("brenn:alice-surface-errors".to_string()),
                ..Default::default()
            },
            pwa_push: PwaPushGlobalConfig {
                subject: Some("mailto:alice@example.com".to_string()),
                ..Default::default()
            },
            container: HashMap::from([(
                "cc".to_string(),
                ContainerConfig {
                    image: "brenn-cc:latest".to_string(),
                    home_dir: PathBuf::from("/home/alice/container-home"),
                    container_home: default_container_home(),
                    extra_mounts: vec![],
                    extra_args: vec![],
                    tool_socket_selinux_context: None,
                },
            )]),
            ..Default::default()
        },
    );
}

/// A section that states a subset of its keys keeps the module's defaults for
/// the rest — the shape an operator actually writes, between the empty document
/// and the every-key row above.
///
/// The allowlist arm is security-relevant: an operator who states only the
/// keypair and subject must still get the default enforcement against the three
/// vendor hosts.
#[test]
fn a_partial_pwa_push_section_keeps_the_default_endpoint_allowlist() {
    let config = config_from_dsl(
        r#"
pwa_push {
    keypair_file = "/var/lib/brenn/vapid.json";
    subject = "mailto:alice@example.com";
}
"#,
    );
    assert_eq!(
        config.pwa_push,
        PwaPushGlobalConfig {
            keypair_file: Some(PathBuf::from("/var/lib/brenn/vapid.json")),
            subject: Some("mailto:alice@example.com".to_string()),
            endpoint_host_allowlist: vec![
                "fcm.googleapis.com".to_string(),
                "updates.push.services.mozilla.com".to_string(),
                "web.push.apple.com".to_string(),
            ],
            endpoint_host_allowlist_enforce: true,
        }
    );
}

/// The same property on a section whose keys are both plain scalars: the key the
/// document does not state keeps the module's default, not the type's.
#[test]
fn a_partial_watchdog_section_keeps_the_defaults_for_the_rest() {
    let config = config_from_dsl("watchdog { sweep_interval_secs = 10; }");
    assert_eq!(
        config.watchdog,
        WatchdogConfig {
            sweep_interval_secs: 10,
            wedge_grace_secs: 60,
        }
    );
}

/// A minimal section per configuration kindword: the required keys and nothing
/// else.
///
/// Lowering dispatches on the kindword string; an unhandled kindword panics on
/// a document the front end called valid. This table
/// is the tripwire for that: the test below asserts it covers every kindword the
/// language admits, and lowers all of them, so a kindword added to the
/// vocabulary is a red test rather than a boot panic.
const MINIMAL_SECTIONS: [(&str, &str); 22] = [
    (
        "server",
        r#"server { public_url = "https://brenn.example.com"; }"#,
    ),
    ("database", "database { }"),
    ("context_facts", "context_facts { }"),
    ("logging", "logging { }"),
    ("security", "security { }"),
    ("alerting", "alerting { max_alerts = 5; window_secs = 60; }"),
    ("claude_defaults", "claude_defaults { }"),
    ("repo_sync", "repo_sync { }"),
    ("messaging", "messaging { }"),
    ("observability", "observability { }"),
    ("surface_description", "surface_description { }"),
    ("llm_chat", "llm_chat { }"),
    ("pwa_push", "pwa_push { }"),
    ("automation", "automation { }"),
    ("events", "events { }"),
    ("wasm", "wasm { }"),
    ("watchdog", "watchdog { }"),
    (
        "container",
        r#"container cc { image = "brenn-cc:latest"; home_dir = "/home/alice/container-home"; }"#,
    ),
    ("integration", r#"integration graf { command = "graf"; }"#),
    (
        "claude_profile",
        r#"claude_profile main { token_file = "/home/alice/.secrets/claude-main.token"; }"#,
    ),
    ("oauth_provider", MINIMAL_OAUTH_PROVIDER),
    ("api_key_provider", MINIMAL_API_KEY_PROVIDER),
];

/// An `oauth_provider` block stating only its required keys.
const MINIMAL_OAUTH_PROVIDER: &str = r#"oauth_provider google {
    app_name = "Brenn";
    client_secret_file = "/etc/brenn/google/client_secret.json";
    authorize_url = "https://accounts.example.com/o/oauth2/v2/auth";
    token_url = "https://oauth2.example.com/token";
    userinfo_url = "https://openid.example.com/v1/userinfo";
    account_field = "email";
    scope_sets = { mail_readonly = ["https://mail.example.com/auth/readonly"] };
    api_hosts = ["https://mail.example.com"];
}"#;

/// The optional keys of a minimal provider take the module's defaults.
#[test]
fn a_minimal_oauth_provider_takes_its_defaults() {
    let config = config_from_dsl(MINIMAL_OAUTH_PROVIDER);
    assert_eq!(
        config.oauth_providers,
        BTreeMap::from([(
            "google".to_string(),
            OAuthProviderRaw {
                app_name: "Brenn".to_string(),
                client_secret_file: PathBuf::from("/etc/brenn/google/client_secret.json"),
                authorize_url: "https://accounts.example.com/o/oauth2/v2/auth".to_string(),
                token_url: "https://oauth2.example.com/token".to_string(),
                revoke_url: None,
                userinfo_url: "https://openid.example.com/v1/userinfo".to_string(),
                account_field: "email".to_string(),
                base_scopes: vec![],
                scope_sets: BTreeMap::from([(
                    "mail_readonly".to_string(),
                    vec!["https://mail.example.com/auth/readonly".to_string()],
                )]),
                extra_authorize_params: BTreeMap::new(),
                api_hosts: vec!["https://mail.example.com".to_string()],
                max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            },
        )]),
    );
}

/// `MINIMAL_OAUTH_PROVIDER` with one line replaced.
fn provider_with(line: &str, replacement: &str) -> String {
    assert!(MINIMAL_OAUTH_PROVIDER.contains(line), "{line}");
    MINIMAL_OAUTH_PROVIDER.replace(line, replacement)
}

#[test]
fn an_oauth_provider_name_must_be_a_slug() {
    let diagnostic = refusal(&MINIMAL_OAUTH_PROVIDER.replace("google", "Google_Work"));
    assert!(
        diagnostic.message.contains("`oauth_provider Google_Work`")
            && diagnostic.message.contains("vault directory name"),
        "{}",
        diagnostic.message
    );
}

#[test]
fn an_oauth_provider_without_a_scope_set_or_with_an_empty_one_is_refused() {
    let line = r#"scope_sets = { mail_readonly = ["https://mail.example.com/auth/readonly"] };"#;
    let diagnostic = refusal(&provider_with(line, "scope_sets = { };"));
    assert!(
        diagnostic
            .message
            .contains("`scope_sets` names no scope set"),
        "{}",
        diagnostic.message
    );
    let diagnostic = refusal(&provider_with(line, "scope_sets = { mail_readonly = [] };"));
    assert!(
        diagnostic
            .message
            .contains("`scope_sets.mail_readonly` lists no scope"),
        "{}",
        diagnostic.message
    );
}

#[test]
fn an_oauth_provider_without_an_api_host_is_refused() {
    let diagnostic = refusal(&provider_with(
        r#"api_hosts = ["https://mail.example.com"];"#,
        "api_hosts = [];",
    ));
    assert!(
        diagnostic.message.contains("`api_hosts` lists no origin"),
        "{}",
        diagnostic.message
    );
}

#[test]
fn an_oauth_provider_missing_a_required_key_or_stating_an_unknown_one_is_refused() {
    let messages: Vec<String> = refusals(&provider_with(
        r#"    account_field = "email";
"#,
        "",
    ))
    .into_iter()
    .map(|diagnostic| diagnostic.message)
    .collect();
    assert!(
        messages
            .iter()
            .any(|message| message.contains("account_field")),
        "{messages:?}"
    );
    let messages: Vec<String> = refusals(&provider_with(
        r#"    account_field = "email";
"#,
        r#"    account_field = "email";
    client_id = "cid";
"#,
    ))
    .into_iter()
    .map(|diagnostic| diagnostic.message)
    .collect();
    assert!(
        messages.iter().any(|message| message.contains("client_id")),
        "{messages:?}"
    );
}

/// An `api_key_provider` block stating only its required keys.
const MINIMAL_API_KEY_PROVIDER: &str = r#"api_key_provider maps {
    key_file = "/etc/brenn/maps/api-key";
    header = "X-Api-Key";
    api_hosts = ["https://api.example.com"];
}"#;

/// The optional keys of a minimal key provider take the module's defaults.
#[test]
fn a_minimal_api_key_provider_takes_its_defaults() {
    let config = config_from_dsl(MINIMAL_API_KEY_PROVIDER);
    assert_eq!(
        config.api_key_providers,
        BTreeMap::from([(
            "maps".to_string(),
            ApiKeyProviderRaw {
                source: ApiKeySourceRaw::Deployment {
                    key_file: PathBuf::from("/etc/brenn/maps/api-key"),
                },
                header: "X-Api-Key".to_string(),
                api_hosts: vec!["https://api.example.com".to_string()],
                max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            },
        )]),
    );
}

/// `MINIMAL_API_KEY_PROVIDER` with one line replaced.
fn key_provider_with(line: &str, replacement: &str) -> String {
    assert!(MINIMAL_API_KEY_PROVIDER.contains(line), "{line}");
    MINIMAL_API_KEY_PROVIDER.replace(line, replacement)
}

const KEY_HEADER_LINE: &str = r#"    header = "X-Api-Key";
"#;

#[test]
fn an_api_key_provider_name_must_be_a_slug() {
    let diagnostic = refusal(&MINIMAL_API_KEY_PROVIDER.replace("maps", "google_maps"));
    assert!(
        diagnostic
            .message
            .contains("`api_key_provider google_maps`")
            && diagnostic.message.contains("shared with oauth_provider"),
        "{}",
        diagnostic.message
    );
}

#[test]
fn a_mistyped_header_is_refused() {
    let diagnostic = refusal(&key_provider_with(KEY_HEADER_LINE, "    header = 5;\n"));
    assert!(
        diagnostic.message.contains("`header`: expected a string"),
        "{}",
        diagnostic.message
    );
}

#[test]
fn an_api_key_provider_without_an_api_host_is_refused() {
    let diagnostic = refusal(&key_provider_with(
        r#"api_hosts = ["https://api.example.com"];"#,
        "api_hosts = [];",
    ));
    assert!(
        diagnostic.message.contains("`api_hosts` lists no origin"),
        "{}",
        diagnostic.message
    );
}

#[test]
fn an_api_key_provider_missing_a_required_key_or_stating_an_unknown_one_is_refused() {
    for (line, key) in [
        (
            r#"    key_file = "/etc/brenn/maps/api-key";
"#,
            "key_file",
        ),
        (KEY_HEADER_LINE, "header"),
    ] {
        let messages: Vec<String> = refusals(&key_provider_with(line, ""))
            .into_iter()
            .map(|diagnostic| diagnostic.message)
            .collect();
        assert!(
            messages.iter().any(|message| message.contains(key)),
            "{key}: {messages:?}"
        );
    }
    let messages: Vec<String> = refusals(&key_provider_with(
        KEY_HEADER_LINE,
        r#"    header = "X-Api-Key";
    key = "inline";
"#,
    ))
    .into_iter()
    .map(|diagnostic| diagnostic.message)
    .collect();
    assert!(
        messages.iter().any(|message| message.contains("`key`")),
        "{messages:?}"
    );
}

/// A key provider holding users' accounts rather than the deployment's key.
const ACCOUNTS_API_KEY_PROVIDER: &str = r#"api_key_provider mail {
    header = "Authorization";
    api_hosts = ["https://api.example.com"];
    account alice {
        user = "alice";
        key_file = "/etc/brenn/mail/alice";
        default = true;
    }
    account alice-work {
        user = "alice";
        key_file = "/etc/brenn/mail/alice-work";
    }
    account bob {
        user = "bob";
        key_file = "/etc/brenn/mail/bob";
    }
}"#;

fn account(name: &str, user: &str, default: bool) -> ApiKeyAccountRaw {
    ApiKeyAccountRaw {
        name: name.to_string(),
        user: user.to_string(),
        key_file: PathBuf::from(format!("/etc/brenn/mail/{name}")),
        default,
    }
}

/// The account form lowers each block to a named account, in document order,
/// `default` false where unstated.
#[test]
fn an_api_key_provider_with_accounts_lowers_each_account() {
    let config = config_from_dsl(ACCOUNTS_API_KEY_PROVIDER);
    assert_eq!(
        config.api_key_providers["mail"].source,
        ApiKeySourceRaw::Accounts(vec![
            account("alice", "alice", true),
            account("alice-work", "alice", false),
            account("bob", "bob", false),
        ]),
    );
}

fn refusal_messages(document: &str) -> Vec<String> {
    refusals(document)
        .into_iter()
        .map(|diagnostic| diagnostic.message)
        .collect()
}

#[test]
fn an_api_key_provider_with_both_key_forms_or_neither_is_refused() {
    let both = ACCOUNTS_API_KEY_PROVIDER.replace(
        r#"    header = "Authorization";"#,
        r#"    header = "Authorization";
    key_file = "/etc/brenn/mail/shared";"#,
    );
    let messages = refusal_messages(&both);
    assert!(
        messages
            .iter()
            .any(|m| m.contains("one deployment key or per-user accounts, not both")),
        "{messages:?}"
    );
    let neither = key_provider_with(
        r#"    key_file = "/etc/brenn/maps/api-key";
"#,
        "",
    );
    let messages = refusal_messages(&neither);
    assert!(
        messages
            .iter()
            .any(|m| m.contains("`api_key_provider maps` names no key")),
        "{messages:?}"
    );
    // A refusal elsewhere in the block does not hide the missing key.
    let neither_and_bad_header = key_provider_with(KEY_HEADER_LINE, "    header = 5;\n").replace(
        r#"    key_file = "/etc/brenn/maps/api-key";
"#,
        "",
    );
    let messages = refusal_messages(&neither_and_bad_header);
    assert!(
        messages
            .iter()
            .any(|m| m.contains("`header`: expected a string"))
            && messages
                .iter()
                .any(|m| m.contains("`api_key_provider maps` names no key")),
        "{messages:?}"
    );
}

#[test]
fn an_account_name_that_is_not_a_slug_is_refused() {
    let messages =
        refusal_messages(&ACCOUNTS_API_KEY_PROVIDER.replace("account bob", "account Bob"));
    assert!(
        messages.iter().any(|m| m.contains("`account Bob`")
            && m.contains("lowercase letters, digits and `-`")),
        "{messages:?}"
    );
    let messages =
        refusal_messages(&ACCOUNTS_API_KEY_PROVIDER.replace("account bob", "account b_ob"));
    assert!(
        messages.iter().any(|m| m.contains("`account b_ob`")),
        "{messages:?}"
    );
}

#[test]
fn an_account_user_that_is_not_a_username_is_refused() {
    let diagnostic =
        refusal(&ACCOUNTS_API_KEY_PROVIDER.replace(r#"user = "bob";"#, r#"user = "bob smith";"#));
    assert!(
        diagnostic
            .message
            .contains("`user` \"bob smith\" is not a Brenn username"),
        "{}",
        diagnostic.message
    );
    assert_eq!(diagnostic.span.text_str(), Some(r#""bob smith""#));
}

#[test]
fn a_second_default_for_one_user_is_refused_at_the_second_account() {
    let diagnostic = refusal(&ACCOUNTS_API_KEY_PROVIDER.replace(
        r#"key_file = "/etc/brenn/mail/alice-work";"#,
        r#"key_file = "/etc/brenn/mail/alice-work"; default = true;"#,
    ));
    assert!(
        diagnostic.message.contains("`account alice-work`")
            && diagnostic
                .message
                .contains("user \"alice\" already has a default account, `alice`"),
        "{}",
        diagnostic.message
    );
    // One default per user, not per provider.
    let config = config_from_dsl(&ACCOUNTS_API_KEY_PROVIDER.replace(
        r#"key_file = "/etc/brenn/mail/bob";"#,
        r#"key_file = "/etc/brenn/mail/bob"; default = true;"#,
    ));
    assert!(matches!(
        &config.api_key_providers["mail"].source,
        ApiKeySourceRaw::Accounts(accounts) if accounts.iter().filter(|a| a.default).count() == 2
    ));
}

#[test]
fn an_account_missing_a_required_key_or_stating_an_unknown_one_is_refused() {
    for (line, key) in [
        (r#"user = "bob";"#, "user"),
        (r#"key_file = "/etc/brenn/mail/bob";"#, "key_file"),
    ] {
        let messages = refusal_messages(&ACCOUNTS_API_KEY_PROVIDER.replace(line, ""));
        assert!(
            messages.iter().any(|m| m.contains(key)),
            "{key}: {messages:?}"
        );
    }
    let messages = refusal_messages(
        &ACCOUNTS_API_KEY_PROVIDER.replace(r#"user = "bob";"#, r#"user = "bob"; scope = "mail";"#),
    );
    assert!(
        messages.iter().any(|m| m.contains("`scope`")),
        "{messages:?}"
    );
}

#[test]
fn a_sub_block_other_than_account_or_inside_an_account_is_refused() {
    let messages = refusal_messages(&ACCOUNTS_API_KEY_PROVIDER.replace(
        "    account bob {",
        "    owner bob { user = \"bob\"; }\n    account bob {",
    ));
    assert!(
        messages.iter().any(|m| m.contains("`owner`")),
        "{messages:?}"
    );
    let messages = refusal_messages(&ACCOUNTS_API_KEY_PROVIDER.replace(
        r#"user = "bob";"#,
        r#"user = "bob"; account nested { user = "bob"; key_file = "/k"; }"#,
    ));
    assert!(
        messages.iter().any(|m| m.contains("`account`")),
        "{messages:?}"
    );
}

#[test]
fn a_duplicate_account_name_is_refused() {
    let messages =
        refusal_messages(&ACCOUNTS_API_KEY_PROVIDER.replace("account alice-work", "account alice"));
    assert!(
        messages.iter().any(|m| m.contains("account alice")),
        "{messages:?}"
    );
}

/// The two provider kinds share one namespace; whichever block comes second
/// is refused, at its own kindword.
#[test]
fn a_name_declared_as_both_provider_kinds_is_refused_at_the_second_block() {
    let key = MINIMAL_API_KEY_PROVIDER.replace("maps", "google");
    for (first, second, message) in [
        (
            MINIMAL_OAUTH_PROVIDER,
            key.as_str(),
            "`api_key_provider google`: an `oauth_provider` is already named `google`",
        ),
        (
            key.as_str(),
            MINIMAL_OAUTH_PROVIDER,
            "`oauth_provider google`: an `api_key_provider` is already named `google`",
        ),
    ] {
        let diagnostic = refusal(&format!("{first}\n{second}\n"));
        assert!(
            diagnostic.message.contains(message),
            "{}",
            diagnostic.message
        );
        let second_starts = i64::try_from(first.lines().count()).unwrap() + 1;
        assert_eq!(
            diagnostic.line_col(),
            Some((second_starts, 1)),
            "{}",
            diagnostic.render()
        );
    }
}

/// Asserts a test table's words are exactly the words a vocabulary admits, as
/// multisets: a missing, extra or duplicated row fails, naming `what`.
fn assert_rows_cover<'a>(what: &str, rows: impl IntoIterator<Item = &'a str>, admitted: &[&str]) {
    let mut covered: Vec<&str> = rows.into_iter().collect();
    covered.sort_unstable();
    let mut admitted: Vec<&str> = admitted.to_vec();
    admitted.sort_unstable();
    assert_eq!(
        covered, admitted,
        "every {what} needs a row in its table, and a lowering arm"
    );
}

/// Every kindword the language admits reaches a lowering arm.
#[test]
fn every_configuration_section_kindword_lowers() {
    assert_rows_cover(
        "configuration section kindword",
        MINIMAL_SECTIONS.iter().map(|(kindword, _)| *kindword),
        brenn_dsl::model::CONFIG_BLOCK_KINDWORDS,
    );

    let document: String = MINIMAL_SECTIONS
        .iter()
        .map(|(_, section)| format!("{section}\n"))
        .collect();
    config_from_dsl(&document);
}

/// Every row above whose body is empty — the sections with no required key —
/// states nothing at all, so a document of just those rows must lower to the
/// default config.
///
/// This is what keeps the table a coverage gate rather than a panic check: a
/// section arm that invents a value it was never given, or reaches for the
/// type's `Default` instead of the module's, differs from the default config
/// here.
#[test]
fn the_empty_bodied_configuration_sections_lower_to_the_defaults() {
    let empty_bodied: Vec<&str> = MINIMAL_SECTIONS
        .iter()
        .map(|(_, section)| *section)
        .filter(|section| section.ends_with("{ }"))
        .collect();
    assert_eq!(
        empty_bodied.len(),
        15,
        "empty-bodied rows: {empty_bodied:?}"
    );
    let document: String = empty_bodied
        .iter()
        .map(|section| format!("{section}\n"))
        .collect();
    assert_eq!(config_from_dsl(&document), BrennConfig::default());
}

/// A minimal document per sub-block kindword, in the parent that admits it.
///
/// Sub-blocks are looked up by name, so a kindword the language admits and no
/// arm reads lowers to nothing at all. Each row below is a document that must
/// lower, which is what makes the tables below coverage rather than a second
/// copy of the constants.
/// What a row's document must put in the lowered config for the row to count as
/// covered: a lowering arm that quietly drops its block would otherwise pass.
type BlockWitness = fn(&BrennConfig) -> bool;

/// The one app a sub-block row's document declares.
fn only_app(config: &BrennConfig) -> &crate::config::app::AppConfigRaw {
    config.apps.first().expect("the row declares one app")
}

const MINIMAL_ALERTING_BLOCKS: [(&str, &str, BlockWitness); 2] = [
    (
        "ntfy",
        r#"alerting { max_alerts = 5; window_secs = 60;
               ntfy { url = "https://ntfy.example.com/alice"; } }"#,
        |config| {
            config
                .alerting
                .as_ref()
                .is_some_and(|alerting| alerting.ntfy.is_some())
        },
    ),
    (
        "mail",
        r#"alerting { max_alerts = 5; window_secs = 60;
               mail { to = "alice@example.com"; } }"#,
        |config| {
            config
                .alerting
                .as_ref()
                .is_some_and(|alerting| alerting.mail.is_some())
        },
    ),
];

const MINIMAL_OBSERVABILITY_BLOCKS: [(&str, &str, BlockWitness); 1] = [(
    "usage",
    "observability { usage { session_gap_minutes = 45; } }",
    |config| config.observability.usage.session_gap_minutes == 45,
)];

const MINIMAL_AGENT_BLOCKS: [(&str, &str, BlockWitness); 7] = [
    (
        "start_hooks",
        r#"agent A() { start_hooks { host = ["git fetch"]; } }
           new alice: A();"#,
        |config| only_app(config).start_hooks.is_some(),
    ),
    (
        "post_pull_hooks",
        r#"agent A() { post_pull_hooks { host = ["cargo build"]; } }
           new alice: A();"#,
        |config| only_app(config).post_pull_hooks.is_some(),
    ),
    (
        "startup_hooks",
        r#"agent A() { startup_hooks { host = ["pf migrate"]; } }
           new alice: A();"#,
        |config| only_app(config).startup_hooks.is_some(),
    ),
    (
        "context_handoff",
        r#"agent A() { singleton = true; context_handoff { target_chars = 5000; } }
           new alice: A();"#,
        |config| {
            only_app(config)
                .context_handoff
                .as_ref()
                .is_some_and(|handoff| handoff.target_chars == Some(5000))
        },
    ),
    (
        "attachment_target",
        r#"agent A() {
               attachment_target import {
                   label = "Import";
                   accept = [".ofx"];
                   handler {
                       type = command;
                       program = "pf";
                       args = ["import"];
                       file_roles = { ofx = [".ofx"] };
                   }
               }
           }
           new alice: A();"#,
        |config| only_app(config).attachment_targets.len() == 1,
    ),
    (
        "integration_config",
        r#"agent A() { integration_config ledger { env = { LEDGER_DATA = "/srv/ledger" }; } }
           new alice: A();"#,
        |config| only_app(config).integration_config.contains_key("ledger"),
    ),
    (
        "tool",
        r#"agent A() { tool git-repo-pull { allow { repo = "ws"; } } }
           new alice: A();"#,
        |config| {
            only_app(config)
                .tool_grants
                .iter()
                .any(|grant| grant.tool == "git-repo-pull")
        },
    ),
];

const MINIMAL_API_KEY_PROVIDER_BLOCKS: [(&str, &str, BlockWitness); 1] = [(
    "account",
    r#"api_key_provider mail {
           header = "Authorization";
           api_hosts = ["https://api.example.com"];
           account alice { user = "alice"; key_file = "/etc/brenn/mail/alice"; }
       }"#,
    |config| {
        matches!(
            &config.api_key_providers["mail"].source,
            ApiKeySourceRaw::Accounts(accounts) if accounts.len() == 1
        )
    },
)];

/// Every sub-block kindword the language admits reaches a lowering arm, and the
/// arm reads the block rather than dropping it.
#[test]
fn every_sub_block_kindword_lowers() {
    for (admitted, table) in [
        (
            brenn_dsl::model::ALERTING_BLOCK_KINDWORDS,
            MINIMAL_ALERTING_BLOCKS.as_slice(),
        ),
        (
            brenn_dsl::model::OBSERVABILITY_BLOCK_KINDWORDS,
            MINIMAL_OBSERVABILITY_BLOCKS.as_slice(),
        ),
        (
            brenn_dsl::model::API_KEY_PROVIDER_BLOCK_KINDWORDS,
            MINIMAL_API_KEY_PROVIDER_BLOCKS.as_slice(),
        ),
        (
            brenn_dsl::model::AGENT_BLOCK_KINDWORDS,
            MINIMAL_AGENT_BLOCKS.as_slice(),
        ),
    ] {
        assert_rows_cover(
            "sub-block kindword",
            table.iter().map(|(kindword, _, _)| *kindword),
            admitted,
        );
        for (kindword, document, carried) in table {
            let config = config_from_dsl(document);
            assert!(
                carried(&config),
                "`{kindword}` lowered to nothing: its arm read the block and dropped it"
            );
        }
    }
}

// Lowering's multiplicity and "no sub-blocks" refusals are unreachable through
// the pipeline — resolution refuses them at check time, for section sub-blocks,
// webhook blocks and an agent's hook blocks alike. They stay as defense in
// depth; the resolve-side refusals are tested in brenn-dsl.

/// A token in a section reaches lowering as text, and goes through the same
/// enum `Deserialize` a channel's token does — so the refusal names the legal
/// spellings from serde's own tables.
#[test]
fn a_bad_section_token_names_the_legal_spellings() {
    let diagnostic = refusal("messaging { default_noise = loud; }");
    assert!(
        diagnostic.message.starts_with("`default_noise`:"),
        "{}",
        diagnostic.render()
    );
    assert!(
        diagnostic.message.contains("silent"),
        "the legal spellings are named: {}",
        diagnostic.message
    );
    assert_eq!(diagnostic.span.text_str(), Some("loud"));
}

/// `fatal` is a legal noise spelling, but not as the global default: every
/// channel stating no `noise` inherits it, and the backend overflow path cannot
/// enact it — including the substrate's own subscription on a tool-result
/// inbox, which has no `[[channel]]` block for the tuning-table guard to refuse.
/// Refused on the word rather than at the first backend subscription boot
/// resolves.
#[test]
fn a_fatal_global_default_noise_is_refused_on_the_word() {
    let diagnostic = refusal("messaging { default_noise = fatal; }");
    assert!(
        diagnostic.message.starts_with("`default_noise`:"),
        "{}",
        diagnostic.render()
    );
    assert!(
        diagnostic.message.contains("fatal is surface-only"),
        "{}",
        diagnostic.message
    );
    assert_eq!(diagnostic.span.text_str(), Some("fatal"));
}

/// The blob store's bounds refuse zero on either key, on the stated word.
#[test]
fn a_zero_blob_bound_is_refused_on_the_word() {
    for key in ["max_blob_bytes", "blob_budget_bytes"] {
        let diagnostic = refusal(&format!("messaging {{ {key} = 0; }}"));
        assert_eq!(
            diagnostic.message,
            format!("`{key}` must be at least 1"),
            "{}",
            diagnostic.render()
        );
        assert_eq!(diagnostic.span.text_str(), Some("0"));
    }
}

#[test]
fn the_times_for_committing_facts_default_apart_and_are_never_zero() {
    let defaults = ContextFactsConfig {
        remote: None,
        commit_idle_secs: 600,
        commit_max_secs: 3600,
    };
    assert_eq!(config_from_dsl("").context_facts, defaults);

    // A maximum below the idle time is accepted.
    let config = config_from_dsl("context_facts { commit_max_secs = 60; }");
    assert_eq!(
        config.context_facts,
        ContextFactsConfig {
            commit_max_secs: 60,
            ..defaults
        }
    );

    for key in ["commit_idle_secs", "commit_max_secs"] {
        let diagnostic = refusal(&format!("context_facts {{ {key} = 0; }}"));
        assert_eq!(diagnostic.message, format!("`{key}` must be at least 1"));
        assert_eq!(diagnostic.span.text_str(), Some("0"));
    }
}

/// A refused per-blob cap is not checked against the budget: the default it
/// falls back to is not what the operator wrote, so the refusal on the word is
/// the only one.
#[test]
fn a_refused_blob_cap_is_not_also_checked_against_the_budget() {
    for stated in ["0", "-1", r#""64M""#] {
        let diagnostic = refusal(&format!(
            "messaging {{ max_blob_bytes = {stated}; blob_budget_bytes = 1024; }}"
        ));
        assert!(
            diagnostic.message.starts_with("`max_blob_bytes`")
                && !diagnostic.message.contains("above `blob_budget_bytes`"),
            "{}",
            diagnostic.render()
        );
        assert_eq!(diagnostic.span.text_str(), Some(stated));
    }
}

/// A per-blob cap above the budget admits a blob the store could never hold:
/// refused whether the budget is stated or the default, on the cap's word when
/// it is stated and on the block when it is the default.
#[test]
fn a_blob_cap_above_the_budget_is_refused() {
    let stated = refusal("messaging { max_blob_bytes = 2048; blob_budget_bytes = 1024; }");
    assert!(
        stated
            .message
            .starts_with("`max_blob_bytes` is 2048, above `blob_budget_bytes` 1024"),
        "{}",
        stated.render()
    );
    assert_eq!(stated.span.text_str(), Some("2048"));

    let over_default = refusal("messaging { max_blob_bytes = 2147483648; }");
    assert!(
        over_default
            .message
            .starts_with("`max_blob_bytes` is 2147483648, above `blob_budget_bytes` 1073741824"),
        "{}",
        over_default.render()
    );
    assert_eq!(over_default.span.text_str(), Some("2147483648"));

    let under_lowered_budget = refusal("messaging { blob_budget_bytes = 1024; }");
    assert!(
        under_lowered_budget
            .message
            .starts_with("`max_blob_bytes` is 67108864, above `blob_budget_bytes` 1024"),
        "{}",
        under_lowered_budget.render()
    );
    assert_eq!(under_lowered_budget.span.text_str(), Some("messaging"));
}

/// A per-blob cap equal to the budget is the largest the store admits.
#[test]
fn a_blob_cap_equal_to_the_budget_is_accepted() {
    let config = config_from_dsl("messaging { max_blob_bytes = 1024; blob_budget_bytes = 1024; }");
    assert_eq!(config.messaging.max_blob_bytes, 1024);
    assert_eq!(config.messaging.blob_budget_bytes, 1024);
}

/// Unstated, the three blob keys take their defaults, and the directory sits
/// beside the database; stated, the directory is taken as given.
#[test]
fn the_blob_keys_default_and_the_directory_sits_beside_the_database() {
    let config = config_from_dsl("messaging { default_send_budget = 100; }");
    assert_eq!(config.messaging.max_blob_bytes, 64 * 1024 * 1024);
    assert_eq!(config.messaging.blob_budget_bytes, 1024 * 1024 * 1024);
    assert_eq!(config.messaging.blob_dir, None);
    assert_eq!(
        config.messaging.blob_dir_beside(&DatabaseConfig::default()),
        PathBuf::from("/var/lib/brenn/brenn.db.blobs")
    );

    let stated = config_from_dsl(r#"messaging { blob_dir = "/srv/blobs"; }"#);
    assert_eq!(
        stated.messaging.blob_dir_beside(&DatabaseConfig::default()),
        PathBuf::from("/srv/blobs")
    );
}

/// A log level goes through the config module's own level parser, so lowering
/// refuses exactly what that parser refuses.
#[test]
fn a_bad_log_level_is_refused_by_the_configs_own_parser() {
    let diagnostic = refusal("logging { console_level = chatty; }");
    assert!(
        diagnostic.message.contains("invalid log level"),
        "{}",
        diagnostic.render()
    );
    assert_eq!(diagnostic.span.text_str(), Some("chatty"));
}

/// Every level word an operator can write, and the case-insensitivity of the
/// spelling. `off` is the one that silences a plane outright, and it is the
/// reason this row enumerates instead of sampling.
#[test]
fn every_log_level_word_lowers_to_its_filter() {
    for (word, expected) in [
        ("trace", LevelFilter::TRACE),
        ("debug", LevelFilter::DEBUG),
        ("info", LevelFilter::INFO),
        ("warn", LevelFilter::WARN),
        ("error", LevelFilter::ERROR),
        ("off", LevelFilter::OFF),
        ("Info", LevelFilter::INFO),
        ("WARN", LevelFilter::WARN),
    ] {
        let config = config_from_dsl(&format!(
            "logging {{ console_level = {word}; file_level = {word}; }}"
        ));
        assert_eq!(
            config.logging.console_level, expected,
            "console_level = {word}"
        );
        assert_eq!(config.logging.file_level, expected, "file_level = {word}");
    }
}

/// A value of the wrong shape is refused at the value, saying what it found.
#[test]
fn a_string_where_a_count_belongs_is_refused() {
    let diagnostic = refusal(r#"security { auth_rate_burst = "eleven"; }"#);
    assert_eq!(
        diagnostic.message,
        "`auth_rate_burst`: expected an integer, got a string"
    );
}

/// A count too large for the field it targets is refused rather than
/// truncated: the narrowing is the target type's own range.
#[test]
fn a_count_out_of_the_targets_range_is_refused() {
    let diagnostic =
        refusal("server { public_url = \"https://brenn.example.com\"; trusted_proxy_hops = 300; }");
    assert_eq!(
        diagnostic.message,
        "`trusted_proxy_hops`: 300 is out of range for this key"
    );
}

/// `surface_dist_dir` is not vocabulary — the surface asset tree is an artifact
/// fact named on the command line. A config still spelling the key is refused
/// rather than quietly ignored.
#[test]
fn the_deleted_surface_asset_key_is_refused_as_unknown() {
    let diagnostic = refusal(
        r#"server { public_url = "https://brenn.example.com"; surface_dist_dir = "/opt/brenn/surface/dist"; }"#,
    );
    assert!(
        diagnostic.message.contains("surface_dist_dir"),
        "{}",
        diagnostic.message,
    );
}

// ---------------------------------------------------------------------------
// Repos and mqtt clients
// ---------------------------------------------------------------------------

/// A repo is a top-level declaration whose handle is its wire slug, and an
/// agent reaches one through a `mount` statement whose tail is the mount's own
/// body.
#[test]
fn repos_and_the_mounts_that_reach_them_lower() {
    assert_lowers(
        r#"
repo life {
    remote = "forgejo@example.com:alice/life.git";
    auto_pull = true;
}

repo notes {
    remote = "forgejo@example.com:alice/notes.git";
    auto_pull = false;
}

agent Assistant() {
    name = "Assistant";

    mount life { working_dir = true; primary = true; }
    mount notes { access = read-only; auto_pull = false; }
}

new alice: Assistant();
"#,
        BrennConfig {
            repos: vec![
                RepoDeclRaw {
                    slug: "life".to_string(),
                    remote: "forgejo@example.com:alice/life.git".to_string(),
                    auto_pull: true,
                },
                RepoDeclRaw {
                    slug: "notes".to_string(),
                    remote: "forgejo@example.com:alice/notes.git".to_string(),
                    auto_pull: false,
                },
            ],
            apps: vec![AppConfigRaw {
                slug: "alice".to_string(),
                name: Some("Assistant".to_string()),
                mounts: vec![
                    MountConfigRaw {
                        repo: "life".to_string(),
                        access: AccessLevel::default(),
                        working_dir: true,
                        auto_pull: None,
                        primary: true,
                    },
                    MountConfigRaw {
                        repo: "notes".to_string(),
                        access: AccessLevel::ReadOnly,
                        working_dir: false,
                        auto_pull: Some(false),
                        primary: false,
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        },
    );
}

/// The minimal repo body: only the remote, with `auto_pull` taking its default.
#[test]
fn a_minimal_repo_takes_its_default_auto_pull() {
    assert_lowers(
        r#"
repo life {
    remote = "forgejo@example.com:alice/life.git";
}
"#,
        BrennConfig {
            repos: vec![RepoDeclRaw {
                slug: "life".to_string(),
                remote: "forgejo@example.com:alice/life.git".to_string(),
                auto_pull: default_true(),
            }],
            ..Default::default()
        },
    );
}

/// Only entries that state at least one budget key produce an override block;
/// an unbudgeted entry must not emit one (would collide with the default row
/// at boot).
#[test]
fn an_mqtt_sink_override_is_lowered_per_budgeted_entry() {
    let document = format!(
        concat!(
            "mqtt_client plain {{ url = \"mqtts://plain.example.com:8883\"; }}\n",
            "mqtt_client half {{ url = \"mqtts://half.example.com:8883\"; }}\n",
            "mqtt_client full {{ url = \"mqtts://full.example.com:8883\"; }}\n",
            "channel feed at \"brenn:feed\" {{\n",
            "    push_depth = 1; retain_depth = 1; standing_retain_depth = 1;\n",
            "}}\n",
            "// ── packaged ──\n",
            "component Sink {{\n{}\n    in feed;\n    out echo;\n}}\n",
            "// ── packaged ──\n",
            "new sink: Sink {{\n",
            "    grants = [ports, mqtt];\n",
            "    acl subscribe [ exact feed ];\n",
            "    in feed <- feed {{ push_depth = 1; retain_depth = 1; }}\n",
            "    out echo -> feed;\n",
            "    acl publish [\n",
            "        exact feed,\n",
            "        topic_filter \"mqtt:plain:#\",\n",
            "        topic_filter \"mqtt:half:lights/+/set\",\n",
            "        topic_filter \"mqtt:half:#\" {{ publish_per_activation = 2.5 }},\n",
            "        topic_filter \"mqtt:full:#\" {{ publish_per_activation = 2, publish_capacity = 3.5 }}\n",
            "    ];\n",
            "}}\n",
        ),
        processor_needs!("ports, mqtt"),
    );
    let config = config_from_dsl(&document);
    // Every entry is a matcher, filter and all; only a budgeted entry mints an
    // output, so two entries for `half` still lower to one sink override.
    let matchers: Vec<(&str, &str)> = config.wasm_consumers[0]
        .mqtt_publish_acl
        .iter()
        .map(|m| (m.client.as_str(), m.topic_filter.as_str()))
        .collect();
    assert_eq!(
        matchers,
        [
            ("plain", "#"),
            ("half", "lights/+/set"),
            ("half", "#"),
            ("full", "#"),
        ]
    );
    assert_eq!(
        config.wasm_consumers[0].mqtt_outputs,
        vec![
            WasmConsumerMqttOutputRaw {
                client: "half".to_string(),
                publish_per_activation: Some(2.5),
                publish_capacity: None,
            },
            WasmConsumerMqttOutputRaw {
                client: "full".to_string(),
                publish_per_activation: Some(2.0),
                publish_capacity: Some(3.5),
            },
        ],
    );
}

/// Everything an mqtt client body can say, each value chosen away from its
/// default so a dropped key shows up as a difference.
#[test]
fn an_mqtt_client_lowers_every_key_it_states() {
    assert_lowers(
        r#"
mqtt_client broker {
    url = "mqtts://broker.example.com:8883";
    username = "alice";
    password_file = "/home/alice/.secrets/broker.password";
    ca_file = "/home/alice/.secrets/broker-ca.pem";
    tls_version_min = "1.3";
    keepalive_secs = 30;
    inbound_payload_cap_bytes = 262144;
    outbound_payload_cap_bytes = 1048576;
    reconnect_backoff_initial_secs = 2;
    reconnect_backoff_max_secs = 120;
    session_expiry_secs = 300;
    stop_wait_secs = 15;
    qos = 0;
    urgency = high;
}
"#,
        BrennConfig {
            mqtt_clients: vec![MqttClientConfigRaw {
                slug: "broker".to_string(),
                url: "mqtts://broker.example.com:8883".to_string(),
                username: Some("alice".to_string()),
                password_file: Some(PathBuf::from("/home/alice/.secrets/broker.password")),
                ca_file: Some(PathBuf::from("/home/alice/.secrets/broker-ca.pem")),
                tls_version_min: "1.3".to_string(),
                keepalive_secs: Some(30),
                inbound_payload_cap_bytes: 262144,
                outbound_payload_cap_bytes: 1048576,
                last_will: None,
                reconnect_backoff_initial_secs: 2,
                reconnect_backoff_max_secs: 120,
                qos: 0,
                urgency: Urgency::High,
                session_expiry_secs: 300,
                stop_wait_secs: 15,
            }],
            ..Default::default()
        },
    );
}

/// `stop_wait_secs` is a `u32` count of seconds: zero lowers, and a negative,
/// non-integer or over-range value is refused at the token that wrote it.
#[test]
fn an_mqtt_clients_stop_wait_is_a_u32_count() {
    let zero = lower_document(
        "mqtt_client broker { url = \"mqtts://broker.example.com:8883\"; stop_wait_secs = 0; }",
    )
    .expect("zero is a valid stop wait");
    assert_eq!(zero.mqtt_clients[0].stop_wait_secs, 0);

    for (value, message) in [
        ("-1", "`stop_wait_secs`: -1 is out of range for this key"),
        (
            "4294967296",
            "`stop_wait_secs`: 4294967296 is out of range for this key",
        ),
        (
            "\"60\"",
            "`stop_wait_secs`: expected an integer, got a string",
        ),
    ] {
        let diagnostic = refusal(&format!(
            "mqtt_client broker {{ url = \"mqtts://broker.example.com:8883\"; stop_wait_secs = {value}; }}"
        ));
        assert_eq!(diagnostic.message, message, "stop_wait_secs = {value}");
    }
}

/// The minimal mqtt client body: the broker url alone. Every other field is
/// filled from the default function the config module owns — which function
/// fills which field is what this row locks; the values those functions return
/// are pinned in `invariants.rs`.
#[test]
fn a_minimal_mqtt_client_takes_every_default() {
    assert_lowers(
        r#"
mqtt_client broker {
    url = "mqtts://broker.example.com:8883";
}
"#,
        BrennConfig {
            mqtt_clients: vec![MqttClientConfigRaw {
                slug: "broker".to_string(),
                url: "mqtts://broker.example.com:8883".to_string(),
                username: None,
                password_file: None,
                ca_file: None,
                tls_version_min: default_tls_version_min(),
                keepalive_secs: None,
                inbound_payload_cap_bytes: default_inbound_payload_cap(),
                outbound_payload_cap_bytes: default_outbound_payload_cap(),
                last_will: None,
                reconnect_backoff_initial_secs: default_backoff_initial(),
                reconnect_backoff_max_secs: default_backoff_max(),
                qos: default_subscription_qos(),
                urgency: default_client_urgency(),
                session_expiry_secs: 0,
                stop_wait_secs: default_stop_wait(),
            }],
            ..Default::default()
        },
    );
}

// ---------------------------------------------------------------------------
// Agents
// ---------------------------------------------------------------------------

/// Every scalar attr an agent body can state, each value away from its default.
#[test]
fn an_agent_lowers_every_scalar_attr_it_states() {
    assert_lowers(
        r#"
agent Assistant() {
    slug = "alice-pa";
    name = "Personal Assistant";
    description = "The desk assistant.";
    icon = "assistant";
    working_dir = "/home/alice/work";
    model = "sonnet";
    single_instance = true;
    singleton = true;
    persistent = true;
    multiuser = true;
    idle_timeout_secs = 900;
    idle_hook_secs = 60;
    compact_reminder_pct = 60;
    compact_soft_pct = 70;
    compact_red_pct = 85;
    compact_hard_pct = 95;
    compact_reminder_tokens = 120000;
    compact_soft_tokens = 140000;
    compact_red_tokens = 170000;
    compact_hard_tokens = 190000;
    compact_idle_secs = 1800;
    history_replay_limit = 50;
    allowed_users = ["alice", "bob"];
    disabled_tools = ["WebSearch"];
    cc_extra_args = ["--verbose"];
    env = { LLM_URL = "http://llm.example.com:8080" };
    integrations = ["calendar"];
    extra_mounts = ["/home/alice/notes"];
    prefix_username = true;
    prefix_timestamp = false;
    prefix_device = true;
    container = "sandbox";
    container_working_dir = "/work";
}

new alice: Assistant();
"#,
        BrennConfig {
            apps: vec![AppConfigRaw {
                slug: "alice-pa".to_string(),
                name: Some("Personal Assistant".to_string()),
                description: Some("The desk assistant.".to_string()),
                icon: Some("assistant".to_string()),
                working_dir: Some(PathBuf::from("/home/alice/work")),
                model: Some("sonnet".to_string()),
                single_instance: true,
                singleton: true,
                persistent: true,
                multiuser: true,
                idle_timeout_secs: Some(900),
                idle_hook_secs: Some(60),
                compact_reminder_pct: Some(60),
                compact_soft_pct: Some(70),
                compact_red_pct: Some(85),
                compact_hard_pct: Some(95),
                compact_reminder_tokens: Some(120000),
                compact_soft_tokens: Some(140000),
                compact_red_tokens: Some(170000),
                compact_hard_tokens: Some(190000),
                compact_idle_secs: Some(1800),
                history_replay_limit: Some(50),
                allowed_users: vec!["alice".to_string(), "bob".to_string()],
                disabled_tools: vec!["WebSearch".to_string()],
                cc_extra_args: vec!["--verbose".to_string()],
                env: BTreeMap::from([(
                    "LLM_URL".to_string(),
                    "http://llm.example.com:8080".to_string(),
                )]),
                integrations: vec!["calendar".to_string()],
                extra_mounts: vec!["/home/alice/notes".to_string()],
                prefix_username: Some(true),
                prefix_timestamp: Some(false),
                prefix_device: Some(true),
                container: Some("sandbox".to_string()),
                container_working_dir: Some(PathBuf::from("/work")),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
}

/// The minimal agent body: nothing but the wire slug the handle supplies. Every
/// list is empty, and `messaging` is absent because an agent with no
/// subscriptions and no budget has nothing to put in it.
#[test]
fn a_minimal_agent_states_only_its_slug() {
    assert_lowers(
        r#"
agent Assistant() {
}

new alice: Assistant();
"#,
        BrennConfig {
            apps: vec![AppConfigRaw {
                slug: "alice".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
}

/// An agent's `env` is a table of strings, so a `const` states it once for
/// however many agents share it.
#[test]
fn an_agent_env_comes_from_a_const() {
    let config = config_from_dsl(
        r#"
const local_llm = {
    ANTHROPIC_BASE_URL = "http://llm.example.com:8080",
    ANTHROPIC_MODEL = "local-model",
};

agent Assistant() {
    env = local_llm;
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        config.apps[0].env,
        BTreeMap::from([
            (
                "ANTHROPIC_BASE_URL".to_string(),
                "http://llm.example.com:8080".to_string(),
            ),
            ("ANTHROPIC_MODEL".to_string(), "local-model".to_string()),
        ]),
    );
}

#[test]
fn an_agent_env_that_is_not_a_table_is_refused() {
    let error = refusal(
        r#"
agent Assistant() {
    env = "X";
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        error.message,
        "`env`: expected a table of strings, got a string"
    );
}

/// A token in the document is never right: an account is a `claude_profile`,
/// with its token in a 0600 file. Refused whether or not the agent states
/// accounts.
#[test]
fn an_agent_env_naming_the_oauth_token_is_refused() {
    let error = refusal(
        r#"
agent Assistant() {
    env = { CLAUDE_CODE_OAUTH_TOKEN = "x" };
}

new alice: Assistant();
"#,
    );
    assert!(
        error.message.contains("CLAUDE_CODE_OAUTH_TOKEN"),
        "{}",
        error.render(),
    );
}

/// Brenn sets a container's `HOME`; a second one would move `.claude/` out
/// from under the mounted home.
#[test]
fn an_agent_env_naming_home_is_refused() {
    let error = refusal(
        r#"
agent Assistant() {
    env = { HOME = "/x" };
}

new alice: Assistant();
"#,
    );
    assert!(error.message.contains("`HOME`"), "{}", error.render());
}

/// Hooks are named sub-blocks, one per point in the agent's life; mcp servers
/// arrive either as a reference to a top-level definition or as a body defined
/// inside the agent.
#[test]
fn an_agent_lowers_its_hook_blocks_and_both_mcp_forms() {
    assert_lowers(
        r#"
mcp_server graf {
    command = "graf";
    args = ["mcp"];
    env = { GRAF_ROOT = "/home/alice/kb" };
}

agent Assistant() {
    mcp_server graf;
    mcp_server pfin {
        command = "pf";
        args = ["mcp", "--quiet"];
    }

    start_hooks {
        host = ["git fetch"];
        container = ["pf rebuild"];
    }
    post_pull_hooks {
        host = ["cargo build"];
    }
    startup_hooks {
        container = ["pf migrate"];
    }
}

new alice: Assistant();
"#,
        BrennConfig {
            apps: vec![AppConfigRaw {
                slug: "alice".to_string(),
                mcp_servers: HashMap::from([
                    (
                        "graf".to_string(),
                        McpServerConfig {
                            command: "graf".to_string(),
                            args: vec!["mcp".to_string()],
                            env: HashMap::from([(
                                "GRAF_ROOT".to_string(),
                                "/home/alice/kb".to_string(),
                            )]),
                        },
                    ),
                    (
                        "pfin".to_string(),
                        McpServerConfig {
                            command: "pf".to_string(),
                            args: vec!["mcp".to_string(), "--quiet".to_string()],
                            env: HashMap::new(),
                        },
                    ),
                ]),
                start_hooks: Some(StartHooksConfig {
                    host: vec!["git fetch".to_string()],
                    container: vec!["pf rebuild".to_string()],
                }),
                post_pull_hooks: Some(PostPullHooksConfig {
                    host: vec!["cargo build".to_string()],
                    container: vec![],
                }),
                startup_hooks: Some(StartupHooksConfig {
                    host: vec![],
                    container: vec!["pf migrate".to_string()],
                }),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
}

/// Per-integration overrides are named sub-blocks with open bodies, one per map
/// key, carrying an opaque value tree: a nested table, a scalar, and a list all
/// land as their own `toml::Value`.
///
/// The block only overrides; naming an integration here implicitly enables it.
/// This test does not verify that enablement — the `integrations` list below is
/// the one the agent states, unchanged.
#[test]
fn an_agent_lowers_its_per_integration_config_blocks() {
    assert_lowers(
        r#"
agent Assistant() {
    integrations = ["ledger"];

    integration_config ledger {
        env = { LEDGER_DATA = "/home/alice/ledger", LEDGER_STRICT = "1" };
        timeout_secs = 30;
    }
    integration_config calendar {
        accounts = ["alice", "bob"];
    }
}

new alice: Assistant();
"#,
        BrennConfig {
            apps: vec![AppConfigRaw {
                slug: "alice".to_string(),
                integrations: vec!["ledger".to_string()],
                integration_config: HashMap::from([
                    (
                        "ledger".to_string(),
                        toml::Value::Table(toml::Table::from_iter([
                            (
                                "env".to_string(),
                                toml::Value::Table(toml::Table::from_iter([
                                    (
                                        "LEDGER_DATA".to_string(),
                                        toml::Value::String("/home/alice/ledger".to_string()),
                                    ),
                                    (
                                        "LEDGER_STRICT".to_string(),
                                        toml::Value::String("1".to_string()),
                                    ),
                                ])),
                            ),
                            ("timeout_secs".to_string(), toml::Value::Integer(30)),
                        ])),
                    ),
                    (
                        "calendar".to_string(),
                        toml::Value::Table(toml::Table::from_iter([(
                            "accounts".to_string(),
                            toml::Value::Array(vec![
                                toml::Value::String("alice".to_string()),
                                toml::Value::String("bob".to_string()),
                            ]),
                        )])),
                    ),
                ]),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
}

/// The three subscription families ride one statement form, dispatched on the
/// scheme of the address it names, and `send_budget` nests into the app's
/// `messaging` table. Each subscription also derives the ACL entry that
/// authorizes it, which is why the expected config spells them.
#[test]
fn an_agent_lowers_all_three_subscription_families_and_its_send_budget() {
    assert_lowers(
        r#"
channel cmd at "brenn:alice.cmd" {
    push_depth = 8;
    retain_depth = 32;
    standing_retain_depth = 64;
}

channel presence at "ephemeral:alice.presence" { push_depth = 4; retain_depth = 8; }

mqtt_client broker {
    url = "mqtts://broker.example.com:8883";
}

webhook push_alice {
    slug = "push-alice";
    mount = "/webhooks/push-alice";

    signature {
        scheme = bearer-token;
        header = "authorization";
    }

    token phone { secret_file = "/home/alice/.secrets/push-alice.token"; }
}

agent Assistant() {
    grants = [subscribe];
    send_budget = 40;

    subscribe cmd { push_depth = 1000; retain_depth = 2000; noise = metered; wake_min = low; }
    subscribe presence { push_depth = 4; retain_depth = 8; }
    subscribe "webhook:push-alice" { push_depth = 10; retain_depth = 20; wake_min = normal; }
    subscribe "mqtt:broker:alice/lamp" { push_depth = 2; retain_depth = 4; noise = alarm; }
}

new alice: Assistant();
"#,
        BrennConfig {
            channels: vec![
                ChannelConfigRaw {
                    uuid: Some("c88e5596-574b-53d1-9b55-6e612b8f3d49".to_string()),
                    push_depth: Some(Depth::Bounded(8)),
                    retain_depth: Some(Depth::Bounded(32)),
                    standing_retain_depth: Some(Depth::Bounded(64)),
                    ..channel_at("brenn:alice.cmd")
                },
                ChannelConfigRaw {
                    push_depth: Some(Depth::Bounded(4)),
                    retain_depth: Some(Depth::Bounded(8)),
                    ..channel_at("ephemeral:alice.presence")
                },
            ],
            mqtt_clients: vec![mqtt_client_at("broker", "mqtts://broker.example.com:8883")],
            apps: vec![AppConfigRaw {
                slug: "alice".to_string(),
                grants: vec![
                    AppCapability::MessagingSubscribe,
                    AppCapability::EphemeralSubscribe,
                    AppCapability::MqttSubscribe,
                    AppCapability::Webhook,
                ],
                messaging: Some(MessagingConfigRaw {
                    send_budget: Some(40),
                    subscribe: vec![
                        MessagingSubscriptionRaw {
                            channel: "brenn:alice.cmd".to_string(),
                            push_depth: Some(Depth::Bounded(1000)),
                            retain_depth: Some(Depth::Bounded(2000)),
                            noise: Some(NoiseLevel::Metered),
                            wake_min: Some(WakeMin::Low),
                        },
                        MessagingSubscriptionRaw {
                            channel: "ephemeral:alice.presence".to_string(),
                            push_depth: Some(Depth::Bounded(4)),
                            retain_depth: Some(Depth::Bounded(8)),
                            noise: None,
                            wake_min: None,
                        },
                        // An `mqtt:` subscription is a messaging subscription
                        // carrying its whole canonical address.
                        MessagingSubscriptionRaw {
                            channel: "mqtt:broker:alice/lamp".to_string(),
                            push_depth: Some(Depth::Bounded(2)),
                            retain_depth: Some(Depth::Bounded(4)),
                            noise: Some(NoiseLevel::Alarm),
                            wake_min: None,
                        },
                    ],
                }),
                webhook_subscriptions: vec![AppWebhookSubscriptionRaw {
                    endpoint: "push-alice".to_string(),
                    push_depth: Some(Depth::Bounded(10)),
                    retain_depth: Some(Depth::Bounded(20)),
                    wake_min: Some(WakeMin::Normal),
                }],
                acl: AppAclRaw {
                    brenn_subscribe: vec![ChannelMatcherRaw::Exact("alice.cmd".to_string())],
                    ephemeral_subscribe: vec![ChannelMatcherRaw::Exact(
                        "alice.presence".to_string(),
                    )],
                    mqtt_subscribe: vec![MqttMatcherRaw {
                        client: "broker".to_string(),
                        topic_filter: "alice/lamp".to_string(),
                    }],
                    webhook: vec![WebhookMatcherRaw {
                        endpoint: "push-alice".to_string(),
                    }],
                    ..Default::default()
                },
                ..Default::default()
            }],
            webhook_endpoints: vec![bearer_token_endpoint("push-alice")],
            ..Default::default()
        },
    );
}

/// The `[app.acl]` block has three provenances that all land in the same
/// lists: an `acl` statement in the agent's own body, the entry a subscription
/// derives, and a `grant` statement written about the agent from outside. The
/// patterns arrive scheme-stripped, which is how the raw config spells them.
#[test]
fn an_agent_lowers_acl_entries_from_every_provenance() {
    assert_lowers(
        r#"
channel notes at "brenn:shared.notes" {
    push_depth = 4;
    retain_depth = 8;
    standing_retain_depth = 16;
}

agent Assistant() {
    grants = [subscribe, publish];

    acl subscribe [prefix "brenn:alice.", exact "brenn:alice-errors"];
    acl publish [prefix "ephemeral:alice."];
}

new alice: Assistant();

grant alice publish exact notes;
"#,
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                uuid: Some("46cec031-27ab-5416-b9ac-a72c8eb8a0d9".to_string()),
                push_depth: Some(Depth::Bounded(4)),
                retain_depth: Some(Depth::Bounded(8)),
                standing_retain_depth: Some(Depth::Bounded(16)),
                ..channel_at("brenn:shared.notes")
            }],
            apps: vec![AppConfigRaw {
                slug: "alice".to_string(),
                grants: vec![
                    AppCapability::MessagingSubscribe,
                    AppCapability::MessagingPublish,
                    AppCapability::EphemeralPublish,
                ],
                acl: AppAclRaw {
                    brenn_subscribe: vec![
                        ChannelMatcherRaw::Prefix("alice.".to_string()),
                        ChannelMatcherRaw::Exact("alice-errors".to_string()),
                    ],
                    brenn_publish: vec![ChannelMatcherRaw::Exact("shared.notes".to_string())],
                    ephemeral_publish: vec![ChannelMatcherRaw::Prefix("alice.".to_string())],
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        },
    );
}

// ---------------------------------------------------------------------------
// Refusals in the open positions the entity families read
// ---------------------------------------------------------------------------

/// A key the union vocabulary admits and the family the address selects has no
/// field for. The front end cannot know which family a `subscribe` statement
/// is — the address decides that, and resolution is where an address is
/// known — so this one is lowering's refusal, at the value's own token.
#[test]
fn a_noise_policy_on_a_webhook_subscription_is_refused() {
    let error = refusal(
        r#"
webhook push_alice {
    slug = "push-alice";
    mount = "/webhooks/push-alice";

    signature {
        scheme = bearer-token;
        header = "authorization";
    }

    token phone { secret_file = "/home/alice/.secrets/push-alice.token"; }
}

agent Assistant() {
    grants = [subscribe];
    subscribe "webhook:push-alice" { push_depth = 4; noise = metered; }
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        error.message,
        "`noise` is not a key of a subscription to `webhook:push-alice`; expected \
         `push_depth`, `retain_depth` or `wake_min`"
    );
    assert_eq!(
        error.line_col(),
        Some((16, 62)),
        "the span is the refused key's own token: {}",
        error.render()
    );
}

/// A key this family does not read earns one diagnostic, not two: the refusal
/// is the whole answer, and lowering the same token again would add a spelling
/// complaint implying the key would be fine once respelled.
#[test]
fn a_refused_family_key_is_not_also_value_checked() {
    let error = refusal(
        r#"
webhook push_alice {
    slug = "push-alice";
    mount = "/webhooks/push-alice";

    signature {
        scheme = bearer-token;
        header = "authorization";
    }

    token phone { secret_file = "/home/alice/.secrets/push-alice.token"; }
}

agent Assistant() {
    grants = [subscribe];
    subscribe "webhook:push-alice" { push_depth = 4; noise = loud; }
}

new alice: Assistant();
"#,
    );
    assert!(
        error.message.starts_with("`noise` is not a key of"),
        "{}",
        error.render()
    );
}

/// A tail value in the wrong shape is refused where it was written, with the
/// spelling the target admits named.
#[test]
fn a_bad_token_in_a_subscription_tail_names_the_legal_spellings() {
    let error = refusal(
        r#"
channel cmd at "brenn:alice.cmd" {
    push_depth = 8;
    retain_depth = 32;
    standing_retain_depth = 64;
}

agent Assistant() {
    grants = [subscribe];
    subscribe cmd { noise = loud; }
}

new alice: Assistant();
"#,
    );
    assert!(
        error.message.starts_with("`noise`: unknown variant `loud`"),
        "{}",
        error.message
    );
}

/// A depth in a tail takes a count or the word `unbounded`, and nothing else —
/// the same two spellings a depth in a channel body takes.
#[test]
fn a_negative_depth_in_a_subscription_tail_is_refused() {
    let error = refusal(
        r#"
channel cmd at "brenn:alice.cmd" {
    push_depth = 8;
    retain_depth = 32;
    standing_retain_depth = 64;
}

agent Assistant() {
    grants = [subscribe];
    subscribe cmd { push_depth = -1; }
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        error.message,
        "`push_depth`: expected a non-negative integer or the word `unbounded`, got -1"
    );
}

/// Two mcp servers under one key would be one server with two definitions, so
/// the second is refused and the first is cited.
#[test]
fn a_duplicate_mcp_key_in_one_agent_is_refused_at_both_sites() {
    let error = refusal(
        r#"
mcp_server graf {
    command = "graf";
}

agent Assistant() {
    mcp_server graf;
    mcp_server graf;
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        error.message,
        "agent `alice` states `graf` once, and this is the second"
    );
    assert_eq!(error.related.len(), 1);
}

/// A tree of sibling files that must lower.
fn lowered_tree(files: &[(&str, &str)]) -> BrennConfig {
    lower_tree(files)
        .unwrap_or_else(|errors| panic!("the fixture tree must load:\n{}", render_all(&errors)))
}

/// The `command` an app's `key` mcp server lowered to.
fn mcp_command(config: &BrennConfig, slug: &str, key: &str) -> String {
    let app = config
        .apps
        .iter()
        .find(|app| app.slug == slug)
        .expect("the app was lowered");
    app.mcp_servers[key].command.clone()
}

/// Two files each spelling a server `foo`: each agent gets the one its own
/// file declares, whichever the loader emitted first.
#[test]
fn an_mcp_reference_lowers_the_server_its_own_file_declares() {
    let config = lowered_tree(&[
        (
            "main.brenn",
            r#"
use b::Other;

mcp_server foo {
    command = "main-tools";
}

agent Mine() {
    mcp_server foo;
}

new alice: Mine();
"#,
        ),
        (
            "b.brenn",
            r#"
mcp_server foo {
    command = "b-tools";
}

agent Other() {
    mcp_server foo;
}

new bob: Other();
"#,
        ),
    ]);
    assert_eq!(mcp_command(&config, "alice", "foo"), "main-tools");
    assert_eq!(mcp_command(&config, "bob", "foo"), "b-tools");
}

/// The root imports only a class; the class's reference binds the server of
/// the file that declared the class, not the root's server of the same name.
#[test]
fn an_imported_class_lowers_the_server_its_defining_file_declares() {
    let config = lowered_tree(&[
        (
            "main.brenn",
            r#"
use b::Assistant;

mcp_server foo {
    command = "main-tools";
}

new alice: Assistant();
"#,
        ),
        (
            "b.brenn",
            r#"
mcp_server foo {
    command = "b-tools";
}

agent Assistant() {
    mcp_server foo;
}
"#,
        ),
    ]);
    assert_eq!(mcp_command(&config, "alice", "foo"), "b-tools");
}

/// The root names a server declared in a file the loader reaches after it.
#[test]
fn an_mcp_reference_into_a_later_loaded_file_lowers() {
    let config = lowered_tree(&[
        (
            "main.brenn",
            r#"
use b::foo;

agent Mine() {
    mcp_server foo;
}

new alice: Mine();
"#,
        ),
        (
            "b.brenn",
            r#"
mcp_server foo {
    command = "b-tools";
}
"#,
        ),
    ]);
    assert_eq!(mcp_command(&config, "alice", "foo"), "b-tools");
}

/// A refused server ahead of a valid one is refused for its body alone: the
/// reference to the valid one adds no diagnostic, and nothing panics on the
/// way to the refusal.
#[test]
fn a_refused_mcp_server_before_a_valid_one_refuses_only_its_body() {
    let errors = refusals(
        r#"
mcp_server bad {
    command = nowhere;
}

mcp_server good {
    command = "good";
}

agent Assistant() {
    mcp_server good;
}

new alice: Assistant();
"#,
    );
    assert_eq!(errors.len(), 1, "{}", render_all(&errors));
    assert!(
        errors[0].message.contains("nowhere"),
        "{}",
        render_all(&errors)
    );
}

/// A channel matcher in an mcp body is refused for what it is, whether the body
/// is a top-level definition or written inside the agent.
#[test]
fn a_channel_matcher_in_an_mcp_body_is_refused_as_a_matcher_in_either_form() {
    let notes = r#"
channel notes at "brenn:alice.notes" {
    push_depth = 1;
    retain_depth = 1;
    standing_retain_depth = 1;
}
"#;
    let top_level = refusal(&format!(
        r#"{notes}
mcp_server tools {{
    command = "tools";
    env = exact notes;
}}

agent Assistant() {{
    mcp_server tools;
}}

new alice: Assistant();
"#
    ));
    let inline = refusal(&format!(
        r#"{notes}
agent Assistant() {{
    mcp_server tools {{
        command = "tools";
        env = exact notes;
    }}
}}

new alice: Assistant();
"#
    ));
    assert_eq!(top_level.message, "`env`: a matcher is not a value here");
    assert_eq!(inline.message, top_level.message);
}

// ---------------------------------------------------------------------------
// Channels and tunings in one document
// ---------------------------------------------------------------------------

/// Declarations and tunings share one `channels` vec, and lowering emits every
/// declaration before every tuning whatever order the document wrote them in.
/// The mixed document is also the only place the "a declaration carries a uuid,
/// a tuning never does" rule meets its own counterexample.
#[test]
fn a_document_mixing_a_tuning_and_a_declaration_emits_declarations_first() {
    assert_lowers(
        r#"
channel at prefix "brenn:tool-results/" {
    push_depth = 2;
    retain_depth = 32;
    standing_retain_depth = 32;
}

channel alerts at "brenn:alice-alerts" {
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = 256;
}
"#,
        config_with_channels(vec![
            ChannelConfigRaw {
                uuid: Some("85a5cf7e-6874-5766-9d69-712784754a1f".to_string()),
                push_depth: Some(Depth::Bounded(8)),
                retain_depth: Some(Depth::Bounded(128)),
                standing_retain_depth: Some(Depth::Bounded(256)),
                ..channel_at("brenn:alice-alerts")
            },
            ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(2)),
                retain_depth: Some(Depth::Bounded(32)),
                standing_retain_depth: Some(Depth::Bounded(32)),
                ..channel_at_prefix("brenn:tool-results/")
            },
        ]),
    );
}

// ---------------------------------------------------------------------------
// The `[app.messaging]` presence rule
// ---------------------------------------------------------------------------

/// A budget with no subscriptions still needs the block — it is the only place
/// the budget can go.
#[test]
fn an_agent_with_only_a_send_budget_still_gets_a_messaging_block() {
    assert_lowers(
        r#"
agent Assistant() {
    send_budget = 40;
}

new alice: Assistant();
"#,
        BrennConfig {
            apps: vec![AppConfigRaw {
                slug: "alice".to_string(),
                messaging: Some(MessagingConfigRaw {
                    subscribe: vec![],
                    send_budget: Some(40),
                }),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
}

/// And subscriptions with no budget: the block is present with the subscribe
/// list and no budget, so the app inherits the global one.
#[test]
fn an_agent_with_only_subscriptions_gets_a_messaging_block_without_a_budget() {
    assert_lowers(
        r#"
channel cmd at "brenn:alice.cmd" {
    push_depth = 8;
    retain_depth = 32;
    standing_retain_depth = 64;
}

agent Assistant() {
    grants = [subscribe];
    subscribe cmd { push_depth = 4; retain_depth = 8; }
}

new alice: Assistant();
"#,
        BrennConfig {
            channels: vec![alice_cmd_channel()],
            apps: vec![cmd_subscriber(MessagingSubscriptionRaw {
                channel: "brenn:alice.cmd".to_string(),
                push_depth: Some(Depth::Bounded(4)),
                retain_depth: Some(Depth::Bounded(8)),
                noise: None,
                wake_min: None,
            })],
            ..Default::default()
        },
    );
}

/// An unbounded window in a tail is the bare word, exactly as it is in a
/// channel body: a tail is a vocabulary position, so there is one spelling of
/// the token per language.
#[test]
fn an_unbounded_depth_in_a_subscription_tail_lowers() {
    assert_lowers(
        r#"
channel cmd at "brenn:alice.cmd" {
    push_depth = 8;
    retain_depth = 32;
    standing_retain_depth = 64;
}

agent Assistant() {
    grants = [subscribe];
    subscribe cmd { push_depth = 4; retain_depth = unbounded; }
}

new alice: Assistant();
"#,
        BrennConfig {
            channels: vec![alice_cmd_channel()],
            apps: vec![cmd_subscriber(MessagingSubscriptionRaw {
                channel: "brenn:alice.cmd".to_string(),
                push_depth: Some(Depth::Bounded(4)),
                retain_depth: Some(Depth::Unbounded),
                noise: None,
                wake_min: None,
            })],
            ..Default::default()
        },
    );
}

// ---------------------------------------------------------------------------
// Refusals in the value layer
// ---------------------------------------------------------------------------

/// A matcher is a legal thing to write in an `acl` statement, so one reaching
/// a value position is user error with its own wording rather than a shape
/// mismatch or a broken tree. A consumer body is one of the positions that
/// carries a value with no vocabulary over it, so a matcher reaches lowering
/// there.
#[test]
fn a_matcher_in_a_value_position_is_refused_as_one() {
    let error = refusal(concat!(
        r#"
channel cmd at "brenn:alice.cmd" {
    push_depth = 8;
    retain_depth = 32;
    standing_retain_depth = 64;
}

// ── packaged ──
component Router {
    "#,
        processor_needs!(""),
        r#"
    in inbound;
}
// ── packaged ──

new router: Router {
    grants = [];
    store_path = exact "alice.";

    in inbound <- cmd;
}
"#
    ));
    assert_eq!(error.message, "`store_path`: a matcher is not a value here");
    assert_eq!(
        error.line_col(),
        Some((18, 18)),
        "the span is the matcher's own token: {}",
        error.render()
    );
}

/// A list of strings refuses the element that is not a string, at that element
/// — not the whole list at the attr.
#[test]
fn a_non_string_element_of_a_string_list_is_refused_at_the_element() {
    let error = refusal(
        r#"
agent Assistant() {
    allowed_users = ["alice", 3];
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        error.message,
        "`allowed_users`: expected a string, got an integer"
    );
}

/// Two bad elements report twice: a list is walked whole, like every other
/// position here.
#[test]
fn two_bad_elements_of_a_string_list_are_both_reported() {
    let errors = refusals(
        r#"
agent Assistant() {
    allowed_users = ["alice", 3, true];
}

new alice: Assistant();
"#,
    );
    assert_eq!(errors.len(), 2, "{}", render_all(&errors));
    for error in &errors {
        assert!(
            error
                .message
                .starts_with("`allowed_users`: expected a string"),
            "{}",
            error.render()
        );
    }
}

/// A single string where a list belongs is refused at the attr, with the list
/// named.
#[test]
fn a_bare_string_where_a_string_list_belongs_is_refused() {
    let error = refusal(
        r#"
agent Assistant() {
    disabled_tools = "WebSearch";
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        error.message,
        "`disabled_tools`: expected a list of strings, got a string"
    );
}

/// An mcp server's `env` is a table of strings, and the entry whose value is
/// not one is refused at that value.
#[test]
fn a_non_string_env_entry_is_refused_at_the_entry() {
    let error = refusal(
        r#"
agent Assistant() {
    mcp_server graf {
        command = "graf";
        env = { GRAF_ROOT = 3 };
    }
}

new alice: Assistant();
"#,
    );
    assert_eq!(error.message, "`env`: expected a string, got an integer");
}

/// A table where a table of strings belongs — the whole-value refusal of the
/// same reader.
#[test]
fn a_bare_string_where_an_env_table_belongs_is_refused() {
    let error = refusal(
        r#"
agent Assistant() {
    mcp_server graf {
        command = "graf";
        env = "GRAF_ROOT";
    }
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        error.message,
        "`env`: expected a table of strings, got a string"
    );
}

// ---------------------------------------------------------------------------
// A lowered config through the boot gates
// ---------------------------------------------------------------------------

/// Equality against an expected config says lowering emits the right fields; it
/// does not say the runtime accepts them. This runs a lowered config through the
/// two gates a boot puts it through — the channel directory and the whole-config
/// resolver — and compares the resolved channel entries against those a config
/// spelling the same durable channel bare produces. Bare is the form the
/// directory still canonicalizes and lowering never emits.
#[test]
fn a_lowered_config_resolves_the_same_entries_a_bare_address_config_does() {
    let dir = tempfile::tempdir().expect("a tempdir");
    let repo_dir = dir.path().join("repos");
    let clone = repo_dir.join("life");
    std::fs::create_dir_all(&clone).expect("the repo clone directory");
    let runtime_dir = dir.path().join("run");
    std::fs::create_dir_all(&runtime_dir).expect("the runtime directory");
    let repos = repo_dir.display();

    let from_dsl = config_from_dsl(&format!(
        r#"
server {{ public_url = "https://brenn.example.com"; }}
repo_sync {{ repo_dir = "{repos}"; }}

repo life {{ remote = "forgejo@example.com:alice/life.git"; }}

channel cmd at "brenn:alice.cmd" {{
    push_depth = 8;
    retain_depth = 32;
    standing_retain_depth = 64;
}}

channel presence at "ephemeral:alice.presence" {{ push_depth = 4; retain_depth = 8; }}

agent Assistant() {{
    grants = [subscribe];
    mount life {{ working_dir = true; }}
    // Pull-only: a pushed subscription would need `singleton = true`, which
    // the resolver checks and which is beside this test's point.
    subscribe cmd {{ push_depth = 0; retain_depth = 8; }}
}}

new alice: Assistant();
"#
    ));

    // Nothing but the channel blocks and the global messaging defaults feeds the
    // channel directory, so the comparison config carries only those.
    let bare_address = config_with_channels(vec![
        ChannelConfigRaw {
            address: Some("alice.cmd".to_string()),
            ..alice_cmd_channel()
        },
        ChannelConfigRaw {
            push_depth: Some(Depth::Bounded(4)),
            retain_depth: Some(Depth::Bounded(8)),
            ..channel_at("ephemeral:alice.presence")
        },
    ]);

    // The runtime canonicalizes a bare address to `brenn:`, so the two configs
    // — one qualified on emit, one bare as written — must resolve to the same
    // entries. `ChannelEntry` has no `PartialEq`; its `Debug` covers every
    // resolved field.
    let dsl_entries =
        crate::messaging::config::build_channel_entries(&from_dsl.channels, &from_dsl.messaging);
    let bare_entries = crate::messaging::config::build_channel_entries(
        &bare_address.channels,
        &bare_address.messaging,
    );
    assert_eq!(format!("{dsl_entries:#?}"), format!("{bare_entries:#?}"));

    // And the whole config passes the resolver every boot runs.
    let resolved = crate::config::validate_and_resolve(
        &from_dsl,
        &crate::integration::IntegrationRegistry::new(vec![]),
        &runtime_dir,
    );
    let app = resolved
        .apps
        .get("alice")
        .expect("the lowered app resolves");
    assert_eq!(app.working_dir, clone);
}

// ---------------------------------------------------------------------------
// WASM consumers
// ---------------------------------------------------------------------------

/// A consumer stating every key its body admits, every binding direction, and
/// entries on all nine ACL families a consumer has: the whole transcription
/// surface of `[[wasm_consumer]]` in one row.
///
/// Nine families means nine adjacent, identical-shaped lowering lines, which is
/// the shape where a copy-paste crosses two permission families in silence —
/// the highest-consequence mistake this module can make. So every one of them
/// carries an entry here, and the two families
/// of each plane carry *different* patterns: identical ones would be blind to
/// exactly the crossing, since a transposed pair would still compare equal.
#[test]
fn a_consumer_lowers_with_every_key_binding_and_acl_family() {
    assert_lowers(
        concat!(
            r#"
mqtt_client broker {
    url = "mqtts://broker.example.com:8883";
}

channel alerts at "brenn:alice-alerts" {
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = 128;
}

channel digests at "brenn:alice-digests" {
    push_depth = 2;
    retain_depth = 32;
    standing_retain_depth = 32;
}

channel presence at "ephemeral:alice-desk.presence" {
    push_depth = 4;
    retain_depth = 16;
}

channel status at "ephemeral:alice-desk.status" {
    push_depth = 2;
    retain_depth = 8;
}

webhook push_alice {
    slug = "push-alice";
    mount = "/webhooks/push-alice";

    signature {
        scheme = bearer-token;
        header = "authorization";
    }

    token phone { secret_file = "/home/alice/.secrets/push-alice.token"; }
}

// ── packaged ──
component Router {
    "#,
            processor_needs!("ports, store, log, config, mqtt"),
            r#"
    in inbound;
    in feed;
    in status;
    in hook;
    out outbound;
    out digest;
    io acks;
    io tick;
}
// ── packaged ──

new router: Router {
    slug = "router";
    grants = [ports, store, log, config, mqtt];
    store_path = "/state/router.db";
    store_size_limit = "64MiB";
    activation_burst = 4;
    activation_min_period_ms = 250;
    fuel = { minimum = 5, per_body_byte = 640 };
    config = { mode = "fanout", depth = 3, verbose = true };

    acl subscribe [
        exact alerts,
        exact presence,
        prefix "local:router.in.",
        exact "local:router.acks",
        topic_filter "mqtt:broker:alice/#",
        endpoint "webhook:push-alice"
    ];
    acl publish [
        exact digests,
        exact status,
        prefix "local:router.out.",
        exact "local:router.acks",
        topic_filter "mqtt:broker:#" { publish_per_activation = 2, publish_capacity = 3.5 }
    ];

    in inbound <- alerts {
        push_depth = 4;
        retain_depth = unbounded;
        noise = metered;
        wake_min = low;
        amplification = 0.5;
    }
    in feed <- "local:router.in.feed" { push_depth = 2; retain_depth = 4; }
    in status <- presence { push_depth = 2; retain_depth = 4; }
    in hook <- "webhook:push-alice" { push_depth = 1; retain_depth = 2; }
    out digest -> digests { urgency = low; }
    out outbound -> status {
        urgency = high;
        publish_per_activation = 2;
        publish_capacity = 3.5;
    }
    io acks <-> "local:router.acks" { push_depth = 1; retain_depth = 2; }
    io tick {
        push_depth = 1;
        retain_depth = 2;
        noise = alarm;
        amplification = 1;
        urgency = low;
        publish_per_activation = 1;
        publish_capacity = 1;
    }
}
"#
        ),
        BrennConfig {
            mqtt_clients: vec![mqtt_client_at("broker", "mqtts://broker.example.com:8883")],
            channels: vec![
                ChannelConfigRaw {
                    uuid: Some("85a5cf7e-6874-5766-9d69-712784754a1f".to_string()),
                    push_depth: Some(Depth::Bounded(8)),
                    retain_depth: Some(Depth::Bounded(128)),
                    standing_retain_depth: Some(Depth::Bounded(128)),
                    ..channel_at("brenn:alice-alerts")
                },
                ChannelConfigRaw {
                    uuid: Some("8b2e83fc-6121-55ef-a665-7bea3fb6a9a6".to_string()),
                    push_depth: Some(Depth::Bounded(2)),
                    retain_depth: Some(Depth::Bounded(32)),
                    standing_retain_depth: Some(Depth::Bounded(32)),
                    ..channel_at("brenn:alice-digests")
                },
                ChannelConfigRaw {
                    push_depth: Some(Depth::Bounded(4)),
                    retain_depth: Some(Depth::Bounded(16)),
                    ..channel_at("ephemeral:alice-desk.presence")
                },
                ChannelConfigRaw {
                    push_depth: Some(Depth::Bounded(2)),
                    retain_depth: Some(Depth::Bounded(8)),
                    ..channel_at("ephemeral:alice-desk.status")
                },
            ],
            webhook_endpoints: vec![bearer_token_endpoint("push-alice")],
            wasm_consumers: vec![WasmConsumerConfigRaw {
                grants: vec![
                    ComponentGrant::Ports,
                    ComponentGrant::Store,
                    ComponentGrant::Log,
                    ComponentGrant::Config,
                    ComponentGrant::Mqtt,
                ],
                store_path: Some(PathBuf::from("/state/router.db")),
                store_size_limit: Some("64MiB".to_string()),
                subscriptions: vec![
                    WasmConsumerSubscriptionRaw {
                        port: "inbound".to_string(),
                        channel: Some("brenn:alice-alerts".to_string()),
                        push_depth: Some(Depth::Bounded(4)),
                        retain_depth: Some(Depth::Unbounded),
                        noise: Some(NoiseLevel::Metered),
                        wake_min: Some(WakeMin::Low),
                        amplification: Some(0.5),
                        non_text: false,
                    },
                    WasmConsumerSubscriptionRaw {
                        port: "feed".to_string(),
                        channel: Some("local:router.in.feed".to_string()),
                        push_depth: Some(Depth::Bounded(2)),
                        retain_depth: Some(Depth::Bounded(4)),
                        noise: None,
                        wake_min: None,
                        amplification: None,
                        non_text: false,
                    },
                    WasmConsumerSubscriptionRaw {
                        port: "status".to_string(),
                        channel: Some("ephemeral:alice-desk.presence".to_string()),
                        push_depth: Some(Depth::Bounded(2)),
                        retain_depth: Some(Depth::Bounded(4)),
                        noise: None,
                        wake_min: None,
                        amplification: None,
                        non_text: false,
                    },
                    WasmConsumerSubscriptionRaw {
                        port: "hook".to_string(),
                        channel: Some("webhook:push-alice".to_string()),
                        push_depth: Some(Depth::Bounded(1)),
                        retain_depth: Some(Depth::Bounded(2)),
                        noise: None,
                        wake_min: None,
                        amplification: None,
                        non_text: false,
                    },
                ],
                outputs: vec![
                    WasmConsumerOutputRaw {
                        port: "digest".to_string(),
                        channel: Some("brenn:alice-digests".to_string()),
                        urgency: Some(Urgency::Low),
                        publish_per_activation: None,
                        publish_capacity: None,
                        non_text: false,
                        mqtt: Default::default(),
                    },
                    WasmConsumerOutputRaw {
                        port: "outbound".to_string(),
                        channel: Some("ephemeral:alice-desk.status".to_string()),
                        urgency: Some(Urgency::High),
                        publish_per_activation: Some(2.0),
                        publish_capacity: Some(3.5),
                        non_text: false,
                        mqtt: Default::default(),
                    },
                ],
                io_ports: vec![
                    WasmConsumerIoPortRaw {
                        port: "acks".to_string(),
                        channel: Some("local:router.acks".to_string()),
                        push_depth: Some(Depth::Bounded(1)),
                        retain_depth: Some(Depth::Bounded(2)),
                        noise: None,
                        amplification: None,
                        urgency: None,
                        publish_per_activation: None,
                        publish_capacity: None,
                        non_text: false,
                    },
                    WasmConsumerIoPortRaw {
                        port: "tick".to_string(),
                        channel: None,
                        push_depth: Some(Depth::Bounded(1)),
                        retain_depth: Some(Depth::Bounded(2)),
                        noise: Some(NoiseLevel::Alarm),
                        amplification: Some(1.0),
                        urgency: Some(Urgency::Low),
                        publish_per_activation: Some(1.0),
                        publish_capacity: Some(1.0),
                        non_text: false,
                    },
                ],
                subscribe_acl: vec![ChannelMatcherRaw::Exact("alice-alerts".to_string())],
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-desk.presence".to_string(),
                )],
                local_subscribe_acl: vec![
                    ChannelMatcherRaw::Prefix("router.in.".to_string()),
                    ChannelMatcherRaw::Exact("router.acks".to_string()),
                ],
                publish_acl: vec![ChannelMatcherRaw::Exact("alice-digests".to_string())],
                ephemeral_publish_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-desk.status".to_string(),
                )],
                local_publish_acl: vec![
                    ChannelMatcherRaw::Prefix("router.out.".to_string()),
                    ChannelMatcherRaw::Exact("router.acks".to_string()),
                ],
                mqtt_publish_acl: vec![MqttMatcherRaw {
                    client: "broker".to_string(),
                    topic_filter: "#".to_string(),
                }],
                mqtt_subscribe_acl: vec![MqttMatcherRaw {
                    client: "broker".to_string(),
                    topic_filter: "alice/#".to_string(),
                }],
                webhook_acl: vec![WebhookMatcherRaw {
                    endpoint: "push-alice".to_string(),
                }],
                mqtt_outputs: vec![WasmConsumerMqttOutputRaw {
                    client: "broker".to_string(),
                    publish_per_activation: Some(2.0),
                    publish_capacity: Some(3.5),
                }],
                config: Some(toml::Table::from_iter([
                    (
                        "mode".to_string(),
                        toml::Value::String("fanout".to_string()),
                    ),
                    ("depth".to_string(), toml::Value::Integer(3)),
                    ("verbose".to_string(), toml::Value::Boolean(true)),
                ])),
                activation_burst: Some(4),
                activation_min_period_ms: Some(250),
                // `minimum` is written below the standard, so it is the standard.
                fuel: FuelFigures {
                    per_body_byte: 640,
                    ..FuelFigures::STANDARD
                },
                ..consumer_declaring("router", &["acks", "digest", "outbound", "tick"])
            }],
            ..Default::default()
        },
    );
}

/// Every other lowering test asserts `spec_sha256` through `assert_lowers`;
/// this one names it directly.
#[test]
fn a_consumer_lowers_the_hash_of_the_file_its_class_was_declared_in() {
    let document = concat!(
        r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

// ── packaged ──
component Logger {
    "#,
        processor_needs!("log"),
        r#"
    in heard;
}
// ── packaged ──

new logger: Logger {
    grants = [log];

    in heard <- utterance;
}
"#
    );
    let config = config_from_dsl(document);
    assert_eq!(
        config.wasm_consumers[0].spec_sha256,
        brenn_dsl::source_sha256(&crate::config::declaring_text(document))
    );
    // A comment-only edit to the declaring file is a different hash: the
    // binding is byte identity, not semantic equality.
    let commented = format!(
        "// a note
{document}"
    );
    assert_ne!(
        config_from_dsl(&commented).wasm_consumers[0].spec_sha256,
        config.wasm_consumers[0].spec_sha256
    );
}

/// The surface twin of the consumer hash test: a placed instance carries the
/// hash of the file its class was declared in, and a comment-only edit to that
/// file is a different hash — the binding boot checks is byte identity, not
/// semantic equality.
#[test]
fn a_surface_component_lowers_the_hash_of_the_file_its_class_was_declared_in() {
    let document = concat!(
        r#"
channel acks at "ephemeral:alice-desk.acks" {
    push_depth = 2;
    retain_depth = 4;
}

component Panel {
    "#,
        processor_needs!("ports"),
        r#"
    io acks;
}

surface alice_desk {
    grants = [subscribe, publish];

    new panel: Panel {
        chrome = true;
        grants = [ports];
        io acks <-> acks;
    }
}
"#
    );
    let config = config_from_dsl(document);
    assert_eq!(
        config.surfaces[0].components[0].spec_sha256,
        brenn_dsl::source_sha256(document)
    );
    let commented = format!(
        "// a note
{document}"
    );
    assert_ne!(
        config_from_dsl(&commented).surfaces[0].components[0].spec_sha256,
        config.surfaces[0].components[0].spec_sha256
    );
}

/// The minimal consumer body: a class, a grant and one input. Every optional
/// key is omitted, so this row locks what a `[[wasm_consumer]]` looks like when
/// the operator states nothing — and with no `acl` statement the input's own
/// authority is what derivation reads off the binding.
#[test]
fn a_minimal_consumer_states_only_its_grant_and_its_input() {
    assert_lowers(
        concat!(
            r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

// ── packaged ──
component Logger {
    "#,
            processor_needs!("log"),
            r#"
    in heard;
}
// ── packaged ──

new logger: Logger {
    grants = [log];

    in heard <- utterance;
}
"#
        ),
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(4)),
                retain_depth: Some(Depth::Bounded(16)),
                ..channel_at("ephemeral:alice-pod.utterance")
            }],
            wasm_consumers: vec![WasmConsumerConfigRaw {
                grants: vec![ComponentGrant::Log],
                subscriptions: vec![attrless_subscription(
                    "heard",
                    "ephemeral:alice-pod.utterance",
                )],
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-pod.utterance".to_string(),
                )],
                ..consumer("logger")
            }],
            ..Default::default()
        },
    );
}

/// A component's ports are its own names and nothing reserves the binding
/// keywords, so a port may be called `in` or `out` — `in in <- ...`. This
/// gates resolve and lowering, not just parsing: the port names must reach the
/// raw config's wire-facing `port` field.
#[test]
fn a_port_named_after_its_direction_keyword_lowers_to_that_wire_name() {
    assert_lowers(
        concat!(
            r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

channel notes at "ephemeral:alice-pod.notes" {
    push_depth = 4;
    retain_depth = 16;
}

// ── packaged ──
component Reserved {
    "#,
            processor_needs!("log, ports"),
            r#"
    in in;
    out out;
}
// ── packaged ──

new reserved: Reserved {
    grants = [log, ports];

    in in <- utterance;
    out out -> notes;
}
"#
        ),
        BrennConfig {
            channels: vec![
                ChannelConfigRaw {
                    push_depth: Some(Depth::Bounded(4)),
                    retain_depth: Some(Depth::Bounded(16)),
                    ..channel_at("ephemeral:alice-pod.utterance")
                },
                ChannelConfigRaw {
                    push_depth: Some(Depth::Bounded(4)),
                    retain_depth: Some(Depth::Bounded(16)),
                    ..channel_at("ephemeral:alice-pod.notes")
                },
            ],
            wasm_consumers: vec![WasmConsumerConfigRaw {
                grants: vec![ComponentGrant::Log, ComponentGrant::Ports],
                subscriptions: vec![attrless_subscription("in", "ephemeral:alice-pod.utterance")],
                outputs: vec![WasmConsumerOutputRaw {
                    port: "out".to_string(),
                    channel: Some("ephemeral:alice-pod.notes".to_string()),
                    urgency: None,
                    publish_per_activation: None,
                    publish_capacity: None,
                    non_text: false,
                    mqtt: Default::default(),
                }],
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-pod.utterance".to_string(),
                )],
                ephemeral_publish_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-pod.notes".to_string(),
                )],
                ..consumer_declaring("reserved", &["out"])
            }],
            ..Default::default()
        },
    );
}

/// The operator config map is one of the two positions where a raw field
/// literally stores TOML, so it is the one place a value tree is the target.
///
/// The entries are strings, integers and booleans because that is what the
/// runtime accepts here: `resolve_component_config` is a flat surface and
/// panics at boot on a float, an array or a nested table, whichever front end
/// wrote it. So this row pins the transcription *and* a config that boots.
#[test]
fn a_consumers_config_map_carries_typed_scalars() {
    assert_lowers(
        concat!(
            r#"
// ── packaged ──
component Sink {
    "#,
            processor_needs!("ports, config"),
            r#"
    io tick;
}
// ── packaged ──

new sink: Sink {
    grants = [ports, config];
    config = {
        mode = "fast",
        window_secs = 30,
        strict = true,
    };

    io tick { push_depth = 1; retain_depth = 2; }
}
"#
        ),
        BrennConfig {
            wasm_consumers: vec![WasmConsumerConfigRaw {
                grants: vec![ComponentGrant::Ports, ComponentGrant::Config],
                io_ports: vec![tick_io_port()],
                config: Some(toml::Table::from_iter([
                    ("mode".to_string(), toml::Value::String("fast".to_string())),
                    ("window_secs".to_string(), toml::Value::Integer(30)),
                    ("strict".to_string(), toml::Value::Boolean(true)),
                ])),
                ..consumer_declaring("sink", &["tick"])
            }],
            ..Default::default()
        },
    );
}

/// `git-sync-consumer` reads a comma-separated `repo_slugs` index plus one
/// `remote_<slug>` key per listed slug, and repo slugs are hyphenated. Both
/// spellings have to be writable as inline-table keys, which are plain DSL
/// names: `[A-Za-z_]([A-Za-z0-9_-]*[A-Za-z0-9_])?`. A hyphen is legal inside a
/// name and a colon is not, which is why the key is `remote_<slug>` and not
/// `remote:<slug>`.
///
/// The key literals here are shared with the guest crate by hand — a wasm
/// `cdylib` cannot be a host-test dependency — so this test and the
/// component's header comment are the two places that must agree.
#[test]
fn a_consumers_config_map_spells_hyphenated_per_slug_keys() {
    let document = concat!(
        r#"
// ── packaged ──
component Sink {
    "#,
        processor_needs!("ports, config"),
        r#"
    io tick;
}
// ── packaged ──

new sink: Sink {
    grants = [ports, config];
    config = {
        repo_slugs = "alice-notes,bob-site",
        remote_alice-notes = "ssh://git@git.example.com/alice/notes.git",
        remote_bob-site = "https://git.example.com/bob/site.git",
    };

    io tick { push_depth = 1; retain_depth = 2; }
}
"#
    );

    let expected_table = toml::Table::from_iter([
        (
            "repo_slugs".to_string(),
            toml::Value::String("alice-notes,bob-site".to_string()),
        ),
        (
            "remote_alice-notes".to_string(),
            toml::Value::String("ssh://git@git.example.com/alice/notes.git".to_string()),
        ),
        (
            "remote_bob-site".to_string(),
            toml::Value::String("https://git.example.com/bob/site.git".to_string()),
        ),
    ]);

    assert_lowers(
        document,
        BrennConfig {
            wasm_consumers: vec![WasmConsumerConfigRaw {
                grants: vec![ComponentGrant::Ports, ComponentGrant::Config],
                io_ports: vec![tick_io_port()],
                config: Some(expected_table.clone()),
                ..consumer_declaring("sink", &["tick"])
            }],
            ..Default::default()
        },
    );

    let resolved = crate::config::wasm::resolve_component_config(
        Some(&expected_table),
        "wasm_consumer \"sink\" config",
    );
    assert_eq!(
        resolved,
        HashMap::from([
            ("repo_slugs".to_string(), "alice-notes,bob-site".to_string()),
            (
                "remote_alice-notes".to_string(),
                "ssh://git@git.example.com/alice/notes.git".to_string(),
            ),
            (
                "remote_bob-site".to_string(),
                "https://git.example.com/bob/site.git".to_string(),
            ),
        ]),
        "the per-slug keys reach the guest unchanged",
    );
}

/// A consumer's declared out-port vocabulary is the class's, not the
/// instance's: every `out` and `io` port the class states travels, sorted,
/// whether or not the instance binds it, and no `in` port does.
///
/// This is the fact the hosts refuse a publish outside of, so it has to
/// describe the class rather than the wiring — an unwired `optional out` is a
/// port the component may publish to and nobody hears, not a port it may not
/// publish to at all.
#[test]
fn a_consumers_declared_vocabulary_is_its_classs_out_and_io_ports() {
    assert_lowers(
        concat!(
            r#"
channel alerts at "brenn:alice-alerts" {
    push_depth = 2;
    retain_depth = 4;
    standing_retain_depth = 4;
}

channel digests at "brenn:alice-digests" {
    push_depth = 2;
    retain_depth = 4;
    standing_retain_depth = 4;
}

// ── packaged ──
component Fan {
    "#,
            processor_needs!("ports"),
            r#"
    in inbound;
    out digest;
    optional out unheard;
    optional io tick;
}
// ── packaged ──

new fan: Fan {
    grants = [ports];

    acl subscribe [exact alerts];
    acl publish [exact digests];

    in inbound <- alerts { push_depth = 2; retain_depth = 4; }
    out digest -> digests;
}
"#
        ),
        BrennConfig {
            channels: vec![
                ChannelConfigRaw {
                    uuid: Some("85a5cf7e-6874-5766-9d69-712784754a1f".to_string()),
                    push_depth: Some(Depth::Bounded(2)),
                    retain_depth: Some(Depth::Bounded(4)),
                    standing_retain_depth: Some(Depth::Bounded(4)),
                    ..channel_at("brenn:alice-alerts")
                },
                ChannelConfigRaw {
                    uuid: Some("8b2e83fc-6121-55ef-a665-7bea3fb6a9a6".to_string()),
                    push_depth: Some(Depth::Bounded(2)),
                    retain_depth: Some(Depth::Bounded(4)),
                    standing_retain_depth: Some(Depth::Bounded(4)),
                    ..channel_at("brenn:alice-digests")
                },
            ],
            wasm_consumers: vec![WasmConsumerConfigRaw {
                grants: vec![ComponentGrant::Ports],
                subscriptions: vec![WasmConsumerSubscriptionRaw {
                    push_depth: Some(Depth::Bounded(2)),
                    retain_depth: Some(Depth::Bounded(4)),
                    ..attrless_subscription("inbound", "brenn:alice-alerts")
                }],
                outputs: vec![WasmConsumerOutputRaw {
                    port: "digest".to_string(),
                    channel: Some("brenn:alice-digests".to_string()),
                    urgency: None,
                    publish_per_activation: None,
                    publish_capacity: None,
                    non_text: false,
                    mqtt: Default::default(),
                }],
                subscribe_acl: vec![ChannelMatcherRaw::Exact("alice-alerts".to_string())],
                publish_acl: vec![ChannelMatcherRaw::Exact("alice-digests".to_string())],
                // `unheard` is an unbound optional out and `tick` a free io port
                // the instance never states; both travel beside the bound
                // `digest`, and the inbound port travels not at all.
                ..consumer_declaring("fan", &["digest", "tick", "unheard"])
            }],
            ..Default::default()
        },
    );
}

/// Consumer twin of the surface row below: a declared channel's `io` port
/// lowers to subscription/output, not `[[wasm_consumer.io_port]]`. Also
/// covers `amplification`, a consumer-only knob carried on the subscription.
#[test]
fn a_consumers_io_port_on_a_declared_channel_lowers_to_the_pair() {
    assert_lowers(
        concat!(
            r#"
channel acks at "ephemeral:alice-pod.acks" {
    push_depth = 2;
    retain_depth = 4;
}

// ── packaged ──
component Sink {
    "#,
            processor_needs!("ports"),
            r#"
    io acks;
}
// ── packaged ──

new sink: Sink {
    grants = [ports];

    io acks <-> acks {
        push_depth = 1;
        retain_depth = 2;
        noise = alarm;
        amplification = 0.5;
        urgency = low;
        publish_per_activation = 1;
        publish_capacity = 1;
    }
}
"#
        ),
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(2)),
                retain_depth: Some(Depth::Bounded(4)),
                ..channel_at("ephemeral:alice-pod.acks")
            }],
            wasm_consumers: vec![WasmConsumerConfigRaw {
                grants: vec![ComponentGrant::Ports],
                subscriptions: vec![WasmConsumerSubscriptionRaw {
                    push_depth: Some(Depth::Bounded(1)),
                    retain_depth: Some(Depth::Bounded(2)),
                    noise: Some(NoiseLevel::Alarm),
                    amplification: Some(0.5),
                    ..attrless_subscription("acks", "ephemeral:alice-pod.acks")
                }],
                outputs: vec![WasmConsumerOutputRaw {
                    port: "acks".to_string(),
                    channel: Some("ephemeral:alice-pod.acks".to_string()),
                    urgency: Some(Urgency::Low),
                    publish_per_activation: Some(1.0),
                    publish_capacity: Some(1.0),
                    non_text: false,
                    mqtt: Default::default(),
                }],
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-pod.acks".to_string(),
                )],
                ephemeral_publish_acl: vec![ChannelMatcherRaw::Exact("alice-pod.acks".to_string())],
                ..consumer_declaring("sink", &["acks"])
            }],
            ..Default::default()
        },
    );
}

#[test]
fn an_attrless_consumer_io_port_on_a_declared_channel_lowers_to_the_pair() {
    assert_lowers(
        concat!(
            r#"
channel acks at "ephemeral:alice-pod.acks" {
    push_depth = 2;
    retain_depth = 4;
}

// ── packaged ──
component Sink {
    "#,
            processor_needs!("ports"),
            r#"
    io acks;
}
// ── packaged ──

new sink: Sink {
    grants = [ports];

    io acks <-> acks;
}
"#
        ),
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(2)),
                retain_depth: Some(Depth::Bounded(4)),
                ..channel_at("ephemeral:alice-pod.acks")
            }],
            wasm_consumers: vec![WasmConsumerConfigRaw {
                grants: vec![ComponentGrant::Ports],
                subscriptions: vec![attrless_subscription("acks", "ephemeral:alice-pod.acks")],
                outputs: vec![WasmConsumerOutputRaw {
                    port: "acks".to_string(),
                    channel: Some("ephemeral:alice-pod.acks".to_string()),
                    urgency: None,
                    publish_per_activation: None,
                    publish_capacity: None,
                    non_text: false,
                    mqtt: Default::default(),
                }],
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-pod.acks".to_string(),
                )],
                ephemeral_publish_acl: vec![ChannelMatcherRaw::Exact("alice-pod.acks".to_string())],
                ..consumer_declaring("sink", &["acks"])
            }],
            ..Default::default()
        },
    );
}

/// Two consumers in one document, distinguishable on the axis lowering zips:
/// each pairs a resolved instance with its derived authority by position, so a
/// mis-pairing would hand one consumer the other's grants and ACLs. That is a
/// silent privilege transfer rather than a parse error, and a single-entity row
/// cannot see it.
#[test]
fn two_consumers_keep_their_own_grants_and_acls() {
    assert_lowers(
        concat!(
            r#"
channel alerts at "brenn:alice-alerts" {
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = 128;
}

channel presence at "ephemeral:alice-desk.presence" {
    push_depth = 4;
    retain_depth = 16;
}

// ── packaged ──
component Router {
    "#,
            processor_needs!("log"),
            r#"
    in inbound;
}
// ── packaged ──

// ── packaged ──
component Sink {
    "#,
            processor_needs!("store, config"),
            r#"
    in feed;
}
// ── packaged ──

new router: Router {
    grants = [log];

    in inbound <- alerts { push_depth = 4; retain_depth = 8; }
}

new sink: Sink {
    grants = [store, config];
    store_path = "/state/sink.db";

    in feed <- presence { push_depth = 2; retain_depth = 4; }
}
"#
        ),
        BrennConfig {
            channels: vec![
                ChannelConfigRaw {
                    uuid: Some("85a5cf7e-6874-5766-9d69-712784754a1f".to_string()),
                    push_depth: Some(Depth::Bounded(8)),
                    retain_depth: Some(Depth::Bounded(128)),
                    standing_retain_depth: Some(Depth::Bounded(128)),
                    ..channel_at("brenn:alice-alerts")
                },
                ChannelConfigRaw {
                    push_depth: Some(Depth::Bounded(4)),
                    retain_depth: Some(Depth::Bounded(16)),
                    ..channel_at("ephemeral:alice-desk.presence")
                },
            ],
            wasm_consumers: vec![
                WasmConsumerConfigRaw {
                    grants: vec![ComponentGrant::Log],
                    subscriptions: vec![WasmConsumerSubscriptionRaw {
                        push_depth: Some(Depth::Bounded(4)),
                        retain_depth: Some(Depth::Bounded(8)),
                        ..attrless_subscription("inbound", "brenn:alice-alerts")
                    }],
                    subscribe_acl: vec![ChannelMatcherRaw::Exact("alice-alerts".to_string())],
                    ..consumer("router")
                },
                WasmConsumerConfigRaw {
                    grants: vec![ComponentGrant::Store, ComponentGrant::Config],
                    store_path: Some(PathBuf::from("/state/sink.db")),
                    subscriptions: vec![WasmConsumerSubscriptionRaw {
                        push_depth: Some(Depth::Bounded(2)),
                        retain_depth: Some(Depth::Bounded(4)),
                        ..attrless_subscription("feed", "ephemeral:alice-desk.presence")
                    }],
                    ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                        "alice-desk.presence".to_string(),
                    )],
                    ..consumer("sink")
                },
            ],
            ..Default::default()
        },
    );
}

/// The operator config map is a `toml::Value` position, and the transcription
/// recurses: a float stays a float, a list stays an array in order, and an
/// inner table stays a table.
///
/// A value of every shape the map admits appears here, which is the claim
/// `rval_to_toml`'s recursion makes.
#[test]
fn a_consumers_config_map_transcribes_floats_lists_and_nested_tables() {
    assert_lowers(
        concat!(
            r#"
// ── packaged ──
component Sink {
    "#,
            processor_needs!("ports, config"),
            r#"
    io tick;
}
// ── packaged ──

new sink: Sink {
    grants = [ports, config];
    config = {
        rate = 1.5,
        tags = ["fast", "quiet"],
        limits = { max = 3, spill = false },
    };

    io tick { push_depth = 1; retain_depth = 2; }
}
"#
        ),
        BrennConfig {
            wasm_consumers: vec![WasmConsumerConfigRaw {
                grants: vec![ComponentGrant::Ports, ComponentGrant::Config],
                io_ports: vec![tick_io_port()],
                config: Some(toml::Table::from_iter([
                    ("rate".to_string(), toml::Value::Float(1.5)),
                    (
                        "tags".to_string(),
                        toml::Value::Array(vec![
                            toml::Value::String("fast".to_string()),
                            toml::Value::String("quiet".to_string()),
                        ]),
                    ),
                    (
                        "limits".to_string(),
                        toml::Value::Table(toml::Table::from_iter([
                            ("max".to_string(), toml::Value::Integer(3)),
                            ("spill".to_string(), toml::Value::Boolean(false)),
                        ])),
                    ),
                ])),
                ..consumer_declaring("sink", &["tick"])
            }],
            ..Default::default()
        },
    );
}

/// A refusal inside a nested config value cites the inner token, not the map.
#[test]
fn a_matcher_nested_in_a_config_list_is_refused_at_the_inner_token() {
    let refusal = refusal(concat!(
        r#"
// ── packaged ──
component Sink {
    "#,
        processor_needs!("ports, config"),
        r#"
    io tick;
}
// ── packaged ──

new sink: Sink {
    grants = [ports, config];
    config = { tags = ["fast", exact "alice."] };

    io tick { push_depth = 1; retain_depth = 2; }
}
"#
    ));
    assert_eq!(refusal.message, "`config`: a matcher is not a value here");
    assert_eq!(
        refusal.span.text_str(),
        Some("exact \"alice.\""),
        "the span is the inner element's own, not the map's"
    );
}

/// A budget knob is a number, and a whole one written without a point is the
/// same number: what is refused is a value that is no number at all.
#[test]
fn a_non_number_in_a_budget_position_is_refused() {
    let refusal = refusal(concat!(
        r#"
// ── packaged ──
component Sink {
    "#,
        processor_needs!("ports, log"),
        r#"
    io tick;
}
// ── packaged ──

new sink: Sink {
    grants = [ports, log];

    io tick { push_depth = 1; retain_depth = 2; amplification = "fast"; }
}
"#
    ));
    assert_eq!(
        refusal.message,
        "`amplification`: expected a number, got a string"
    );
}

/// A matcher is a legal thing to write in an open position, so a matcher where
/// the config map expects a value is user error rather than a broken tree —
/// refused at the matcher's own token.
#[test]
fn a_matcher_in_a_consumers_config_map_is_refused() {
    let refusal = refusal(concat!(
        r#"
// ── packaged ──
component Sink {
    "#,
        processor_needs!("ports, config"),
        r#"
    io tick;
}
// ── packaged ──

new sink: Sink {
    grants = [ports, config];
    config = { mode = exact "alice." };

    io tick { push_depth = 1; retain_depth = 2; }
}
"#
    ));
    assert_eq!(refusal.message, "`config`: a matcher is not a value here");
}

// ---------------------------------------------------------------------------
// Surfaces
// ---------------------------------------------------------------------------

/// A surface stating every attr its vocabulary admits, two component instances
/// between them stating every body key and every binding direction, and entries
/// on all four ACL families a surface has: the whole transcription surface of
/// `[[surface]]` in one row.
///
/// The binding tables are flat under the surface and carry the instance name,
/// which is the raw config's shape rather than the document's nesting.
#[test]
fn a_surface_lowers_with_every_key_component_and_acl_family() {
    assert_lowers(
        concat!(
            r#"
channel alerts at "brenn:alice-alerts" {
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = 128;
}

channel presence at "ephemeral:alice-desk.presence" {
    push_depth = 4;
    retain_depth = 16;
}

component Panel {
    "#,
            processor_needs!("ports"),
            r#"
    in messages;
    out outbound;
    io acks;
    io tick;
}

component Chrome {
    "#,
            processor_needs!("dom, page-dom"),
            r#"
    in state;
}

surface alice_desk {
    slug = "alice-desk";
    grants = [subscribe, publish, alert];
    skin = "bench";
    allowed_users = ["alice", "bob"];
    publish_burst = 32;
    publish_per_sec = 4;

    acl subscribe [exact alerts, prefix "ephemeral:alice-desk."];
    acl publish [prefix "brenn:alice-desk.", exact presence];

    new panel: Panel {
        grants = [ports];
        send_burst = 16;
        send_refill_secs = 30;
        parked_batch_depth = unbounded;
        config = { mode = "compact", layout = "wide" };

        in messages <- alerts {
            push_depth = 4;
            retain_depth = 8;
            noise = metered;
            wake_min = low;
        }
        out outbound -> presence {
            urgency = high;
            publish_per_activation = 2;
            publish_capacity = 3.5;
        }
        io acks <-> "local:panel/acks" { push_depth = 1; retain_depth = 2; }
        io tick {
            push_depth = 1;
            retain_depth = 2;
            noise = alarm;
            urgency = low;
            publish_per_activation = 1;
            publish_capacity = 1;
        }
    }

    new chrome: Chrome {
        grants = [dom, page-dom];
        chrome = true;

        in state <- presence { push_depth = 1; }
    }
}
"#
        ),
        BrennConfig {
            channels: vec![
                ChannelConfigRaw {
                    uuid: Some("85a5cf7e-6874-5766-9d69-712784754a1f".to_string()),
                    push_depth: Some(Depth::Bounded(8)),
                    retain_depth: Some(Depth::Bounded(128)),
                    standing_retain_depth: Some(Depth::Bounded(128)),
                    ..channel_at("brenn:alice-alerts")
                },
                ChannelConfigRaw {
                    push_depth: Some(Depth::Bounded(4)),
                    retain_depth: Some(Depth::Bounded(16)),
                    ..channel_at("ephemeral:alice-desk.presence")
                },
            ],
            surfaces: vec![SurfaceConfigRaw {
                slug: "alice-desk".to_string(),
                grants: vec![
                    AttachGrant::Subscribe,
                    AttachGrant::EphemeralSubscribe,
                    AttachGrant::Publish,
                    AttachGrant::EphemeralPublish,
                    AttachGrant::Alert,
                ],
                subscribe_acl: vec![ChannelMatcherRaw::Exact("alice-alerts".to_string())],
                publish_acl: vec![ChannelMatcherRaw::Prefix("alice-desk.".to_string())],
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Prefix("alice-desk.".to_string())],
                ephemeral_publish_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-desk.presence".to_string(),
                )],
                mqtt_subscribe_acl: vec![],
                components: vec![
                    SurfaceComponentRaw {
                        send_burst: Some(16),
                        send_refill_secs: Some(30),
                        parked_batch_depth: Some(Depth::Unbounded),
                        config: Some(BTreeMap::from_iter([
                            ("mode".to_string(), "compact".to_string()),
                            ("layout".to_string(), "wide".to_string()),
                        ])),
                        grants: vec![ComponentGrant::Ports],
                        ..placed_component_declaring("panel", &["acks", "outbound", "tick"])
                    },
                    SurfaceComponentRaw {
                        chrome: true,
                        grants: vec![ComponentGrant::Dom, ComponentGrant::PageDom],
                        ..placed_component("chrome")
                    },
                ],
                subscriptions: vec![
                    SurfaceSubscriptionRaw {
                        push_depth: Some(Depth::Bounded(4)),
                        retain_depth: Some(Depth::Bounded(8)),
                        noise: Some(NoiseLevel::Metered),
                        wake_min: Some(WakeMin::Low),
                        ..surface_input("panel", "messages", "brenn:alice-alerts")
                    },
                    SurfaceSubscriptionRaw {
                        push_depth: Some(Depth::Bounded(1)),
                        ..surface_input("chrome", "state", "ephemeral:alice-desk.presence")
                    },
                ],
                outputs: vec![SurfaceOutputRaw {
                    urgency: Some(Urgency::High),
                    publish_per_activation: Some(2.0),
                    publish_capacity: Some(3.5),
                    ..surface_output("panel", "outbound", "ephemeral:alice-desk.presence")
                }],
                io_ports: vec![
                    SurfaceIoPortRaw {
                        channel: Some("local:panel/acks".to_string()),
                        push_depth: Some(Depth::Bounded(1)),
                        retain_depth: Some(Depth::Bounded(2)),
                        ..surface_io_port("panel", "acks")
                    },
                    SurfaceIoPortRaw {
                        push_depth: Some(Depth::Bounded(1)),
                        retain_depth: Some(Depth::Bounded(2)),
                        noise: Some(NoiseLevel::Alarm),
                        urgency: Some(Urgency::Low),
                        publish_per_activation: Some(1.0),
                        publish_capacity: Some(1.0),
                        ..surface_io_port("panel", "tick")
                    },
                ],
                skin: Some("bench".to_string()),
                allowed_users: vec!["alice".to_string(), "bob".to_string()],
                publish_burst: Some(32),
                publish_per_sec: Some(4),
                calls: vec![],
            }],
            ..Default::default()
        },
    );
}

/// A placed instance's own `acl` statement stops at this seam: `grants` crosses
/// into the raw carrier and the ACL families do not. The front end consumes the
/// statement whole — every binding within it, and it within the surface's
/// wire-plane authority — so the statement is not inert; it is just not carried.
#[test]
fn a_placed_instances_acl_statement_does_not_cross_the_lowering_seam() {
    assert_lowers(
        concat!(
            r#"
channel cmd at "ephemeral:alice-desk.cmd" {
    push_depth = 2;
    retain_depth = 4;
}

component Panel {
    "#,
            surface_any!(),
            r#"
    in messages;
}

surface alice_desk {
    grants = [subscribe];
    acl subscribe [prefix "ephemeral:alice-desk."];

    new panel: Panel {
        chrome = true;
        grants = [];
        acl subscribe [prefix "ephemeral:alice-desk."];
        in messages <- cmd;
    }
}
"#
        ),
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(2)),
                retain_depth: Some(Depth::Bounded(4)),
                ..channel_at("ephemeral:alice-desk.cmd")
            }],
            surfaces: vec![SurfaceConfigRaw {
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Prefix("alice-desk.".to_string())],
                components: vec![chrome_component("panel")],
                subscriptions: vec![surface_input(
                    "panel",
                    "messages",
                    "ephemeral:alice-desk.cmd",
                )],
                ..surface("alice_desk", vec![AttachGrant::EphemeralSubscribe])
            }],
            ..Default::default()
        },
    );
}

/// A declared channel's `io` port lowers to subscription/output, not
/// `[[surface.io_port]]`.
#[test]
fn an_io_port_on_a_declared_channel_lowers_to_the_pair() {
    assert_lowers(
        concat!(
            r#"
channel acks at "ephemeral:alice-desk.acks" {
    push_depth = 2;
    retain_depth = 4;
}

component Panel {
    "#,
            processor_needs!("ports"),
            r#"
    io acks;
}

surface alice_desk {
    grants = [subscribe, publish];

    new panel: Panel {
        chrome = true;
        grants = [ports];
        io acks <-> acks {
            push_depth = 1;
            retain_depth = 2;
            noise = alarm;
            urgency = low;
            publish_per_activation = 1;
            publish_capacity = 1;
        }
    }
}
"#
        ),
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(2)),
                retain_depth: Some(Depth::Bounded(4)),
                ..channel_at("ephemeral:alice-desk.acks")
            }],
            surfaces: vec![SurfaceConfigRaw {
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-desk.acks".to_string(),
                )],
                ephemeral_publish_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-desk.acks".to_string(),
                )],
                components: vec![SurfaceComponentRaw {
                    grants: vec![ComponentGrant::Ports],
                    chrome: true,
                    ..placed_component_declaring("panel", &["acks"])
                }],
                subscriptions: vec![SurfaceSubscriptionRaw {
                    push_depth: Some(Depth::Bounded(1)),
                    retain_depth: Some(Depth::Bounded(2)),
                    noise: Some(NoiseLevel::Alarm),
                    ..surface_input("panel", "acks", "ephemeral:alice-desk.acks")
                }],
                outputs: vec![SurfaceOutputRaw {
                    urgency: Some(Urgency::Low),
                    publish_per_activation: Some(1.0),
                    publish_capacity: Some(1.0),
                    ..surface_output("panel", "acks", "ephemeral:alice-desk.acks")
                }],
                ..surface(
                    "alice_desk",
                    vec![
                        AttachGrant::EphemeralSubscribe,
                        AttachGrant::EphemeralPublish,
                    ],
                )
            }],
            ..Default::default()
        },
    );
}

#[test]
fn an_attrless_io_port_on_a_declared_channel_lowers_to_the_pair() {
    assert_lowers(
        concat!(
            r#"
channel acks at "ephemeral:alice-desk.acks" {
    push_depth = 2;
    retain_depth = 4;
}

component Panel {
    "#,
            processor_needs!("ports"),
            r#"
    io acks;
}

surface alice_desk {
    grants = [subscribe, publish];

    new panel: Panel {
        chrome = true;
        grants = [ports];
        io acks <-> acks;
    }
}
"#
        ),
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(2)),
                retain_depth: Some(Depth::Bounded(4)),
                ..channel_at("ephemeral:alice-desk.acks")
            }],
            surfaces: vec![SurfaceConfigRaw {
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-desk.acks".to_string(),
                )],
                ephemeral_publish_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-desk.acks".to_string(),
                )],
                components: vec![SurfaceComponentRaw {
                    grants: vec![ComponentGrant::Ports],
                    chrome: true,
                    ..placed_component_declaring("panel", &["acks"])
                }],
                subscriptions: vec![surface_input("panel", "acks", "ephemeral:alice-desk.acks")],
                outputs: vec![surface_output("panel", "acks", "ephemeral:alice-desk.acks")],
                ..surface(
                    "alice_desk",
                    vec![
                        AttachGrant::EphemeralSubscribe,
                        AttachGrant::EphemeralPublish,
                    ],
                )
            }],
            ..Default::default()
        },
    );
}

/// An `optional` port an instance does not bind contributes no binding: no
/// subscription, no output, no `io_port` and no ACL entry. This is what makes a
/// component class shareable between documents that bind different subsets of
/// its ports — the class permits the absence, the instance decides.
///
/// What it does contribute is vocabulary: both unbound outbound ports appear in
/// the instance's `declared_out_ports`, which is what lets the host tell a
/// publish to a port the deployer left unwired from a publish to a name the
/// class never declared.
///
/// The grant list holds only `subscribe` because a granted right that no bound
/// port or acl statement reaches is separately refused: an unbound `out` port
/// does not earn its class's instances a `publish` grant.
#[test]
fn a_port_the_instance_does_not_bind_lowers_to_nothing() {
    assert_lowers(
        concat!(
            r#"
channel messages at "ephemeral:alice-desk.messages" {
    push_depth = 2;
    retain_depth = 4;
}

component Panel {
    "#,
            surface_any!(),
            r#"
    in messages;
    optional out outbound;
    optional io tick;
}

surface alice_desk {
    grants = [subscribe];

    new panel: Panel {
        chrome = true;
        grants = [];
        in messages <- messages;
    }
}
"#
        ),
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(2)),
                retain_depth: Some(Depth::Bounded(4)),
                ..channel_at("ephemeral:alice-desk.messages")
            }],
            surfaces: vec![SurfaceConfigRaw {
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-desk.messages".to_string(),
                )],
                components: vec![SurfaceComponentRaw {
                    chrome: true,
                    ..placed_component_declaring("panel", &["outbound", "tick"])
                }],
                subscriptions: vec![surface_input(
                    "panel",
                    "messages",
                    "ephemeral:alice-desk.messages",
                )],
                ..surface("alice_desk", vec![AttachGrant::EphemeralSubscribe])
            }],
            ..Default::default()
        },
    );
}

/// The minimal surface: a grant, one instance and one input. Every optional
/// attr is omitted, so this row is where the defaults land — the wire slug
/// falls back to the handle, the instance name to the `new` handle, and
/// `chrome` to false.
#[test]
fn a_minimal_surface_states_only_its_grant_and_one_input() {
    assert_lowers(
        concat!(
            r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

component Widget {
    "#,
            surface_any!(),
            r#"
    in heard;
}

surface alice_pod {
    grants = [subscribe];

    new widget: Widget {
        chrome = true;
        grants = [];
        in heard <- utterance { push_depth = 2; }
    }
}
"#
        ),
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(4)),
                retain_depth: Some(Depth::Bounded(16)),
                ..channel_at("ephemeral:alice-pod.utterance")
            }],
            surfaces: vec![SurfaceConfigRaw {
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-pod.utterance".to_string(),
                )],
                components: vec![chrome_component("widget")],
                subscriptions: vec![SurfaceSubscriptionRaw {
                    push_depth: Some(Depth::Bounded(2)),
                    ..surface_input("widget", "heard", "ephemeral:alice-pod.utterance")
                }],
                ..surface("alice_pod", vec![AttachGrant::EphemeralSubscribe])
            }],
            ..Default::default()
        },
    );
}

/// Two surfaces in one document, each with its own component class: lowering
/// zips a resolved surface with both its derived authority and its wire-kind
/// list, so a mis-pairing would render one surface with the other's component
/// kinds and subscribe with the other's ACLs. A one-surface row cannot see it.
#[test]
fn two_surfaces_keep_their_own_component_kinds_and_acls() {
    assert_lowers(
        concat!(
            r#"
channel alerts at "brenn:alice-alerts" {
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = 128;
}

channel presence at "ephemeral:alice-desk.presence" {
    push_depth = 4;
    retain_depth = 16;
}

component Panel {
    "#,
            surface_any!(),
            r#"
    in messages;
}

component Board {
    "#,
            surface_any!(),
            r#"
    in feed;
}

surface alice_desk {
    grants = [subscribe];
    skin = "bench";

    new panel: Panel {
        chrome = true;
        grants = [];
        in messages <- alerts { push_depth = 4; }
    }
}

surface bob_desk {
    grants = [subscribe];
    skin = "lab";

    new board: Board {
        chrome = true;
        grants = [];
        in feed <- presence { push_depth = 2; }
    }
}
"#
        ),
        BrennConfig {
            channels: vec![
                ChannelConfigRaw {
                    uuid: Some("85a5cf7e-6874-5766-9d69-712784754a1f".to_string()),
                    push_depth: Some(Depth::Bounded(8)),
                    retain_depth: Some(Depth::Bounded(128)),
                    standing_retain_depth: Some(Depth::Bounded(128)),
                    ..channel_at("brenn:alice-alerts")
                },
                ChannelConfigRaw {
                    push_depth: Some(Depth::Bounded(4)),
                    retain_depth: Some(Depth::Bounded(16)),
                    ..channel_at("ephemeral:alice-desk.presence")
                },
            ],
            surfaces: vec![
                SurfaceConfigRaw {
                    skin: Some("bench".to_string()),
                    subscribe_acl: vec![ChannelMatcherRaw::Exact("alice-alerts".to_string())],
                    components: vec![chrome_component("panel")],
                    subscriptions: vec![SurfaceSubscriptionRaw {
                        push_depth: Some(Depth::Bounded(4)),
                        ..surface_input("panel", "messages", "brenn:alice-alerts")
                    }],
                    ..surface("alice_desk", vec![AttachGrant::Subscribe])
                },
                SurfaceConfigRaw {
                    skin: Some("lab".to_string()),
                    ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                        "alice-desk.presence".to_string(),
                    )],
                    components: vec![chrome_component("board")],
                    subscriptions: vec![SurfaceSubscriptionRaw {
                        push_depth: Some(Depth::Bounded(2)),
                        ..surface_input("board", "feed", "ephemeral:alice-desk.presence")
                    }],
                    ..surface("bob_desk", vec![AttachGrant::EphemeralSubscribe])
                },
            ],
            ..Default::default()
        },
    );
}

/// A binding tail's vocabulary is the union across the families the statement
/// can lower into, so the key a surface port has no field for — `amplification`,
/// a consumer's throughput knob — is refused at lowering, at its own entry,
/// naming the port and the keys that direction reads.
#[test]
fn amplification_on_a_surface_in_binding_is_refused() {
    let refusal = refusal(concat!(
        r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

component Widget {
    "#,
        surface_any!(),
        r#"
    in heard;
}

surface alice_pod {
    grants = [subscribe];

    new widget: Widget {
        chrome = true;
        grants = [];
        in heard <- utterance { push_depth = 2; amplification = 0.5; }
    }
}
"#
    ));
    assert_eq!(
        refusal.message,
        "`amplification` is not a key of the `heard` port of instance `widget` of surface \
         `alice_pod`; expected `push_depth`, `retain_depth`, `noise`, `wake_min`, `non_text` or \
         `fetch_bytes`"
    );
    assert_eq!(
        refusal.line_col(),
        Some((18, 65)),
        "the span is the refused key's own value: {}",
        refusal.render()
    );
}

/// The `io` twin of the refusal above: an io tail unions both directions, and
/// the surface families still hold no `amplification` field.
#[test]
fn amplification_on_a_surface_io_binding_is_refused() {
    let refusal = refusal(concat!(
        r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

component Widget {
    "#,
        processor_needs!("ports"),
        r#"
    in heard;
    io tick;
}

surface alice_pod {
    grants = [subscribe];

    new widget: Widget {
        chrome = true;
        grants = [ports];
        in heard <- utterance { push_depth = 2; }
        io tick { push_depth = 1; retain_depth = 2; amplification = 0.5; }
    }
}
"#
    ));
    assert_eq!(
        refusal.message,
        "`amplification` is not a key of the `tick` port of instance `widget` of surface \
         `alice_pod`; expected `push_depth`, `retain_depth`, `noise`, `urgency`, \
         `publish_per_activation`, `publish_capacity` or `non_text`"
    );
    assert_eq!(
        refusal.line_col(),
        Some((20, 69)),
        "the span is the refused key's own value: {}",
        refusal.render()
    );
}

/// The surface twin of the one-token-one-diagnostic rule: a refused
/// `amplification` is not also read as a number.
#[test]
fn a_refused_surface_binding_key_is_not_also_value_checked() {
    let refusal = refusal(concat!(
        r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

component Widget {
    "#,
        surface_any!(),
        r#"
    in heard;
}

surface alice_pod {
    grants = [subscribe];

    new widget: Widget {
        chrome = true;
        grants = [];
        in heard <- utterance { push_depth = 2; amplification = "half"; }
    }
}
"#
    ));
    assert!(
        refusal
            .message
            .starts_with("`amplification` is not a key of"),
        "{}",
        refusal.render()
    );
}

/// A component body's values are typed at lowering, and a refusal cites the
/// offending token rather than the instance.
#[test]
fn a_bad_value_in_a_surface_component_body_is_refused() {
    let refusal = refusal(concat!(
        r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

component Widget {
    "#,
        surface_any!(),
        r#"
    in heard;
}

surface alice_pod {
    grants = [subscribe];

    new widget: Widget {
        chrome = true;
        grants = [];
        parked_batch_depth = -1;

        in heard <- utterance { push_depth = 2; }
    }
}
"#
    ));
    assert_eq!(
        refusal.message,
        "`parked_batch_depth`: expected a non-negative integer or the word `unbounded`, got -1"
    );
}

/// A surface component's `config` is a map of strings, not the `toml::Table` a
/// consumer's is, so a non-string value is refused at that value.
#[test]
fn a_non_string_in_a_surface_components_config_is_refused() {
    let refusal = refusal(concat!(
        r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

component Widget {
    "#,
        surface_any!(),
        r#"
    in heard;
}

surface alice_pod {
    grants = [subscribe];

    new widget: Widget {
        chrome = true;
        grants = [];
        config = { depth = 3 };

        in heard <- utterance { push_depth = 2; }
    }
}
"#
    ));
    assert_eq!(
        refusal.message,
        "`config`: expected a string, got an integer"
    );
}

// ---------------------------------------------------------------------------
// Remotes
// ---------------------------------------------------------------------------

/// A remote stating every attr, with ceilings on both subscribe planes and
/// matchers on both publish planes.
#[test]
fn a_remote_lowers_with_ceilings_on_both_subscribe_planes() {
    assert_lowers(
        r#"
remote bob_pod {
    token_file = "/home/alice/.secrets/bob-pod.token";
    grants = [subscribe, publish, alert];
    publish_burst = 16;
    publish_per_sec = 2;
    max_sessions = 4;
    max_subscriptions = 64;

    acl subscribe [
        exact "brenn:alice.cmd" { push_depth = 0, retain_depth = 32 },
        prefix "ephemeral:alice." { push_depth = 8, retain_depth = 1 }
    ];
    acl publish [prefix "brenn:alice.in.", exact "ephemeral:bob.presence"];
}
"#,
        BrennConfig {
            remotes: vec![RemoteConfigRaw {
                grants: vec![
                    AttachGrant::Subscribe,
                    AttachGrant::EphemeralSubscribe,
                    AttachGrant::Publish,
                    AttachGrant::EphemeralPublish,
                    AttachGrant::Alert,
                ],
                subscribe_acl: vec![remote_exact("alice.cmd", 0, 32)],
                ephemeral_subscribe_acl: vec![remote_prefix("alice.", 8, 1)],
                publish_acl: vec![ChannelMatcherRaw::Prefix("alice.in.".to_string())],
                ephemeral_publish_acl: vec![ChannelMatcherRaw::Exact("bob.presence".to_string())],
                publish_burst: Some(16),
                publish_per_sec: Some(2),
                max_sessions: Some(4),
                max_subscriptions: Some(64),
                ..remote("bob_pod", "/home/alice/.secrets/bob-pod.token")
            }],
            ..Default::default()
        },
    );
}

/// The minimal remote: a token file, one grant and the entry that grant is
/// about. Every optional attr is omitted, so every ceiling stays absent and
/// resolution supplies its own.
#[test]
fn a_minimal_remote_states_only_its_token_file_and_one_entry() {
    assert_lowers(
        r#"
remote bob_pod {
    token_file = "/home/alice/.secrets/bob-pod.token";
    grants = [subscribe];

    acl subscribe [exact "brenn:alice.cmd" { push_depth = 1, retain_depth = 8 }];
}
"#,
        BrennConfig {
            remotes: vec![RemoteConfigRaw {
                grants: vec![AttachGrant::Subscribe],
                subscribe_acl: vec![remote_exact("alice.cmd", 1, 8)],
                ..remote("bob_pod", "/home/alice/.secrets/bob-pod.token")
            }],
            ..Default::default()
        },
    );
}

/// Two remotes in one document, with different ceilings on different planes:
/// lowering zips a resolved remote with its derived authority by position, and
/// a mis-pairing here hands one peer the other's subscribe ceilings. A
/// one-remote row cannot see it.
#[test]
fn two_remotes_keep_their_own_ceilings() {
    assert_lowers(
        r#"
remote bob_pod {
    token_file = "/home/alice/.secrets/bob-pod.token";
    grants = [subscribe];
    max_sessions = 4;

    acl subscribe [exact "brenn:alice.cmd" { push_depth = 1, retain_depth = 8 }];
}

remote charlie_pod {
    token_file = "/home/alice/.secrets/charlie-pod.token";
    grants = [subscribe, publish];
    max_sessions = 2;

    acl subscribe [prefix "ephemeral:alice." { push_depth = 8, retain_depth = 1 }];
    acl publish [exact "brenn:alice.in.charlie"];
}
"#,
        BrennConfig {
            remotes: vec![
                RemoteConfigRaw {
                    grants: vec![AttachGrant::Subscribe],
                    subscribe_acl: vec![remote_exact("alice.cmd", 1, 8)],
                    max_sessions: Some(4),
                    ..remote("bob_pod", "/home/alice/.secrets/bob-pod.token")
                },
                RemoteConfigRaw {
                    grants: vec![AttachGrant::EphemeralSubscribe, AttachGrant::Publish],
                    ephemeral_subscribe_acl: vec![remote_prefix("alice.", 8, 1)],
                    publish_acl: vec![ChannelMatcherRaw::Exact("alice.in.charlie".to_string())],
                    max_sessions: Some(2),
                    ..remote("charlie_pod", "/home/alice/.secrets/charlie-pod.token")
                },
            ],
            ..Default::default()
        },
    );
}

/// A remote attr is typed at lowering like any other, and a count out of the
/// target's range is refused at the token that wrote it.
#[test]
fn a_remote_count_out_of_range_is_refused() {
    let refusal = refusal(
        r#"
remote bob_pod {
    token_file = "/home/alice/.secrets/bob-pod.token";
    grants = [subscribe];
    max_sessions = 5000000000;

    acl subscribe [exact "brenn:alice.cmd" { push_depth = 1, retain_depth = 8 }];
}
"#,
    );
    assert_eq!(
        refusal.message,
        "`max_sessions`: 5000000000 is out of range for this key"
    );
}

// ---------------------------------------------------------------------------
// Webhook endpoints
// ---------------------------------------------------------------------------

/// A webhook stating every attr, an HMAC signature scheme, two key entries and
/// a replay-protection binding with a nested config map.
#[test]
fn a_webhook_endpoint_lowers_with_every_block() {
    assert_lowers(
        r#"
webhook alice_inbox {
    slug = "alice-inbox";
    mount = "/webhooks/alice-inbox";
    description = "Pushes from alice's phone.";
    transport_ceiling_bytes = 65536;
    content_type = "application/json";
    urgency = high;

    signature {
        scheme = hmac-raw-body;
        algorithm = "hmac-sha512";
        header = "x-signature";
        format = "hex-lower";
        key_id_header = "x-key-id";
    }

    key primary { secret_file = "/home/alice/.secrets/inbox-primary.key"; }
    key rotated { secret_file = "/home/alice/.secrets/inbox-rotated.key"; }

    replay_protection {
        component = "replay-generic";
        store_path = "/var/lib/brenn/alice-inbox-replay.sqlite";
        store_size_limit = "128MiB";
        config = { window_secs = 300, strict = true };
    }
}
"#,
        BrennConfig {
            webhook_endpoints: vec![WebhookEndpointConfigRaw {
                slug: "alice-inbox".to_string(),
                mount: Some("/webhooks/alice-inbox".to_string()),
                description: Some("Pushes from alice's phone.".to_string()),
                transport_ceiling_bytes: 65536,
                content_type: "application/json".to_string(),
                signature: WebhookSignatureConfigRaw::HmacRawBody {
                    algorithm: "hmac-sha512".to_string(),
                    header: "x-signature".to_string(),
                    format: "hex-lower".to_string(),
                    key_id_header: Some("x-key-id".to_string()),
                },
                keys: vec![
                    webhook_key("primary", "/home/alice/.secrets/inbox-primary.key"),
                    webhook_key("rotated", "/home/alice/.secrets/inbox-rotated.key"),
                ],
                tokens: vec![],
                replay_protection: Some(ReplayProtectionConfigRaw {
                    component: "replay-generic".to_string(),
                    store_path: PathBuf::from("/var/lib/brenn/alice-inbox-replay.sqlite"),
                    store_size_limit: Some("128MiB".to_string()),
                    config: Some(toml::Table::from_iter([
                        ("window_secs".to_string(), toml::Value::Integer(300)),
                        ("strict".to_string(), toml::Value::Boolean(true)),
                    ])),
                }),
                urgency: Some(Urgency::High),
            }],
            ..Default::default()
        },
    );
}

/// The minimal webhook: a bearer scheme and the one token it checks against.
/// The `bearer-token` row of `MINIMAL_SIGNATURE_BLOCKS`.
const MINIMAL_BEARER_TOKEN_WEBHOOK: &str = r#"
webhook alice_inbox {
    signature {
        scheme = bearer-token;
        header = "authorization";
    }

    token phone { secret_file = "/home/alice/.secrets/inbox-phone.token"; }
}
"#;

/// The minimal webhook lowers with every optional attr omitted, so this is
/// where the defaults land — the wire slug falls back to the handle, and
/// `transport_ceiling_bytes` and `content_type` to the module's own default
/// functions.
#[test]
fn a_minimal_webhook_endpoint_states_only_its_scheme_and_one_token() {
    assert_lowers(
        MINIMAL_BEARER_TOKEN_WEBHOOK,
        BrennConfig {
            webhook_endpoints: vec![WebhookEndpointConfigRaw {
                signature: WebhookSignatureConfigRaw::BearerToken {
                    header: "authorization".to_string(),
                    token_id_header: None,
                },
                tokens: vec![webhook_token(
                    "phone",
                    "/home/alice/.secrets/inbox-phone.token",
                )],
                ..webhook_endpoint("alice_inbox")
            }],
            ..Default::default()
        },
    );
}

/// A webhook on the timestamped-body scheme, whose fields are the widest of the
/// four. The `hmac-timestamped-body` row of `MINIMAL_SIGNATURE_BLOCKS`.
const TIMESTAMPED_BODY_WEBHOOK: &str = r#"
webhook alice_inbox {
    signature {
        scheme = hmac-timestamped-body;
        sig_header = "x-signature";
        sig_format = "v0=hex-lower";
        timestamp_header = "x-request-timestamp";
        template = "v0:{t}:{body}";
        max_skew_secs = 300;
    }

    key primary { secret_file = "/home/alice/.secrets/inbox-primary.key"; }
}
"#;

/// The timestamped-body scheme lowers to its variant, every field carried.
#[test]
fn the_timestamped_body_signature_scheme_lowers() {
    assert_lowers(
        TIMESTAMPED_BODY_WEBHOOK,
        BrennConfig {
            webhook_endpoints: vec![WebhookEndpointConfigRaw {
                signature: WebhookSignatureConfigRaw::HmacTimestampedBody {
                    algorithm: default_hmac_algorithm(),
                    sig_header: "x-signature".to_string(),
                    sig_format: "v0=hex-lower".to_string(),
                    timestamp_header: "x-request-timestamp".to_string(),
                    template: "v0:{t}:{body}".to_string(),
                    max_skew_secs: 300,
                    key_id_header: None,
                },
                keys: vec![webhook_key(
                    "primary",
                    "/home/alice/.secrets/inbox-primary.key",
                )],
                ..webhook_endpoint("alice_inbox")
            }],
            ..Default::default()
        },
    );
}

/// A webhook on the combined-header scheme. The `hmac-stripe` row of
/// `MINIMAL_SIGNATURE_BLOCKS`.
const STRIPE_WEBHOOK: &str = r#"
webhook alice_inbox {
    signature {
        scheme = hmac-stripe;
        header = "stripe-signature";
        max_skew_secs = 300;
    }

    key primary { secret_file = "/home/alice/.secrets/inbox-primary.key"; }
}
"#;

/// The combined-header scheme lowers to its variant, every field carried.
#[test]
fn the_stripe_signature_scheme_lowers() {
    assert_lowers(
        STRIPE_WEBHOOK,
        BrennConfig {
            webhook_endpoints: vec![WebhookEndpointConfigRaw {
                signature: WebhookSignatureConfigRaw::HmacStripe {
                    algorithm: default_hmac_algorithm(),
                    header: "stripe-signature".to_string(),
                    max_skew_secs: 300,
                    key_id_header: None,
                },
                keys: vec![webhook_key(
                    "primary",
                    "/home/alice/.secrets/inbox-primary.key",
                )],
                ..webhook_endpoint("alice_inbox")
            }],
            ..Default::default()
        },
    );
}

/// A minimal webhook per signature scheme word: the scheme's required keys and
/// the one secret it checks against.
///
/// Lowering dispatches on the scheme word; this table is held set-equal to the
/// enum's own `TAGS` by the test below, which lowers every row.
const MINIMAL_SIGNATURE_BLOCKS: [(&str, &str); 4] = [
    (
        "hmac-raw-body",
        r#"
webhook alice_inbox {
    signature {
        scheme = hmac-raw-body;
        header = "x-signature";
        format = "hex-lower";
    }

    key primary { secret_file = "/home/alice/.secrets/inbox-primary.key"; }
}
"#,
    ),
    ("hmac-timestamped-body", TIMESTAMPED_BODY_WEBHOOK),
    ("hmac-stripe", STRIPE_WEBHOOK),
    ("bearer-token", MINIMAL_BEARER_TOKEN_WEBHOOK),
];

/// Every scheme word `WebhookSignatureConfigRaw::TAGS` lists lowers, to the
/// variant that names it.
///
/// A word added to `TAGS` with no row or no lowering arm fails here, as does an
/// arm that builds a different variant than its word names. A variant whose
/// word is missing from `TAGS` is not seen.
#[test]
fn every_signature_scheme_word_lowers() {
    assert_rows_cover(
        "signature scheme word",
        MINIMAL_SIGNATURE_BLOCKS.iter().map(|(word, _)| *word),
        &WebhookSignatureConfigRaw::TAGS,
    );

    for (word, document) in MINIMAL_SIGNATURE_BLOCKS {
        let config = config_from_dsl(document);
        let [endpoint] = config.webhook_endpoints.as_slice() else {
            panic!("the `{word}` row states one webhook");
        };
        assert_eq!(endpoint.signature.tag(), word);
    }
}

/// The `signature` vocabulary is the union of every scheme's fields, so an attr
/// belonging to another variant is refused at lowering, at the key that was
/// written and naming the fields the chosen scheme reads.
#[test]
fn a_signature_attr_the_chosen_scheme_has_no_field_for_is_refused() {
    let refusal = refusal(
        r#"
webhook alice_inbox {
    signature {
        scheme = bearer-token;
        header = "authorization";
        max_skew_secs = 300;
    }

    token phone { secret_file = "/home/alice/.secrets/inbox-phone.token"; }
}
"#,
    );
    assert_eq!(
        refusal.message,
        "`max_skew_secs` is not a key of `signature` of webhook `alice_inbox`; expected \
         `scheme`, `header` or `token_id_header`"
    );
}

/// A field the chosen scheme requires and the block does not state is refused
/// at the block, which is the finest position a missing key has.
#[test]
fn a_signature_missing_a_required_field_is_refused() {
    let refusal = refusal(
        r#"
webhook alice_inbox {
    signature {
        scheme = hmac-raw-body;
        header = "x-signature";
    }

    key primary { secret_file = "/home/alice/.secrets/inbox-primary.key"; }
}
"#,
    );
    assert_eq!(
        refusal.message,
        "`signature` of webhook `alice_inbox` states no `format`, which it requires"
    );
}

/// The scheme word is matched against the schemes there are, and a word that is
/// not one of them is refused naming the four that are.
#[test]
fn an_unknown_signature_scheme_is_refused() {
    let refusal = refusal(
        r#"
webhook alice_inbox {
    signature {
        scheme = hmac-blake3;
        header = "x-signature";
    }
}
"#,
    );
    assert_eq!(
        refusal.message,
        "`hmac-blake3` is not a signature scheme; expected `hmac-raw-body`, \
         `hmac-timestamped-body`, `hmac-stripe` or `bearer-token`"
    );
    assert_eq!(
        refusal.span.text_str(),
        Some("hmac-blake3"),
        "the span is the scheme word's own, not the block's"
    );
}

/// A webhook with no signature block is refused rather than defaulted: which
/// scheme guards an endpoint is the reason for declaring one.
#[test]
fn a_webhook_endpoint_with_no_signature_block_is_refused() {
    let refusal = refusal(
        r#"
webhook alice_inbox {
    mount = "/webhooks/alice-inbox";
}
"#,
    );
    assert_eq!(
        refusal.message,
        "webhook `alice_inbox` states no `signature` block: which scheme guards an endpoint \
         has no default"
    );
}

// ---------------------------------------------------------------------------
// Integration sections
// ---------------------------------------------------------------------------

/// The one open-bodied section: every key the body wrote reaches the config's
/// `toml::Value` tree, scalars and nested tables alike.
#[test]
fn integration_sections_lower_to_a_value_tree_of_every_key_they_state() {
    assert_lowers(
        r#"
integration graf {
    command = "graf";
    timeout_secs = 30;
    strict = true;
    ratio = 0.5;
    args = ["mcp", "--quiet"];
    env = { GRAF_ROOT = "/home/alice/kb", GRAF_LOG = "warn" };
}

integration pfin { command = "pf"; }
"#,
        BrennConfig {
            integrations: HashMap::from_iter([
                (
                    "graf".to_string(),
                    toml::Value::Table(toml::Table::from_iter([
                        (
                            "command".to_string(),
                            toml::Value::String("graf".to_string()),
                        ),
                        ("timeout_secs".to_string(), toml::Value::Integer(30)),
                        ("strict".to_string(), toml::Value::Boolean(true)),
                        ("ratio".to_string(), toml::Value::Float(0.5)),
                        (
                            "args".to_string(),
                            toml::Value::Array(vec![
                                toml::Value::String("mcp".to_string()),
                                toml::Value::String("--quiet".to_string()),
                            ]),
                        ),
                        (
                            "env".to_string(),
                            toml::Value::Table(toml::Table::from_iter([
                                (
                                    "GRAF_ROOT".to_string(),
                                    toml::Value::String("/home/alice/kb".to_string()),
                                ),
                                (
                                    "GRAF_LOG".to_string(),
                                    toml::Value::String("warn".to_string()),
                                ),
                            ])),
                        ),
                    ])),
                ),
                (
                    "pfin".to_string(),
                    toml::Value::Table(toml::Table::from_iter([(
                        "command".to_string(),
                        toml::Value::String("pf".to_string()),
                    )])),
                ),
            ]),
            ..Default::default()
        },
    );
}

/// A body nesting two levels deep: an inline table inside an inline table
/// nests the value tree the same way.
#[test]
fn an_integration_body_nests_as_deep_as_it_is_written() {
    assert_lowers(
        r#"
integration graf {
    limits = { queries = { per_minute = 60, burst = 10 }, bytes = 4096 };
}
"#,
        BrennConfig {
            integrations: HashMap::from_iter([(
                "graf".to_string(),
                toml::Value::Table(toml::Table::from_iter([(
                    "limits".to_string(),
                    toml::Value::Table(toml::Table::from_iter([
                        (
                            "queries".to_string(),
                            toml::Value::Table(toml::Table::from_iter([
                                ("per_minute".to_string(), toml::Value::Integer(60)),
                                ("burst".to_string(), toml::Value::Integer(10)),
                            ])),
                        ),
                        ("bytes".to_string(), toml::Value::Integer(4096)),
                    ])),
                )])),
            )]),
            ..Default::default()
        },
    );
}

#[test]
fn a_matcher_in_an_integration_body_is_refused() {
    let refusal = refusal(
        r#"
integration graf {
    command = "graf";
    store_path = exact "alice.";
}
"#,
    );
    assert_eq!(
        refusal.message,
        "`store_path`: a matcher is not a value here"
    );
    assert_eq!(
        refusal.line_col(),
        Some((4, 18)),
        "the span is the matcher's own token: {}",
        refusal.render()
    );
}

// ---------------------------------------------------------------------------
// Attachment targets
// ---------------------------------------------------------------------------

/// A target stating every key, and the one handler type there is.
#[test]
fn an_attachment_target_lowers_with_every_key_and_its_handler() {
    assert_lowers(
        r#"
agent Assistant() {
    attachment_target import {
        label = "Import bank export";
        accept = [".ofx", ".qfx", ".csv"];
        multi = true;
        handler {
            type = command;
            program = "pf";
            args = ["--json", "import", "{ofx}", "--csv", "{csv}"];
            timeout_secs = 120;
            cc_instructions = "Reconcile the import against the ledger.";
            file_roles = { ofx = [".ofx", ".qfx"], csv = [".csv"] };
        }
    }
}

new alice: Assistant();
"#,
        BrennConfig {
            apps: vec![AppConfigRaw {
                slug: "alice".to_string(),
                attachment_targets: vec![AttachmentTargetRaw {
                    name: "import".to_string(),
                    label: "Import bank export".to_string(),
                    accept: vec![".ofx".to_string(), ".qfx".to_string(), ".csv".to_string()],
                    multi: true,
                    handler: AttachmentHandlerConfig::Command {
                        program: "pf".to_string(),
                        args: vec![
                            "--json".to_string(),
                            "import".to_string(),
                            "{ofx}".to_string(),
                            "--csv".to_string(),
                            "{csv}".to_string(),
                        ],
                        file_roles: HashMap::from_iter([
                            (
                                "ofx".to_string(),
                                vec![".ofx".to_string(), ".qfx".to_string()],
                            ),
                            ("csv".to_string(), vec![".csv".to_string()]),
                        ]),
                        timeout_secs: 120,
                        cc_instructions: Some(
                            "Reconcile the import against the ledger.".to_string(),
                        ),
                    },
                }],
                ..Default::default()
            }],
            ..Default::default()
        },
    );
}

/// The minimal target: `multi` and `timeout_secs` omitted, so `multi` is false
/// and the timeout is the module's default. The wire name falls back to the
/// block's own name, and an explicit `name` overrides it, which is why the
/// second target states one.
#[test]
fn a_minimal_attachment_target_states_only_its_label_accept_and_handler() {
    assert_lowers(
        r#"
agent Assistant() {
    attachment_target import {
        label = "Import";
        accept = [".ofx"];
        handler { type = command; program = "pf"; args = ["import"]; file_roles = {}; }
    }
    attachment_target receipt {
        name = "receipt-scan";
        label = "Scan a receipt";
        accept = [".jpg"];
        handler { type = command; program = "pf"; args = ["scan"]; file_roles = {}; }
    }
}

new alice: Assistant();
"#,
        BrennConfig {
            apps: vec![AppConfigRaw {
                slug: "alice".to_string(),
                attachment_targets: vec![
                    AttachmentTargetRaw {
                        name: "import".to_string(),
                        label: "Import".to_string(),
                        accept: vec![".ofx".to_string()],
                        multi: false,
                        handler: command_handler("pf", &["import"]),
                    },
                    AttachmentTargetRaw {
                        name: "receipt-scan".to_string(),
                        label: "Scan a receipt".to_string(),
                        accept: vec![".jpg".to_string()],
                        multi: false,
                        handler: command_handler("pf", &["scan"]),
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        },
    );
}

/// A minimal attachment target per handler type word: the type's required keys
/// and nothing else.
///
/// Lowering dispatches on the type word; this table is held set-equal to the
/// enum's own `TAGS` by the test below, which lowers every row.
const MINIMAL_HANDLER_BLOCKS: [(&str, &str); 1] = [(
    "command",
    r#"
agent Assistant() {
    attachment_target import {
        label = "Import";
        accept = [".ofx"];
        handler { type = command; program = "pf"; args = ["import"]; file_roles = {}; }
    }
}

new alice: Assistant();
"#,
)];

/// Every type word `AttachmentHandlerConfig::TAGS` lists lowers, to the variant
/// that names it.
///
/// A word added to `TAGS` with no row or no lowering arm fails here, as does an
/// arm that builds a different variant than its word names. A variant whose
/// word is missing from `TAGS` is not seen.
#[test]
fn every_attachment_handler_type_word_lowers() {
    assert_rows_cover(
        "attachment handler type word",
        MINIMAL_HANDLER_BLOCKS.iter().map(|(word, _)| *word),
        &AttachmentHandlerConfig::TAGS,
    );

    for (word, document) in MINIMAL_HANDLER_BLOCKS {
        let config = config_from_dsl(document);
        let [app] = config.apps.as_slice() else {
            panic!("the `{word}` row states one app");
        };
        let [target] = app.attachment_targets.as_slice() else {
            panic!("the `{word}` row states one attachment target");
        };
        assert_eq!(target.handler.tag(), word);
    }
}

// The union vocabulary has exactly one variant's fields in it today, so a key
// the chosen type has no field for cannot be written: the vocabulary refuses it
// first, and that refusal is tested in brenn-dsl. `Body::finish` here is the
// belt that becomes reachable the day a second handler type lands.

/// A field the chosen type requires and the block does not state is refused at
/// the block, which is the finest position a missing key has.
#[test]
fn a_handler_missing_a_required_field_is_refused() {
    let refusal = refusal(
        r#"
agent Assistant() {
    attachment_target import {
        label = "Import";
        accept = [".ofx"];
        handler { type = command; program = "pf"; file_roles = {}; }
    }
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        refusal.message,
        "`handler` of `attachment_target import` of app `alice` states no `args`, which it requires"
    );
    assert_eq!(
        refusal.line_col(),
        Some((6, 9)),
        "the position is the `handler` kindword's, which is the finest a missing key has: {}",
        refusal.render()
    );
}

/// `file_roles` is required, and a required map is refused when it is absent
/// like every other required field — not read as an empty one.
#[test]
fn a_handler_stating_no_file_roles_is_refused() {
    let refusal = refusal(
        r#"
agent Assistant() {
    attachment_target import {
        label = "Import";
        accept = [".ofx"];
        handler { type = command; program = "pf"; args = ["import"]; }
    }
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        refusal.message,
        "`handler` of `attachment_target import` of app `alice` states no `file_roles`, \
         which it requires"
    );
}

/// The type word is matched against the handler types there are, so an unknown
/// one names them.
#[test]
fn an_unknown_handler_type_names_the_legal_set() {
    let refusal = refusal(
        r#"
agent Assistant() {
    attachment_target import {
        label = "Import";
        accept = [".ofx"];
        handler { type = webhook; program = "pf"; args = ["import"]; }
    }
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        refusal.message,
        "`webhook` is not an attachment handler type; expected `command`"
    );
}

/// `file_roles` maps a role to the extensions that fill it, so a value that is
/// not a list of strings is refused at that value.
#[test]
fn a_file_role_that_is_not_a_list_of_strings_is_refused() {
    let refusal = refusal(
        r#"
agent Assistant() {
    attachment_target import {
        label = "Import";
        accept = [".ofx"];
        handler {
            type = command;
            program = "pf";
            args = ["import"];
            file_roles = { ofx = ".ofx" };
        }
    }
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        refusal.message,
        "`file_roles`: expected a list of strings, got a string"
    );
}

/// The whole map, not one entry of it: a `file_roles` that is not a table is
/// refused at the value.
#[test]
fn a_file_roles_that_is_not_a_table_is_refused() {
    let refusal = refusal(
        r#"
agent Assistant() {
    attachment_target import {
        label = "Import";
        accept = [".ofx"];
        handler {
            type = command;
            program = "pf";
            args = ["import"];
            file_roles = [".ofx"];
        }
    }
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        refusal.message,
        "`file_roles`: expected a table of string lists, got a list"
    );
}

/// A consumer's `tool` statements lower to the raw grants the registry
/// resolves, clause for clause and bucket for bucket.
#[test]
fn a_consumers_tool_statements_lower_to_raw_grants() {
    let config = config_from_dsl(concat!(
        "// ── packaged ──\n",
        "component Sink {\n    abi = processor; requires = [tools];\n    in tool-results;\n}\n",
        "// ── packaged ──\n",
        "new alice_sink: Sink {\n",
        "    grants = [tools];\n",
        "    tool git-repo-pull {\n",
        "        allow { repo = \"ws\"; }\n",
        "        allow { repo = \"notes\"; }\n",
        "        rate_limit { burst = 2; sustained_per_minute = 10; }\n",
        "    }\n",
        "}\n",
    ));
    assert_eq!(
        config.wasm_consumers[0].tool_grants,
        vec![crate::tools::config::ToolGrantRaw {
            tool: "git-repo-pull".to_string(),
            acl: vec![
                std::collections::BTreeMap::from([("repo".to_string(), "ws".to_string())]),
                std::collections::BTreeMap::from([("repo".to_string(), "notes".to_string())]),
            ],
            rate_limit: Some(crate::tools::config::RateLimitRaw {
                burst: 2,
                sustained_per_minute: 10,
            }),
        }]
    );
}

/// A `sync` port is vocabulary and nothing else: it contributes no
/// subscription, no output and no `io_port`, and it travels to the host as its
/// own list so a caller naming a port the specification never declared is
/// refused rather than assembled.
#[test]
fn a_sync_port_lowers_to_vocabulary_and_no_binding() {
    let config = config_from_dsl(concat!(
        "channel outcomes at \"brenn:outcomes\" {\n",
        "    push_depth = 8; retain_depth = 8; standing_retain_depth = 8;\n}\n",
        "// ── packaged ──\n",
        "component Geocoder {\n    abi = processor; requires = [ports];\n",
        "    sync resolve;\n    sync lookup;\n    out outcomes;\n}\n",
        "// ── packaged ──\n",
        "new geo: Geocoder {\n",
        "    grants = [ports];\n",
        "    out outcomes -> outcomes;\n",
        "}\n",
    ));
    let consumer = &config.wasm_consumers[0];
    // Sorted and duplicate-free, as the document's stability rule requires.
    assert_eq!(
        consumer.sync_ports,
        vec!["lookup".to_string(), "resolve".to_string()]
    );
    // Neither vocabulary borrows from the other, and neither becomes a binding.
    assert_eq!(consumer.declared_out_ports, vec!["outcomes".to_string()]);
    assert_eq!(consumer.subscriptions, vec![]);
    assert_eq!(consumer.io_ports, vec![]);
    assert_eq!(consumer.outputs.len(), 1);
}

/// The ports a class declares `on mqtt` travel to the host as the class's
/// fact, bound or not; a generic port is absent.
#[test]
fn typed_ports_lower_as_the_class_declares_them() {
    let config = config_from_dsl(concat!(
        "mqtt_client hub { url = \"mqtts://hub.example.com:8883\"; }\n",
        "channel outcomes at \"brenn:outcomes\" {\n",
        "    push_depth = 8; retain_depth = 8; standing_retain_depth = 8;\n}\n",
        "// ── packaged ──\n",
        "component Lamp {\n    abi = processor; requires = [ports];\n",
        "    out state(device) on mqtt;\n    optional out alarm on mqtt;\n",
        "    out outcomes;\n}\n",
        "// ── packaged ──\n",
        "new lamp: Lamp {\n",
        "    grants = [ports];\n",
        "    out state -> \"mqtt:hub:devices/{device}/state\" { qos = 1; lifetime_secs = 60; }\n",
        "    out outcomes -> outcomes;\n",
        "}\n",
    ));
    let consumer = &config.wasm_consumers[0];
    assert_eq!(
        consumer.mqtt_typed_ports,
        BTreeSet::from(["alarm".to_string(), "state".to_string()])
    );
}

/// A port's declared parameters travel to the host as the class's fact, keyed
/// by port, for every outbound port that declares any, bound or not; a port
/// that declares none is absent.
#[test]
fn port_parameters_lower_as_the_class_declares_them() {
    let config = config_from_dsl(concat!(
        "channel outcomes at \"brenn:outcomes\" {\n",
        "    push_depth = 8; retain_depth = 8; standing_retain_depth = 8;\n}\n",
        "// ── packaged ──\n",
        "component Meter {\n    abi = processor; requires = [ports];\n",
        "    out reading(site, sensor);\n    optional io state(device);\n",
        "    out outcomes;\n}\n",
        "// ── packaged ──\n",
        "new meter: Meter {\n",
        "    grants = [ports];\n",
        "    out reading -> outcomes;\n",
        "    out outcomes -> outcomes;\n",
        "}\n",
    ));
    let consumer = &config.wasm_consumers[0];
    let expected: BTreeMap<String, BTreeSet<String>> = [
        ("reading", vec!["sensor", "site"]),
        ("state", vec!["device"]),
    ]
    .into_iter()
    .map(|(port, params)| {
        (
            port.to_string(),
            params.into_iter().map(str::to_string).collect(),
        )
    })
    .collect();
    assert_eq!(consumer.port_parameters, expected);
    assert_eq!(
        consumer.declared_out_ports,
        vec![
            "outcomes".to_string(),
            "reading".to_string(),
            "state".to_string()
        ]
    );
}

/// A top-level `call` binding lowers to the consumer's own call table, carrying
/// the peer's slug: a call reaches an instance, so nothing about it lands in a
/// subscription, an output or an `io_port`.
#[test]
fn a_consumers_call_binding_lowers_to_its_call_table() {
    let config = config_from_dsl(concat!(
        "// ── packaged ──\n",
        "component Geocoder {\n    abi = processor; requires = [];\n",
        "    sync resolve;\n}\n",
        "component Menu {\n    abi = processor; requires = [];\n",
        "    call lookup;\n}\n",
        "// ── packaged ──\n",
        "new geo: Geocoder {\n    grants = [];\n}\n",
        "new menu: Menu {\n    grants = [];\n",
        "    call lookup -> geo.resolve;\n}\n",
    ));
    let menu = config
        .wasm_consumers
        .iter()
        .find(|c| c.slug == "menu")
        .expect("the document declares a `menu` consumer");
    assert_eq!(
        menu.calls,
        vec![WasmConsumerCallRaw {
            port: "lookup".to_string(),
            target: "geo".to_string(),
            target_port: "resolve".to_string(),
        }]
    );
    assert_eq!(menu.subscriptions, vec![]);
    assert_eq!(menu.outputs, vec![]);
    assert_eq!(menu.io_ports, vec![]);
    // The callee holds the vocabulary and no binding of its own.
    let geo = &config.wasm_consumers[0];
    assert_eq!(geo.sync_ports, vec!["resolve".to_string()]);
    assert_eq!(geo.calls, vec![]);
}

/// One class declaring a port of every direction, for the two tests below that
/// hold which lowered vocabulary each direction lands in.
const EVERY_DIRECTION_CLASS: &str = concat!(
    "component Widget {\n    abi = processor; requires = [ports];\n",
    "    optional in events;\n    optional out receipts;\n    io state;\n",
    "    sync press;\n    call ask;\n}\n",
);

/// Each lowered vocabulary carries the directions that admit it and nothing
/// else, so a field wired to the wrong set at the consumer call site fails
/// here: `io` is outbound, `in` is in no set.
#[test]
fn a_consumer_lowers_each_direction_into_its_own_vocabulary() {
    let config = config_from_dsl(&format!(
        concat!(
            "// ── packaged ──\n",
            "{}",
            "// ── packaged ──\n",
            "new widget: Widget {{\n",
            "    grants = [ports];\n",
            "    io state {{ push_depth = 1; retain_depth = 1; }}\n",
            "}}\n",
        ),
        EVERY_DIRECTION_CLASS
    ));
    let consumer = &config.wasm_consumers[0];
    assert_eq!(
        consumer.declared_out_ports,
        vec!["receipts".to_string(), "state".to_string()]
    );
    assert_eq!(consumer.sync_ports, vec!["press".to_string()]);
    assert_eq!(consumer.call_ports, vec!["ask".to_string()]);
}

/// A class's `provide` statements travel to the consumer as written, in
/// declaration order, with the defaults the language applied; a consumer whose
/// class provides nothing carries an empty list.
#[test]
fn a_providing_class_lowers_its_tools_onto_the_consumer() {
    let config = config_from_dsl(concat!(
        "// ── packaged ──\n",
        "component Mail {\n    abi = processor; requires = [provides];\n",
        "    in tool-requests;\n",
        "    provide mail-search {\n",
        "        mcp_name = \"MailSearch\";\n",
        "        description = \"Search mail.\";\n",
        "        input_schema = \"\"\"{ \"type\": \"object\" }\"\"\";\n",
        "        max_concurrency = 4;\n",
        "        auto_approve = false;\n",
        "    }\n",
        "    provide mail-read {\n",
        "        mcp_name = \"MailRead\";\n",
        "        description = \"Read one message.\";\n",
        "        input_schema = \"\"\"{ \"type\": \"object\" }\"\"\";\n",
        "    }\n",
        "}\n",
        "// ── packaged ──\n",
        "new mail: Mail {\n    grants = [provides];\n}\n",
    ));
    let consumer = &config.wasm_consumers[0];
    assert_eq!(consumer.grants, vec![ComponentGrant::Provides]);
    assert_eq!(
        consumer.provides,
        vec![
            ProvidedToolDecl {
                name: "mail-search".to_string(),
                mcp_name: "MailSearch".to_string(),
                description: "Search mail.".to_string(),
                input_schema: serde_json::json!({ "type": "object" }),
                max_concurrency: 4,
                auto_approve: false,
                accepts_attachments: false,
            },
            ProvidedToolDecl {
                name: "mail-read".to_string(),
                mcp_name: "MailRead".to_string(),
                description: "Read one message.".to_string(),
                input_schema: serde_json::json!({ "type": "object" }),
                max_concurrency: 1,
                auto_approve: true,
                accepts_attachments: false,
            },
        ]
    );
    // The request inbox is the substrate's to wire: no binding lowers for it.
    assert_eq!(consumer.subscriptions, vec![]);
}

/// The same split at the surface call site.
#[test]
fn a_surface_component_lowers_each_direction_into_its_own_vocabulary() {
    let config = config_from_dsl(&format!(
        concat!(
            "// ── packaged ──\n",
            "{}",
            "// ── packaged ──\n",
            "surface kiosk {{\n    grants = [];\n",
            "    new widget: Widget {{\n        chrome = true;\n        grants = [ports];\n",
            "        io state {{ push_depth = 1; retain_depth = 1; }}\n",
            "    }}\n",
            "}}\n",
        ),
        EVERY_DIRECTION_CLASS
    ));
    let component = &config.surfaces[0].components[0];
    assert_eq!(
        component.declared_out_ports,
        vec!["receipts".to_string(), "state".to_string()]
    );
    assert_eq!(component.sync_ports, vec!["press".to_string()]);
    assert_eq!(component.call_ports, vec!["ask".to_string()]);
}

/// A surface-placed instance carries its class's port parameters and typed
/// ports as a top-level consumer does, bound or not.
#[test]
fn a_surface_component_lowers_its_port_parameters_and_typed_ports() {
    let config = config_from_dsl(concat!(
        "mqtt_client hub { url = \"mqtts://hub.example.com:8883\"; }\n",
        "// ── packaged ──\n",
        "component Lamps {\n    abi = processor; requires = [ports];\n",
        "    out command(room, lamp) on mqtt;\n    optional out alarm on mqtt;\n",
        "    optional out reading(site);\n    optional out plain;\n}\n",
        "// ── packaged ──\n",
        "surface kiosk {\n    grants = [];\n",
        "    new lamps: Lamps {\n        chrome = true;\n        grants = [ports];\n",
        "        out command -> \"mqtt:hub:home/{room}/{lamp}/set\" ",
        "{ qos = 1; lifetime_secs = 60; }\n",
        "    }\n",
        "}\n",
    ));
    let component = &config.surfaces[0].components[0];
    let expected: BTreeMap<String, BTreeSet<String>> =
        [("command", vec!["lamp", "room"]), ("reading", vec!["site"])]
            .into_iter()
            .map(|(port, params)| {
                (
                    port.to_string(),
                    params.into_iter().map(str::to_string).collect(),
                )
            })
            .collect();
    assert_eq!(component.port_parameters, expected);
    assert_eq!(
        component.mqtt_typed_ports,
        BTreeSet::from(["alarm".to_string(), "command".to_string()])
    );
}

/// A surface `call` binding lands in the surface's flat table, carrying the
/// calling instance — the shape every other surface binding table has, and what
/// lets the bindings document name both ends.
#[test]
fn a_surface_call_binding_lowers_to_the_surfaces_call_table() {
    let config = config_from_dsl(concat!(
        "// ── packaged ──\n",
        "component Geocoder {\n    abi = processor; requires = [];\n",
        "    sync resolve;\n}\n",
        "component Menu {\n    abi = processor; requires = [];\n",
        "    call lookup;\n}\n",
        "// ── packaged ──\n",
        "surface kiosk {\n    grants = [];\n",
        "    new geo: Geocoder { chrome = true; grants = []; }\n",
        "    new menu: Menu { grants = [];\n",
        "        call lookup -> geo.resolve;\n    }\n",
        "}\n",
    ));
    assert_eq!(
        config.surfaces[0].calls,
        vec![SurfaceCallRaw {
            instance: "menu".to_string(),
            port: "lookup".to_string(),
            target_instance: "geo".to_string(),
            target_port: "resolve".to_string(),
        }]
    );
    assert_eq!(config.surfaces[0].subscriptions, vec![]);
    assert_eq!(config.surfaces[0].outputs, vec![]);
}

/// Stated as the whole subscription/output/io triple rather than a `tool-results`
/// absence check, so a lowering arm that started synthesizing the inbox fails
/// here whichever of the three it synthesized it into.
#[test]
fn the_tool_result_inbox_port_never_reaches_the_lowered_consumer() {
    let config = config_from_dsl(concat!(
        "channel pushes at \"brenn:pushes\" {\n",
        "    push_depth = 8; retain_depth = 8; standing_retain_depth = 8;\n}\n",
        "channel outcomes at \"brenn:outcomes\" {\n",
        "    push_depth = 8; retain_depth = 8; standing_retain_depth = 8;\n}\n",
        "// ── packaged ──\n",
        "component Sync {\n    abi = processor; requires = [ports, tools];\n",
        "    in push-events;\n    in tool-results;\n    out outcomes;\n}\n",
        "// ── packaged ──\n",
        "new alice_sync: Sync {\n",
        "    grants = [ports, tools];\n",
        "    tool git-repo-pull {}\n",
        "    in push-events <- pushes;\n",
        "    out outcomes -> outcomes;\n",
        "}\n",
    ));
    let consumer = &config.wasm_consumers[0];
    assert_eq!(
        consumer.subscriptions,
        vec![WasmConsumerSubscriptionRaw {
            channel: Some("brenn:pushes".to_string()),
            port: "push-events".to_string(),
            push_depth: None,
            retain_depth: None,
            noise: None,
            wake_min: None,
            amplification: None,
            non_text: false,
        }]
    );
    assert_eq!(
        consumer.outputs,
        vec![WasmConsumerOutputRaw {
            port: "outcomes".to_string(),
            channel: Some("brenn:outcomes".to_string()),
            urgency: None,
            publish_per_activation: None,
            publish_capacity: None,
            non_text: false,
            mqtt: Default::default(),
        }]
    );
    assert_eq!(consumer.io_ports, vec![]);
    // The inbox is an `in` port, so it is not in the outbound vocabulary either.
    assert_eq!(consumer.declared_out_ports, vec!["outcomes".to_string()]);
    assert_eq!(
        consumer.tool_grants,
        vec![crate::tools::config::ToolGrantRaw {
            tool: "git-repo-pull".to_string(),
            acl: vec![],
            rate_limit: None,
        }]
    );
}

/// A `link` lowers to a `[[link]]` whose endpoints carry their roles and, on
/// the subscribing halves, the window their own port declarations state.
///
/// Written across the wire — a backend consumer and a surface-placed instance —
/// because that is the shape whose two host arms differ, and every binding
/// direction rides along.
#[test]
fn a_link_lowers_to_its_endpoint_set() {
    let document = format!(
        concat!(
            "// ── packaged ──\n",
            "component Feeder {{\n{}\n    out events;\n}}\n",
            "// ── packaged ──\n",
            "// ── packaged ──\n",
            "component Panel {{\n{}\n    in feed;\n    io chatter;\n}}\n",
            "// ── packaged ──\n",
            "/// Frames the feeder hands the panel.\n",
            // The description an operator reads keeps the author's shape:
            // a deeper indent inside the doc block survives lowering.
            "///     wire format: one frame per event\n",
            "link relay;\n",
            "surface desk {{\n",
            // The surface states no rights: what a link's endpoints need is
            // injected at boot, once the channel it places exists.
            "    grants = [];\n",
            "    new view: Panel {{\n        chrome = true;\n",
            "        grants = [ports];\n",
            "        in feed <- relay {{ push_depth = 8; retain_depth = 16; }}\n",
            "        io chatter <-> relay {{ push_depth = 2; retain_depth = 4; }}\n",
            "    }}\n",
            "}}\n",
            "new feeder: Feeder {{\n",
            "    grants = [ports];\n",
            "    out events -> relay;\n",
            "}}\n",
        ),
        processor_needs!("ports"),
        processor_needs!("ports"),
    );
    let config = config_from_dsl(&document);
    assert_eq!(
        config.links,
        vec![LinkConfigRaw {
            link: "relay".to_string(),
            description: Some(
                "Frames the feeder hands the panel.\n    wire format: one frame per event"
                    .to_string()
            ),
            endpoints: vec![
                LinkEndpointRaw {
                    host: LinkHostRaw::Wasm {
                        slug: "feeder".to_string(),
                    },
                    port: "events".to_string(),
                    publishes: true,
                    subscribes: false,
                    io_port: false,
                    push_depth: None,
                    retain_depth: None,
                    non_text: false,
                },
                LinkEndpointRaw {
                    host: LinkHostRaw::Surface {
                        slug: "desk".to_string(),
                        instance: "view".to_string(),
                    },
                    port: "feed".to_string(),
                    publishes: false,
                    subscribes: true,
                    io_port: false,
                    push_depth: Some(Depth::Bounded(8)),
                    retain_depth: Some(Depth::Bounded(16)),
                    non_text: false,
                },
                LinkEndpointRaw {
                    host: LinkHostRaw::Surface {
                        slug: "desk".to_string(),
                        instance: "view".to_string(),
                    },
                    port: "chatter".to_string(),
                    publishes: true,
                    subscribes: true,
                    io_port: true,
                    push_depth: Some(Depth::Bounded(2)),
                    retain_depth: Some(Depth::Bounded(4)),
                    non_text: false,
                },
            ],
        }],
    );
    // Every link-bound port lowers channel-less: boot places the ring.
    assert!(config.wasm_consumers[0].outputs[0].channel.is_none());
    assert!(config.surfaces[0].subscriptions[0].channel.is_none());
    assert!(config.surfaces[0].io_ports[0].channel.is_none());
}

// ── claude profiles ──────────────────────────────────────────────────────────

/// The declared profiles of a document that states nothing else.
fn profiles_of(document: &str) -> BTreeMap<String, ClaudeProfileRaw> {
    config_from_dsl(document).claude_profiles
}

/// A token profile at `path`, as lowering settles it.
fn token_profile(path: &str, expires: Option<&str>) -> ClaudeProfileRaw {
    ClaudeProfileRaw {
        credential: ClaudeCredentialFile::OauthToken(PathBuf::from(path)),
        expires: expires.map(|date| date.parse().expect("an ISO date")),
    }
}

/// The settings of the API-key profile `name`.
fn key_settings<'a>(
    profiles: &'a BTreeMap<String, ClaudeProfileRaw>,
    name: &str,
) -> &'a KeyProfileSettings {
    match &profiles[name].credential {
        ClaudeCredentialFile::ApiKey { settings, .. } => settings,
        ClaudeCredentialFile::OauthToken(_) => panic!("`{name}` is a token profile"),
    }
}

/// The body-less form states a whole profile: the name is the identity and the
/// path follows the convention.
#[test]
fn a_body_less_profile_takes_the_conventional_token_path() {
    assert_eq!(
        profiles_of(
            r#"
claude_defaults { profile_token_dir = "/home/alice/.secrets"; }

claude_profile main;
"#
        ),
        BTreeMap::from([(
            "main".to_string(),
            token_profile("/home/alice/.secrets/claude-profile-main.token", None),
        )]),
    );
}

/// The convention is read wherever `claude_defaults` sits, including below the
/// profiles it applies to.
#[test]
fn the_token_dir_applies_to_profiles_written_above_it() {
    let profiles = profiles_of(
        r#"
claude_profile main;

claude_defaults { profile_token_dir = "/home/alice/.secrets"; }
"#,
    );
    assert_eq!(
        profiles["main"].credential,
        ClaudeCredentialFile::OauthToken(PathBuf::from(
            "/home/alice/.secrets/claude-profile-main.token"
        )),
    );
}

/// A written path is the path, convention or no convention.
#[test]
fn a_written_token_file_wins_over_the_convention() {
    let profiles = profiles_of(
        r#"
claude_defaults { profile_token_dir = "/home/alice/.secrets"; }

claude_profile legacy { token_file = "/srv/old-secrets/claude-legacy.token"; }
"#,
    );
    assert_eq!(
        profiles["legacy"].credential,
        ClaudeCredentialFile::OauthToken(PathBuf::from("/srv/old-secrets/claude-legacy.token")),
    );
}

/// `expires` is an ISO date, parsed here so a typo is a diagnostic rather than
/// a note nobody reads.
#[test]
fn an_expiry_date_lowers_as_a_date() {
    let profiles =
        profiles_of(r#"claude_profile spare { token_file = "/s/t"; expires = "2027-09-01"; }"#);
    assert_eq!(
        profiles["spare"].expires,
        Some("2027-09-01".parse().expect("an ISO date")),
    );
}

#[test]
fn a_malformed_expiry_date_is_refused() {
    let diagnostic =
        refusal(r#"claude_profile spare { token_file = "/s/t"; expires = "next tuesday"; }"#);
    assert!(
        diagnostic.message.contains("`expires`") && diagnostic.message.contains("ISO date"),
        "{}",
        diagnostic.render(),
    );
}

/// Neither a path nor a convention means no token to read, and the refusal
/// names both ways out.
#[test]
fn a_profile_with_no_path_and_no_token_dir_is_refused() {
    let diagnostic = refusal("claude_profile main;");
    assert!(
        diagnostic.message.contains("token_file")
            && diagnostic.message.contains("profile_token_dir"),
        "{}",
        diagnostic.render(),
    );
}

/// Two names for one account is a mistake: the profile name is what identifies
/// an account everywhere downstream.
#[test]
fn two_profiles_reading_one_token_file_are_refused() {
    let diagnostic = refusal(
        r#"
claude_profile main { token_file = "/home/alice/.secrets/claude.token"; }

claude_profile spare { token_file = "/home/alice/.secrets/claude.token"; }
"#,
    );
    assert!(
        diagnostic.message.contains("same credential file"),
        "{}",
        diagnostic.render(),
    );
}

/// The collision is on the settled path, so a written path colliding with a
/// defaulted one is refused too.
#[test]
fn a_written_path_colliding_with_a_defaulted_one_is_refused() {
    let diagnostic = refusal(
        r#"
claude_defaults { profile_token_dir = "/home/alice/.secrets"; }

claude_profile main;

claude_profile spare { token_file = "/home/alice/.secrets/claude-profile-main.token"; }
"#,
    );
    assert!(
        diagnostic.message.contains("same credential file"),
        "{}",
        diagnostic.render(),
    );
}

/// A key profile states its key file; everything else it may state has a
/// default.
#[test]
fn a_key_profile_lowers_with_its_defaults() {
    let profiles = profiles_of(
        r#"claude_profile work-key { api_key_file = "/home/alice/.secrets/work.key"; }"#,
    );
    assert_eq!(
        profiles["work-key"],
        ClaudeProfileRaw {
            credential: ClaudeCredentialFile::ApiKey {
                path: PathBuf::from("/home/alice/.secrets/work.key"),
                settings: KeyProfileSettings {
                    budget_usd: None,
                    reset_tz: chrono_tz::UTC,
                    exhausted_markers: vec!["credit balance is too low".to_string()],
                },
            },
            expires: None,
        },
    );
}

/// The token-dir convention names a token file; it never turns a key profile
/// into a token profile.
#[test]
fn a_key_profile_ignores_the_token_dir_convention() {
    let profiles = profiles_of(
        r#"
claude_defaults { profile_token_dir = "/home/alice/.secrets"; }

claude_profile work-key { api_key_file = "/srv/keys/work.key"; budget_usd = 20; }
"#,
    );
    assert_eq!(
        profiles["work-key"].credential.path(),
        std::path::Path::new("/srv/keys/work.key"),
    );
    assert_eq!(key_settings(&profiles, "work-key").budget_usd, Some(20.0),);
}

#[test]
fn a_profile_naming_both_files_is_refused() {
    let diagnostic =
        refusal(r#"claude_profile both { token_file = "/s/t"; api_key_file = "/s/k"; }"#);
    assert!(
        diagnostic.message.contains("token_file")
            && diagnostic.message.contains("api_key_file")
            && diagnostic.message.contains("one credential"),
        "{}",
        diagnostic.render(),
    );
}

/// The accounting attrs mean nothing for a subscription, so stating one on a
/// token profile is a mistake, whether the path is written or conventional.
#[test]
fn key_only_attrs_on_a_token_profile_are_refused() {
    for attr in [
        "budget_usd = 5.0;",
        r#"reset_tz = "UTC";"#,
        r#"exhausted_markers = ["x"];"#,
    ] {
        for body in [format!(r#"token_file = "/s/t"; {attr}"#), attr.to_string()] {
            let document = format!(
                "claude_defaults {{ profile_token_dir = \"/s\"; }}\n\nclaude_profile main {{ {body} }}\n"
            );
            let diagnostic = sole_refusal(&document);
            let key = attr.split(' ').next().expect("the attr's key");
            assert!(
                diagnostic.message.contains(key) && diagnostic.message.contains("API-key profile"),
                "{body}: {}",
                diagnostic.render(),
            );
        }
    }
}

#[test]
fn a_budget_that_is_not_a_positive_amount_is_refused() {
    for budget in ["0", "0.0", "-5.0"] {
        let diagnostic = refusal(&format!(
            r#"claude_profile k {{ api_key_file = "/s/k"; budget_usd = {budget}; }}"#
        ));
        assert!(
            diagnostic.message.contains("budget_usd") && diagnostic.message.contains("above zero"),
            "{budget}: {}",
            diagnostic.render(),
        );
    }
}

#[test]
fn a_budget_that_is_not_a_number_is_refused() {
    let diagnostic =
        refusal(r#"claude_profile k { api_key_file = "/s/k"; budget_usd = "fifty"; }"#);
    assert!(
        diagnostic.message.contains("budget_usd") && diagnostic.message.contains("a number"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn an_unknown_reset_zone_is_refused() {
    let diagnostic =
        refusal(r#"claude_profile k { api_key_file = "/s/k"; reset_tz = "Mars/Olympus"; }"#);
    assert!(
        diagnostic.message.contains("reset_tz") && diagnostic.message.contains("Mars/Olympus"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn a_reset_zone_lowers_as_the_zone() {
    let profiles =
        profiles_of(r#"claude_profile k { api_key_file = "/s/k"; reset_tz = "Europe/Berlin"; }"#);
    assert_eq!(
        key_settings(&profiles, "k").reset_tz,
        chrono_tz::Europe::Berlin,
    );
}

#[test]
fn an_empty_marker_list_is_refused() {
    let diagnostic =
        refusal(r#"claude_profile k { api_key_file = "/s/k"; exhausted_markers = []; }"#);
    assert!(
        diagnostic.message.contains("exhausted_markers") && diagnostic.message.contains("empty"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn an_empty_marker_is_refused() {
    let diagnostic = refusal(
        r#"claude_profile k { api_key_file = "/s/k"; exhausted_markers = ["too low", ""]; }"#,
    );
    assert!(
        diagnostic.message.contains("empty marker"),
        "{}",
        diagnostic.render(),
    );
}

/// The collision check spans kinds: a key profile and a token profile reading
/// one file are two names for one credential.
#[test]
fn a_key_file_shared_with_a_token_profile_is_refused() {
    let diagnostic = refusal(
        r#"
claude_profile main { token_file = "/s/shared"; }

claude_profile work { api_key_file = "/s/shared"; }
"#,
    );
    assert!(
        diagnostic.message.contains("same credential file"),
        "{}",
        diagnostic.render(),
    );
}

/// A document with no `claude_profile` block declares no accounts, which is
/// every deployment until an operator adds one.
#[test]
fn a_document_with_no_profiles_declares_none() {
    assert!(profiles_of("claude_defaults { }").is_empty());
}

/// The body-less form is a grammar shape, not a licence: a kindword with
/// required attrs is refused written that way exactly as it is written `{}`.
#[test]
fn a_body_less_section_does_not_bypass_required_keys() {
    for document in ["container sandbox;", "container sandbox {}"] {
        let diagnostics = refusals(document);
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.message.contains("image")),
            "{document}: {:?}",
            diagnostics
                .iter()
                .map(|diagnostic| diagnostic.message.clone())
                .collect::<Vec<_>>(),
        );
    }
}

// ── an agent's accounts ──────────────────────────────────────────────────────

/// The two accounts and the goal channel every test below writes against,
/// followed by whatever the test's own agent body states.
fn document_with_profiles(agent_body: &str) -> String {
    format!(
        r#"
claude_profile main {{ token_file = "/s/main"; }}

claude_profile spare {{ token_file = "/s/spare"; }}

/// Which account the PA runs under. Latest wins.
channel cc_profile_pa at "brenn:cc-profile.alice-pa" {{
    push_depth = 1;
    retain_depth = 1;
    standing_retain_depth = 8;
}}

agent Assistant() {{
{agent_body}
}}

new alice: Assistant();
"#
    )
}

/// The lowered accounts of the sole agent of a document built that way.
fn app_profiles_of(agent_body: &str) -> Option<AppClaudeProfiles> {
    config_from_dsl(&document_with_profiles(agent_body))
        .apps
        .swap_remove(0)
        .claude_profiles
}

/// The sole refusal of a document built that way.
fn profile_refusal(agent_body: &str) -> Diagnostic {
    sole_refusal(&document_with_profiles(agent_body))
}

#[test]
fn an_agent_lowers_its_accounts_and_its_goal_channel() {
    assert_eq!(
        app_profiles_of(
            r#"
    claude_profiles = ["main", "spare"];
    claude_profile_goal = exact cc_profile_pa;
"#
        ),
        Some(AppClaudeProfiles {
            allowed: vec!["main".to_string(), "spare".to_string()],
            goal: Some("brenn:cc-profile.alice-pa".to_string()),
        }),
    );
}

/// The list is literals, so a `const` states it once for however many agents
/// share the same accounts.
#[test]
fn the_account_list_comes_from_a_const_as_readily_as_from_a_literal() {
    let config = config_from_dsl(
        r#"
claude_profile main { token_file = "/s/main"; }

claude_profile spare { token_file = "/s/spare"; }

const std_profiles = ["main", "spare"];

agent Assistant() {
    claude_profiles = std_profiles;
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        config.apps[0].claude_profiles,
        Some(AppClaudeProfiles {
            allowed: vec!["main".to_string(), "spare".to_string()],
            goal: None,
        }),
    );
}

/// An agent that states no accounts is every agent in every deployment that
/// declares none: no token at spawn, nothing to switch.
#[test]
fn an_agent_that_states_no_accounts_lowers_none() {
    assert_eq!(app_profiles_of("    model = \"sonnet\";"), None);
}

#[test]
fn a_goal_written_as_an_address_lowers_the_same_as_a_handle() {
    let profiles = app_profiles_of(
        r#"
    claude_profiles = ["main"];
    claude_profile_goal = exact "brenn:cc-profile.alice-pa";
"#,
    );
    assert_eq!(
        profiles.expect("the agent states accounts").goal,
        Some("brenn:cc-profile.alice-pa".to_string()),
    );
}

/// The account list is checked against the declared blocks: a name nothing
/// declares is a typo, and a typo would otherwise be a profile that resolves to
/// no token at boot.
#[test]
fn an_account_no_block_declares_is_refused() {
    let diagnostic = profile_refusal(r#"    claude_profiles = ["main", "spair"];"#);
    assert!(
        diagnostic.message.contains("`spair`") && diagnostic.message.contains("claude_profile"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn an_account_named_twice_is_refused() {
    let diagnostic = profile_refusal(r#"    claude_profiles = ["main", "main"];"#);
    assert!(
        diagnostic.message.contains("twice"),
        "{}",
        diagnostic.render(),
    );
}

/// An empty list is not "no accounts": it says the agent may use none, which
/// leaves the spawn path with nothing to resolve.
#[test]
fn an_empty_account_list_is_refused() {
    let diagnostic = profile_refusal("    claude_profiles = [];");
    assert!(
        diagnostic.message.contains("empty"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn a_goal_without_an_account_list_is_refused() {
    let diagnostic = profile_refusal("    claude_profile_goal = exact cc_profile_pa;");
    assert!(
        diagnostic.message.contains("claude_profiles"),
        "{}",
        diagnostic.render(),
    );
}

/// A goal is one channel. A prefix names a family, and a family has no latest
/// message.
#[test]
fn a_prefix_goal_is_refused() {
    let diagnostic = profile_refusal(
        r#"
    claude_profiles = ["main"];
    claude_profile_goal = prefix "brenn:cc-profile.";
"#,
    );
    assert!(
        diagnostic.message.contains("`prefix`") && diagnostic.message.contains("one channel"),
        "{}",
        diagnostic.render(),
    );
}

/// A bare handle in a value position resolves against the `const` scope, which
/// is why the goal is spelled as a matcher at all.
#[test]
fn a_bare_handle_goal_is_refused() {
    let diagnostic = profile_refusal(
        r#"
    claude_profiles = ["main"];
    claude_profile_goal = cc_profile_pa;
"#,
    );
    assert!(
        diagnostic.message.contains("cc_profile_pa"),
        "{}",
        diagnostic.render(),
    );
}

/// A plain string is not a channel reference either: it would name an address
/// nothing checked.
#[test]
fn a_plain_string_goal_is_refused() {
    let diagnostic = profile_refusal(
        r#"
    claude_profiles = ["main"];
    claude_profile_goal = "brenn:cc-profile.alice-pa";
"#,
    );
    assert!(
        diagnostic.message.contains("exact"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn a_goal_naming_an_undeclared_channel_is_refused() {
    let diagnostic = profile_refusal(
        r#"
    claude_profiles = ["main"];
    claude_profile_goal = exact "brenn:cc-profile.nobody";
"#,
    );
    assert!(
        diagnostic.message.contains("not a declared channel"),
        "{}",
        diagnostic.render(),
    );
}

/// The goal has to survive the restart that a profile change is: an ephemeral
/// channel forgets it.
#[test]
fn an_ephemeral_goal_channel_is_refused() {
    let diagnostic = sole_refusal(
        r#"
claude_profile main { token_file = "/s/main"; }

channel cc_profile_pa at "ephemeral:cc-profile.alice-pa" {
    push_depth = 1;
    retain_depth = 1;
}

agent Assistant() {
    claude_profiles = ["main"];
    claude_profile_goal = exact cc_profile_pa;
}

new alice: Assistant();
"#,
    );
    assert!(
        diagnostic.message.contains("not durable"),
        "{}",
        diagnostic.render(),
    );
}

/// The goal is the one message the mechanism reads from that window, so the
/// window is one deep. The channel's `push_depth` is nobody's business here:
/// a system subscriber takes both its depths from `retain_depth`.
#[test]
fn a_goal_channel_retained_other_than_once_is_refused() {
    for retain in ["0", "8", "unbounded"] {
        let document = format!(
            r#"
claude_profile main {{ token_file = "/s/main"; }}

channel cc_profile_pa at "brenn:cc-profile.alice-pa" {{
    push_depth = 0;
    retain_depth = {retain};
    standing_retain_depth = 8;
}}

agent Assistant() {{
    claude_profiles = ["main"];
    claude_profile_goal = exact cc_profile_pa;
}}

new alice: Assistant();
"#
        );
        let diagnostic = sole_refusal(&document);
        assert!(
            diagnostic.message.contains("retain_depth = 1"),
            "{retain}: {}",
            diagnostic.render(),
        );
    }
}

/// `push_depth = 0` on the goal channel is nothing to this subscriber: a system
/// participant's depths come from `retain_depth`.
#[test]
fn a_goal_channel_that_wakes_nobody_else_is_accepted() {
    let config = config_from_dsl(
        r#"
claude_profile main { token_file = "/s/main"; }

channel cc_profile_pa at "brenn:cc-profile.alice-pa" {
    push_depth = 0;
    retain_depth = 1;
    standing_retain_depth = 8;
}

agent Assistant() {
    claude_profiles = ["main"];
    claude_profile_goal = exact cc_profile_pa;
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        config.apps[0]
            .claude_profiles
            .as_ref()
            .expect("the agent states accounts")
            .goal
            .as_deref(),
        Some("brenn:cc-profile.alice-pa"),
    );
}

/// Under `--bare` Claude Code does not use the token, and what it bills when
/// handed a key is unestablished, so the profile the agent claims to run under
/// could be a lie — whatever the kinds of the profiles it may use.
#[test]
fn a_bare_agent_with_accounts_is_refused_whatever_their_kinds() {
    for allowed in [r#"["main"]"#, r#"["work"]"#, r#"["work", "main"]"#] {
        let diagnostic = sole_refusal(&format!(
            r#"
claude_profile main {{ token_file = "/s/main"; }}

claude_profile work {{ api_key_file = "/s/work"; }}

agent Assistant() {{
    claude_profiles = {allowed};
    cc_extra_args = ["--bare"];
}}

new alice: Assistant();
"#
        ));
        assert!(
            diagnostic.message.contains("--bare") && diagnostic.message.contains("API key"),
            "{allowed}: {}",
            diagnostic.render(),
        );
    }
}

/// Each outranking credential is refused individually. The token variable
/// is skipped here; it is refused unconditionally, tested below.
#[test]
fn an_agent_env_with_an_outranking_credential_and_accounts_is_refused() {
    for var in OUTRANKING_CREDENTIAL_VARS
        .iter()
        .filter(|var| **var != CLAUDE_OAUTH_TOKEN_VAR)
    {
        let diagnostic = profile_refusal(&format!(
            r#"
    claude_profiles = ["main"];
    env = {{ {var} = "k" }};
"#
        ));
        assert!(
            diagnostic.message.contains(var),
            "{var}: {}",
            diagnostic.render(),
        );
    }
}

/// The token variable is one of the outranking six, but it is refused
/// unconditionally, so a profiled agent gets that one diagnostic and not a
/// second saying the variable outranks itself.
#[test]
fn an_agent_env_naming_the_oauth_token_beside_accounts_is_refused_once() {
    let diagnostic = profile_refusal(
        r#"
    claude_profiles = ["main"];
    env = { CLAUDE_CODE_OAUTH_TOKEN = "x" };
"#,
    );
    assert!(
        diagnostic.message.contains("CLAUDE_CODE_OAUTH_TOKEN"),
        "{}",
        diagnostic.render(),
    );
    assert!(
        diagnostic.message.contains("never a token in the document"),
        "{}",
        diagnostic.render(),
    );
}

/// Without accounts nothing claims which account the agent runs under, so an
/// outranking credential in its `env` is the operator's business — the
/// local-backend case.
#[test]
fn an_agent_env_with_an_outranking_credential_and_no_accounts_is_accepted() {
    let config = config_from_dsl(
        r#"
agent Assistant() {
    env = {
        ANTHROPIC_AUTH_TOKEN = "local",
        ANTHROPIC_BASE_URL = "http://llm.example.com:8080",
    };
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        config.apps[0].env,
        BTreeMap::from([
            ("ANTHROPIC_AUTH_TOKEN".to_string(), "local".to_string()),
            (
                "ANTHROPIC_BASE_URL".to_string(),
                "http://llm.example.com:8080".to_string(),
            ),
        ]),
    );
}

/// A profiled agent's entrypoint variable is set from its profile's kind, so a
/// value in its `env` would be a line the process does not get.
#[test]
fn an_agent_env_naming_the_entrypoint_beside_accounts_is_refused() {
    let diagnostic = profile_refusal(
        r#"
    claude_profiles = ["main"];
    env = { CLAUDE_CODE_ENTRYPOINT = "brenn" };
"#,
    );
    assert!(
        diagnostic.message.contains(CLAUDE_CODE_ENTRYPOINT_VAR),
        "{}",
        diagnostic.render(),
    );
    assert!(
        diagnostic.message.contains("Drop it from `env`"),
        "{}",
        diagnostic.render(),
    );
}

/// Without accounts Brenn cannot tell which kind of login the agent's home
/// holds, so the entrypoint in its `env` reaches the process as stated.
#[test]
fn an_agent_env_naming_the_entrypoint_without_accounts_is_accepted() {
    let config = config_from_dsl(
        r#"
agent Assistant() {
    env = { CLAUDE_CODE_ENTRYPOINT = "brenn" };
}

new alice: Assistant();
"#,
    );
    assert_eq!(
        config.apps[0].env,
        BTreeMap::from([("CLAUDE_CODE_ENTRYPOINT".to_string(), "brenn".to_string())]),
    );
}

const EPOCH_CHANNEL: &str = r#"
channel cogsworth_epoch at "brenn:cogsworth.epoch" {
    push_depth = 1;
    retain_depth = 1;
    standing_retain_depth = 1;
}
"#;

/// The singleton, single-owner body every epoch test starts from, with `epoch_line` after it.
fn singleton_with(epoch_line: &str) -> String {
    format!(
        "    singleton = true;\n    compact_soft_pct = 75;\n    allowed_users = [\"alice\"];\n{epoch_line}"
    )
}

/// A document declaring `channel` and one agent whose body is `agent_body`.
fn document_with_epoch(channel: &str, agent_body: &str) -> String {
    format!(
        r#"
{channel}

agent Cogsworth() {{
{agent_body}
}}

new cogsworth: Cogsworth();
"#
    )
}

/// The lowered epoch address of the sole agent of a document built that way.
fn epoch_of(channel: &str, agent_body: &str) -> Option<String> {
    config_from_dsl(&document_with_epoch(channel, agent_body))
        .apps
        .swap_remove(0)
        .conversation_epoch
}

#[test]
fn a_singleton_agent_lowers_its_conversation_epoch() {
    assert_eq!(
        epoch_of(
            EPOCH_CHANNEL,
            &singleton_with("    conversation_epoch = exact cogsworth_epoch;")
        ),
        Some("brenn:cogsworth.epoch".to_string()),
    );
}

#[test]
fn an_epoch_written_as_an_address_lowers_the_same_as_a_handle() {
    assert_eq!(
        epoch_of(
            EPOCH_CHANNEL,
            &singleton_with(r#"    conversation_epoch = exact "brenn:cogsworth.epoch";"#)
        ),
        Some("brenn:cogsworth.epoch".to_string()),
    );
}

#[test]
fn an_agent_that_names_no_epoch_lowers_none() {
    assert_eq!(epoch_of(EPOCH_CHANNEL, &singleton_with("")), None);
}

/// Only a singleton has exactly one current conversation for an epoch to
/// decide; any other agent has a conversation list.
#[test]
fn an_epoch_on_a_non_singleton_agent_is_refused() {
    let diagnostic = sole_refusal(&document_with_epoch(
        EPOCH_CHANNEL,
        "    conversation_epoch = exact cogsworth_epoch;",
    ));
    assert!(
        diagnostic.message.contains("singleton = true"),
        "{}",
        diagnostic.render(),
    );
}

/// The epoch decides its owner's conversation; an agent with no single owner has none for it to decide.
#[test]
fn an_epoch_on_an_agent_open_to_every_user_is_refused() {
    let diagnostic = sole_refusal(&document_with_epoch(
        EPOCH_CHANNEL,
        "    singleton = true;\n    compact_soft_pct = 75;\n    conversation_epoch = exact cogsworth_epoch;",
    ));
    assert!(
        diagnostic
            .message
            .contains("exactly one `allowed_users` entry")
            && diagnostic.message.contains("names 0"),
        "{}",
        diagnostic.render(),
    );
}

/// The epoch decides its owner's conversation; an agent with no single owner has none for it to decide.
#[test]
fn an_epoch_on_an_agent_with_two_allowed_users_is_refused() {
    let diagnostic = sole_refusal(&document_with_epoch(
        EPOCH_CHANNEL,
        "    singleton = true;\n    compact_soft_pct = 75;\n    conversation_epoch = exact cogsworth_epoch;\n    allowed_users = [\"alice\", \"bob\"];",
    ));
    assert!(
        diagnostic
            .message
            .contains("exactly one `allowed_users` entry")
            && diagnostic.message.contains("names 2"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn an_epoch_channel_retained_other_than_once_is_refused() {
    let channel = r#"
channel cogsworth_epoch at "brenn:cogsworth.epoch" {
    push_depth = 1;
    retain_depth = 2;
    standing_retain_depth = 2;
}
"#;
    let diagnostic = sole_refusal(&document_with_epoch(
        channel,
        &singleton_with("    conversation_epoch = exact cogsworth_epoch;"),
    ));
    assert!(
        diagnostic.message.contains("retain_depth = 1")
            && diagnostic.message.contains("conversation_epoch"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn an_ephemeral_epoch_channel_is_refused() {
    let channel = r#"
channel cogsworth_epoch at "ephemeral:cogsworth.epoch" {
    push_depth = 1;
    retain_depth = 1;
}
"#;
    let diagnostic = sole_refusal(&document_with_epoch(
        channel,
        &singleton_with("    conversation_epoch = exact cogsworth_epoch;"),
    ));
    assert!(
        diagnostic.message.contains("not durable"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn a_prefix_epoch_is_refused() {
    let diagnostic = sole_refusal(&document_with_epoch(
        EPOCH_CHANNEL,
        &singleton_with(r#"    conversation_epoch = prefix "brenn:cogsworth.";"#),
    ));
    assert!(
        diagnostic.message.contains("`prefix`") && diagnostic.message.contains("one channel"),
        "{}",
        diagnostic.render(),
    );
}

#[test]
fn an_epoch_naming_an_undeclared_channel_is_refused() {
    let diagnostic = sole_refusal(&document_with_epoch(
        EPOCH_CHANNEL,
        &singleton_with(r#"    conversation_epoch = exact "brenn:cogsworth.nobody";"#),
    ));
    assert!(
        diagnostic.message.contains("not a declared channel"),
        "{}",
        diagnostic.render(),
    );
}

/// A surface written by three blocks lowers as one: the body's instances first,
/// then each contribution's in document order. A contributed component is
/// indistinguishable from a body one on the wire — instance, kind, chrome flag
/// and the hash of the file its class was declared in — which is what lets the
/// bindings document and the page manifest stay the shape they were.
///
/// The order is what the kernel compares documents by and what
/// `principal_send_budgets` walks, so it is asserted rather than sorted.
#[test]
fn a_surface_lowers_its_contributions_after_its_body_in_block_order() {
    assert_lowers(
        concat!(
            r#"
channel utterance at "ephemeral:alice-pod.utterance" {
    push_depth = 4;
    retain_depth = 16;
}

component Widget {
    "#,
            surface_any!(),
            r#"
    optional in heard;
}

surface alice_pod {
    slug = "alice-pod";
    grants = [subscribe];

    new shell: Widget {
        chrome = true;
        grants = [];
        in heard <- utterance;
    }
}

extend surface "alice-pod" {
    new second: Widget { grants = []; }
}

extend surface "alice-pod" {
    new third: Widget { grants = []; }
}
"#
        ),
        BrennConfig {
            channels: vec![ChannelConfigRaw {
                push_depth: Some(Depth::Bounded(4)),
                retain_depth: Some(Depth::Bounded(16)),
                ..channel_at("ephemeral:alice-pod.utterance")
            }],
            surfaces: vec![SurfaceConfigRaw {
                ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact(
                    "alice-pod.utterance".to_string(),
                )],
                components: vec![
                    SurfaceComponentRaw {
                        instance: Some("shell".to_string()),
                        chrome: true,
                        ..SurfaceComponentRaw::minimal("widget")
                    },
                    SurfaceComponentRaw {
                        instance: Some("second".to_string()),
                        ..SurfaceComponentRaw::minimal("widget")
                    },
                    SurfaceComponentRaw {
                        instance: Some("third".to_string()),
                        ..SurfaceComponentRaw::minimal("widget")
                    },
                ],
                subscriptions: vec![surface_input(
                    "shell",
                    "heard",
                    "ephemeral:alice-pod.utterance",
                )],
                ..surface("alice-pod", vec![AttachGrant::EphemeralSubscribe])
            }],
            ..Default::default()
        },
    );
}

/// A document with one client, one outcomes channel, and a top-level component
/// whose `state` port, declaring the parameter `device`, is bound by `binding`.
fn mqtt_output_document(binding: &str) -> String {
    format!(
        concat!(
            "mqtt_client broker {{ url = \"mqtts://broker.example.com:8883\"; }}\n",
            "channel device_outcomes at \"brenn:alice-outcomes\" {{\n",
            "    push_depth = 2;\n    retain_depth = 4;\n    standing_retain_depth = 4;\n}}\n",
            "channel scratch at \"brenn:alice-scratch\" {{\n",
            "    push_depth = 2;\n    retain_depth = 4;\n    standing_retain_depth = 4;\n}}\n",
            "// ── packaged ──\n",
            "component Emitter {{\n    {}\n    out state(device);\n}}\n",
            "// ── packaged ──\n",
            "new emitter: Emitter {{\n    grants = [ports];\n{}}}\n",
        ),
        processor_needs!("ports"),
        binding,
    )
}

/// The one output the document's consumer lowers to.
fn lowered_output(binding: &str) -> WasmConsumerOutputRaw {
    let config = config_from_dsl(&mqtt_output_document(binding));
    let [output] = config.wasm_consumers[0].outputs.as_slice() else {
        panic!("one output: {:?}", config.wasm_consumers[0].outputs);
    };
    output.clone()
}

#[test]
fn an_mqtt_output_lowers_its_five_keys_flat() {
    let output = lowered_output(concat!(
        "    out state -> \"mqtt:broker:devices/{device}/state\" {\n",
        "        qos = 1;\n        retain = true;\n        lifetime_secs = 3600;\n",
        "        outcomes = device_outcomes;\n        non_text = true;\n",
        "        reply_topic = \"devices/{device}/reply\";\n    }\n",
    ));
    assert_eq!(
        output,
        WasmConsumerOutputRaw {
            port: "state".to_string(),
            channel: Some("mqtt:broker:devices/{device}/state".to_string()),
            urgency: None,
            publish_per_activation: None,
            publish_capacity: None,
            non_text: true,
            mqtt: crate::messaging::config::MqttOutputKeysRaw {
                qos: Some(1),
                retain: Some(true),
                lifetime_secs: Some(crate::mqtt::outbound::MqttLifetime::Seconds(
                    std::num::NonZeroU32::new(3600).unwrap()
                )),
                outcomes: Some("brenn:alice-outcomes".to_string()),
                reply_topic: Some("devices/{device}/reply".to_string()),
            },
        }
    );
}

#[test]
fn an_mqtt_output_lives_forever_when_its_binding_says_so() {
    let output = lowered_output(
        "    out state -> \"mqtt:broker:devices/{device}\" { qos = 0; lifetime_secs = forever; }\n",
    );
    assert_eq!(
        output.mqtt.lifetime_secs,
        Some(crate::mqtt::outbound::MqttLifetime::Forever)
    );
    assert_eq!(output.mqtt.qos, Some(0));
    assert_eq!(output.mqtt.retain, None);
    assert_eq!(output.mqtt.outcomes, None);
    assert_eq!(output.mqtt.reply_topic, None);
    assert!(!output.non_text);
}

#[test]
fn an_mqtt_output_states_its_qos_and_its_lifetime() {
    for (missing, binding) in [
        (
            "qos",
            "    out state -> \"mqtt:broker:d/{device}\" { lifetime_secs = 60; }\n",
        ),
        (
            "lifetime_secs",
            "    out state -> \"mqtt:broker:d/{device}\" { qos = 1; }\n",
        ),
    ] {
        let refusal = refusal(&mqtt_output_document(binding));
        assert_eq!(
            refusal.message,
            format!(
                "the `state` port of consumer `emitter` is bound to MQTT and states no \
                 `{missing}`: an `out` port bound to `mqtt:` states its `qos` and its \
                 `lifetime_secs`, a count of seconds or `forever`"
            ),
        );
    }
}

#[test]
fn an_mqtt_output_refuses_each_out_of_range_value() {
    for (binding, needle) in [
        (
            "{ qos = 3; lifetime_secs = 60; }",
            "`qos`: 3 is not an MQTT QoS; expected 0, 1 or 2",
        ),
        (
            "{ qos = -1; lifetime_secs = 60; }",
            "`qos`: -1 is out of range for this key",
        ),
        (
            "{ qos = 1; lifetime_secs = 0; }",
            "`lifetime_secs`: 0 is not a lifetime",
        ),
        (
            "{ qos = 1; lifetime_secs = 4294967296; }",
            "`lifetime_secs`: 4294967296 is not a lifetime",
        ),
        (
            "{ qos = 1; lifetime_secs = never; }",
            "expected a count of seconds or the word `forever`",
        ),
        (
            "{ qos = 1; lifetime_secs = 60; retain = 1; }",
            "`retain`: expected a boolean",
        ),
        (
            "{ qos = 1; lifetime_secs = 60; reply_topic = 7; }",
            "`reply_topic`: expected a string",
        ),
    ] {
        let refusals = refusals(&mqtt_output_document(&format!(
            "    out state -> \"mqtt:broker:d/{{device}}\" {binding}\n"
        )));
        assert!(
            refusals
                .iter()
                .any(|refusal| refusal.message.contains(needle)),
            "{binding}: {}",
            render_all(&refusals)
        );
    }
}

#[test]
fn the_mqtt_keys_are_refused_on_a_channel_output() {
    let document = mqtt_output_document(
        "    out state -> scratch { qos = 1; retain = false; lifetime_secs = forever; outcomes = device_outcomes; reply_topic = \"d/r\"; }\n",
    );
    let refusals = refusals(&document);
    for key in ["qos", "retain", "lifetime_secs", "outcomes", "reply_topic"] {
        assert!(
            refusals.iter().any(|refusal| refusal.message
                == format!(
                    "`{key}` is not a key of the `state` port of consumer `emitter`; expected \
                     `urgency`, `publish_per_activation`, `publish_capacity` or `non_text`"
                )),
            "{key}: {}",
            render_all(&refusals)
        );
    }
    assert_eq!(refusals.len(), 5, "{}", render_all(&refusals));
}

/// A document with one client, one outcomes channel, and a surface whose
/// placed `widget` binds as `bindings` states, the surface granting `grants`.
fn surface_mqtt_document(grants: &str, bindings: &str) -> String {
    format!(
        concat!(
            "mqtt_client broker {{ url = \"mqtts://broker.example.com:8883\"; }}\n",
            "channel lamp_outcomes at \"brenn:alice-outcomes\" {{\n",
            "    push_depth = 2;\n    retain_depth = 4;\n    standing_retain_depth = 4;\n}}\n",
            "component Widget {{\n    {}\n    optional in state;\n    optional out command;\n}}\n",
            "surface alice_pod {{\n    grants = [{}];\n",
            "    new widget: Widget {{\n        chrome = true;\n        grants = [ports];\n{}    }}\n}}\n",
        ),
        processor_needs!("ports"),
        grants,
        bindings,
    )
}

#[test]
fn a_surface_mqtt_output_lowers_its_five_keys_flat() {
    let config = config_from_dsl(&surface_mqtt_document(
        "publish",
        concat!(
            "        out command -> \"mqtt:broker:home/lamp/set\" {\n",
            "            qos = 1;\n            retain = true;\n            lifetime_secs = 60;\n",
            "            outcomes = lamp_outcomes;\n            reply_topic = \"home/lamp/reply\";\n",
            "        }\n",
        ),
    ));
    let surface = &config.surfaces[0];
    let [output] = surface.outputs.as_slice() else {
        panic!("one output: {:?}", surface.outputs);
    };
    assert_eq!(
        *output,
        SurfaceOutputRaw {
            instance: "widget".to_string(),
            port: "command".to_string(),
            channel: Some("mqtt:broker:home/lamp/set".to_string()),
            urgency: None,
            publish_per_activation: None,
            publish_capacity: None,
            non_text: false,
            mqtt: crate::messaging::config::MqttOutputKeysRaw {
                qos: Some(1),
                retain: Some(true),
                lifetime_secs: Some(crate::mqtt::outbound::MqttLifetime::Seconds(
                    std::num::NonZeroU32::new(60).unwrap()
                )),
                outcomes: Some("brenn:alice-outcomes".to_string()),
                reply_topic: Some("home/lamp/reply".to_string()),
            },
        }
    );
    // The outcome destination is the surface's one publish entry; the
    // binding itself lowers none.
    assert_eq!(
        surface.publish_acl,
        [ChannelMatcherRaw::Exact("alice-outcomes".to_string())]
    );
    assert_eq!(surface.grants, [AttachGrant::Publish]);
}

#[test]
fn a_surface_mqtt_output_states_its_qos_and_its_lifetime() {
    for (missing, binding) in [
        (
            "qos",
            "        out command -> \"mqtt:broker:home/lamp/set\" { lifetime_secs = 60; }\n",
        ),
        (
            "lifetime_secs",
            "        out command -> \"mqtt:broker:home/lamp/set\" { qos = 1; }\n",
        ),
    ] {
        let refusal = refusal(&surface_mqtt_document("", binding));
        assert_eq!(
            refusal.message,
            format!(
                "the `command` port of instance `widget` of surface `alice_pod` is bound to MQTT \
                 and states no `{missing}`: an `out` port bound to `mqtt:` states its `qos` and \
                 its `lifetime_secs`, a count of seconds or `forever`"
            ),
        );
    }
}

#[test]
fn a_surface_mqtt_input_lowers_to_the_surfaces_subscribe_list() {
    let config = config_from_dsl(&surface_mqtt_document(
        "subscribe",
        concat!(
            "        in state <- \"mqtt:broker:home/lamp/state\" { push_depth = 1; retain_depth = 1; }\n",
            "        out command -> \"mqtt:broker:home/lamp/set\" { qos = 0; lifetime_secs = forever; }\n",
        ),
    ));
    let surface = &config.surfaces[0];
    assert_eq!(surface.grants, [AttachGrant::MqttSubscribe]);
    assert_eq!(
        surface.mqtt_subscribe_acl,
        [MqttMatcherRaw {
            client: "broker".to_string(),
            topic_filter: "home/lamp/state".to_string(),
        }]
    );
    let [subscription] = surface.subscriptions.as_slice() else {
        panic!("one subscription: {:?}", surface.subscriptions);
    };
    assert_eq!(
        subscription.channel.as_deref(),
        Some("mqtt:broker:home/lamp/state")
    );
}

#[test]
fn the_mqtt_keys_are_refused_on_a_surface_output() {
    let refusal = refusal(concat!(
        r#"
channel acks at "brenn:alice-acks" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}

component Widget {
    "#,
        processor_needs!("ports"),
        r#"
    out acks;
}

surface alice_pod {
    grants = [publish];

    new widget: Widget {
        chrome = true;
        grants = [ports];
        out acks -> acks { qos = 1; }
    }
}
"#
    ));
    assert_eq!(
        refusal.message,
        "`qos` is not a key of the `acks` port of instance `widget` of surface `alice_pod`; \
         expected `urgency`, `publish_per_activation`, `publish_capacity` or `non_text`"
    );
}
