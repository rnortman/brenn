//! Parity gates between the DSL's resolver key tables and the config structs
//! they admit keys for.
//!
//! Every other vocabulary the language carries is tied to its struct by the
//! exhaustive struct literals in lowering: a field added to a config struct
//! fails to compile where the literal builds it. A key table is a list of
//! strings, which no literal reaches, so the tie is made here instead. A field
//! added, removed or renamed fails to compile in the destructure below; a field
//! the DSL neither spells nor deliberately omits fails the assertion, named.

use brenn_dsl::resolve::{CONSUMER_KEYS, SURFACE_COMPONENT_KEYS};

use crate::messaging::config::{SurfaceComponentRaw, WasmConsumerConfigRaw};

/// Every field is either a key the DSL admits or a deliberate omission with a
/// reason; every key and every omission names a field.
fn assert_parity(what: &str, fields: &[&str], keys: &[&str], omitted: &[(&str, &str)]) {
    for field in fields {
        let spelled = keys.contains(field);
        let excused = omitted.iter().any(|(name, _)| name == field);
        assert!(
            spelled != excused,
            "{what}: field `{field}` is {} — a config field is either a DSL key or a \
             listed omission with a reason, never both and never neither",
            if spelled { "both" } else { "neither" },
        );
    }
    for name in keys.iter().chain(omitted.iter().map(|(name, _)| name)) {
        assert!(
            fields.contains(name),
            "{what}: `{name}` names no field of the config struct",
        );
    }
}

#[test]
fn surface_component_keys_account_for_every_field() {
    let fields = field_names!(SurfaceComponentRaw {
        kind,
        instance,
        spec_sha256,
        declared_out_ports,
        port_parameters,
        mqtt_typed_ports,
        sync_ports,
        call_ports,
        send_burst,
        send_refill_secs,
        parked_batch_depth,
        chrome,
        config,
        grants,
    });
    let omitted = [
        ("kind", "folds from the class name an instance names"),
        ("instance", "is the `new` handle"),
        (
            "spec_sha256",
            "is the class's declaring file's content hash",
        ),
        (
            "declared_out_ports",
            "is the class's declared port vocabulary, carried through lowering",
        ),
        (
            "port_parameters",
            "is the class's declared port parameters, carried through lowering",
        ),
        (
            "mqtt_typed_ports",
            "is the class's declared typed ports, carried through lowering",
        ),
        (
            "sync_ports",
            "is the class's declared sync vocabulary, carried through lowering",
        ),
        (
            "call_ports",
            "is the class's declared call vocabulary, carried through lowering",
        ),
    ];
    assert_parity(
        "surface component",
        &fields,
        &SURFACE_COMPONENT_KEYS,
        &omitted,
    );
}

#[test]
fn consumer_keys_account_for_every_field() {
    let fields = field_names!(WasmConsumerConfigRaw {
        slug,
        package,
        spec_sha256,
        declared_out_ports,
        port_parameters,
        mqtt_typed_ports,
        sync_ports,
        call_ports,
        calls,
        provides,
        grants,
        store_path,
        store_size_limit,
        subscriptions,
        outputs,
        io_ports,
        subscribe_acl,
        ephemeral_subscribe_acl,
        local_subscribe_acl,
        publish_acl,
        ephemeral_publish_acl,
        local_publish_acl,
        mqtt_publish_acl,
        mqtt_subscribe_acl,
        webhook_acl,
        config,
        activation_burst,
        activation_min_period_ms,
        fuel,
        mqtt_outputs,
        tool_grants,
    });
    let statement = "carried by a statement, not a key";
    let omitted = [
        ("calls", statement),
        ("subscriptions", statement),
        ("outputs", statement),
        ("io_ports", statement),
        ("subscribe_acl", statement),
        ("ephemeral_subscribe_acl", statement),
        ("local_subscribe_acl", statement),
        ("publish_acl", statement),
        ("ephemeral_publish_acl", statement),
        ("local_publish_acl", statement),
        ("mqtt_publish_acl", statement),
        ("mqtt_subscribe_acl", statement),
        ("webhook_acl", statement),
        ("mqtt_outputs", statement),
        ("tool_grants", statement),
        (
            "package",
            "is the class's declaring module, not a key the body states",
        ),
        (
            "spec_sha256",
            "is the class's declaring file's content hash",
        ),
        (
            "declared_out_ports",
            "is the class's declared port vocabulary, carried through lowering",
        ),
        (
            "port_parameters",
            "is the class's declared port parameters, carried through lowering",
        ),
        (
            "mqtt_typed_ports",
            "is the class's ports declared `on mqtt`, carried through lowering",
        ),
        (
            "sync_ports",
            "is the class's declared sync vocabulary, carried through lowering",
        ),
        (
            "call_ports",
            "is the class's declared call vocabulary, carried through lowering",
        ),
        (
            "provides",
            "is the class's `provide` statements, carried through lowering",
        ),
    ];
    assert_parity("consumer", &fields, &CONSUMER_KEYS, &omitted);
}
