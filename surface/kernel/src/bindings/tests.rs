use std::collections::BTreeMap;

use crate::test_support::bindings::{body_with_unknown_grant, call, imply_vocabularies};
use brenn_surface_schema::bindings::{
    BINDINGS_DOCUMENT_VERSION, BindingsDocument, PlatformSection,
};
use brenn_surface_schema::{
    Binding, ComponentEntry, LOCAL_LINK_STATE_CHANNEL, LOCAL_THEME_CHANNEL, LOCAL_TOAST_CHANNEL,
    LocalChannel, LogLevel, NoiseLevel, OutputBinding, Urgency, reserved_local_channel,
};

use super::AppliedBindings;
use brenn_envelope::grants::ComponentGrant;

const WIRE: &str = "brenn:site.bar.in";
const OTHER_WIRE: &str = "ephemeral:site.bar.signal";

fn component(instance: &str) -> ComponentEntry {
    ComponentEntry {
        instance: instance.to_string(),
        kind: "protobar".to_string(),
        parked_batch_depth: 4,
        config: BTreeMap::new(),
        grants: vec![],
        declared_out_ports: vec![],
        sync_ports: vec![],
        call_ports: vec![],
        port_parameters: BTreeMap::new(),
        mqtt_typed_ports: BTreeMap::new(),
    }
}

fn subscription(instance: &str, port: &str, channel: &str, push: u64, retain: u64) -> Binding {
    Binding {
        channel: channel.to_string(),
        instance: instance.to_string(),
        port: port.to_string(),
        push_depth: push,
        retain_depth: retain,
        noise: NoiseLevel::Metered,
    }
}

fn output(instance: &str, port: &str, channel: &str) -> OutputBinding {
    OutputBinding {
        channel: channel.to_string(),
        instance: instance.to_string(),
        port: port.to_string(),
        urgency: Urgency::Normal,
        fill_mt: 1_000,
        capacity_mt: 4_000,
    }
}

fn local(channel: &str) -> LocalChannel {
    LocalChannel {
        channel: channel.to_string(),
        ring_depth: reserved_local_channel(channel)
            .map(|r| r.ring_depth)
            .unwrap_or(3),
        non_text: false,
    }
}

/// Two components on one wire channel at different depths, a page-local plane,
/// and one output per component — enough shape for every index to have
/// something to say.
fn doc() -> BindingsDocument {
    imply_vocabularies(BindingsDocument {
        wire_channels: vec![],
        v: BINDINGS_DOCUMENT_VERSION,
        components: vec![component("p1"), component("p2"), component("chrome")],
        subscriptions: vec![
            subscription("p1", "in", WIRE, 8, 2),
            subscription("p2", "in", WIRE, 3, 9),
            subscription("chrome", "theme", LOCAL_THEME_CHANNEL, 1, 0),
        ],
        outputs: vec![
            output("p1", "out", OTHER_WIRE),
            output("p2", "out", LOCAL_THEME_CHANNEL),
        ],
        local_channels: vec![local(LOCAL_THEME_CHANNEL)],
        chrome_instance: "chrome".to_string(),
        platform: PlatformSection {
            geometry_channel: "brenn:site.surface.bar.geometry".to_string(),
            status_channel: "brenn:site.surface.bar.status".to_string(),
            status_interval_secs: 60,
            error_channel: Some("brenn:site.surface.bar.errors".to_string()),
            error_report_floor: Some(LogLevel::Warn),
        },
        calls: vec![],
    })
}

fn applied(doc: &BindingsDocument) -> AppliedBindings {
    AppliedBindings::apply(&doc.to_body()).expect("the fixture document applies")
}

fn refusal(doc: &BindingsDocument) -> String {
    AppliedBindings::apply(&doc.to_body()).expect_err("the document is refused")
}

/// The grant question is asked on the guest's synchronous path — once per
/// chained call — and answered off the index built with the rest of them, so a
/// grant is collected once and not compared per question.
#[test]
fn an_instances_grants_are_read_off_the_parsed_index() {
    let mut doc = doc();
    doc.components[0].grants = vec![ComponentGrant::Ports, ComponentGrant::Dom];
    let applied = applied(&doc);
    assert!(applied.instance_granted("p1", ComponentGrant::Dom));
    assert!(applied.instance_granted("p1", ComponentGrant::Ports));
    assert!(!applied.instance_granted("p1", ComponentGrant::Calls));
    assert!(
        !applied.instance_granted("p2", ComponentGrant::Dom),
        "a sibling's grants are its own"
    );
    assert!(
        !applied.instance_granted("stranger", ComponentGrant::Dom),
        "an instance this surface does not declare holds nothing"
    );
}

/// A grant word this build does not know is server/kernel skew, and it fails
/// the document parse whole rather than reaching the index as a guess.
#[test]
fn a_body_naming_an_unknown_grant_word_is_refused() {
    let refusal = AppliedBindings::apply(&body_with_unknown_grant(doc()))
        .expect_err("the document is refused");
    assert!(
        refusal.contains("telepathy"),
        "the refusal names the word: {refusal}"
    );
}

#[test]
fn a_document_the_schema_refuses_is_refused_here() {
    let mut doc = doc();
    doc.v = BINDINGS_DOCUMENT_VERSION + 1;
    assert!(
        refusal(&doc).contains("schema version"),
        "the schema's own refusal reaches the caller"
    );
}

#[test]
fn junk_that_does_not_parse_is_refused() {
    let err = AppliedBindings::apply("{").expect_err("junk is refused");
    assert!(err.contains("does not parse"), "{err}");
}

#[test]
fn a_repeated_component_instance_is_refused() {
    let mut doc = doc();
    doc.components.push(component("p1"));
    let err = refusal(&doc);
    assert!(err.contains("p1") && err.contains("twice"), "{err}");
}

#[test]
fn a_repeated_output_port_is_refused() {
    let mut doc = doc();
    doc.outputs.push(output("p1", "out", WIRE));
    let err = refusal(&doc);
    assert!(err.contains("p1/out") && err.contains("twice"), "{err}");
}

/// Two ports of one instance may publish onto different channels; only the same
/// port twice is ambiguous.
#[test]
fn a_second_port_on_one_instance_is_admitted() {
    let mut doc = doc();
    doc.outputs.push(output("p1", "alt", WIRE));
    doc.components[0].declared_out_ports.push("alt".to_string());
    doc.components[0].declared_out_ports.sort();
    let applied = applied(&doc);
    assert_eq!(
        applied.output("p1", "alt").map(|b| b.channel.as_str()),
        Some(WIRE)
    );
    assert_eq!(applied.outputs_of("p1").count(), 2);
}

/// Each instance's declared ports carry their forms: the parameters each
/// declares and whether it is typed.
#[test]
fn declared_ports_carry_their_forms() {
    let mut doc = doc();
    doc.outputs.push(output("p1", "alt", WIRE));
    doc.components[0].declared_out_ports.push("alt".to_string());
    doc.components[0].declared_out_ports.sort();
    doc.components[0].port_parameters = BTreeMap::from([(
        "alt".to_string(),
        vec!["lamp".to_string(), "room".to_string()],
    )]);
    doc.components[0].mqtt_typed_ports = BTreeMap::from([("alt".to_string(), None)]);
    let applied = applied(&doc);
    let declared = applied.declared_out_ports("p1");
    assert!(declared.contains("alt"));
    assert!(!declared.contains("ghost"));
    assert_eq!(
        declared.parameters("alt").iter().collect::<Vec<_>>(),
        ["lamp", "room"]
    );
    assert!(declared.is_typed("alt"));
    for port in doc.components[0]
        .declared_out_ports
        .iter()
        .filter(|p| *p != "alt")
    {
        assert!(declared.parameters(port).is_empty(), "{port}");
        assert!(!declared.is_typed(port), "{port}");
    }
    assert!(super::port_declares_parameters(&applied, "p1", "alt"));
    assert!(!super::port_declares_parameters(&applied, "p2", "alt"));
    assert!(!super::port_declares_parameters(&applied, "ghost", "alt"));
}

#[test]
fn components_read_back_by_instance() {
    let applied = applied(&doc());
    assert_eq!(
        applied.component("p2").map(|c| c.kind.as_str()),
        Some("protobar")
    );
    assert_eq!(
        applied.component("p2").map(|c| c.parked_batch_depth),
        Some(4)
    );
    assert!(applied.is_declared_instance("chrome"));
    assert!(!applied.is_declared_instance("nonesuch"));
    assert!(applied.component("nonesuch").is_none());
    assert_eq!(applied.components().len(), 3);
}

#[test]
fn the_chrome_singleton_and_the_platform_section_read_back() {
    let applied = applied(&doc());
    assert_eq!(applied.chrome_instance(), "chrome");
    assert!(applied.is_declared_instance(applied.chrome_instance()));
    assert_eq!(applied.platform().status_interval_secs, 60);
    assert_eq!(
        applied.platform().error_report_floor,
        Some(LogLevel::Warn),
        "the platform section is handed over whole"
    );
    assert_eq!(applied.local_channels().len(), 1);
}

#[test]
fn an_output_resolves_by_instance_and_port() {
    let applied = applied(&doc());
    let out = applied.output("p1", "out").expect("p1 publishes on out");
    assert_eq!(out.channel, OTHER_WIRE);
    assert_eq!(out.urgency, Urgency::Normal);
    assert!(applied.output("p1", "nonesuch").is_none());
    assert!(
        applied.output("chrome", "out").is_none(),
        "a port is resolved on its own instance, never a sibling's"
    );
}

/// [`doc`] with `p1` calling `p2`'s declared `resolve` port.
fn doc_with_call() -> BindingsDocument {
    let mut doc = doc();
    doc.components[0].call_ports = vec!["lookup".to_string()];
    doc.components[1].sync_ports = vec!["resolve".to_string()];
    doc.calls = vec![call("p1", "lookup", "p2", "resolve")];
    doc
}

/// A call resolves on the calling instance's own port; an unwired port resolves
/// to `None`.
#[test]
fn a_call_resolves_by_instance_and_port() {
    let applied = applied(&doc_with_call());
    let call = applied
        .call_target("p1", "lookup")
        .expect("p1 calls through lookup");
    assert_eq!(call.target_instance, "p2");
    assert_eq!(call.target_port, "resolve");
    assert!(applied.call_target("p1", "nonesuch").is_none());
    assert!(
        applied.call_target("p2", "lookup").is_none(),
        "a call port is resolved on its own instance, never a sibling's"
    );
    assert!(applied.call_target("stranger", "lookup").is_none());
}

/// A page whose document wires no call at all: every probe answers `None`
/// rather than panicking on a missing index.
#[test]
fn a_document_without_calls_resolves_none() {
    let applied = applied(&doc());
    assert!(applied.call_target("p1", "lookup").is_none());
}

/// The fan-out table: one arriving envelope is windowed for every binding on the
/// channel, each at its own depths.
#[test]
fn every_binding_on_a_channel_is_listed_in_declaration_order() {
    let applied = applied(&doc());
    let bound: Vec<_> = applied
        .inputs_on(WIRE)
        .map(|b| (b.instance.as_str(), b.push_depth, b.retain_depth))
        .collect();
    assert_eq!(bound, vec![("p1", 8, 2), ("p2", 3, 9)]);
    assert_eq!(applied.inputs_on(LOCAL_THEME_CHANNEL).count(), 1);
    assert_eq!(
        applied.inputs_on("brenn:site.bar.unbound").count(),
        0,
        "a channel nothing binds fans out to nobody"
    );
}

/// The depths stated on the wire are the max across the channel's readers, per
/// knob: p1 wants the deeper push window, p2 the deeper context.
#[test]
fn wire_depths_fold_both_knobs_across_the_channels_readers() {
    let applied = applied(&doc());
    let depths = applied
        .wire_depths(WIRE)
        .expect("the channel is subscribed");
    assert_eq!(depths.push_depth, 8);
    assert_eq!(depths.retain_depth, 9);
}

#[test]
fn a_confined_channel_is_not_subscribed_on_the_wire() {
    let applied = applied(&doc());
    assert!(applied.wire_depths(LOCAL_THEME_CHANNEL).is_none());
    let channels: Vec<_> = applied.wire_channels().map(|(c, _)| c).collect();
    assert_eq!(
        channels,
        vec![WIRE],
        "an output-only channel is not subscribed either"
    );
}

/// One store per channel, deep enough for the deepest window any binding on it
/// reads — the fold of `max(push, retain)` across readers.
#[test]
fn a_wire_channels_store_holds_the_deepest_window_bound_on_it() {
    let applied = applied(&doc());
    assert_eq!(applied.store_depth(WIRE), Some(9));
}

#[test]
fn a_declared_local_channel_gets_a_store_at_its_ring_depth() {
    let mut doc = doc();
    doc.local_channels.push(LocalChannel {
        channel: "local:page/scratch".to_string(),
        ring_depth: 5,
        non_text: false,
    });
    let applied = applied(&doc);
    assert_eq!(
        applied.store_depth("local:page/scratch"),
        Some(5),
        "a channel nothing binds is still hosted"
    );
}

/// The reserved depth is a floor, not a value: a deeper binding raises it.
#[test]
fn a_reserved_planes_contract_depth_floors_its_store() {
    let mut doc = doc();
    doc.local_channels.push(local(LOCAL_TOAST_CHANNEL));
    doc.subscriptions
        .push(subscription("chrome", "toast", LOCAL_TOAST_CHANNEL, 4, 0));
    doc.local_channels.push(local(LOCAL_LINK_STATE_CHANNEL));
    let applied = applied(&doc);
    assert_eq!(
        applied.store_depth(LOCAL_TOAST_CHANNEL),
        Some(4),
        "the toast plane retains nothing of its own, so its bindings size it"
    );
    assert_eq!(
        applied.store_depth(LOCAL_LINK_STATE_CHANNEL),
        Some(1),
        "an unbound control plane still holds its last value"
    );
    assert_eq!(
        applied.store_depth(LOCAL_THEME_CHANNEL),
        Some(1),
        "a binding shallower than the contract depth does not lower it"
    );
}

#[test]
fn every_stored_channel_is_listed_address_ordered() {
    let applied = applied(&doc());
    let stored: Vec<_> = applied.store_depths().collect();
    assert_eq!(stored, vec![(WIRE, 9), (LOCAL_THEME_CHANNEL, 1)]);
    assert!(applied.store_depth("brenn:site.bar.unbound").is_none());
}

/// The reload decision: same config, same bytes, no reload; a changed knob is a
/// changed body.
#[test]
fn same_wiring_is_byte_equality_of_the_delivered_bodies() {
    let first = applied(&doc());
    let again = applied(&doc());
    assert!(first.same_wiring_as(&again));
    assert_eq!(first.body(), doc().to_body());

    let mut changed = doc();
    changed.subscriptions[0].push_depth = 9;
    assert!(!first.same_wiring_as(&applied(&changed)));
}

/// The sizing refusals, driven against a stated bound: the real bound is
/// `usize::MAX`, which a 64-bit build's `u64` depths never exceed, so a native
/// test can only reach these branches through the bounded entry point.
#[test]
fn a_depth_past_the_bound_is_unusable() {
    let deep = subscription("p1", "in", WIRE, 9, 0);
    let err = super::check_sizable_within(&deep, 8).expect_err("9 does not fit a bound of 8");
    assert!(err.contains("unusable push_depth: 9"), "{err}");

    let wide = subscription("p1", "in", WIRE, 0, 9);
    let err = super::check_sizable_within(&wide, 8).expect_err("9 does not fit a bound of 8");
    assert!(err.contains("unusable retain_depth: 9"), "{err}");

    assert!(
        super::check_sizable_within(&subscription("p1", "in", WIRE, 8, 8), 8).is_ok(),
        "the bound itself is usable"
    );
}

/// A field no accessor indexes is still reachable — the document is held, not
/// consumed.
#[test]
fn the_parsed_document_is_kept() {
    let applied = applied(&doc());
    assert_eq!(applied.document().v, BINDINGS_DOCUMENT_VERSION);
    assert_eq!(applied.document().subscriptions.len(), 3);
}

#[test]
fn channel_carries_admits_text_everywhere_and_non_text_where_declared() {
    use super::channel_carries;
    use brenn_envelope::MessageBody;

    let untyped = MessageBody::text("a,b");
    let typed = MessageBody::from_parts(Some("text/csv"), b"a,b").expect("typed text");
    let binary = MessageBody::from_parts(Some("image/jpeg"), &[0xff, 0xd8]).expect("binary");
    for declared in [false, true] {
        assert!(channel_carries(declared, &untyped), "untyped, {declared}");
        assert!(channel_carries(declared, &typed), "typed text, {declared}");
    }
    assert!(channel_carries(true, &binary));
    assert!(!channel_carries(false, &binary));
}

#[test]
fn carries_non_text_answers_the_documents_declaration() {
    const BLOB: &str = "local:page/blob";
    const NOTES: &str = "local:page/notes";
    let applied = applied_with_blob(true);
    assert!(applied.carries_non_text(BLOB));
    assert!(!applied.carries_non_text(NOTES), "declared text-only");
    assert!(!applied.carries_non_text(WIRE), "a wire channel");
    assert!(
        !applied.carries_non_text("local:page/undeclared"),
        "a channel the document does not name"
    );
    assert!(
        !applied.same_wiring_as(&applied_with_blob(false)),
        "the declaration is part of the wiring"
    );
}

/// The wire table is the other half of the declaration: a transportable channel
/// it declares `non_text` answers so, one it declares text-only does not, and
/// the flag is part of the wiring.
#[test]
fn carries_non_text_answers_the_wire_tables_declaration() {
    let declared_with = |non_text: bool| {
        let mut document = doc();
        let entry = document
            .wire_channels
            .iter_mut()
            .find(|w| w.channel == OTHER_WIRE)
            .expect("the fixture's output channel has a wire entry");
        entry.non_text = non_text;
        applied(&document)
    };
    let declared = declared_with(true);
    assert!(declared.carries_non_text(OTHER_WIRE));
    assert!(!declared.carries_non_text(WIRE), "declared text-only");
    assert!(
        !declared.carries_non_text("ephemeral:site.bar.undeclared"),
        "a channel the document does not name"
    );
    let text_only = declared_with(false);
    assert!(!text_only.carries_non_text(OTHER_WIRE));
    assert!(
        !declared.same_wiring_as(&text_only),
        "the declaration is part of the wiring"
    );
}

/// The fetch bound is indexed per channel off the wire table: a channel whose
/// entry states one answers it, every other channel answers 0, and the bound
/// is part of the wiring.
#[test]
fn fetch_bound_answers_the_wire_tables_bound_per_channel() {
    let bound_at = |fetch_bytes: u64| {
        let mut document = doc();
        document
            .wire_channels
            .iter_mut()
            .find(|w| w.channel == WIRE)
            .expect("the fixture's input channel has a wire entry")
            .fetch_bytes = fetch_bytes;
        applied(&document)
    };
    let gated = bound_at(4096);
    assert_eq!(gated.fetch_bound(WIRE), 4096);
    assert_eq!(gated.fetch_bound(OTHER_WIRE), 0, "its entry states 0");
    assert_eq!(gated.fetch_bound(LOCAL_THEME_CHANNEL), 0, "page-local");
    assert_eq!(
        gated.fetch_bound("ephemeral:site.bar.undeclared"),
        0,
        "a channel the document does not name"
    );
    let ungated = bound_at(0);
    assert_eq!(ungated.fetch_bound(WIRE), 0);
    assert!(
        !gated.same_wiring_as(&ungated),
        "the bound is part of the wiring"
    );
}

/// The standard document plus `local:page/blob`, declared or not.
fn applied_with_blob(non_text: bool) -> AppliedBindings {
    let mut document = doc();
    document.local_channels.push(LocalChannel {
        non_text,
        ..local("local:page/blob")
    });
    document.local_channels.push(local("local:page/notes"));
    applied(&document)
}

/// A component bound to MQTT in both directions: its input reads an `mqtt:`
/// channel, which the server declares `non_text`, and its output writes the
/// port channel its binding owns, declared as the binding states. The document
/// applies; the input is subscribed on the wire; the output resolves to the
/// port channel; and a byte body is carried on the input and refused on a
/// text-only output, as on any wire channel.
#[test]
fn a_component_bound_to_mqtt_both_ways_applies_and_is_held_to_its_declarations() {
    const STATE: &str = "mqtt:ha:home/lamp/state";
    const COMMAND: &str = "brenn:egress/mqtt/ha/surface/bar/lamp/command";
    use super::channel_carries;
    use brenn_envelope::MessageBody;

    let declared_with = |command_non_text: bool| {
        let mut document = doc();
        document.components.push(component("lamp"));
        document
            .subscriptions
            .push(subscription("lamp", "state", STATE, 1, 4));
        document.outputs.push(output("lamp", "command", COMMAND));
        document
            .wire_channels
            .push(brenn_surface_schema::WireChannel {
                channel: STATE.to_string(),
                non_text: true,
                fetch_bytes: 0,
            });
        document
            .wire_channels
            .push(brenn_surface_schema::WireChannel {
                channel: COMMAND.to_string(),
                non_text: command_non_text,
                fetch_bytes: 0,
            });
        applied(&imply_vocabularies(document))
    };
    let binary = MessageBody::from_parts(Some("image/jpeg"), &[0xff, 0xd8]).expect("binary");

    let text_only = declared_with(false);
    assert_eq!(
        text_only
            .wire_depths(STATE)
            .map(|d| (d.push_depth, d.retain_depth)),
        Some((1, 4)),
        "the MQTT input is subscribed on the wire"
    );
    assert_eq!(
        text_only
            .output("lamp", "command")
            .map(|o| o.channel.as_str()),
        Some(COMMAND)
    );
    assert!(text_only.carries_non_text(STATE));
    assert!(channel_carries(text_only.carries_non_text(STATE), &binary));
    assert!(!text_only.carries_non_text(COMMAND));
    assert!(
        !channel_carries(text_only.carries_non_text(COMMAND), &binary),
        "a text-only MQTT output refuses a byte body"
    );

    let bytes = declared_with(true);
    assert!(channel_carries(bytes.carries_non_text(COMMAND), &binary));
    assert!(
        !text_only.same_wiring_as(&bytes),
        "the output's declaration is part of the wiring"
    );
}

/// `webhook:` stays unbindable on a page in either direction.
#[test]
fn a_webhook_binding_is_refused_either_way() {
    const HOOK: &str = "webhook:deploys";
    let mut subscribed = doc();
    subscribed
        .subscriptions
        .push(subscription("p1", "hook", HOOK, 1, 1));
    assert!(!refusal(&imply_vocabularies(subscribed)).is_empty());
    let mut published = doc();
    published.outputs.push(output("p1", "hook", HOOK));
    assert!(!refusal(&imply_vocabularies(published)).is_empty());
}
