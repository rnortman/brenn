//! The surface adapter: the probe as an ordinary page-placed instance.
//!
//! A mount here is `Input::ActivationRegistered` over a page with a bindings
//! document in force — the registration a component's own bring-up raises — and a
//! remount is the withdrawal and re-registration of the same instance id, which is
//! what a page reload does to every instance it holds.
//!
//! The page is the real [`SurfacePage`], driven through [`turn`]: real stores, a
//! real confined router carrying the surface's plane policy, real positions, the
//! real assembly and the real flush-on-ok. What the browser supplies and this
//! adapter supplies for it is the clock, the invocation, and the release deadline
//! the driver would have armed — none of which is hosting policy.
//!
//! # One instance per activation, from the first line
//!
//! The entry compiles the probe once and instantiates it **per call**, so the
//! contract's activation-scoped linear memory is what this adapter hosts under.
//! That pins the *contract*, not the page loader: the loader's lifetime policy is
//! TypeScript and is pinned by the vitest beside `processor-transplant.test.ts`.
//!
//! # Why every channel is `local:`
//!
//! A transportable channel's authority is the peer, so driving one here would mean
//! scripting a server rather than hosting a component — the script would be what
//! got tested. A page-confined channel's authority is the page itself, which is
//! the half under test, and its store outlives any one registration, so a message
//! parked on it is still parked across a remount exactly as a `brenn:` channel's
//! is on the backend.
//!
//! So [`EXCLUDED`] names the schemes a real page binds and this adapter does not,
//! each of them transportable, and that is what [`Host::schemes`] subtracts. Their
//! hosting on the surface is pinned by the e2e suite against a real server — the
//! `dev-stub` echo loop over an `ephemeral:` channel in the dev and e2e
//! assemblies — rather than by this adapter.

use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

use brenn_activation::sync::SyncAnswer;
use brenn_attach_client::Millis;
use brenn_attach_client::conn::AttachmentFacts;
use brenn_attach_client::driver::{flush_stamps, new_stamp};
use brenn_attach_client::router::{Origin, RouteOutcome, RouteRequest};
use brenn_attach_proto::SubscribeOutcome;
use brenn_envelope::grants::ProcessorContract;
use brenn_envelope::{GuestBody, MessageBody, Urgency};
use brenn_page_harness::{Kind, Page, Published, bus};
use brenn_surface_contract::ActivationError;
use brenn_surface_kernel::ActivationOutcome;
use brenn_surface_kernel::activation::ReadyActivation;
use brenn_surface_kernel::outward::{Completed, SyncCall};
use brenn_surface_kernel::page::SurfacePage;
use brenn_surface_kernel::publish_buffer::PublishBuffer;
use brenn_surface_kernel::turn::{self, Input};
use brenn_surface_schema::bindings::{
    BINDINGS_DOCUMENT_VERSION, BindingsDocument, PlatformSection,
};
use brenn_surface_schema::{
    Binding, ComponentEntry, ComponentGrant, LocalChannel, NoiseLevel, OutputBinding,
    Urgency as SchemaUrgency, WireChannel,
};

use brenn_envelope::ChannelScheme;
use brenn_envelope::grants::{ComponentHost, EntityKind, Plane, bindable_schemes};

use crate::{BODY_CAP, Host, MountSpec, Report, TrapDisposition, port, scenarios};

/// Workspace-relative, as every runfiles tree is laid out like the workspace.
const PROBE_WASM: &str = "brenn-wasm/target/components/brenn_processor_transplant.wasm";

/// The probe's specification, declaring grants and port vocabulary.
const PROBE_SPEC: &str = "config/specs/processor-transplant.brenn";

const PROBE: &str = "probe";

/// The chrome singleton every bindings document names. Declared and never
/// registered: the page owes an unregistered instance nothing, and the probe is
/// the only component this suite hosts.
const CHROME: &str = "chrome";

/// The channel the page's own wiring is retained on. Transportable, as it is on a
/// real page — nothing is ever delivered on it here, since the document is applied
/// directly.
const CONFIG_CHANNEL: &str = "ephemeral:site.surface.conf.bindings";

/// The identity an external publish is attributed to: not the probe, and not the
/// kernel either, which is what `Origin::Sub` of some other name means to the
/// plane policy.
const EXTERNAL: &str = "external";

/// Deep enough that no scenario's history is evicted before the probe is mounted
/// over it, so a short window is the binding's own cap and never the ring's.
const RING_DEPTH: u64 = 64;

/// Generous enough that no scenario meets a refusal: what a starved output does is
/// the budget suite's subject, not this one's.
const FILL_MT: u64 = 1_000_000_000;

/// The schemes a surface-placed component may bind that this adapter does not
/// drive. Every one of them is transportable, which is the whole reason: their
/// authority is the peer this adapter does not have.
const EXCLUDED: &[ChannelScheme] = &[
    ChannelScheme::Brenn,
    ChannelScheme::Ephemeral,
    ChannelScheme::Mqtt,
];

/// The channel a port is bound to, in the given scheme. The scheme is threaded
/// rather than spelled `local:` here so that the scheme a spec names is the
/// scheme the port is actually bound in: a run named for a scheme it did not
/// drive is the false confidence this suite exists to delete.
fn channel_for(scheme: ChannelScheme, port: &str) -> String {
    format!("{}probe/{port}", scheme.prefix())
}

/// The scheme every port a scenario does not vary is bound in.
///
/// Read off [`Host::schemes`] rather than written out, so the trait's statement
/// that the unvaried ports use the first entry stays true under a reordering of
/// that list instead of quietly becoming false.
fn default_scheme() -> ChannelScheme {
    Surface::schemes()[0]
}

/// One page-placed probe instance.
struct Surface {
    page: SurfacePage,
    /// The compiled artifact. Compiled once, instantiated per activation.
    kind: Kind,
    /// The operator config the probe reads — `tick_ms` where a scenario names one.
    config: BTreeMap<String, String>,
    /// Channel per port name, both directions.
    channels: HashMap<String, String>,
    /// The page's monotonic origin, which every `Millis` here is stated against.
    started: Instant,
    /// Highest report-channel sequence this adapter has already returned.
    read_through: u64,
    registered: bool,
    /// While set, `drain` reads reports without feeding [`Input::ReleaseDue`].
    releases_held: bool,
}

/// The attachment the page comes up under. No alert grant: the probe asks for
/// none.
fn facts() -> AttachmentFacts {
    AttachmentFacts {
        version: brenn_surface_schema::SURFACE_ATTACH_VERSION,
        participant_id: "surface:conf".to_string(),
        session_id: "s-conf".to_string(),
        heartbeat_secs: 20,
        // The reply cap is the body cap, and the suite's two adapters must agree
        // on the number: see `BODY_CAP`.
        max_body_bytes: BODY_CAP,
        max_frame_bytes: 256 * 1024,
        alert_granted: false,
        blobs: None,
    }
}

/// The wiring the spec describes, as a bindings document.
fn document(spec: &MountSpec) -> BindingsDocument {
    let mut subscriptions: Vec<Binding> = spec
        .inputs
        .iter()
        .map(|b| Binding {
            channel: channel_for(default_scheme(), b.port),
            instance: PROBE.to_string(),
            port: b.port.to_string(),
            push_depth: u64::from(b.push_depth),
            retain_depth: u64::from(b.retain_depth),
            noise: NoiseLevel::Metered,
        })
        .collect();
    let mut outputs: Vec<OutputBinding> = [port::OUT, port::REPORT]
        .into_iter()
        .map(|port| output_binding(default_scheme(), port))
        .collect();
    if let Some(scheme) = spec.tick {
        subscriptions.push(Binding {
            channel: channel_for(scheme, port::TICK),
            instance: PROBE.to_string(),
            port: port::TICK.to_string(),
            push_depth: 4,
            retain_depth: 8,
            noise: NoiseLevel::Metered,
        });
        outputs.push(output_binding(scheme, port::TICK));
    }
    let local_channels: Vec<LocalChannel> = subscriptions
        .iter()
        .map(|b| b.channel.clone())
        .chain(outputs.iter().map(|b| b.channel.clone()))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(|channel| LocalChannel {
            channel,
            ring_depth: RING_DEPTH,
            non_text: false,
        })
        .collect();
    // The scheme under test may be transportable, so every bound address
    // that crosses the wire is declared there too, text-only.
    let wire_channels: Vec<WireChannel> = local_channels
        .iter()
        .filter(|lc| brenn_surface_schema::wire_bound_address(&lc.channel))
        .map(|lc| WireChannel {
            channel: lc.channel.clone(),
            non_text: false,
            fetch_bytes: 0,
        })
        .collect();
    let mut declared_out_ports: Vec<String> =
        outputs.iter().map(|b| b.port.clone()).collect::<Vec<_>>();
    declared_out_ports.sort();
    BindingsDocument {
        v: BINDINGS_DOCUMENT_VERSION,
        components: vec![
            ComponentEntry {
                instance: PROBE.to_string(),
                kind: "processor-transplant".to_string(),
                parked_batch_depth: 2,
                config: BTreeMap::new(),
                grants: vec![
                    ComponentGrant::Ports,
                    ComponentGrant::Log,
                    ComponentGrant::Config,
                ],
                declared_out_ports,
                // The probe's specification declares one sync port, and the
                // document is where the page reads that declaration.
                sync_ports: vec![port::ASK.to_string()],
                call_ports: vec![],
                port_parameters: BTreeMap::new(),
                mqtt_typed_ports: BTreeMap::new(),
            },
            ComponentEntry {
                instance: CHROME.to_string(),
                kind: "chrome".to_string(),
                parked_batch_depth: 2,
                config: BTreeMap::new(),
                grants: vec![ComponentGrant::Ports],
                declared_out_ports: vec![],
                sync_ports: vec![],
                call_ports: vec![],
                port_parameters: BTreeMap::new(),
                mqtt_typed_ports: BTreeMap::new(),
            },
        ],
        subscriptions,
        outputs,
        local_channels,
        wire_channels,
        chrome_instance: CHROME.to_string(),
        platform: PlatformSection {
            geometry_channel: "brenn:site.surface.conf.geometry".to_string(),
            status_channel: "brenn:site.surface.conf.status".to_string(),
            status_interval_secs: 60,
            error_channel: None,
            error_report_floor: None,
        },
        calls: vec![],
    }
}

fn output_binding(scheme: ChannelScheme, port: &str) -> OutputBinding {
    OutputBinding {
        channel: channel_for(scheme, port),
        instance: PROBE.to_string(),
        port: port.to_string(),
        urgency: SchemaUrgency::Normal,
        fill_mt: FILL_MT,
        capacity_mt: FILL_MT,
    }
}

/// The wall clock, in the currency a release time is named in.
fn wall_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).expect("an instant after the epoch")
}

impl Surface {
    fn new(spec: &MountSpec) -> Surface {
        // The scheme a spec names is bound, not silently replaced: a scheme this
        // adapter drives nowhere must fail here rather than run under `local:`
        // and pass as a scheme it never touched.
        if let Some(scheme) = spec.tick {
            assert!(
                Surface::schemes().contains(&scheme),
                "the surface adapter drives no port in {scheme:?}; see EXCLUDED",
            );
        }
        let document = document(spec);
        let mut channels: HashMap<String, String> = HashMap::new();
        for binding in &document.subscriptions {
            channels.insert(binding.port.clone(), binding.channel.clone());
        }
        for binding in &document.outputs {
            channels.insert(binding.port.clone(), binding.channel.clone());
        }

        let mut page = SurfacePage::new(CONFIG_CHANNEL.to_string(), uuid::Uuid::from_u128(0xc0f));
        page.on_attached(facts());
        page.subs
            .on_subscribe_result(CONFIG_CHANNEL, SubscribeOutcome::Ok, 1, None)
            .expect("the config channel is pending");
        page.apply_config(&document.to_body(), Millis(0))
            .expect("the adapter's document applies");

        let mut config = BTreeMap::new();
        if let Some(tick_ms) = spec.tick_ms {
            config.insert("tick_ms".to_string(), tick_ms.to_string());
        }

        Surface {
            page,
            kind: Kind::compile(
                std::path::Path::new(PROBE_WASM),
                brenn_page_harness::Declared::from_spec(std::path::Path::new(PROBE_SPEC), None),
            ),
            config,
            channels,
            started: Instant::now(),
            read_through: 0,
            registered: false,
            releases_held: false,
        }
    }

    /// The driver's monotonic reading.
    fn now(&self) -> Millis {
        Millis(u64::try_from(self.started.elapsed().as_millis()).expect("a page-lifetime uptime"))
    }

    fn feed(&mut self, input: Input) {
        let (now, now_ms) = (self.now(), wall_ms());
        turn::on_input(&mut self.page, input, now, now_ms);
    }

    /// Assemble and invoke until nothing is ready, exactly as the runner's
    /// activations arm does.
    fn run_ready(&mut self) {
        // Bounded rather than `while`: a page that never stops being ready is the
        // bug this adapter would otherwise hang the suite on.
        for _ in 0..64 {
            let (now, now_ms) = (self.now(), wall_ms());
            let (ready, _effects) = turn::dispatch(&mut self.page, now, now_ms);
            let Some(ready) = ready else { return };
            let done = invoke(&self.kind, &self.config, ready);
            self.feed(Input::ActivationDone(Box::new(done)));
        }
        panic!("the page never stopped being ready");
    }

    /// The native caller's request path on this host: one `dispatch_sync`, the
    /// entry, and the completion, all on the caller's own stack.
    fn request(&mut self, port: &str, body: &str) -> SyncAnswer {
        let (now, now_ms) = (self.now(), wall_ms());
        let (dispatch, _effects) = turn::dispatch_sync(
            &mut self.page,
            SyncCall {
                instance: PROBE,
                port,
                body: &MessageBody::text(body),
                // A native caller is nobody's callee.
                chain: &[],
            },
            new_stamp(),
            now,
            now_ms,
        );
        // Both mappings are the kernel's own — this adapter drives the page's
        // seams and transcribes none of its rules.
        let ready = match dispatch.ready_or_answer() {
            Ok(ready) => ready,
            Err(answer) => return answer,
        };
        let done = invoke(&self.kind, &self.config, ready);
        let (now, now_ms) = (self.now(), wall_ms());
        // Read off the completion rather than off the outcome handed in: the
        // page is where a reply is ruled admissible, so an entry that replied
        // to a question nobody asked, or over the cap, is a trap here even
        // though its own return said ok.
        let (ruled, _effects) = turn::complete(&mut self.page, done, now, now_ms);
        turn::answer_for(ruled)
    }

    /// The reports the probe has published on its report channel since the last
    /// read.
    fn take_reports(&mut self) -> Vec<Report> {
        let channel = self.channels[port::REPORT].clone();
        let retained: Vec<(u64, String)> = self
            .page
            .stores
            .get(&channel)
            .expect("the report channel is declared by the adapter's document")
            .retained()
            .map(|(envelope, seq)| (seq, envelope.body.as_text().unwrap().to_owned()))
            .collect();
        // The ring holds the newest `RING_DEPTH` entries, so a full one may have
        // evicted a report this adapter never returned, and the store cannot tell
        // that apart from a quiet channel. Refuse instead: a lost report reads as
        // a missing activation, which is the misattribution this suite exists to
        // prevent. Both adapters must refuse on overflow over the same read shape;
        // see `RETAIN_DEPTH` in `backend.rs`.
        assert!(
            retained.len() < RING_DEPTH as usize
                || retained
                    .first()
                    .is_some_and(|(oldest, _)| *oldest <= self.read_through),
            "the report ring is full and no longer reaches what this adapter last \
             returned, so a report may have been evicted unread — raise RING_DEPTH",
        );
        let fresh: Vec<(u64, String)> = retained
            .into_iter()
            .filter(|(seq, _)| *seq > self.read_through)
            .collect();
        if let Some((seq, _)) = fresh.last() {
            self.read_through = *seq;
        }
        fresh.iter().map(|(_, body)| Report::parse(body)).collect()
    }
}

/// Instantiate the probe, drive the activation at it, and answer the completion
/// the page is owed.
///
/// A fresh [`Page`] and a fresh instance per call: the harness records what the
/// guest asked of its ports, and the calls are replayed into the activation's own
/// [`PublishBuffer`], which is the quota authority and the thing the page flushes.
fn invoke(kind: &Kind, config: &BTreeMap<String, String>, ready: ReadyActivation) -> Completed {
    let ReadyActivation {
        instance,
        generation,
        activation,
        mut buffer,
        ..
    } = ready;
    let mut harness = kind.instantiate(Page::with_config(config.clone()));
    let answer = harness.receive(&to_wit(&activation));

    let outcome = match answer {
        Ok(Ok(reply)) => ActivationOutcome::Ok(reply.map(|reply| GuestBody::Parts {
            content_type: reply.content_type,
            bytes: reply.bytes,
        })),
        Ok(Err(error)) => ActivationOutcome::Err(ActivationError {
            // Both arms are one fact to the page — the activation returned err —
            // and the text is the component's own account of it, never parsed.
            message: match error {
                bus::ReceiveError::MalformedEnvelope(detail) => {
                    format!("malformed envelope: {detail}")
                }
                bus::ReceiveError::ProcessingFailed(detail) => detail,
            },
        }),
        Err(trap) => ActivationOutcome::Trap(format!("{trap:#}")),
    };
    // Replayed whatever the outcome: the page discards the buffer of a failed
    // activation itself, and the buffer is where a publish is *charged*, so an err
    // that spent budget spends it here too.
    let accepted = replay(harness.page(), &mut buffer);

    Completed {
        instance,
        generation,
        outcome,
        buffer,
        stamps: flush_stamps(accepted),
    }
}

/// Replay the recording page's port calls into the activation's buffer, and answer
/// how many the buffer accepted — the count of stamps the flush needs.
///
/// The two records keep their own call order and are replayed publishes-first. The
/// probe publishes its report and its markers before it parks anything, so the
/// interleaving the harness does not preserve is one no scenario here can observe;
/// a suite that needed it would record an ordered call log instead.
fn replay(page: &mut Page, buffer: &mut PublishBuffer) -> usize {
    let mut accepted = 0;
    for Published { port, body, .. } in std::mem::take(&mut page.published) {
        buffer
            .publish(&port, guest_body(body))
            .unwrap_or_else(|fault| panic!("the probe's publish on {port} was refused: {fault:?}"));
        accepted += 1;
    }
    for Published {
        port,
        body,
        deliver_after,
    } in std::mem::take(&mut page.parked)
    {
        let deliver_after = deliver_after.expect("a parked record carries its release time");
        buffer
            .publish_deferred(&port, guest_body(body), deliver_after)
            .unwrap_or_else(|fault| panic!("the probe's park on {port} was refused: {fault:?}"));
        accepted += 1;
    }
    accepted
}

/// A body the guest handed the recording page, as the buffer takes a 0.2.0 one.
fn guest_body(body: brenn_page_harness::Body) -> GuestBody {
    GuestBody::Parts {
        content_type: body.content_type,
        bytes: body.bytes,
    }
}

/// A kernel-held body as the world carries it.
fn wit_body(body: &MessageBody) -> bus::Body {
    bus::Body {
        content_type: body.content_type().map(str::to_owned),
        bytes: body.as_bytes().to_vec(),
    }
}

/// The kernel's activation as the 0.2.0 world carries it: each envelope as its
/// header and its body, each parked body as it was handed over. The kernel's
/// own crossing builds this record in the browser alone, so the adapter lowers
/// it here from the same fields.
fn to_wit(activation: &brenn_surface_kernel::activation::PageActivation) -> bus::Activation {
    bus::Activation {
        ports: activation
            .ports
            .iter()
            .map(|window| bus::PortWindow {
                port: window.port.clone(),
                envelopes: window
                    .envelopes
                    .iter()
                    .map(|envelope| bus::Envelope {
                        header: envelope.to_header_json(),
                        body: wit_body(&envelope.body),
                    })
                    .collect(),
                new_from: window.new_from,
                // Saturating: the carrier counts in u64 and the world types
                // this u32, and a saturated count still says "you lost more
                // than you can count".
                dropped: brenn_activation::saturate_dropped(window.dropped),
            })
            .collect(),
        deferred: activation
            .deferred
            .iter()
            .map(|window| bus::DeferredWindow {
                port: window.port.clone(),
                entries: window
                    .entries
                    .iter()
                    .map(|entry| bus::DeferredEntry {
                        index: entry.index,
                        body: wit_body(&entry.payload),
                        deliver_after: entry.deliver_after,
                    })
                    .collect(),
            })
            .collect(),
        now: activation.now,
        sync: activation.sync.clone(),
    }
}

impl Host for Surface {
    fn schemes() -> &'static [ChannelScheme] {
        &[ChannelScheme::Local]
    }

    fn trap_disposition(&self) -> TrapDisposition {
        TrapDisposition::Terminal
    }

    async fn mount(&mut self) {
        assert!(!self.registered, "the probe is already in service");
        self.registered = true;
        self.feed(Input::ActivationRegistered {
            instance: PROBE.to_string(),
            contract: ProcessorContract::V0_2,
        });
    }

    async fn publish(&mut self, port: &str, body: &str) {
        let channel = self
            .channels
            .get(port)
            .unwrap_or_else(|| panic!("scenario published onto unbound port {port:?}"))
            .clone();
        let SurfacePage { router, stores, .. } = &mut self.page;
        let outcome = router.route(
            stores,
            RouteRequest {
                channel: &channel,
                origin: Origin::Sub(EXTERNAL),
                body: (body.to_string()).into(),
                stamp: new_stamp(),
                urgency: Urgency::Normal,
                deliver_after: None,
                parameters: Default::default(),
            },
        );
        assert!(
            matches!(outcome, RouteOutcome::Routed { .. }),
            "an external publish onto {channel} was not routed",
        );
    }

    async fn remount_after(&mut self, idle: std::time::Duration) {
        assert!(self.registered, "remount before mount");
        self.feed(Input::ActivationDeregistered {
            instance: PROBE.to_string(),
        });
        // No `Input::ReleaseDue` across the span: on a live page the driver's
        // release deadline belongs to the page that went away, so an entry
        // coming due inside it waits for the next one.
        tokio::time::sleep(idle).await;
        self.feed(Input::ActivationRegistered {
            instance: PROBE.to_string(),
            contract: ProcessorContract::V0_2,
        });
    }

    async fn sync_call(&mut self, port: &str, body: &str) -> SyncAnswer {
        self.request(port, body)
    }

    fn hold_releases(&mut self, hold: bool) {
        self.releases_held = hold;
    }

    async fn drain(&mut self) -> Vec<Report> {
        // What the driver's release deadline does on a live page: whatever is due
        // enters retention now.
        if !self.releases_held {
            self.feed(Input::ReleaseDue);
        }
        self.run_ready();
        self.take_reports()
    }

    fn quiescent(&self) -> Option<bool> {
        // Held releases are this adapter's own state, not the page's: answering
        // `true` from them would let `settle` return before it had waited for
        // the reports a scenario asked for, on this host and not on the other,
        // and the difference would read as a host divergence in a suite whose
        // whole question is whether the two hosts agree. So say nothing, and
        // spend the quiet period as the backend adapter does.
        if self.releases_held {
            return None;
        }
        // `drain` ran the turn loop to exhaustion, so the only thing that can
        // still make this page ready without an external publish is a parked
        // message reaching its release time. No parked message, nothing further
        // — stated exactly, rather than inferred from a wall-clock silence.
        Some(self.page.stores.next_release().is_none())
    }
}

/// One scenario against a fresh adapter, in one arm per shape. The spec is
/// built once and read by both the mount and the body, and the scheme-varied
/// arm's list is asserted to be [`Host::schemes`] entire.
macro_rules! surface_scenario {
    ($name:ident) => {
        #[tokio::test]
        async fn $name() {
            let spec = scenarios::$name::spec();
            let mut host = Surface::new(&spec);
            scenarios::$name::run(&mut host, &spec).await;
        }
    };
    ($name:ident, [$($run:ident => $scheme:expr),+ $(,)?]) => {
        /// One test per scheme, named for it, so a divergence is legible from
        /// the failing test's name rather than from a parameter in its body.
        mod $name {
            use super::*;

            $(
                #[tokio::test]
                async fn $run() {
                    let spec = scenarios::$name::spec_in($scheme);
                    let mut host = Surface::new(&spec);
                    scenarios::$name::run(&mut host, &spec).await;
                }
            )+

            #[test]
            fn covers_every_scheme() {
                assert_eq!(
                    &[$($scheme),+][..],
                    Surface::schemes(),
                    "every scheme the adapter says it drives is driven by a run \
                     of this scenario, in the adapter's own order",
                );
            }
        }
    };
}

surface_scenario!(mount_over_empty_channels);
surface_scenario!(mount_over_history);
surface_scenario!(sampled_only_wiring);
surface_scenario!(err_consumes);
surface_scenario!(trap_disposition);
surface_scenario!(state_does_not_survive);
surface_scenario!(a_sync_call_is_an_activation_plus_a_reply);
surface_scenario!(a_sync_call_consumes_queued_input);
surface_scenario!(a_reply_to_an_async_activation_is_a_trap);
surface_scenario!(an_oversize_reply_is_a_trap);

surface_scenario!(self_tick_chain, [local => ChannelScheme::Local]);
surface_scenario!(remount, [local => ChannelScheme::Local]);
surface_scenario!(due_tick_is_shown_at_mount, [local => ChannelScheme::Local]);

/// The scheme list is the adapter's claim about what it drives, tied to the
/// table the host is gated on by subtraction rather than by predicate: the full
/// surface row minus the schemes the header names as excluded. Deriving it as
/// "the confined subset" would stay `[Local]` under any widening and never fire;
/// subtracting a named list makes a new surface scheme a failure here until the
/// adapter either covers it or names it excluded for the same stated reason —
/// which the second assertion is: every exclusion is transportable.
#[test]
fn schemes_are_the_surface_row_minus_the_named_exclusions() {
    let row = bindable_schemes(
        EntityKind::Component(ComponentHost::Surface),
        Plane::Subscribe,
    );
    let kept: Vec<ChannelScheme> = row
        .iter()
        .copied()
        .filter(|scheme| !EXCLUDED.contains(scheme))
        .collect();
    assert_eq!(
        Surface::schemes(),
        kept,
        "the adapter drives the surface's bindable schemes minus its named exclusions",
    );
    for scheme in EXCLUDED {
        assert!(
            scheme
                .capabilities()
                .expect("an excluded scheme names a pub/sub channel")
                .transportable,
            "{scheme:?} is excluded because its authority is the peer, so it must be \
             transportable",
        );
    }
}
