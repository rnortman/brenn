//! wasm-bindgen entry point and kernel-facing handle.
//!
//! Browser target only. [`start`] is the bootstrap's single entry into the
//! kernel: it installs the panic hook, reads the page's three surface metas,
//! builds a page and the front door onto it, spawns the [`SurfaceRunner`] over a
//! [`WebSysConnector`] and the kernel's event loop, and returns a
//! [`KernelHandle`] the bootstrap holds for its post-kernel error path.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use futures_util::StreamExt;
use uuid::Uuid;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::spawn_local;
use web_sys::Element;

use brenn_attach_client::conn::ConnConfig;
use brenn_attach_proto::VersionRange;
use brenn_envelope::grants::{ComponentGrant, ProcessorContract};
use brenn_envelope::{GuestBody, MessageBody};
use brenn_surface_schema::SURFACE_ATTACH_VERSION;

use crate::WebSysConnector;
use crate::front::{self, EventStream, SurfaceHandle};
use crate::page::SurfacePage;
use crate::runner::SurfaceRunner;
use crate::schema::LogLevel;
use crate::session::Event;

use crate::dom;
use crate::dom_host::DomHost;
use crate::logic::{ConnectIndicatorState, KernelAction, KernelCore, ProcessorRegistration};
use crate::publish_buffer::{GrantVerdict, ungranted_report};

const INITIAL_BACKOFF: Duration = Duration::from_secs(3);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Handshake timeout, covering transport-open through `Welcome`-received.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Multiple of the peer's advertised `heartbeat_secs` of inbound silence that
/// marks the attachment dead.
const LIVENESS_MULTIPLIER: u32 = 3;

/// Bring the kernel online and hand the bootstrap a handle to it.
///
/// Installs the kernel's panic hook (which dispatches `brenn-surface-reload` so
/// the bootstrap's capped reload heals a kernel death), reads `surface-slug`,
/// `brenn-build-id` and `surface-config-channel` from the page metas, derives
/// the connect URL from `window.location`, builds the page and its front door,
/// renders the initial `Connecting` connect indicator, and `spawn_local`s the
/// [`SurfaceRunner`] and the kernel's event loop. The event loop folds each
/// [`Event`] through [`KernelCore`] and applies the resulting actions to the DOM.
///
/// The three metas are the page's whole boot identity: which surface this is,
/// which served-asset build it was rendered by, and the channel its wiring is
/// retained on. Everything else the kernel runs on arrives as the bindings
/// document on that third address.
///
/// No `tracing` subscriber is installed, so every `tracing` event of this crate
/// and of `brenn-attach-client` is discarded on a page.
// TODO(surface-kernel-tracing-has-no-sink): some of those events are the only
// record of a loss; surface the ones an operator acts on.
#[wasm_bindgen]
pub fn start() -> KernelHandle {
    // The panic hook must be installed before anything can panic: a panic during
    // start() itself or the first synchronous stretch of a spawned task must land
    // on the bootstrap's already-installed reload listener.
    std::panic::set_hook(Box::new(|info| {
        dom::report_panic(&info.to_string());
    }));

    // Stamp the page-uptime origin as early as possible so a status report's
    // uptime measures from kernel start.
    dom::mark_page_start();

    let window = web_sys::window().expect("surface kernel: no window");
    let document = window.document().expect("surface kernel: no document");

    let slug = meta_content(&document, "surface-slug");
    let build_id = meta_content(&document, "brenn-build-id");
    let config_channel = meta_content(&document, "surface-config-channel");

    let location = window.location();
    let protocol = location
        .protocol()
        .expect("surface kernel: location has no protocol");
    let host = location
        .host()
        .expect("surface kernel: location has no host");

    let config = ConnConfig {
        url: crate::logic::connect_url(&protocol, &host, &slug, &build_id),
        // The build id doubles as the `Hello` ident: the peer logs it, and it is
        // the one string that identifies which assets this page was served.
        ident: build_id,
        initial_backoff: INITIAL_BACKOFF,
        max_backoff: MAX_BACKOFF,
        connect_timeout: CONNECT_TIMEOUT,
        liveness_multiplier: LIVENESS_MULTIPLIER,
        // Seeded from per-page entropy so a fleet reconnecting in lockstep after
        // a deploy restart decorrelates its reconnects.
        backoff_jitter_seed: crate::entropy::seed(),
        terminal_close_codes: crate::logic::ClosePolicy::terminal_codes(),
        // The surface route serves this one version, and the page moves with it.
        versions: VersionRange::exactly(SURFACE_ATTACH_VERSION),
    };
    // The page's store epoch, minted here for the same reason as the jitter seed:
    // nothing below this edge reads entropy. `Uuid::new_v4` reads the platform
    // CSPRNG (`crypto.getRandomValues`), which is what a page-lifetime identity
    // should be — not the deliberately non-cryptographic backoff seed source.
    let page = SurfacePage::new(config_channel, Uuid::new_v4());
    let (handle, events, channels) = front::new();
    let handle = Rc::new(handle);
    let runner = SurfaceRunner::new(page, config, WebSysConnector::new(), channels);
    // Taken before the run is spawned, and held for the page's life: a gesture
    // cannot wait for the loop, so its activation runs through this instead.
    let door = Rc::new(runner.sync_door());

    // The DOM-free decision core is shared: `run_event_loop` folds control-plane
    // events through it, and the delegated alert listener reads its
    // per-instance grants to gate a `brenn-alert` forward. Both touches are
    // short synchronous borrows on the single-threaded page, never overlapping
    // (the event loop's borrow is released before any DOM effect that could
    // re-enter via a component event).
    let core = Rc::new(RefCell::new(KernelCore::new()));

    // The viewport plane's listener, installed before the first connection
    // attempt resolves so its startup read is held in the core when the first
    // `Connected` fold publishes it ahead of any instance's mount.
    {
        let core = Rc::clone(&core);
        let handle = Rc::clone(&handle);
        dom::install_viewport_listener(move |width, height| {
            let actions = core.borrow_mut().on_viewport_reading(width, height);
            dom::apply_actions(&actions, &handle);
        });
    }

    // Render the pre-chrome connect indicator before any attachment: the one
    // thing the kernel itself draws, removed the moment chrome first mounts (or,
    // on a chrome-less surface, once the page is first configured).
    dom::render_connect_indicator(ConnectIndicatorState::Connecting);

    // Publish the kernel's host seam for headless processor instances. The DOM
    // seam is delegated events on `#surface-root`; a processor has no element, so
    // its imports are direct calls from the bootstrap loader's shims into the
    // free functions below, which read this cell. Set before the driver runs so a
    // loader that instantiates the moment the kernel is up finds it populated.
    PROCESSOR_HOST.with(|cell| {
        *cell.borrow_mut() = Some(ProcessorHost {
            core: Rc::clone(&core),
            handle: Rc::clone(&handle),
            door: Rc::clone(&door),
        });
    });

    // The DOM host's own cell, published on the same edge and for the same
    // reason: a page-hosted component's first DOM call can come the instant the
    // loader instantiates it.
    publish_dom_host(Rc::new(DomHost::new(
        Rc::clone(&core),
        Rc::clone(&handle),
        Rc::clone(&door),
    )));

    spawn_local(async move {
        // The browser's run hands nothing back: the sync door holds the page cell
        // for the document's life, and the run only returns once the platform half
        // is gone anyway.
        runner.run().await;
    });
    spawn_local(run_event_loop(Rc::clone(&core), events, Rc::clone(&handle)));

    KernelHandle { handle }
}

/// The kernel state the processor host entry points act on, published by
/// [`start`] for the page's lifetime.
struct ProcessorHost {
    core: Rc<RefCell<KernelCore>>,
    handle: Rc<SurfaceHandle>,
    /// The pass a `calls.call` runs its peer's whole activation on. The same door
    /// a gesture reaches, held here rather than in its own cell because a call is
    /// a processor import like any other and arrives through this seam.
    door: Rc<crate::sync_door::SyncDoor>,
}

thread_local! {
    /// `None` until [`start`] runs. A processor host call before that is a
    /// bootstrap-ordering bug — the loader cannot have a module to call from
    /// until the kernel handed it one — so the accessor panics rather than
    /// silently dropping a component's publish.
    static PROCESSOR_HOST: RefCell<Option<ProcessorHost>> = const { RefCell::new(None) };
}

/// Run `f` against the published processor host.
fn with_processor_host<R>(what: &str, f: impl FnOnce(&ProcessorHost) -> R) -> R {
    PROCESSOR_HOST.with(|cell| {
        let borrow = cell.borrow();
        let host = borrow.as_ref().unwrap_or_else(|| {
            panic!("surface kernel: {what} before start() published the processor host")
        });
        f(host)
    })
}

thread_local! {
    /// The DOM capability host, `None` until [`start`] runs. Its own cell, not a
    /// field of [`ProcessorHost`], because a DOM import is called from inside a
    /// component's `receive` while the runner holds the page borrow: the seam
    /// that answers it must be reachable without touching anything the
    /// activation already holds.
    static DOM_HOST: RefCell<Option<Rc<DomHost>>> = const { RefCell::new(None) };
}

/// Run `f` against the published DOM host.
fn with_dom_host<R>(what: &str, f: impl FnOnce(&Rc<DomHost>) -> R) -> R {
    DOM_HOST.with(|cell| {
        let borrow = cell.borrow();
        let host = borrow.as_ref().unwrap_or_else(|| {
            panic!("surface kernel: {what} before start() published the dom host")
        });
        f(host)
    })
}

/// Publish the DOM host that the `brenn_dom_*` entries and the effect executor's
/// teardown reach.
///
/// Split out of [`start`] because the DOM host's own browser tests build a host
/// over a rig and need it on this same seam: the executor destroys a subtree
/// through free functions, so the only way it can reach a table is the cell.
pub fn publish_dom_host(host: Rc<DomHost>) {
    DOM_HOST.with(|cell| {
        *cell.borrow_mut() = Some(host);
    });
}

/// Drop `instance`'s DOM handle table, if a host has been published.
///
/// The effect executor calls this where it destroys an instance's subtree
/// itself, which can happen before `start()` in the executor's own browser
/// tests. An unpublished host holds no tables, so there is nothing to forget and
/// no absence to report — unlike the import entries, which are called only from
/// a component the kernel handed the loader.
pub fn forget_dom_instance(instance: &str) {
    DOM_HOST.with(|cell| {
        if let Some(host) = cell.borrow().as_ref() {
            host.forget(instance);
        }
    });
}

/// Reclaim every instance's handles naming an element inside `root`, `root`
/// itself included when `with_root`.
///
/// The effect executor calls this where it destroys a subtree itself, which the
/// guest `remove`/`set-text` paths never see. The sweep crosses tables for the
/// same reason theirs does: a handle another instance minted to an element under
/// that subtree would otherwise stay live, leaving the kernel the last strong
/// reference to a destroyed element and the holder silently mutating an orphan.
/// An unpublished host holds no tables, so the guard is a no-op there.
pub fn reclaim_dom_subtree(root: &Element, with_root: bool) {
    DOM_HOST.with(|cell| {
        if let Some(host) = cell.borrow().as_ref() {
            host.reclaim(root, with_root);
        }
    });
}

/// Lift a DOM host refusal into the thrown value the loader's shim turns into a
/// trap.
///
/// Every refusal in this family is a component bug with no runtime cause — an
/// unknown handle, a tag off the allow-list, a capability the instance was never
/// granted — so none of them is an error variant the guest could read. The
/// instance dies with its error card, exactly as it would on any other trap.
fn trap<T>(outcome: Result<T, String>) -> Result<T, JsValue> {
    outcome.map_err(|message| JsValue::from_str(&message))
}

/// Ask [`KernelCore::component_ports_gate`] whether `instance` may reach the
/// publish/defer family, reporting the refusal if it may not.
///
/// All six entries of the family — the two DOM listeners and the four headless
/// exports — must come through here so the verdict and its breadcrumb cannot
/// drift. The decision itself lives on the core; this is the seam half: apply
/// the report, answer `false`, and let the caller write the refusal back in the
/// shape its own ABI answers in.
///
/// The gate sits at the entry seams rather than at the buffered-publish seam
/// underneath them because [`SurfaceHandle`] is the cross-thread front half and
/// holds no grants: the authority is [`KernelCore`], which only these seams
/// hold. A seventh entry into this family belongs here too.
fn ports_granted(
    core: &Rc<RefCell<KernelCore>>,
    handle: &SurfaceHandle,
    instance: &str,
    what: &str,
) -> bool {
    // The borrow is a temporary of this `let`: it must die before `apply_actions`
    // can synchronously re-enter a listener that borrows the core again.
    let verdict = core.borrow().component_ports_gate(instance, what);
    reported(verdict, handle)
}

/// Ask [`KernelCore::component_blobs_gate`] whether `instance` may reach the
/// `blobs` family, reporting the refusal if it may not.
///
/// Every `blobs` export that judges the grant comes through here, as the
/// `ports` family comes through [`ports_granted`], so the verdict, its
/// breadcrumb and the borrow's scope are written once; each caller writes the
/// refusal back in its own shape — `not-permitted`, or a trap.
fn blobs_granted(
    core: &Rc<RefCell<KernelCore>>,
    handle: &SurfaceHandle,
    instance: &str,
    what: &str,
) -> bool {
    // The borrow is a temporary of this `let`: it must die before `apply_actions`
    // can synchronously re-enter a listener that borrows the core again.
    let verdict = core.borrow().component_blobs_gate(instance, what);
    reported(verdict, handle)
}

/// A publish export's grant verdict: the refusal of the first grant it lacks,
/// `family` then `ports`, named `what`, read from the core and not yet
/// reported.
///
/// Each of `blobs.publish`, `blobs.publish-parameterized` (`family` `blobs`)
/// and `mqtt-port.publish` (`family` `mqtt-port`) reads the verdict before the
/// call reaches the buffer and reports it only once the buffer has answered
/// it, because the buffer charges the call first: a refusal answered
/// `quota-exceeded` was never judged.
fn publish_grants(
    core: &Rc<RefCell<KernelCore>>,
    instance: &str,
    family: ComponentGrant,
    what: &str,
) -> Result<(), KernelAction> {
    let core = core.borrow();
    core.component_grant_gate(instance, family, what)?;
    core.component_ports_gate(instance, what)
}

/// Apply a grant gate's refusal, if it has one, and answer whether the grant
/// is held. The caller's core borrow must have ended: `apply_actions` can
/// synchronously re-enter a listener that borrows the core again.
fn reported(verdict: Result<(), KernelAction>, handle: &SurfaceHandle) -> bool {
    match verdict {
        Ok(()) => true,
        Err(refusal) => {
            dom::apply_actions(std::slice::from_ref(&refusal), handle);
            false
        }
    }
}

/// The value a `ports` or `calls` export throws to trap its caller: a JS
/// `Error` carrying `message`.
///
/// Those imports return a WIT `result`, so the transpiled glue catches what the
/// kernel throws and lifts it as the error variant — unless it is an `Error`,
/// which the glue rethrows as the guest's trap. Any other thrown value would be
/// read as a variant and fail that lift with the glue's own complaint in place
/// of `message`.
fn glue_trap(message: &str) -> JsValue {
    js_sys::Error::new(message).into()
}

/// Lift a port-vocabulary violation into the thrown value the loader's shim turns
/// into a trap, writing the breadcrumb on the way out.
///
/// The port exports answer `Ok` for everything the contract has a word for and
/// `Err` for the one thing it does not: a publish to a port the component's
/// specification never declared. That is the DOM family's treatment of a call
/// with no answer, applied to the port family for the same reason — the
/// component's behaviour contradicts the specification its artifact is
/// hash-bound to, and there is nothing to carry on with.
fn undeclared_port_trap(host: &ProcessorHost, instance: &str, port: &str) -> JsValue {
    let (report, reason) = crate::logic::undeclared_port(instance, port);
    dom::apply_actions(std::slice::from_ref(&report), &host.handle);
    glue_trap(&reason)
}

/// Lift a call contradicting its port's declared form into the trap, writing
/// the breadcrumb on the way out, as [`undeclared_port_trap`] does for a name
/// the specification never declared.
fn port_contradiction_trap(host: &ProcessorHost, instance: &str, diagnostic: &str) -> JsValue {
    let (report, reason) = crate::logic::port_contradiction(instance, diagnostic);
    dom::apply_actions(std::slice::from_ref(&report), &host.handle);
    glue_trap(&reason)
}

/// A WIT variant as the glue lowers it: `{ tag, val }`, `val` present exactly
/// for a variant that carries a payload.
fn variant_to_js(tag: &str, val: Option<&str>) -> JsValue {
    match val {
        Some(val) => variant_carrying(tag, &JsValue::from_str(val)),
        None => {
            let object: JsValue = js_sys::Object::new().into();
            dom::set(&object, "tag", &JsValue::from_str(tag));
            object
        }
    }
}

/// A WIT variant carrying `val`, a string or another lowered variant, as the
/// glue lowers it: `{ tag, val }`.
fn variant_carrying(tag: &str, val: &JsValue) -> JsValue {
    let object: JsValue = js_sys::Object::new().into();
    dom::set(&object, "tag", &JsValue::from_str(tag));
    dom::set(&object, "val", val);
    object
}

/// The thrown value a `result`'s error variant lifts from: the shape jco's
/// import glue reads it out of, `{ payload: variant }`.
fn error_thrown(variant: JsValue) -> JsValue {
    let thrown: JsValue = js_sys::Object::new().into();
    dom::set(&thrown, "payload", &variant);
    thrown
}

/// A port refusal as the glue lowers its WIT variant.
fn refusal_to_js(refusal: &crate::logic::PortRefusal) -> JsValue {
    variant_to_js(refusal.tag, refusal.val.as_deref())
}

/// The answer a port export gives for one buffer verdict: the variant the
/// guest lifts for a refusal, a trap for a violation.
fn port_answer<E>(
    host: &ProcessorHost,
    instance: &str,
    fault: crate::publish_buffer::PortFault<E>,
    refusal: impl FnOnce(E) -> crate::logic::PortRefusal,
) -> Result<JsValue, JsValue> {
    match fault {
        crate::publish_buffer::PortFault::Refused(err) => Ok(refusal_to_js(&refusal(err))),
        crate::publish_buffer::PortFault::Undeclared(port) => {
            Err(undeclared_port_trap(host, instance, &port))
        }
        crate::publish_buffer::PortFault::Contradiction(diagnostic) => {
            Err(port_contradiction_trap(host, instance, &diagnostic))
        }
    }
}

/// `not-permitted`, the answer to a port call the instance may not make.
fn not_permitted() -> Result<JsValue, JsValue> {
    Ok(refusal_to_js(&crate::logic::PortRefusal {
        tag: "not-permitted",
        val: None,
    }))
}

/// A 0.2.0 body the glue handed over, or the trap its drift is.
fn body_from_glue(instance: &str, port: &str, body: &JsValue) -> Result<GuestBody, JsValue> {
    dom::guest_body_from_js(body).map_err(|detail| {
        glue_trap(&format!(
            "surface kernel: '{instance}' handed port '{port}' a body the kernel cannot read \
             ({detail}): the page glue and the kernel disagree on the body shape"
        ))
    })
}

/// Read a publish's urgency. An urgency outside the WIT enum is transpile-glue
/// drift, not a component typo: it traps the instance rather than answering
/// with a refusal the guest could carry on past.
fn publish_urgency(
    instance: &str,
    port: &str,
    urgency: Option<String>,
) -> Result<Option<crate::Urgency>, JsValue> {
    match urgency {
        Some(raw) => match crate::Urgency::parse(&raw) {
            Some(urgency) => Ok(Some(urgency)),
            None => Err(glue_trap(&format!(
                "surface kernel: '{instance}' published on '{port}' with urgency {raw:?}, which \
                 the kernel does not recognize: the page glue and the kernel disagree on the \
                 urgency enum"
            ))),
        },
        None => Ok(None),
    }
}

/// The publish both contracts' exports run once they hold a [`GuestBody`].
///
/// A processor only ever publishes from inside its own `receive`, so the buffered
/// path always takes it: the publish joins that activation's buffer, is
/// quota-checked inline, and flushes only if the entry returns ok. A `None` from
/// `try_buffered_publish` means no activation of this instance is in flight — a
/// component publishing outside `receive`, which its world gives it no way to do
/// — so it is refused, exactly as the DOM seam refuses one.
fn publish_body(
    instance: &str,
    port: &str,
    body: GuestBody,
    urgency: Option<crate::Urgency>,
    contract: ProcessorContract,
) -> Result<JsValue, JsValue> {
    with_processor_host("processor publish", |host| {
        if !ports_granted(&host.core, &host.handle, instance, "ports.publish") {
            return not_permitted();
        }
        match host
            .handle
            .try_buffered_publish(instance, port, body, urgency)
        {
            Some(Ok(admission)) => {
                dom::count_admission(instance, admission);
                Ok(JsValue::UNDEFINED)
            }
            Some(Err(fault)) => port_answer(host, instance, fault, |err| {
                crate::logic::publish_refusal(err, contract)
            }),
            // TODO(surface-wasm-test-in-ci): this None arm (absent host slot →
            // "not-permitted") depends on the live wasm host slot and can only
            // be pinned by the browser test runner, unlike the refusal map,
            // which is natively tested in `logic`.
            None => not_permitted(),
        }
    })
}

/// The deferred publish both contracts' exports run. `deliver_after` is epoch
/// milliseconds UTC, the instant the message becomes observable; a value at or
/// before the flush's own clock reading publishes immediately.
///
/// Buffered on the same terms as [`publish_body`], for the same reason: a
/// schedule an activation staged and then failed on must not exist. Deferral adds
/// no error vocabulary to the publish family.
fn publish_deferred_body(
    instance: &str,
    port: &str,
    body: GuestBody,
    deliver_after: u64,
    contract: ProcessorContract,
) -> Result<JsValue, JsValue> {
    with_processor_host("processor deferred publish", |host| {
        if !ports_granted(&host.core, &host.handle, instance, "ports.publish-deferred") {
            return not_permitted();
        }
        match host
            .handle
            .try_buffered_publish_deferred(instance, port, body, deliver_after)
        {
            Some(Ok(admission)) => {
                dom::count_admission(instance, admission);
                Ok(JsValue::UNDEFINED)
            }
            Some(Err(fault)) => port_answer(host, instance, fault, |err| {
                crate::logic::publish_refusal(err, contract)
            }),
            None => not_permitted(),
        }
    })
}

/// The deferred-message edit both contracts' exports run: rewrite one message
/// this instance already scheduled on `port`'s channel — its body, its release
/// time, or both. An absent argument leaves that half alone.
///
/// Same buffered semantics, index resolution, and race treatment as
/// [`brenn_processor_defer_cancel`].
fn defer_edit_body(
    instance: &str,
    port: &str,
    index: u32,
    body: Option<GuestBody>,
    deliver_after: Option<u64>,
    contract: ProcessorContract,
) -> Result<JsValue, JsValue> {
    with_processor_host("processor defer edit", |host| {
        if !ports_granted(&host.core, &host.handle, instance, "ports.defer-edit") {
            return not_permitted();
        }
        match host
            .handle
            .try_buffered_defer_edit(instance, port, index, body, deliver_after)
        {
            Some(Ok(())) => Ok(JsValue::UNDEFINED),
            Some(Err(fault)) => port_answer(host, instance, fault, |err| {
                crate::logic::defer_refusal(err, contract)
            }),
            None => not_permitted(),
        }
    })
}

/// A `brenn:processor@0.1.0` instance's `ports.publish` /
/// `ports.publish-with-urgency` import.
///
/// `instance` comes from the loader's own closure over the manifest entry it
/// instantiated the module for — never from the component, exactly as the DOM
/// path's instance comes from the executor's element registry rather than the
/// event detail.
///
/// Answers `undefined` for ok, `{ tag, val? }` for a refusal the glue throws as
/// the WIT `publish-error` variant, and throws for a trap.
#[wasm_bindgen]
pub fn brenn_processor_publish(
    instance: &str,
    port: &str,
    body: &str,
    urgency: Option<String>,
) -> Result<JsValue, JsValue> {
    let urgency = publish_urgency(instance, port, urgency)?;
    publish_body(
        instance,
        port,
        GuestBody::Text(body.to_owned()),
        urgency,
        ProcessorContract::V0_1,
    )
}

/// A `brenn:processor@0.2.0` instance's `ports.publish` /
/// `ports.publish-with-urgency` import: `body` is the glue's
/// `{ contentType, bytes }`. Answers as [`brenn_processor_publish`].
#[wasm_bindgen]
pub fn brenn_processor_publish_body(
    instance: &str,
    port: &str,
    body: JsValue,
    urgency: Option<String>,
) -> Result<JsValue, JsValue> {
    let urgency = publish_urgency(instance, port, urgency)?;
    let body = body_from_glue(instance, port, &body)?;
    publish_body(instance, port, body, urgency, ProcessorContract::V0_2)
}

/// A `brenn:processor@0.1.0` instance's `ports.publish-deferred` import; see
/// [`publish_deferred_body`].
#[wasm_bindgen]
pub fn brenn_processor_publish_deferred(
    instance: &str,
    port: &str,
    body: &str,
    deliver_after: u64,
) -> Result<JsValue, JsValue> {
    publish_deferred_body(
        instance,
        port,
        GuestBody::Text(body.to_owned()),
        deliver_after,
        ProcessorContract::V0_1,
    )
}

/// A `brenn:processor@0.2.0` instance's `ports.publish-deferred` import.
#[wasm_bindgen]
pub fn brenn_processor_publish_deferred_body(
    instance: &str,
    port: &str,
    body: JsValue,
    deliver_after: u64,
) -> Result<JsValue, JsValue> {
    let body = body_from_glue(instance, port, &body)?;
    publish_deferred_body(instance, port, body, deliver_after, ProcessorContract::V0_2)
}

/// A processor instance's `ports.defer-cancel` import, on either contract: unpark
/// one message this instance already scheduled on `port`'s channel, named by its
/// `index` into the deferred window this activation was handed.
///
/// Buffered like a publish, so an err or trap cancels nothing. Answers
/// `undefined` for ok and `{ tag }` for the WIT `defer-error` it refused with.
/// Note what ok does *not* promise: the named message may release between this
/// call and the flush, which the WIT rules a benign race the host logs and
/// counts — the component has already returned by then, so it is not a refusal.
/// A cancel carries no body, so no body refusal can answer it on either
/// contract.
#[wasm_bindgen]
pub fn brenn_processor_defer_cancel(
    instance: &str,
    port: &str,
    index: u32,
) -> Result<JsValue, JsValue> {
    with_processor_host("processor defer cancel", |host| {
        if !ports_granted(&host.core, &host.handle, instance, "ports.defer-cancel") {
            return not_permitted();
        }
        match host.handle.try_buffered_defer_cancel(instance, port, index) {
            Some(Ok(())) => Ok(JsValue::UNDEFINED),
            Some(Err(fault)) => port_answer(host, instance, fault, |err| {
                crate::logic::defer_refusal(err, ProcessorContract::V0_1)
            }),
            None => not_permitted(),
        }
    })
}

/// A `brenn:processor@0.1.0` instance's `ports.defer-edit` import; see
/// [`defer_edit_body`].
#[wasm_bindgen]
pub fn brenn_processor_defer_edit(
    instance: &str,
    port: &str,
    index: u32,
    body: Option<String>,
    deliver_after: Option<u64>,
) -> Result<JsValue, JsValue> {
    defer_edit_body(
        instance,
        port,
        index,
        body.map(GuestBody::Text),
        deliver_after,
        ProcessorContract::V0_1,
    )
}

/// A `brenn:processor@0.2.0` instance's `ports.defer-edit` import: `body` is the
/// glue's `{ contentType, bytes }`, or `undefined` to leave the body alone.
#[wasm_bindgen]
pub fn brenn_processor_defer_edit_body(
    instance: &str,
    port: &str,
    index: u32,
    body: JsValue,
    deliver_after: Option<u64>,
) -> Result<JsValue, JsValue> {
    let body = if body.is_undefined() || body.is_null() {
        None
    } else {
        Some(body_from_glue(instance, port, &body)?)
    };
    defer_edit_body(
        instance,
        port,
        index,
        body,
        deliver_after,
        ProcessorContract::V0_2,
    )
}

/// Ask [`KernelCore::component_calls_gate`] whether `instance` may call a peer,
/// reporting the refusal if it may not.
///
/// The `calls` family's twin of [`ports_granted`], and separate from it for the
/// reason the grants are separate: a component that may publish is not thereby a
/// component that may reach into a peer's activation. Same shape — the decision
/// is the core's, the report is the seam's.
fn calls_granted(core: &Rc<RefCell<KernelCore>>, handle: &SurfaceHandle, instance: &str) -> bool {
    let verdict = core.borrow().component_calls_gate(instance);
    match verdict {
        Ok(()) => true,
        Err(refusal) => {
            dom::apply_actions(std::slice::from_ref(&refusal), handle);
            false
        }
    }
}

/// The thrown value one `call-error` lifts from.
fn call_error_thrown(error: &crate::contract::CallError, contract: ProcessorContract) -> JsValue {
    error_thrown(refusal_to_js(&crate::logic::call_refusal(error, contract)))
}

/// The call both contracts' exports run once they hold a [`GuestBody`]: one
/// synchronous call to the peer the document wired `port` to, answered inline
/// with the peer's reply body.
///
/// `instance` is the caller, from the loader's own closure over the manifest
/// entry — never a name the component supplied, exactly as on the publish family.
///
/// The whole of the callee's activation happens before this returns: assembled,
/// invoked, completed, and — if it returned ok — flushed. It is **not**
/// transactional with the caller's own outcome, which the WIT states on the
/// import: a caller that later errs or traps does not retract what its peer
/// published.
///
/// Both failures travel as a thrown value, because that is how jco's glue lifts a
/// `result`: an `Err` here is thrown into the guest's own call. A [`CallError`]
/// is thrown as the variant envelope the guest lifts and carries on from
/// ([`call_error_thrown`]); a port outside the caller's declared `call`
/// vocabulary is thrown as a bare string, which the entry wrapper classifies as
/// the trap it is — the component contradicting the specification its artifact is
/// hash-bound to, exactly as an undeclared publish port is.
///
/// Every decision it makes is stated where a native test can reach it — the
/// vocabulary in [`crate::logic::KernelCore`], the admission in
/// [`crate::publish_buffer::PublishBuffer::admit_call`], the answer in
/// [`crate::calls::call_answer`], the stack discipline in
/// [`crate::front::InFlightStack`]. TODO(surface-wasm-test-in-ci): the order
/// they are asked in, and this export itself, are wasm32-only; the node page rig
/// drives them for admitted calls between headless kinds, and their other arms
/// run nowhere.
///
/// [`CallError`]: crate::contract::CallError
fn call_body(
    instance: &str,
    port: &str,
    body: GuestBody,
    contract: ProcessorContract,
) -> Result<Option<MessageBody>, JsValue> {
    with_processor_host("processor call", |host| {
        // The declared vocabulary first, and before any budget is spent: a name
        // the specification does not contain is not a refusal the component could
        // act on, so there is no answer to charge it for.
        if !host.core.borrow().declares_call_port(instance, port) {
            return Err(undeclared_port_trap(host, instance, port));
        }
        let thrown = |err: &crate::contract::CallError| call_error_thrown(err, contract);
        if !calls_granted(&host.core, &host.handle, instance) {
            return Err(thrown(&crate::contract::CallError::NotPermitted));
        }
        // The caller's own activation is the budget authority, so a call from
        // outside one — or from a caller that is not the entry on the stack — has
        // nothing to charge and is refused on that ground alone.
        let request = match host.handle.try_call_admission(instance, body) {
            Some(Ok(request)) => request,
            Some(Err(refusal)) => return Err(thrown(&refusal)),
            // TODO(surface-wasm-test-in-ci): this None arm (no in-flight
            // activation → "not-permitted") depends on the live wasm host slot
            // and can only be pinned by the browser test runner.
            None => return Err(thrown(&crate::contract::CallError::NotPermitted)),
        };
        match host.door.call(instance, port, request) {
            // A declared port the deployer left unbound reaches nobody. A
            // deployment fact, not a component bug, so it is answered.
            None => Err(thrown(&crate::contract::CallError::Unwired)),
            Some(answer) => {
                crate::calls::call_answer(instance, port, answer).map_err(|err| thrown(&err))
            }
        }
    })
}

/// A `brenn:processor@0.1.0` instance's `calls.call` import; see [`call_body`].
///
/// The reply is read as text, a typed reply losing its type as on a channel; a
/// non-text reply is thrown as [`glue_trap`], the caller's trap — the callee
/// has already run and flushed.
#[wasm_bindgen]
pub fn brenn_processor_call(
    instance: &str,
    port: &str,
    payload: String,
) -> Result<Option<String>, JsValue> {
    let reply = call_body(
        instance,
        port,
        GuestBody::Text(payload),
        ProcessorContract::V0_1,
    )?;
    reply
        .map(|reply| {
            crate::calls::v0_1_reply(instance, port, &reply).map_err(|trap| glue_trap(&trap))
        })
        .transpose()
}

/// A `brenn:processor@0.2.0` instance's `calls.call` import: the request is the
/// glue's `{ contentType, bytes }` and so is the reply, `undefined` for a peer
/// that replied nothing. Throws as [`call_body`] does.
#[wasm_bindgen]
pub fn brenn_processor_call_body(
    instance: &str,
    port: &str,
    body: JsValue,
) -> Result<JsValue, JsValue> {
    let body = body_from_glue(instance, port, &body)?;
    let reply = call_body(instance, port, body, ProcessorContract::V0_2)?;
    Ok(match reply {
        Some(reply) => dom::body_to_js(&reply),
        None => JsValue::UNDEFINED,
    })
}

/// A processor instance's `log.*` import: one component log line, attributed to
/// the instance.
#[wasm_bindgen]
pub fn brenn_processor_log(instance: &str, level: &str, message: &str) {
    with_processor_host("processor log", |host| {
        let action = host.core.borrow().route_log(instance, level, message);
        dom::apply_actions(std::slice::from_ref(&action), &host.handle);
    });
}

/// A processor instance's `alert.*` import. Gated on that instance's own `alert`
/// grant: boot proved the grant for an instance whose kind imports `alert`, and
/// this is the runtime half of that same gate — a conforming kernel never emits
/// an ungranted `Alert`.
#[wasm_bindgen]
pub fn brenn_processor_alert(instance: &str, severity: &str, title: &str, body: &str) {
    with_processor_host("processor alert", |host| {
        let action = host
            .core
            .borrow()
            .route_alert(instance, severity, title, body);
        dom::apply_actions(std::slice::from_ref(&action), &host.handle);
    });
}

/// A processor instance's `config.get` import. Answers from the map the
/// instance's own component entry carries; a miss is `None`, which is the
/// import's own `option<string>`.
///
/// Gated on that instance's own `config` grant: an ungranted read gets the
/// absence answer the import already spells, plus a breadcrumb.
#[wasm_bindgen]
pub fn brenn_processor_config_get(instance: &str, key: &str) -> Option<String> {
    with_processor_host("processor config get", |host| {
        // Bound before the match, deliberately: the borrow of a match scrutinee
        // lives to the end of the match, and the refusal arm runs a DOM effect.
        let answer = host.core.borrow().component_config_get(instance, key);
        match answer {
            Ok(value) => value,
            Err(refusal) => {
                dom::apply_actions(std::slice::from_ref(&refusal), &host.handle);
                None
            }
        }
    })
}

// ── the blobs seam ──────────────────────────────────────────────────────────
//
// `brenn:processor/blobs@0.3.0` as a page serves it: everything but the
// tool-call forms and `open-request`. Every export takes the instance from the
// loader's own closure, and every decision is the innermost in-flight frame's
// [`crate::blob_scope::BlobScope`]'s, answered from the page's attachment
// cache, its blob table, its ledger of page-made bytes and the blob door the
// last attachment advertised. A refusal is thrown as `{ payload: variant }`,
// which the glue lifts as the WIT error variant; a handle the scope does not
// hold, or a writer call the component may not make, is thrown as an `Error`,
// the guest's trap.
//
// TODO(surface-wasm-test-in-ci): these exports are wasm32-only; the scope's
// rules are tested natively and the page rig drives the exports end to end.

/// The thrown value a `blobs` error variant, none of which carries a payload,
/// lifts from.
fn variant_thrown(tag: &str) -> JsValue {
    error_thrown(variant_to_js(tag, None))
}

/// Run `f` against `instance`'s scope, the page's cache and the page's blob
/// table, or `None` when `instance` is not the innermost activation on the
/// stack.
fn with_blobs<R>(
    host: &ProcessorHost,
    instance: &str,
    f: impl FnOnce(
        &mut crate::blob_scope::BlobScope,
        &crate::fetch::Fetch,
        &crate::page_blobs::PageBlobs,
    ) -> R,
) -> Option<R> {
    host.handle.with_in_flight(instance, |frame| {
        host.door
            .with_blob_sources(|fetch, local| f(&mut frame.blobs, fetch, local))
    })
}

/// A handle-taking export's answer for a handle that is not `instance`'s to
/// use: no activation of it is innermost, or its scope never minted the
/// handle.
fn unheld_handle(instance: &str, handle: u32) -> JsValue {
    glue_trap(&format!(
        "surface kernel: '{instance}' used blob handle {handle} outside the activation that \
         opened it: the page glue and the kernel disagree on the handle table"
    ))
}

/// `blobs.limits`: `{ maxReadBytes, maxWriteBytes }`.
#[wasm_bindgen]
pub fn brenn_blobs_limits(_instance: &str) -> JsValue {
    let limits: JsValue = js_sys::Object::new().into();
    dom::set(
        &limits,
        "maxReadBytes",
        &JsValue::from(crate::blob_scope::SURFACE_MAX_READ_BYTES),
    );
    dom::set(
        &limits,
        "maxWriteBytes",
        &JsValue::from(crate::blob_scope::SURFACE_MAX_WRITE_BYTES),
    );
    limits
}

/// `blobs.open`: a handle number, or a thrown `open-error`.
///
/// `not-permitted` without the `blobs` grant (with its breadcrumb), outside the
/// instance's own innermost activation, or for `(port, index, name)` naming no
/// attachment in its windows.
#[wasm_bindgen]
pub fn brenn_blobs_open(
    instance: &str,
    port: &str,
    index: u32,
    name: &str,
) -> Result<u32, JsValue> {
    use crate::blob_scope::OpenRefusal;
    with_processor_host("blobs open", |host| {
        if !blobs_granted(&host.core, &host.handle, instance, "blobs.open") {
            return Err(variant_thrown(OpenRefusal::NotPermitted.tag()));
        }
        match with_blobs(host, instance, |scope, fetch, local| {
            scope.open(fetch, local, port, index, name)
        }) {
            Some(Ok(handle)) => Ok(handle),
            Some(Err(refusal)) => Err(variant_thrown(refusal.tag())),
            None => Err(variant_thrown(OpenRefusal::NotPermitted.tag())),
        }
    })
}

/// `blob.size`: the attachment's size, from its reference.
#[wasm_bindgen]
pub fn brenn_blobs_size(instance: &str, handle: u32) -> Result<u64, JsValue> {
    with_processor_host("blob size", |host| {
        match with_blobs(host, instance, |scope, _, _| scope.size(handle)) {
            Some(Ok(size)) => Ok(size),
            Some(Err(_)) | None => Err(unheld_handle(instance, handle)),
        }
    })
}

/// `blob.content-type`: the attachment's content type, from its reference.
#[wasm_bindgen]
pub fn brenn_blobs_content_type(instance: &str, handle: u32) -> Result<String, JsValue> {
    with_processor_host("blob content-type", |host| {
        match with_blobs(host, instance, |scope, _, _| {
            scope.content_type(handle).map(str::to_owned)
        }) {
            Some(Ok(content_type)) => Ok(content_type),
            Some(Err(_)) | None => Err(unheld_handle(instance, handle)),
        }
    })
}

/// `blob.read`: exactly the bytes `[offset, offset + len)` as a `Uint8Array`,
/// or a thrown `read-error` — `unavailable` for bytes not on this page.
#[wasm_bindgen]
pub fn brenn_blobs_read(
    instance: &str,
    handle: u32,
    offset: u64,
    len: u32,
) -> Result<Vec<u8>, JsValue> {
    with_processor_host("blob read", |host| {
        match with_blobs(host, instance, |scope, fetch, _| {
            scope.read(fetch, handle, offset, len)
        }) {
            Some(Ok(Ok(bytes))) => Ok(bytes),
            Some(Ok(Err(refusal))) => Err(variant_thrown(refusal.tag())),
            Some(Err(_)) | None => Err(unheld_handle(instance, handle)),
        }
    })
}

/// A guest's drop of a `blob`: frees the slot.
#[wasm_bindgen]
pub fn brenn_blobs_drop(instance: &str, handle: u32) -> Result<(), JsValue> {
    with_processor_host("blob drop", |host| {
        match host
            .handle
            .with_in_flight(instance, |frame| frame.blobs.drop_handle(handle))
        {
            Some(Ok(())) => Ok(()),
            Some(Err(_)) | None => Err(unheld_handle(instance, handle)),
        }
    })
}

/// A writer-side export's answer for an instance without the `blobs` grant,
/// reported by [`blobs_granted`]: a trap. Asset validation refuses a kind that
/// imports `blobs` ungranted, so a conforming page never reaches it.
fn ungranted_blobs_trap(host: &ProcessorHost, instance: &str, what: &str) -> Option<JsValue> {
    (!blobs_granted(&host.core, &host.handle, instance, what)).then(|| {
        glue_trap(&format!(
            "surface kernel: '{instance}' called {what} without the `blobs` grant: asset \
             validation admitted a kind the page does not serve"
        ))
    })
}

/// A writer call's trap.
fn writer_trap(instance: &str, fault: crate::blob_scope::WriterFault) -> JsValue {
    use crate::blob_scope::WriterFault;
    match fault {
        WriterFault::Unknown(handle) => glue_trap(&format!(
            "surface kernel: '{instance}' used writer {handle} outside the activation that \
             created it: the page glue and the kernel disagree on the handle table"
        )),
        WriterFault::Spent(handle) => glue_trap(&format!(
            "surface kernel: '{instance}' wrote to or sealed writer {handle} after sealing it"
        )),
    }
}

/// `blobs.create`: a writer's handle number, or a thrown `create-error`.
#[wasm_bindgen]
pub fn brenn_blobs_create(instance: &str, content_type: &str) -> Result<u32, JsValue> {
    use crate::blob_scope::CreateRefusal;
    with_processor_host("blobs create", |host| {
        if let Some(trap) = ungranted_blobs_trap(host, instance, "blobs.create") {
            return Err(trap);
        }
        let (made, _) = host.door.made_blob_terms();
        match host
            .handle
            .with_in_flight(instance, |frame| frame.blobs.create(&made, content_type))
        {
            Some(Ok(writer)) => Ok(writer),
            Some(Err(CreateRefusal::InvalidContentType(why))) => Err(error_thrown(variant_to_js(
                "invalid-content-type",
                Some(&why),
            ))),
            Some(Err(refusal)) => Err(variant_thrown(refusal.tag())),
            None => Err(glue_trap(&format!(
                "surface kernel: '{instance}' called blobs.create outside its own activation"
            ))),
        }
    })
}

/// `writer.write`: nothing, or a thrown `write-error`. A refused write changes
/// nothing.
#[wasm_bindgen]
pub fn brenn_blobs_write(
    instance: &str,
    writer: u32,
    offset: u64,
    bytes: &[u8],
) -> Result<(), JsValue> {
    with_processor_host("blobs write", |host| {
        if let Some(trap) = ungranted_blobs_trap(host, instance, "writer.write") {
            return Err(trap);
        }
        let (_, door) = host.door.made_blob_terms();
        let largest = crate::blob_scope::largest_made_blob(door.as_ref());
        match host.handle.with_in_flight(instance, |frame| {
            frame.blobs.write(writer, offset, bytes, largest)
        }) {
            Some(Ok(Ok(()))) => Ok(()),
            Some(Ok(Err(refusal))) => Err(variant_thrown(refusal.tag())),
            Some(Err(fault)) => Err(writer_trap(instance, fault)),
            None => Err(writer_trap(
                instance,
                crate::blob_scope::WriterFault::Unknown(writer),
            )),
        }
    })
}

/// `writer.seal`: the sealed blob's handle number, or a thrown `seal-error`'s
/// `gap { offset, len }` with the writer still open.
#[wasm_bindgen]
pub fn brenn_blobs_seal(instance: &str, writer: u32) -> Result<u32, JsValue> {
    with_processor_host("blobs seal", |host| {
        if let Some(trap) = ungranted_blobs_trap(host, instance, "writer.seal") {
            return Err(trap);
        }
        match host
            .handle
            .with_in_flight(instance, |frame| frame.blobs.seal(writer))
        {
            Some(Ok(Ok(blob))) => Ok(blob),
            Some(Ok(Err(gap))) => {
                let val: JsValue = js_sys::Object::new().into();
                dom::set(&val, "offset", &JsValue::from(gap.offset));
                dom::set(&val, "len", &JsValue::from(gap.len));
                let variant: JsValue = js_sys::Object::new().into();
                dom::set(&variant, "tag", &JsValue::from_str("gap"));
                dom::set(&variant, "val", &val);
                Err(error_thrown(variant))
            }
            Some(Err(fault)) => Err(writer_trap(instance, fault)),
            None => Err(writer_trap(
                instance,
                crate::blob_scope::WriterFault::Unknown(writer),
            )),
        }
    })
}

/// A guest's drop of a `writer`: an unsealed writer's bytes are freed, a spent
/// writer frees nothing.
#[wasm_bindgen]
pub fn brenn_blobs_drop_writer(instance: &str, writer: u32) -> Result<(), JsValue> {
    with_processor_host("writer drop", |host| {
        match host
            .handle
            .with_in_flight(instance, |frame| frame.blobs.drop_writer(writer))
        {
            Some(Ok(())) => Ok(()),
            Some(Err(fault)) => Err(writer_trap(instance, fault)),
            None => Err(writer_trap(
                instance,
                crate::blob_scope::WriterFault::Unknown(writer),
            )),
        }
    })
}

/// `export`'s error variant for one refusal, as
/// [`crate::logic::attached_publish_refusal`] nests it.
fn attached_publish_refusal(
    err: crate::publish_buffer::BlobsPublishError,
    export: crate::logic::AttachedPublish,
) -> JsValue {
    let nested = crate::logic::attached_publish_refusal(err, export);
    (0..nested.plain_depth).fold(refusal_to_js(&nested.leaf), |inner, _| {
        variant_carrying("plain", &inner)
    })
}

/// `blobs.publish`: `undefined`, or the `publish-error` variant, which the glue
/// throws.
///
/// `names[i]` is the name of the attachment whose blob is the handle number
/// `handles[i]`. A handle that is not a number the scope holds as a blob — a
/// writer's, a spent writer's, another activation's, or a value the glue made
/// up — is a trap. `plain(not-permitted)` outside the instance's own
/// activation; every other answer is the buffer's.
///
/// A missing grant — `blobs`, or `ports` as `ports.publish` asks it — is
/// answered after the call is charged, and reported as [`ungranted_report`]
/// decides.
///
/// TODO(surface-wasm-test-in-ci): nothing runs this export for a caller
/// without a grant — that it hands the buffer the verdict the core gave,
/// answers no grant refusal ahead of the buffer's charge, and applies the
/// report [`ungranted_report`] returns. The buffer's order and that decision
/// are tested natively.
#[wasm_bindgen]
pub fn brenn_blobs_publish(
    instance: &str,
    port: &str,
    body: JsValue,
    names: Vec<String>,
    handles: Vec<JsValue>,
    urgency: Option<String>,
    deliver_after: Option<u64>,
) -> Result<JsValue, JsValue> {
    with_processor_host("blobs publish", |host| {
        let grants = publish_grants(&host.core, instance, ComponentGrant::Blobs, "blobs.publish");
        let answer = attached_publish(
            host,
            instance,
            &grants,
            AttachedCall {
                port,
                body,
                names,
                handles,
                urgency,
                deliver_after,
            },
            |_| crate::publish_buffer::PortPublishMembers::default(),
        )?;
        Ok(match answer {
            Ok(()) => JsValue::UNDEFINED,
            Err(err) => attached_publish_refusal(err, crate::logic::AttachedPublish::Blobs),
        })
    })
}

/// The arguments every `blobs.publish`-shaped export takes as the glue hands
/// them over.
struct AttachedCall<'a> {
    port: &'a str,
    body: JsValue,
    /// `names[i]` names the attachment whose blob is the handle `handles[i]`.
    names: Vec<String>,
    handles: Vec<JsValue>,
    urgency: Option<String>,
    deliver_after: Option<u64>,
}

/// The attachment list the glue handed over as `(name, handle number)`, or the
/// trap a value that is no handle number is.
fn attachments_from_glue(
    instance: &str,
    names: Vec<String>,
    handles: Vec<JsValue>,
) -> Result<Vec<(String, u32)>, JsValue> {
    assert_eq!(
        names.len(),
        handles.len(),
        "surface glue: a publish handed {} attachment names and {} handles",
        names.len(),
        handles.len()
    );
    let mut attachments = Vec::with_capacity(names.len());
    for (name, handle) in names.into_iter().zip(handles) {
        let number = handle
            .as_f64()
            .filter(|n| n.fract() == 0.0 && (0.0..=f64::from(u32::MAX)).contains(n));
        let Some(number) = number else {
            return Err(glue_trap(&format!(
                "surface kernel: '{instance}' attached {name:?} as a blob the page did not \
                 give it: the page glue and the kernel disagree on the handle table"
            )));
        };
        attachments.push((name, number as u32));
    }
    Ok(attachments)
}

/// The publish `blobs.publish`, `blobs.publish-parameterized` and
/// `mqtt-port.publish` share: `Ok(Ok(()))` for an accepted publish,
/// `Ok(Err(_))` for the refusal the caller spells in its own variant, `Err`
/// for a trap.
///
/// `grants` is the core's verdict, judged before the call reached here and
/// reported as [`ungranted_report`] decides once the buffer has answered.
/// `members` builds what the call gave beyond a generic publish from the
/// in-flight buffer. Outside the instance's own activation the answer is
/// `plain(not-permitted)`.
fn attached_publish(
    host: &ProcessorHost,
    instance: &str,
    grants: &Result<(), KernelAction>,
    call: AttachedCall<'_>,
    members: impl FnOnce(
        &crate::publish_buffer::PublishBuffer,
    ) -> crate::publish_buffer::PortPublishMembers,
) -> Result<Result<(), crate::publish_buffer::BlobsPublishError>, JsValue> {
    use crate::publish_buffer::{BlobsPublishError, PortFault};
    let AttachedCall {
        port,
        body,
        names,
        handles,
        urgency,
        deliver_after,
    } = call;
    let urgency = publish_urgency(instance, port, urgency)?;
    let body = body_from_glue(instance, port, &body)?;
    let attachments = attachments_from_glue(instance, names, handles)?;
    let (_, door) = host.door.made_blob_terms();
    let answer = host.handle.try_blobs_publish(
        instance,
        GrantVerdict::of(grants),
        door.as_ref(),
        port,
        body,
        &attachments,
        urgency,
        deliver_after,
        members,
    );
    if let Some(refusal) = ungranted_report(instance, grants, &answer) {
        dom::apply_actions(std::slice::from_ref(refusal), &host.handle);
    }
    match answer {
        Some(Ok(Ok(admission))) => {
            dom::count_admission(instance, admission);
            Ok(Ok(()))
        }
        Some(Ok(Err(PortFault::Refused(err)))) => Ok(Err(err)),
        Some(Ok(Err(PortFault::Undeclared(port)))) => {
            Err(undeclared_port_trap(host, instance, &port))
        }
        Some(Ok(Err(PortFault::Contradiction(diagnostic)))) => {
            Err(port_contradiction_trap(host, instance, &diagnostic))
        }
        Some(Err(crate::blob_scope::UnknownHandle(handle))) => Err(unheld_handle(instance, handle)),
        None => Ok(Err(BlobsPublishError::Plain(
            crate::contract::PublishError::NotPermitted,
        ))),
    }
}

/// The parameters the glue handed over as two parallel lists, as the guest's
/// `(name, value)` list.
fn parameters_from_glue(names: Vec<String>, values: Vec<String>) -> Vec<(String, String)> {
    assert_eq!(
        names.len(),
        values.len(),
        "surface glue: a publish handed {} parameter names and {} values",
        names.len(),
        values.len()
    );
    names.into_iter().zip(values).collect()
}

/// A parameterized or typed publish: mint the seed from the browser's
/// cryptographic randomness, let the in-flight buffer derive the id, and
/// answer the id as the canonical lowercase hyphenated string.
fn port_publish(
    host: &ProcessorHost,
    instance: &str,
    grants: &Result<(), KernelAction>,
    call: AttachedCall<'_>,
    parameters: Vec<(String, String)>,
    options: Option<brenn_envelope::StatedMqttPortOptions>,
) -> Result<Result<String, crate::publish_buffer::BlobsPublishError>, JsValue> {
    let seed = Uuid::new_v4();
    let mut minted = None;
    let answer = attached_publish(host, instance, grants, call, |buffer| {
        let id = buffer.published_id(seed);
        minted = Some(id.id);
        crate::publish_buffer::PortPublishMembers {
            parameters: Some(parameters),
            options,
            id: Some(id),
        }
    })?;
    Ok(answer.map(|()| {
        minted
            .expect("an accepted publish ran in an activation, which minted its id")
            .to_string()
    }))
}

/// `blobs.publish-parameterized`: the message's id, or a thrown
/// `parameterized-publish-error`.
///
/// The arguments are [`brenn_blobs_publish`]'s, and the parameters as two
/// parallel lists. Needs `blobs` and `ports`, judged and reported as
/// `blobs.publish` judges them. The checks are the buffer's, with the
/// parameters after the port: a set of names other than the declared one
/// traps, a value outside the grammar is `invalid-parameter`.
/// `plain(plain(not-permitted))` outside the instance's own activation.
///
/// TODO(surface-wasm-test-in-ci): wasm32-only, like every export here; the
/// buffer's checks, the id derivation and the refusal's nesting are tested
/// natively.
#[wasm_bindgen]
#[allow(clippy::too_many_arguments)]
pub fn brenn_blobs_publish_parameterized(
    instance: &str,
    port: &str,
    body: JsValue,
    names: Vec<String>,
    handles: Vec<JsValue>,
    urgency: Option<String>,
    deliver_after: Option<u64>,
    parameter_names: Vec<String>,
    parameter_values: Vec<String>,
) -> Result<String, JsValue> {
    with_processor_host("blobs publish-parameterized", |host| {
        let grants = publish_grants(
            &host.core,
            instance,
            ComponentGrant::Blobs,
            "blobs.publish-parameterized",
        );
        let parameters = parameters_from_glue(parameter_names, parameter_values);
        let call = AttachedCall {
            port,
            body,
            names,
            handles,
            urgency,
            deliver_after,
        };
        match port_publish(host, instance, &grants, call, parameters, None)? {
            Ok(id) => Ok(id),
            Err(err) => Err(error_thrown(attached_publish_refusal(
                err,
                crate::logic::AttachedPublish::Parameterized,
            ))),
        }
    })
}

/// A `message-lifetime` as the glue lifts it: `undefined`, or the variant
/// [`crate::logic::stated_lifetime`] reads; any other value is glue drift and
/// traps.
fn lifetime_from_glue(
    instance: &str,
    port: &str,
    lifetime: &JsValue,
) -> Result<Option<brenn_envelope::StatedMqttLifetime>, JsValue> {
    if lifetime.is_undefined() || lifetime.is_null() {
        return Ok(None);
    }
    let tag = js_sys::Reflect::get(lifetime, &JsValue::from_str("tag"))
        .ok()
        .and_then(|tag| tag.as_string());
    let val = js_sys::Reflect::get(lifetime, &JsValue::from_str("val"))
        .ok()
        .and_then(|val| val.as_f64());
    match crate::logic::stated_lifetime(tag.as_deref(), val) {
        Some(lifetime) => Ok(Some(lifetime)),
        None => Err(glue_trap(&format!(
            "surface kernel: '{instance}' published on '{port}' with a lifetime the kernel \
             cannot read: the page glue and the kernel disagree on the message-lifetime shape"
        ))),
    }
}

/// `mqtt-port.publish`: the message's id, or a thrown `publish-error`.
///
/// The arguments are [`brenn_blobs_publish_parameterized`]'s and the three
/// options as the glue lifted them. Needs `mqtt-port` and `ports`, judged and
/// reported as `blobs.publish` judges its grants. Stated options on a port the
/// class does not declare `on mqtt` trap; then the parameters as
/// `publish-parameterized` judges them; then `qos` and `lifetime`,
/// `invalid-option`. `plain(plain(plain(not-permitted)))` outside the
/// instance's own activation.
///
/// TODO(surface-wasm-test-in-ci): wasm32-only, like every export here; the
/// buffer's checks, the id derivation, the refusal's nesting and the reading
/// of the lifetime are tested natively.
#[wasm_bindgen]
#[allow(clippy::too_many_arguments)]
pub fn brenn_mqtt_port_publish(
    instance: &str,
    port: &str,
    body: JsValue,
    names: Vec<String>,
    handles: Vec<JsValue>,
    urgency: Option<String>,
    deliver_after: Option<u64>,
    parameter_names: Vec<String>,
    parameter_values: Vec<String>,
    qos: Option<u8>,
    retain: Option<bool>,
    lifetime: JsValue,
) -> Result<String, JsValue> {
    with_processor_host("mqtt-port publish", |host| {
        let grants = publish_grants(
            &host.core,
            instance,
            ComponentGrant::MqttPort,
            "mqtt-port.publish",
        );
        let options = brenn_envelope::StatedMqttPortOptions {
            qos,
            retain,
            lifetime: lifetime_from_glue(instance, port, &lifetime)?,
        };
        let parameters = parameters_from_glue(parameter_names, parameter_values);
        let call = AttachedCall {
            port,
            body,
            names,
            handles,
            urgency,
            deliver_after,
        };
        match port_publish(host, instance, &grants, call, parameters, Some(options))? {
            Ok(id) => Ok(id),
            Err(err) => Err(error_thrown(attached_publish_refusal(
                err,
                crate::logic::AttachedPublish::MqttPort,
            ))),
        }
    })
}

/// `mqtt-port.outcome-port`: the input port the reports about `port`'s
/// messages arrive on, or `undefined`, as the bindings document states it.
///
/// A port the class does not declare `on mqtt` traps, as on the backend, and
/// so does an instance without the `mqtt-port` grant, whose import has no
/// refusal to answer with. Charges no budget.
#[wasm_bindgen]
pub fn brenn_mqtt_port_outcome_port(instance: &str, port: &str) -> Result<Option<String>, JsValue> {
    with_processor_host("mqtt-port outcome-port", |host| {
        // The borrow is a temporary of this `let`: it must die before
        // `apply_actions` can synchronously re-enter a listener that borrows
        // the core again.
        let verdict = host.core.borrow().component_grant_gate(
            instance,
            ComponentGrant::MqttPort,
            "mqtt-port.outcome-port",
        );
        if !reported(verdict, &host.handle) {
            return Err(glue_trap(&format!(
                "surface kernel: '{instance}' called mqtt-port.outcome-port without the \
                 mqtt-port grant"
            )));
        }
        let answer = host.core.borrow().component_outcome_port(instance, port);
        answer.map_err(|diagnostic| port_contradiction_trap(host, instance, &diagnostic))
    })
}

/// Register a headless processor instance's `receive` export with the kernel.
///
/// The tail is `handle.register_activation` — the DOM path's tail, unchanged — but
/// the admission ahead of it is [`KernelCore::on_processor_register`], because the
/// DOM gate resolves its instance from a mounted element and a processor has
/// none. The admission also decides mountability — one reading of the `dom`
/// grant, in the core that emits the host element — and the entry is forwarded
/// with it. Returns whether the registration was admitted, so the loader can
/// tell a refusal from success without reading kernel state.
///
/// `contract` is the component contract the entry was built for, as the page
/// manifest names it; the entry is handed every activation in that contract's
/// form. A value that names no contract is a refused registration with a
/// report, as an unknown instance is.
#[wasm_bindgen]
pub fn brenn_processor_register(instance: &str, entry: js_sys::Function, contract: &str) -> bool {
    with_processor_host("processor register", |host| {
        let contract = match contract.parse::<ProcessorContract>() {
            Ok(contract) => contract,
            Err(err) => {
                let report = crate::logic::unknown_contract(instance, &err);
                dom::apply_actions(std::slice::from_ref(&report), &host.handle);
                return false;
            }
        };
        let ProcessorRegistration {
            admitted,
            mount,
            actions,
        } = host.core.borrow_mut().on_processor_register(instance);
        dom::apply_actions(&actions, &host.handle);
        if admitted {
            host.handle.register_activation(
                instance,
                dom::wrap_activation_entry(instance, entry, contract),
                contract,
                mount,
            );
        }
        admitted
    })
}

/// Report that a processor instance could not be brought up — module import,
/// `instantiate`, or registration failure in the bootstrap loader.
///
/// A headless instance has no wrapper, so there is no error card to render: the
/// `failed` status row and its `surface-state` publish are the observable, plus
/// the death report. One instance's failure is one instance's; its siblings have
/// their own instantiation and their own linear memory.
#[wasm_bindgen]
pub fn brenn_processor_load_failed(instance: &str, detail: &str) {
    with_processor_host("processor load failure", |host| {
        let actions = host
            .core
            .borrow_mut()
            .on_processor_load_failed(instance, detail);
        dom::apply_actions(&actions, &host.handle);
    });
}

/// Report that a processor instance was never brought up because this host
/// withholds its kind: the page manifest named it under `withheld`, carrying the
/// `reason` the boot/reload scan wrote, instead of a module URL.
///
/// Called by the bootstrap for every withheld entry before it brings up the
/// rest, so an operator reading the page sees the verdict for every declared
/// instance and not only for the ones that got as far as loading.
#[wasm_bindgen]
pub fn brenn_processor_withheld(instance: &str, reason: &str) {
    with_processor_host("processor withheld", |host| {
        let actions = host
            .core
            .borrow_mut()
            .on_processor_withheld(instance, reason);
        dom::apply_actions(&actions, &host.handle);
    });
}

// ── the DOM capability seam ─────────────────────────────────────────────────
//
// One export per WIT function of `brenn:processor/dom` and
// `brenn:processor/page-dom`, each taking the instance id from the loader's own
// closure over the manifest entry — never from the component. Every one gates on
// that instance's own grant and answers a refusal by throwing, which the guest
// takes as a trap: see [`DomHost`] for why this family has no error variant.

/// `dom.root`.
#[wasm_bindgen]
pub fn brenn_dom_root(instance: &str) -> Result<u64, JsValue> {
    with_dom_host("dom root", |host| trap(host.root(instance)))
}

/// `dom.create-element`.
#[wasm_bindgen]
pub fn brenn_dom_create_element(instance: &str, tag: &str) -> Result<u64, JsValue> {
    with_dom_host("dom create-element", |host| {
        trap(host.create_element(instance, tag))
    })
}

/// `dom.set-attribute`.
#[wasm_bindgen]
pub fn brenn_dom_set_attribute(
    instance: &str,
    node: u64,
    name: &str,
    value: &str,
) -> Result<(), JsValue> {
    with_dom_host("dom set-attribute", |host| {
        trap(host.set_attribute(instance, node, name, value))
    })
}

/// `dom.remove-attribute`.
#[wasm_bindgen]
pub fn brenn_dom_remove_attribute(instance: &str, node: u64, name: &str) -> Result<(), JsValue> {
    with_dom_host("dom remove-attribute", |host| {
        trap(host.remove_attribute(instance, node, name))
    })
}

/// `dom.set-text`.
#[wasm_bindgen]
pub fn brenn_dom_set_text(instance: &str, node: u64, text: &str) -> Result<(), JsValue> {
    with_dom_host("dom set-text", |host| {
        trap(host.set_text(instance, node, text))
    })
}

/// `dom.set-style-property`.
#[wasm_bindgen]
pub fn brenn_dom_set_style_property(
    instance: &str,
    node: u64,
    name: &str,
    value: &str,
) -> Result<(), JsValue> {
    with_dom_host("dom set-style-property", |host| {
        trap(host.set_style_property(instance, node, name, value))
    })
}

/// `dom.remove-style-property`.
#[wasm_bindgen]
pub fn brenn_dom_remove_style_property(
    instance: &str,
    node: u64,
    name: &str,
) -> Result<(), JsValue> {
    with_dom_host("dom remove-style-property", |host| {
        trap(host.remove_style_property(instance, node, name))
    })
}

/// `dom.append`.
#[wasm_bindgen]
pub fn brenn_dom_append(instance: &str, parent: u64, child: u64) -> Result<(), JsValue> {
    with_dom_host("dom append", |host| {
        trap(host.append(instance, parent, child))
    })
}

/// `dom.insert-before`.
#[wasm_bindgen]
pub fn brenn_dom_insert_before(
    instance: &str,
    parent: u64,
    child: u64,
    reference: Option<u64>,
) -> Result<(), JsValue> {
    with_dom_host("dom insert-before", |host| {
        trap(host.insert_before(instance, parent, child, reference))
    })
}

/// `dom.remove`.
#[wasm_bindgen]
pub fn brenn_dom_remove(instance: &str, node: u64) -> Result<(), JsValue> {
    with_dom_host("dom remove", |host| trap(host.remove(instance, node)))
}

/// `dom.value`.
#[wasm_bindgen]
pub fn brenn_dom_value(instance: &str, node: u64) -> Result<String, JsValue> {
    with_dom_host("dom value", |host| trap(host.value(instance, node)))
}

/// `dom.set-value`.
#[wasm_bindgen]
pub fn brenn_dom_set_value(instance: &str, node: u64, value: &str) -> Result<(), JsValue> {
    with_dom_host("dom set-value", |host| {
        trap(host.set_value(instance, node, value))
    })
}

/// `dom.listen`.
#[wasm_bindgen]
pub fn brenn_dom_listen(instance: &str, node: u64, event: &str, port: &str) -> Result<(), JsValue> {
    with_dom_host("dom listen", |host| {
        trap(host.listen(instance, node, event, port))
    })
}

/// `dom.utc-offset-minutes`.
#[wasm_bindgen]
pub fn brenn_dom_utc_offset_minutes(instance: &str, epoch_ms: u64) -> Result<i32, JsValue> {
    with_dom_host("dom utc-offset-minutes", |host| {
        trap(host.utc_offset_minutes(instance, epoch_ms))
    })
}

/// `dom.animate`. The one `dom` entry with a recoverable arm: a malformed call
/// throws like every other, and a browser refusal is answered as its message,
/// `None` on success, which the loader shim lowers to `err(refused)`.
#[wasm_bindgen]
pub fn brenn_dom_animate(
    instance: &str,
    node: u64,
    keyframes: &str,
    options: &str,
) -> Result<Option<String>, JsValue> {
    with_dom_host("dom animate", |host| {
        trap(host.animate(instance, node, keyframes, options)).map(Result::err)
    })
}

/// `dom.prefers-reduced-motion`.
#[wasm_bindgen]
pub fn brenn_dom_prefers_reduced_motion(instance: &str) -> Result<bool, JsValue> {
    with_dom_host("dom prefers-reduced-motion", |host| {
        trap(host.prefers_reduced_motion(instance))
    })
}

/// `dom.instance`.
#[wasm_bindgen]
pub fn brenn_dom_instance(instance: &str) -> Result<String, JsValue> {
    with_dom_host("dom instance", |host| trap(host.instance(instance)))
}

/// `page-dom.page-root`.
#[wasm_bindgen]
pub fn brenn_dom_page_root(instance: &str) -> Result<u64, JsValue> {
    with_dom_host("page-dom page-root", |host| trap(host.page_root(instance)))
}

/// `page-dom.page-body`.
#[wasm_bindgen]
pub fn brenn_dom_page_body(instance: &str) -> Result<u64, JsValue> {
    with_dom_host("page-dom page-body", |host| trap(host.page_body(instance)))
}

/// `page-dom.instance-wrapper`.
#[wasm_bindgen]
pub fn brenn_dom_instance_wrapper(instance: &str, of: &str) -> Result<Option<u64>, JsValue> {
    with_dom_host("page-dom instance-wrapper", |host| {
        trap(host.instance_wrapper(instance, of))
    })
}

/// `page-dom.parent`.
#[wasm_bindgen]
pub fn brenn_dom_parent(instance: &str, node: u64) -> Result<Option<u64>, JsValue> {
    with_dom_host("page-dom parent", |host| trap(host.parent(instance, node)))
}

/// Drain the page's event stream, folding each [`Event`] through the DOM-free
/// core and applying the emitted actions.
async fn run_event_loop(
    core: Rc<RefCell<KernelCore>>,
    mut events: EventStream,
    handle: Rc<SurfaceHandle>,
) {
    // The telemetry listeners (resize + status tick) are page-lifetime and
    // installed once, off the first bindings document's cadence. Installing after
    // the fold means the core is already running on that document when the
    // startup viewport read fires.
    let mut telemetry_installed = false;
    while let Some(event) = events.next().await {
        // Borrow the shared core only for the synchronous fold; the borrow is
        // released before any effect below, so a component event that re-enters
        // the core (e.g. the alert listener reading `alert_granted`) never
        // overlaps this mutable borrow.
        let actions = core.borrow_mut().on_event(&event);
        // Walk the actions in the order the core emitted them. Every one is a
        // web-sys effect the DOM executor runs; the core emits no task-spawn
        // action.
        for action in &actions {
            dom::apply_action(action, &handle);
        }
        if !telemetry_installed && let Event::Connected { bindings, .. } = &event {
            telemetry_installed = true;
            install_telemetry(
                bindings.platform.status_interval_secs,
                Rc::clone(&core),
                Rc::clone(&handle),
            );
        }
    }
}

/// Install the surface-description telemetry observers: a debounced `window`
/// resize listener that folds each viewport reading through
/// [`KernelCore::on_viewport_changed`], and a periodic status-tick timer that
/// folds through [`KernelCore::on_status_tick`]. Both apply the core's emitted
/// actions to the DOM (the resulting `SendGeometry`/`SendStatus` reaches the
/// client's best-effort telemetry channel). Called once per page.
fn install_telemetry(
    status_interval_secs: u32,
    core: Rc<RefCell<KernelCore>>,
    handle: Rc<SurfaceHandle>,
) {
    {
        let core = Rc::clone(&core);
        let handle = Rc::clone(&handle);
        dom::install_resize_listener(move |width, height, device_pixel_ratio| {
            let actions = core
                .borrow_mut()
                .on_viewport_changed(width, height, device_pixel_ratio);
            dom::apply_actions(&actions, &handle);
        });
    }
    {
        let core = Rc::clone(&core);
        let handle = Rc::clone(&handle);
        dom::install_status_timer(status_interval_secs, move || {
            let actions = core.borrow_mut().on_status_tick();
            dom::apply_actions(&actions, &handle);
        });
    }
}

/// Read a required `<meta name="…" content="…">` from the page. The served page
/// always carries both surface metas; an absent one means a broken deploy,
/// so this panics (house policy — our own page, never attacker-reachable).
fn meta_content(document: &web_sys::Document, name: &str) -> String {
    document
        .query_selector(&format!("meta[name=\"{name}\"]"))
        .expect("surface kernel: meta selector is valid")
        .and_then(|el| el.get_attribute("content"))
        .unwrap_or_else(|| panic!("surface kernel: missing <meta name=\"{name}\">"))
}

/// The bootstrap's handle to the running kernel. Its one method is the post-kernel
/// error path: the bootstrap forwards a caught global error here, which delegates
/// to the client's best-effort leveled `log` at `Error` — every bootstrap-caught
/// global error (uncaught error, unhandled rejection, kernel panic) is error-level
/// and never pages.
#[wasm_bindgen]
pub struct KernelHandle {
    handle: Rc<SurfaceHandle>,
}

#[wasm_bindgen]
impl KernelHandle {
    /// Forward a bootstrap-caught global error at `Error` level: write the
    /// browser-console copy, then hand it to [`SurfaceHandle::report`], which
    /// publishes it to the surface's error channel when the configured floor
    /// admits `Error` (best-effort; console-only otherwise or when down).
    ///
    /// No report subject: a global error is caught at the window, which attests
    /// nothing about which component's code raised it. `source` is the
    /// bootstrap's untrusted best guess and stays body detail; guessing a
    /// subject from it would attribute the error — and its budget draw — to a
    /// component on no evidence. The report carries the bare surface identity.
    pub fn log_error(&self, message: &str, source: &str) {
        web_sys::console::error_1(&wasm_bindgen::JsValue::from_str(message));
        self.handle.report(LogLevel::Error, source, message, None);
    }
}

// Browser-level unit tests for the two page-meta reads. Run via
// wasm-bindgen-test under a headless WebDriver browser; the whole module is
// wasm32-only, so the host test sweep never compiles them. What the kernel does
// with a live component is `dom_host.rs`'s browser suite and the runner's own
// host suite; nothing here needs a page beyond the document.
#[cfg(test)]
mod tests {
    use super::*;

    use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

    use crate::wasm_test_util::doc;

    wasm_bindgen_test_configure!(run_in_browser);

    #[wasm_bindgen_test]
    fn meta_content_reads_present_meta() {
        let d = doc();
        let meta = d.create_element("meta").expect("create meta");
        meta.set_attribute("name", "wbt-meta-present")
            .expect("set name");
        meta.set_attribute("content", "the-value")
            .expect("set content");
        d.document_element()
            .expect("document element")
            .append_child(&meta)
            .expect("append meta");
        assert_eq!(meta_content(&d, "wbt-meta-present"), "the-value");
    }

    #[wasm_bindgen_test]
    #[should_panic(expected = "missing <meta")]
    fn meta_content_panics_on_missing_meta() {
        meta_content(&doc(), "wbt-meta-never-present");
    }
}
