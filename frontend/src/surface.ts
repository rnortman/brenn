/**
 * Surface bootstrap — the permanent TypeScript floor for a Brenn surface page.
 *
 * The browser is a rendering layer; this file never parses a protocol frame and
 * imports no generated types. It loads and starts the wasm kernel, wiring the
 * kernel-to-bootstrap seam. Its build id and asset URLs come from the served
 * page (meta tags + the manifest JSON), not a build-time define.
 *
 * The `bootstrap()` sequence, in order: install the global error handlers, read
 * the page inputs, load the kernel module, install the two kernel-to-bootstrap
 * seam listeners on `window`, then call the kernel's `start()` and record its
 * handle. It runs automatically on a real surface page (guarded on the manifest
 * `<script>`) and is exported so tests can drive it with an injected importer.
 */

/** DOM id of the kernel's root, mirrored from the backend-rendered page. */
const SURFACE_ROOT_ID = "surface-root";

/** DOM id of the manifest `<script>`, mirrored from the backend-rendered page. */
const MANIFEST_SCRIPT_ID = "brenn-surface-manifest";

/**
 * The slice of the wasm `KernelHandle` the bootstrap's error handlers need: the
 * post-kernel path to funnel an uncaught error over the surface connection as an
 * error-level `Log` frame. The bootstrap never parses a protocol frame, so this
 * is the only kernel surface it types.
 */
export interface KernelErrorSink {
    log_error(message: string, source: string): void;
}

/**
 * The live kernel handle once `start()` has returned one, else null. The global
 * error handlers branch on this: null ⇒ pre-kernel (render a static failure,
 * since no WS exists to report over), set ⇒ post-kernel (forward to
 * `log_error`). `bootstrap()` installs the handle via `setKernelHandle` once
 * `start()` returns.
 */
let kernelHandle: KernelErrorSink | null = null;

/**
 * Whether a terminal static-failure message is already on screen — set at the
 * reload cap and when the reload counter cannot be persisted. Once set, the
 * pre-kernel global error handler leaves that message in place rather than
 * overwriting it with a raw error dump: a synchronous panic out of `start()`
 * unwinds into the `unhandledrejection` handler immediately after the cap
 * message renders, and that actionable message is the only guidance an
 * unattended kiosk operator sees.
 */
let terminalFailureRendered = false;

/**
 * Record the kernel handle once `start()` returns it, switching the global error
 * handlers from the pre-kernel static-failure path to the post-kernel
 * `log_error` forwarding path. Passing null restores the clean pre-kernel
 * state (no handle, no terminal failure latched); production only ever passes a
 * real handle. Exported for the `start()` wiring and tests.
 */
export function setKernelHandle(handle: KernelErrorSink | null): void {
    kernelHandle = handle;
    if (handle === null) {
        terminalFailureRendered = false;
    }
}

/**
 * sessionStorage key guarding against reload loops. Per-tab scope survives
 * `location.reload()` and clears on tab close — the right granularity for the
 * 3-strike check. Exported so tests import the key rather than copy the literal.
 */
export const SURFACE_RELOAD_COUNT_KEY = "brenn.surface-reload-count";

/**
 * sessionStorage key for the *chrome-death* reload counter — kept separate from
 * `SURFACE_RELOAD_COUNT_KEY` and, unlike it, never cleared on
 * `brenn-surface-ready`. A chrome that dies deterministically *after* the page
 * reaches ready would otherwise loop forever: each reload reconnects, fires
 * `brenn-surface-ready`, resets the shared counter, then dies again — the shared
 * cap never accumulates. Counting chrome-death reloads on their own key that
 * `resetReloadCount` leaves alone makes that loop converge to the static
 * failure. Exported so tests import the key rather than copy the literal.
 */
export const SURFACE_CHROME_DEATH_COUNT_KEY =
    "brenn.surface-chrome-death-count";

/**
 * The reload reason the kernel sends when the singleton chrome instance dies
 * after mount (`InstanceFailed` for `chrome_instance`). Kept in step with the
 * kernel's `RequestReload { reason }` literal; a mismatch only means a
 * chrome-death reload counts on the shared key instead, still bounded, just via
 * the ready-resettable counter.
 */
const CHROME_DEATH_RELOAD_REASON = "chrome died";

/**
 * How many auto-reloads we tolerate in a single tab-session before giving up
 * and surfacing a static failure message. Every auto-reload trigger (stale
 * build, kernel panic, changed bindings, kernel load failure) funnels through
 * `cappedReload`, so a genuinely broken deploy converges to the static message
 * in at most this many reloads, while a long-lived kiosk that resets on each
 * successful connect never wedges.
 */
const MAX_SURFACE_RELOADS = 3;

/**
 * The sessionStorage key a reload with `reason` counts against: chrome-death
 * reloads use their own ready-immune counter (see
 * `SURFACE_CHROME_DEATH_COUNT_KEY`); everything else shares the main counter.
 */
function reloadCountKey(reason: string): string {
    return reason === CHROME_DEATH_RELOAD_REASON
        ? SURFACE_CHROME_DEATH_COUNT_KEY
        : SURFACE_RELOAD_COUNT_KEY;
}

/**
 * Read the current reload count for `key` from sessionStorage. Anything that
 * fails to parse as a non-negative integer — including storage being
 * unavailable (privacy modes) — is treated as zero: we'd rather reload once
 * spuriously than wedge the guard on a corrupt or absent counter.
 */
function readReloadCount(key: string): number {
    let raw: string | null;
    try {
        raw = sessionStorage.getItem(key);
    } catch {
        return 0;
    }
    if (raw === null) {
        return 0;
    }
    const n = Number.parseInt(raw, 10);
    return Number.isFinite(n) && n >= 0 ? n : 0;
}

/**
 * Render a last-resort static failure message into `#surface-root` as
 * `textContent` (never markup — publisher/error text is untrusted) and log it.
 * Used at the reload cap and for the unrecoverable pre-kernel error paths, where
 * no WS exists to report over.
 */
export function renderStaticFailure(message: string): void {
    console.error(`surface bootstrap failure: ${message}`);
    const root = document.getElementById(SURFACE_ROOT_ID);
    if (root !== null) {
        root.textContent = message;
    }
}

/**
 * The one shared auto-reload trigger. Increments the per-tab counter and calls
 * `location.reload()`; at the cap it renders the static failure message instead
 * of reloading, because a further reload of an already-broken deploy would just
 * loop.
 *
 * The increment is confirmed by read-back. If it cannot be persisted — storage
 * disabled by policy, or a zero-quota mode where every `setItem` is a no-op or
 * throws — the counter can never advance and an unconditional reload would loop
 * unbounded, defeating the cap. That case converges to the static failure
 * instead, keeping the "broken deploy ends in a bounded static message"
 * guarantee even when the counter has no backing store.
 *
 * Exported for the seam wiring and the unit tests.
 */
export function cappedReload(reason: string): void {
    const key = reloadCountKey(reason);
    const count = readReloadCount(key);
    if (count >= MAX_SURFACE_RELOADS) {
        terminalFailureRendered = true;
        renderStaticFailure(
            "This surface couldn't start after several attempts. " +
                "Please close and reopen the tab.",
        );
        console.error(
            `surface reload cap reached (${count} reloads); reason: ${reason}`,
        );
        return;
    }
    const next = count + 1;
    let persisted = false;
    try {
        sessionStorage.setItem(key, String(next));
        persisted = readReloadCount(key) === next;
    } catch {
        persisted = false;
    }
    if (!persisted) {
        terminalFailureRendered = true;
        renderStaticFailure(
            "This surface couldn't start, and this browser can't track " +
                "reload attempts. Please close and reopen the tab.",
        );
        console.error(
            `surface reload counter not persistable; reason: ${reason}`,
        );
        return;
    }
    console.info(
        `surface reload (reason=${reason}); ` +
            `attempt ${next}/${MAX_SURFACE_RELOADS}`,
    );
    location.reload();
}

/**
 * Reset the shared reload counter, called on the first successful connect
 * (`brenn-surface-ready`) so a kiosk surviving many deploys over its lifetime
 * never exhausts the cap. Tolerant of storage being unavailable.
 *
 * Deliberately leaves `SURFACE_CHROME_DEATH_COUNT_KEY` alone: a chrome that
 * dies after ready reaches this reset on every reload, so clearing that counter
 * here would defeat its cap and loop forever.
 *
 * Exported for the seam wiring and the unit tests.
 */
export function resetReloadCount(): void {
    try {
        sessionStorage.removeItem(SURFACE_RELOAD_COUNT_KEY);
    } catch {
        // Storage unavailable — nothing to reset.
    }
}

/**
 * Best-effort human-readable description of an uncaught value. A separate
 * implementation from the legacy `error-reporter.ts` (frozen with the legacy
 * protocol); it needs no shared code.
 */
function describeError(reason: unknown): string {
    if (reason instanceof Error) {
        return reason.stack ?? `${reason.name}: ${reason.message}`;
    }
    if (typeof reason === "string") {
        return reason;
    }
    try {
        return JSON.stringify(reason) ?? String(reason);
    } catch {
        return String(reason);
    }
}

/**
 * Route an uncaught error/rejection. Post-kernel (handle set), the kernel owns
 * the surface DOM and the WS connection, so forward for an error-level `Log`
 * frame and leave the surface running. Pre-kernel (no handle), no WS exists to report
 * over, so this is the last-resort static failure. Both branches are guarded so
 * the handler never throws.
 */
function handleGlobalError(message: string, source: string): void {
    const handle = kernelHandle;
    if (handle !== null) {
        // `log_error` is best-effort and silently dropped when the WS is
        // down or backpressured, so always leave a browser-console trace — the
        // WS outage is exactly when the server-side record is missing.
        console.error(`surface uncaught (post-kernel): ${message} [${source}]`);
        try {
            handle.log_error(message, source);
        } catch (err) {
            // Never propagate out of a listener, but do record the failure:
            // otherwise a dead-kernel report attempt leaves no breadcrumb at all.
            console.error(`surface log_error failed: ${describeError(err)}`);
        }
        return;
    }
    if (terminalFailureRendered) {
        // A terminal static-failure message is already on screen; leave it and
        // just trace, rather than overwriting the actionable message.
        console.error(
            `surface uncaught (pre-kernel, terminal): ${message} [${source}]`,
        );
        return;
    }
    try {
        renderStaticFailure(message);
    } catch {
        // A render failure must never propagate out of a listener.
    }
}

/**
 * Install the two global handlers (`error` + `unhandledrejection`). Called first
 * in the bootstrap sequence so an error anywhere in the rest of boot is caught.
 * Each listener body is fully guarded: a listener must never raise.
 *
 * Exported for the bootstrap sequence and the unit tests.
 */
export function installGlobalHandlers(): void {
    window.addEventListener(
        "unhandledrejection",
        (ev: PromiseRejectionEvent) => {
            try {
                handleGlobalError(
                    "Unhandled promise rejection: " + describeError(ev.reason),
                    "window.unhandledrejection",
                );
            } catch {
                // Swallow — must never raise from a listener.
            }
        },
    );
    window.addEventListener("error", (ev: ErrorEvent) => {
        try {
            const v: unknown =
                ev.error !== null && ev.error !== undefined
                    ? (ev.error as unknown)
                    : `${ev.message} at ${ev.filename}:${ev.lineno}:${ev.colno}`;
            handleGlobalError(
                "Uncaught error: " + describeError(v),
                "window.error",
            );
        } catch {
            // Swallow — must never raise from a listener.
        }
    });
}

/**
 * A component-module entry in the surface manifest: one declared **instance**,
 * its config `kind`, the build-ID-stamped module URL, and the URLs of the core
 * wasm modules that module instantiates over. Shape mirrored from `page.rs`'s
 * `ManifestComponent` — backend-produced, bootstrap-consumed, never a WS frame
 * and never touched by ts-rs.
 *
 * One entry per instance, not per kind: sibling instances of one kind name the
 * same transpiled module and the same cores, and differ in the import table
 * built for each — which carries the instance id every host call is checked
 * against.
 *
 * `cores` is named by the backend and not discovered here: the transpiled glue
 * looks a core module up synchronously, so nothing may be fetched at that
 * point and every core has to be compiled at bring-up.
 *
 * `contract` names the component contract the kind's artifact is built
 * against, as `ProcessorContract` displays it. The glue cannot tell the
 * contracts apart — it reads the same unversioned import keys for both and
 * does not type-check — so the import table and the activation entry are
 * chosen by this field and nothing else.
 */
export interface ManifestComponent {
    instance: string;
    kind: string;
    module: string;
    cores: string[];
    contract: string;
}

/**
 * One configured instance this host is not serving, because its kind's record
 * names a hosting contract the backend does not read. It carries no module URL
 * and no cores: there is nothing to bring up, and `reason` is what the page and
 * the kernel's failure row say instead.
 */
export interface WithheldInstance {
    instance: string;
    kind: string;
    reason: string;
}

/**
 * The component-module manifest embedded in the page. Shape mirrored from
 * `page.rs`'s `SurfaceManifest`: `kernel` is the kernel module URL, `components`
 * lists each configured component's module URL, and `withheld` names each
 * configured instance the backend declined to serve.
 */
export interface SurfaceManifest {
    kernel: string;
    components: ManifestComponent[];
    withheld: WithheldInstance[];
}

/** Structural guard: the parsed JSON matches the frozen manifest shape. */
function isSurfaceManifest(value: unknown): value is SurfaceManifest {
    if (typeof value !== "object" || value === null) {
        return false;
    }
    const obj = value as Record<string, unknown>;
    if (typeof obj.kernel !== "string" || !Array.isArray(obj.components)) {
        return false;
    }
    if (
        !Array.isArray(obj.withheld) ||
        !obj.withheld.every((w): w is WithheldInstance => {
            if (typeof w !== "object" || w === null) {
                return false;
            }
            const entry = w as Record<string, unknown>;
            return (
                typeof entry.instance === "string" &&
                typeof entry.kind === "string" &&
                typeof entry.reason === "string"
            );
        })
    ) {
        return false;
    }
    return obj.components.every((c): c is ManifestComponent => {
        if (typeof c !== "object" || c === null) {
            return false;
        }
        const entry = c as Record<string, unknown>;
        return (
            typeof entry.instance === "string" &&
            typeof entry.kind === "string" &&
            typeof entry.module === "string" &&
            typeof entry.contract === "string" &&
            Array.isArray(entry.cores) &&
            entry.cores.every((core) => typeof core === "string")
        );
    });
}

/** Parse the manifest `<script>`, or null if it is absent or not well-formed. */
function readManifest(): SurfaceManifest | null {
    const script = document.getElementById(MANIFEST_SCRIPT_ID);
    if (script === null || script.textContent === null) {
        return null;
    }
    let parsed: unknown;
    try {
        parsed = JSON.parse(script.textContent);
    } catch {
        return null;
    }
    return isSurfaceManifest(parsed) ? parsed : null;
}

/**
 * Read and validate the manifest the bootstrap needs before loading modules. A
 * served page always carries a well-formed manifest, so a missing or malformed
 * one means a broken deploy — render the last-resort static failure (no WS
 * exists to report over) and return null so the bootstrap aborts rather than
 * loading modules with no wiring.
 *
 * The `surface-slug` / `brenn-build-id` / `surface-config-channel` metas are on
 * the page too, but they are the kernel's inputs (it re-reads them in
 * `start()`), not the bootstrap's.
 *
 * Exported for the bootstrap sequence and the unit tests.
 */
export function readSurfaceManifest(): SurfaceManifest | null {
    const manifest = readManifest();
    if (manifest === null) {
        renderStaticFailure(
            "This surface page is missing its component manifest. " +
                "This usually means a broken or incomplete deploy.",
        );
        return null;
    }
    return manifest;
}

/**
 * A wasm-bindgen `--target web` module: its default export is the async init
 * function that fetches, compiles, and instantiates the module's wasm. The
 * bootstrap never parses a frame, so it types only what it calls on a module.
 */
interface WasmModule {
    default(): Promise<unknown>;
}

/**
 * The kernel module additionally exports `start()`, which brings the kernel online
 * (owns the WS connection, mounts components) and returns the handle the
 * post-kernel error path forwards over. Returned by `loadKernel` so the
 * bootstrap sequence can call `start()` after installing the seam listeners.
 */
export interface KernelModule extends WasmModule {
    start(): KernelErrorSink;
    /**
     * The processor host seam (`surface/kernel`'s `entry.rs`): the free functions
     * a headless instance's import shims delegate to. Every one takes the
     * instance id from the loader's own closure over the manifest entry — the
     * component never names itself.
     *
     * The four port entries answer `undefined` for ok and the WIT variant as
     * `{ tag, val? }` for everything the contract has a word for, and *throw*
     * for the one thing it does not: a publish to a port the component's
     * specification never declared. That thrown value carries no `payload`, so
     * the glue lets it escape as a trap rather than lifting it into an error
     * variant.
     */
    brenn_processor_publish(
        instance: string,
        port: string,
        body: string,
        urgency: string | undefined,
    ): PortRefusal | undefined;
    /** `deliverAfter` is epoch milliseconds UTC, typed `bigint` because the WIT `u64` exceeds `number`'s safe integer range. */
    brenn_processor_publish_deferred(
        instance: string,
        port: string,
        body: string,
        deliverAfter: bigint,
    ): PortRefusal | undefined;
    brenn_processor_defer_cancel(
        instance: string,
        port: string,
        index: number,
    ): PortRefusal | undefined;
    brenn_processor_defer_edit(
        instance: string,
        port: string,
        index: number,
        body: string | undefined,
        deliverAfter: bigint | undefined,
    ): PortRefusal | undefined;
    /**
     * One synchronous call to the peer the document wired `port` to, answered
     * inline with the peer's reply (`undefined` for a peer that replied nothing).
     *
     * Unlike the port family this throws for *both* failures, because that is how
     * the glue lifts a WIT `result`: a `call-error` is thrown as the
     * `{ payload: { tag, val } }` envelope the guest lifts into its error variant,
     * and a port outside the caller's declared `call` vocabulary is thrown as a
     * bare string, which carries no `payload` and so escapes as the trap it is.
     */
    brenn_processor_call(
        instance: string,
        port: string,
        payload: string,
    ): string | undefined;
    /**
     * The `brenn:processor@0.2.0` twins of the port and call entries: each body
     * is the glue's own `Body` object, passed through unread, and each answers
     * exactly as its string twin does.
     */
    brenn_processor_publish_body(
        instance: string,
        port: string,
        body: Body,
        urgency: string | undefined,
    ): PortRefusal | undefined;
    brenn_processor_publish_deferred_body(
        instance: string,
        port: string,
        body: Body,
        deliverAfter: bigint,
    ): PortRefusal | undefined;
    brenn_processor_defer_edit_body(
        instance: string,
        port: string,
        index: number,
        body: Body | undefined,
        deliverAfter: bigint | undefined,
    ): PortRefusal | undefined;
    brenn_processor_call_body(
        instance: string,
        port: string,
        body: Body,
    ): Body | undefined;
    brenn_processor_log(instance: string, level: string, message: string): void;
    brenn_processor_alert(
        instance: string,
        severity: string,
        title: string,
        body: string,
    ): void;
    brenn_processor_config_get(
        instance: string,
        key: string,
    ): string | undefined;
    /**
     * `contract` names the component contract `entry` was built for, and with
     * it what the kernel hands `entry`: the activation as JSON text under
     * 0.1.0, the record the glue destructures under 0.2.0.
     */
    brenn_processor_register(
        instance: string,
        entry: (activation: never) => unknown,
        contract: string,
    ): boolean;
    brenn_processor_load_failed(instance: string, detail: string): void;
    brenn_processor_withheld(instance: string, reason: string): void;
    /**
     * `brenn:processor/blobs` as a page serves it. A handle is the kernel's
     * number for a writer or a blob the activation holds. A refusal is thrown as
     * the `{ payload: variant }` envelope the glue lifts into the WIT error
     * variant, except `publish`'s, which is returned like a port refusal; a
     * handle the kernel does not hold for `instance` is thrown as an `Error`,
     * the guest's trap.
     */
    brenn_blobs_limits(instance: string): BlobLimits;
    brenn_blobs_open(
        instance: string,
        port: string,
        index: number,
        name: string,
    ): number;
    brenn_blobs_size(instance: string, handle: number): bigint;
    brenn_blobs_content_type(instance: string, handle: number): string;
    brenn_blobs_read(
        instance: string,
        handle: number,
        offset: bigint,
        len: number,
    ): Uint8Array;
    brenn_blobs_drop(instance: string, handle: number): void;
    brenn_blobs_create(instance: string, contentType: string): number;
    brenn_blobs_write(
        instance: string,
        writer: number,
        offset: bigint,
        bytes: Uint8Array,
    ): void;
    brenn_blobs_seal(instance: string, writer: number): number;
    brenn_blobs_drop_writer(instance: string, writer: number): void;
    /**
     * `names[i]` is the attachment name of the blob whose handle is
     * `handles[i]`, as the glue found it on the object it was lent; the kernel
     * judges whether it is one.
     */
    brenn_blobs_publish(
        instance: string,
        port: string,
        body: Body,
        names: string[],
        handles: unknown[],
        urgency: string | undefined,
        deliverAfter: bigint | undefined,
    ): BlobsPublishRefusal | undefined;
    /**
     * `blobs.publish-parameterized`: `brenn_blobs_publish`'s arguments and
     * the parameters as two parallel lists. Answers the message's id; throws
     * the refusal envelope the glue lifts, or an `Error` for a trap.
     */
    brenn_blobs_publish_parameterized(
        instance: string,
        port: string,
        body: Body,
        names: string[],
        handles: unknown[],
        urgency: string | undefined,
        deliverAfter: bigint | undefined,
        parameterNames: string[],
        parameterValues: string[],
    ): string;
    /**
     * `mqtt-port.publish`: the parameterized publish's arguments and the
     * three options as the glue lifted them. Answers as
     * `brenn_blobs_publish_parameterized`.
     */
    brenn_mqtt_port_publish(
        instance: string,
        port: string,
        body: Body,
        names: string[],
        handles: unknown[],
        urgency: string | undefined,
        deliverAfter: bigint | undefined,
        parameterNames: string[],
        parameterValues: string[],
        qos: number | undefined,
        retain: boolean | undefined,
        lifetime: unknown,
    ): string;
    brenn_mqtt_port_outcome_port(
        instance: string,
        port: string,
    ): string | undefined;
    /**
     * The DOM capability seam. Node handles are the WIT `u64`, so they cross as
     * `bigint`. Every one of these throws on a refusal — an unknown handle, a tag
     * or attribute off the host's allow-list, an ungranted instance — which the
     * component takes as a trap.
     */
    brenn_dom_root(instance: string): bigint;
    brenn_dom_create_element(instance: string, tag: string): bigint;
    brenn_dom_set_attribute(
        instance: string,
        node: bigint,
        name: string,
        value: string,
    ): void;
    brenn_dom_remove_attribute(
        instance: string,
        node: bigint,
        name: string,
    ): void;
    brenn_dom_set_text(instance: string, node: bigint, text: string): void;
    brenn_dom_set_style_property(
        instance: string,
        node: bigint,
        name: string,
        value: string,
    ): void;
    brenn_dom_remove_style_property(
        instance: string,
        node: bigint,
        name: string,
    ): void;
    brenn_dom_append(instance: string, parent: bigint, child: bigint): void;
    brenn_dom_insert_before(
        instance: string,
        parent: bigint,
        child: bigint,
        reference: bigint | undefined,
    ): void;
    brenn_dom_remove(instance: string, node: bigint): void;
    brenn_dom_value(instance: string, node: bigint): string;
    brenn_dom_set_value(instance: string, node: bigint, value: string): void;
    brenn_dom_listen(
        instance: string,
        node: bigint,
        event: string,
        port: string,
    ): void;
    brenn_dom_utc_offset_minutes(instance: string, epochMs: bigint): number;
    brenn_dom_animate(
        instance: string,
        node: bigint,
        keyframes: string,
        options: string,
    ): string | undefined;
    brenn_dom_prefers_reduced_motion(instance: string): boolean;
    brenn_dom_instance(instance: string): string;
    brenn_dom_page_root(instance: string): bigint;
    brenn_dom_page_body(instance: string): bigint;
    brenn_dom_instance_wrapper(
        instance: string,
        of: string,
    ): bigint | undefined;
    brenn_dom_parent(instance: string, node: bigint): bigint | undefined;
}

/**
 * A port refusal as the kernel answers it: the WIT variant's name, and its
 * payload exactly for a variant that carries one. The glue lowers it as the
 * variant it is.
 */
export interface PortRefusal {
    tag: string;
    val?: string;
}

/**
 * A `blobs.publish` refusal as the kernel answers it: the `publish-error`
 * variant, a `ports.publish` refusal nested under `plain`.
 */
export interface BlobsPublishRefusal {
    tag: string;
    val?: string | PortRefusal;
}

/** `blobs.publish-options` as the glue lifts it. */
interface BlobsPublishOptions {
    urgency: string | undefined;
    deliverAfter: bigint | undefined;
}

/**
 * `blobs.parameterized-publish-options` as the glue lifts it, and the
 * fields `mqtt-port.publish-options` adds. The lifetime is handed to the
 * kernel as it arrived.
 */
interface PortPublishOptions extends BlobsPublishOptions {
    parameters: [string, string][];
    qos?: number | undefined;
    retain?: boolean | undefined;
    lifetime?: unknown;
}

/** `blobs.blob-limits` as the glue lowers it. */
export interface BlobLimits {
    maxReadBytes: number;
    maxWriteBytes: number;
}

/**
 * A `brenn:processor@0.2.0` body as the glue lifts and lowers it. The kernel
 * builds and reads it; this layer only passes it through.
 */
export interface Body {
    contentType: string | undefined;
    bytes: Uint8Array;
}

/**
 * A `jco transpile --instantiation` module: instantiation-free at evaluation, so
 * one evaluation per *kind* is correct and sibling instances share the compiled
 * core modules through it. `getCoreModule` resolves the core wasm filenames the
 * glue asks for; `imports` is keyed by unversioned WIT interface name.
 */
interface ProcessorModule {
    instantiate(
        getCoreModule: (name: string) => WebAssembly.Module,
        imports: Record<string, Record<string, unknown>>,
    ): unknown;
}

/** What a transpiled `brenn:processor@0.1.0` world exports: the activation entry point. */
export interface ProcessorInstance {
    receive(activation: WitActivation): string | undefined;
}

/**
 * What a transpiled `brenn:processor@0.2.0` world exports. The activation is
 * the record the kernel built in the glue's own shape; its reply is a `Body`.
 */
export interface BytesProcessorInstance {
    receive(activation: unknown): Body | undefined;
}

/**
 * The `activation` record as the transpiled glue destructures it. The kernel
 * hands the shim its own JSON (snake-cased serde), so the only work at the
 * boundary is the field renaming the canonical ABI's lifting expects.
 */
interface WitActivation {
    ports: {
        port: string;
        envelopes: string[];
        newFrom: number;
        dropped: number;
    }[];
    deferred: {
        port: string;
        entries: {
            index: number;
            payload: string;
            deliverAfter: bigint;
        }[];
    }[];
    now: bigint | undefined;
    sync: string | undefined;
}

/**
 * The same record as the kernel serializes it. Exported for the transplant
 * parity harness, which drives a real transpiled guest through
 * `activationEntry` — the shape a scripted activation must be written in to
 * reach a component the way the kernel reaches one.
 */
export interface KernelActivation {
    ports: {
        port: string;
        envelopes: string[];
        new_from: number;
        dropped: number;
    }[];
    deferred: {
        port: string;
        entries: {
            index: number;
            payload: string;
            deliver_after: number;
        }[];
    }[];
    now: number | null;
    sync: string | null;
}

/** How the bootstrap dynamically imports a module URL; overridable in tests. */
export type ModuleImporter = (url: string) => Promise<unknown>;

const defaultImporter: ModuleImporter = (url) => import(/* @vite-ignore */ url);

/**
 * Load and initialize the kernel module at `kernelUrl`. Returns the initialized
 * kernel module — whose `start()` the bootstrap sequence calls after installing
 * the seam listeners — or null when it failed to load.
 *
 * Component instances are not brought up here: their config map and bindings row
 * arrive with `Welcome`, which is after `start()`, so the kernel names them on
 * `brenn-processor-start` and `startProcessors` answers.
 *
 * Kernel import/init failure (deploy-window fetch failure, 404, wasm init throw)
 * routes through `cappedReload` — the transient/deploy-race class the reload
 * guard exists for. Without this a page loading during a deploy would wedge on a
 * static error page.
 *
 * Exported for the bootstrap sequence and the unit tests.
 */
export async function loadKernel(
    kernelUrl: string,
    importModule: ModuleImporter = defaultImporter,
): Promise<KernelModule | null> {
    let kernel: KernelModule;
    try {
        kernel = (await importModule(kernelUrl)) as KernelModule;
        await kernel.default();
    } catch (err) {
        console.error(
            `surface kernel module load failed: ${describeError(err)}`,
        );
        cappedReload("kernel load failed");
        return null;
    }
    return kernel;
}

/**
 * Load a transpiled processor kind's module once and memoize it, along with the
 * compiled core `WebAssembly.Module`s it instantiates over. One evaluated glue
 * module and one compiled core module per kind, for the page.
 *
 * Compiling is the expensive half and is the half that does not vary: an
 * instance is minted per activation out of these, so a kind's code is compiled
 * once however many activations it sees.
 *
 * The glue asks for a core by file name and the lookup is synchronous —
 * `--instantiation sync` cannot await, which is what lets an instance be minted
 * inside a gesture's activation entry. So every core is fetched and compiled
 * here, at bring-up, and `coreLookup` is a map read.
 */
class ProcessorKindCache {
    private readonly modules = new Map<string, Promise<ProcessorModule>>();
    private readonly cores = new Map<string, Promise<WebAssembly.Module>>();

    constructor(private readonly importModule: ModuleImporter) {}

    module(url: string): Promise<ProcessorModule> {
        let mod = this.modules.get(url);
        if (mod === undefined) {
            mod = this.importModule(url) as Promise<ProcessorModule>;
            this.modules.set(url, mod);
        }
        return mod;
    }

    /**
     * Compile every core the manifest names for a kind, keyed by the basename
     * the glue will ask for, and answer from that map afterwards. Awaited once
     * per instance at bring-up; the second caller for a kind awaits the same
     * compilations.
     */
    async coreLookup(
        coreUrls: string[],
    ): Promise<(name: string) => WebAssembly.Module> {
        const compiled = new Map<string, WebAssembly.Module>();
        await Promise.all(
            coreUrls.map(async (url) => {
                let core = this.cores.get(url);
                if (core === undefined) {
                    core = WebAssembly.compileStreaming(fetch(url));
                    this.cores.set(url, core);
                }
                compiled.set(coreBasename(url), await core);
            }),
        );
        return (name) => {
            const core = compiled.get(name);
            if (core === undefined) {
                throw new Error(
                    `the transpiled module asked for core '${name}', which the page ` +
                        `manifest does not name (it names ${[...compiled.keys()].join(", ")}) — ` +
                        "the served assets and the page that named them are from different builds",
                );
            }
            return core;
        };
    }
}

/**
 * The file name a core URL names, which is the name the glue asks for. Strips
 * the directory and the `?v=` build stamp the backend mints every asset URL
 * with.
 */
function coreBasename(url: string): string {
    const path = url.split("?")[0] ?? url;
    return path.slice(path.lastIndexOf("/") + 1);
}

/**
 * Build one instance's WIT import object. Every entry is a thin arrow closed
 * over `instance`, delegating to the kernel's host seam — the TS layer holds no
 * policy, decides nothing, and cannot name an instance the kernel did not give
 * it.
 *
 * The transpiled glue keys imports by unversioned interface name and pulls only
 * the interfaces the artifact actually imports, so offering all six is safe for
 * any transpilable-profile component. They are offered unconditionally on
 * purpose: a kind that does not import one never reads the key, boot proved
 * every import a kind does take against that instance's own grants, and each
 * kernel host seam re-checks the live grant regardless. Policy lives in the
 * kernel; this layer holds none and must not grow any.
 *
 * A `dom` component takes none of this: its artifact is a wasm-bindgen ES module
 * per instance, loaded by `import()`, where a headless one is a jco
 * `--instantiation` module per kind. Build-artifact-forced, which is the whole
 * reason the loader forks here and nowhere else.
 *
 * A refused publish reaches the guest as the WIT `publish-error` variant the
 * kernel answered, a refused deferred-message control op as the `defer-error`
 * variant, and a browser-refused animation as `animate-error`'s `refused`: the
 * glue's `getErrorPayload` reads a thrown value's own `payload` property, so the
 * shim throws the variant rather than returning it.
 *
 * A port the component's specification does not declare is not a refusal and
 * gets no variant: the kernel entry throws, that throw passes straight through
 * this shim, and the absent `payload` is what makes the glue surface it as a
 * trap.
 */
function processorImports(
    kernel: KernelModule,
    instance: string,
): Record<string, Record<string, unknown>> {
    const publish = (port: string, payload: string, urgency?: string): void =>
        refuse(
            kernel.brenn_processor_publish(instance, port, payload, urgency),
        );
    return {
        "brenn:processor/ports": {
            publish: (port: string, payload: string) => publish(port, payload),
            publishWithUrgency: (
                port: string,
                payload: string,
                urgency: string,
            ) => publish(port, payload, urgency),
            publishDeferred: (
                port: string,
                payload: string,
                deliverAfter: bigint,
            ) =>
                refuse(
                    kernel.brenn_processor_publish_deferred(
                        instance,
                        port,
                        payload,
                        deliverAfter,
                    ),
                ),
            deferCancel: (port: string, index: number) =>
                refuse(
                    kernel.brenn_processor_defer_cancel(instance, port, index),
                ),
            deferEdit: (
                port: string,
                index: number,
                payload: string | undefined,
                deliverAfter: bigint | undefined,
            ) =>
                refuse(
                    kernel.brenn_processor_defer_edit(
                        instance,
                        port,
                        index,
                        payload,
                        deliverAfter,
                    ),
                ),
        },
        "brenn:processor/calls": {
            // No wrapper: the kernel answers in the glue's own two shapes, so
            // there is nothing here to translate.
            call: (port: string, payload: string) =>
                kernel.brenn_processor_call(instance, port, payload),
        },
        ...sharedImports(kernel, instance),
    };
}

/**
 * The `brenn:processor@0.2.0` import table: `processorImports` with `ports` and
 * `calls` bound to the kernel's `_body` entries. A body is the glue's `Body`
 * object, handed to the kernel as it arrived and back as the kernel built it.
 *
 * `brenn:processor/mqtt-port` hands the kernel the handle number on each blob
 * it was lent, as `blobs.publish` does. No `brenn:processor/bus` key: that
 * interface carries types only, and the glue never reads one.
 */
function processorImportsBytes(
    kernel: KernelModule,
    instance: string,
): Record<string, Record<string, unknown>> {
    const blobs = blobImports(kernel, instance);
    const publish = (port: string, body: Body, urgency?: string): void =>
        refuse(
            kernel.brenn_processor_publish_body(instance, port, body, urgency),
        );
    return {
        "brenn:processor/ports": {
            publish: (port: string, body: Body) => publish(port, body),
            publishWithUrgency: (port: string, body: Body, urgency: string) =>
                publish(port, body, urgency),
            publishDeferred: (port: string, body: Body, deliverAfter: bigint) =>
                refuse(
                    kernel.brenn_processor_publish_deferred_body(
                        instance,
                        port,
                        body,
                        deliverAfter,
                    ),
                ),
            deferCancel: (port: string, index: number) =>
                refuse(
                    kernel.brenn_processor_defer_cancel(instance, port, index),
                ),
            deferEdit: (
                port: string,
                index: number,
                body: Body | undefined,
                deliverAfter: bigint | undefined,
            ) =>
                refuse(
                    kernel.brenn_processor_defer_edit_body(
                        instance,
                        port,
                        index,
                        body,
                        deliverAfter,
                    ),
                ),
        },
        "brenn:processor/calls": {
            call: (port: string, body: Body) =>
                kernel.brenn_processor_call_body(instance, port, body),
        },
        "brenn:processor/blobs": blobs,
        "brenn:processor/mqtt-port": {
            publish: (
                port: string,
                body: Body,
                attachments: [string, unknown][],
                options: PortPublishOptions,
            ) =>
                kernel.brenn_mqtt_port_publish(
                    ...portPublishArgs(instance, port, body, attachments, options),
                    options.qos,
                    options.retain,
                    options.lifetime,
                ),
            outcomePort: (port: string) =>
                kernel.brenn_mqtt_port_outcome_port(instance, port),
        },
        ...sharedImports(kernel, instance),
    };
}

/** The handle number on a blob the glue lent, for the kernel to judge. */
function handleOf(blob: unknown): unknown {
    return (blob as { handle?: unknown }).handle;
}

/**
 * The positional arguments `brenn_blobs_publish_parameterized` takes, which
 * `brenn_mqtt_port_publish` takes first.
 */
type PortPublishArgs = [
    instance: string,
    port: string,
    body: Body,
    names: string[],
    handles: unknown[],
    urgency: string | undefined,
    deliverAfter: bigint | undefined,
    parameterNames: string[],
    parameterValues: string[],
];

/**
 * A parameterized or typed publish's record flattened into the kernel's
 * positional arguments: attachment names beside their handles, then the
 * options, then the parameters as two parallel lists.
 */
function portPublishArgs(
    instance: string,
    port: string,
    body: Body,
    attachments: [string, unknown][],
    options: PortPublishOptions,
): PortPublishArgs {
    return [
        instance,
        port,
        body,
        attachments.map(([name]) => name),
        attachments.map(([, blob]) => handleOf(blob)),
        options.urgency,
        options.deliverAfter,
        options.parameters.map(([name]) => name),
        options.parameters.map(([, value]) => value),
    ];
}

/**
 * The key the transpiled glue calls a resource's drop through:
 * `Symbol.dispose` where the runtime has it, else `Symbol.for("dispose")` —
 * the glue's own spelling.
 */
const GLUE_DISPOSE: symbol =
    (Symbol as unknown as { dispose?: symbol }).dispose ?? Symbol.for("dispose");

/**
 * `brenn:processor/blobs` as a page serves it: `limits`, `open`, `create`,
 * `publish`, `publishParameterized` and the `Blob` and `Writer` classes,
 * closed over `kernel` and `instance`.
 *
 * Made per instantiation, so each guest instance is handed its own classes.
 * The glue requires `open` and `seal` to return an instance of the `Blob` class
 * it was given and `create` one of the `Writer` class, and reaches the host's
 * drop only through an instance's `Symbol.dispose`. Every answer is the
 * kernel's; this holds handle numbers and nothing else. `publish` hands the
 * kernel the handle number found on each blob it was lent, and the kernel
 * decides whether it is one.
 */
function blobImports(
    kernel: KernelModule,
    instance: string,
): Record<string, unknown> {
    class PageBlob {
        readonly handle: number;

        constructor(handle: number) {
            this.handle = handle;
        }

        size(): bigint {
            return kernel.brenn_blobs_size(instance, this.handle);
        }

        contentType(): string {
            return kernel.brenn_blobs_content_type(instance, this.handle);
        }

        read(offset: bigint, len: number): Uint8Array {
            return kernel.brenn_blobs_read(instance, this.handle, offset, len);
        }

        [GLUE_DISPOSE](): void {
            kernel.brenn_blobs_drop(instance, this.handle);
        }
    }
    class PageWriter {
        private readonly handle: number;

        constructor(handle: number) {
            this.handle = handle;
        }

        write(offset: bigint, bytes: Uint8Array): void {
            kernel.brenn_blobs_write(instance, this.handle, offset, bytes);
        }

        seal(): PageBlob {
            return new PageBlob(kernel.brenn_blobs_seal(instance, this.handle));
        }

        [GLUE_DISPOSE](): void {
            kernel.brenn_blobs_drop_writer(instance, this.handle);
        }
    }
    return {
        limits: () => kernel.brenn_blobs_limits(instance),
        open: (port: string, index: number, name: string) =>
            new PageBlob(kernel.brenn_blobs_open(instance, port, index, name)),
        create: (contentType: string) =>
            new PageWriter(kernel.brenn_blobs_create(instance, contentType)),
        publish: (
            port: string,
            body: Body,
            attachments: [string, PageBlob][],
            options: BlobsPublishOptions,
        ) =>
            refuse(
                kernel.brenn_blobs_publish(
                    instance,
                    port,
                    body,
                    attachments.map(([name]) => name),
                    attachments.map(([, blob]) => handleOf(blob)),
                    options.urgency,
                    options.deliverAfter,
                ),
            ),
        publishParameterized: (
            port: string,
            body: Body,
            attachments: [string, PageBlob][],
            options: PortPublishOptions,
        ) =>
            kernel.brenn_blobs_publish_parameterized(
                ...portPublishArgs(instance, port, body, attachments, options),
            ),
        Blob: PageBlob,
        Writer: PageWriter,
    };
}

/**
 * Throw a port refusal the way the glue lifts an error variant. The kernel
 * answers every port call with `undefined` for ok or the variant itself; which
 * family it belongs to, and what its payload says, are the kernel's, so one
 * thrower serves both contracts and `blobs.publish`.
 */
function refuse(answer: PortRefusal | BlobsPublishRefusal | undefined): void {
    if (answer !== undefined) {
        throw { payload: answer };
    }
}

/**
 * The import entries both contracts share: every interface other than `ports`
 * and `calls` is the same `@0.1.0` interface under either.
 */
function sharedImports(
    kernel: KernelModule,
    instance: string,
): Record<string, Record<string, unknown>> {
    return {
        "brenn:processor/log": {
            log: (level: string, message: string) =>
                kernel.brenn_processor_log(instance, level, message),
        },
        "brenn:processor/alert": {
            alert: (severity: string, title: string, body: string) =>
                kernel.brenn_processor_alert(instance, severity, title, body),
        },
        "brenn:processor/config": {
            get: (key: string) =>
                kernel.brenn_processor_config_get(instance, key),
        },
        "brenn:processor/dom": {
            root: () => kernel.brenn_dom_root(instance),
            createElement: (tag: string) =>
                kernel.brenn_dom_create_element(instance, tag),
            setAttribute: (node: bigint, name: string, value: string) =>
                kernel.brenn_dom_set_attribute(instance, node, name, value),
            removeAttribute: (node: bigint, name: string) =>
                kernel.brenn_dom_remove_attribute(instance, node, name),
            setText: (node: bigint, text: string) =>
                kernel.brenn_dom_set_text(instance, node, text),
            setStyleProperty: (node: bigint, name: string, value: string) =>
                kernel.brenn_dom_set_style_property(instance, node, name, value),
            removeStyleProperty: (node: bigint, name: string) =>
                kernel.brenn_dom_remove_style_property(instance, node, name),
            append: (parent: bigint, child: bigint) =>
                kernel.brenn_dom_append(instance, parent, child),
            insertBefore: (
                parent: bigint,
                child: bigint,
                reference: bigint | undefined,
            ) =>
                kernel.brenn_dom_insert_before(
                    instance,
                    parent,
                    child,
                    reference,
                ),
            remove: (node: bigint) => kernel.brenn_dom_remove(instance, node),
            value: (node: bigint) => kernel.brenn_dom_value(instance, node),
            setValue: (node: bigint, value: string) =>
                kernel.brenn_dom_set_value(instance, node, value),
            listen: (node: bigint, event: string, port: string) =>
                kernel.brenn_dom_listen(instance, node, event, port),
            utcOffsetMinutes: (epochMs: bigint) =>
                kernel.brenn_dom_utc_offset_minutes(instance, epochMs),
            // The kernel answers a browser refusal with its message, and the
            // glue lowers a thrown `payload` into `err(refused(message))`.
            animate: (node: bigint, keyframes: string, options: string) => {
                const refused = kernel.brenn_dom_animate(
                    instance,
                    node,
                    keyframes,
                    options,
                );
                if (refused !== undefined) {
                    throw { payload: { tag: "refused", val: refused } };
                }
            },
            prefersReducedMotion: () =>
                kernel.brenn_dom_prefers_reduced_motion(instance),
            instance: () => kernel.brenn_dom_instance(instance),
        },
        "brenn:processor/page-dom": {
            pageRoot: () => kernel.brenn_dom_page_root(instance),
            pageBody: () => kernel.brenn_dom_page_body(instance),
            instanceWrapper: (of: string) =>
                kernel.brenn_dom_instance_wrapper(instance, of),
            parent: (node: bigint) => kernel.brenn_dom_parent(instance, node),
        },
    };
}

/**
 * Wrap a transpiled instance's `receive` in the activation entry the kernel
 * registers: it takes the kernel's serialized activation, hands the component
 * the lifted record, and answers in the kernel's own vocabulary — return
 * `undefined` for ok with no reply, `{ reply }` for a sync-call activation's
 * answer, an error string for err, throw for trap.
 *
 * The one discrimination rule of this seam, applied by `callReceive` for both
 * contracts: jco lifts the `err` arm
 * of `receive`'s `result<option<string>, receive-error>` into a **throw** (a `ComponentError`
 * carrying the variant on an own `payload` property), so at this boundary err
 * and trap both arrive as exceptions. They are told apart by that property
 * rather than by class, because the generated `ComponentError` is private to the
 * transpiled module and never exported. A component returning err keeps running
 * with its buffer discarded; anything else is a trap and is terminal for the
 * instance.
 *
 * Exported for the transplant parity harness, which drives a real transpiled
 * guest through this exact lift rather than a hand-rolled copy of it.
 */
export function activationEntry(
    instance: ProcessorInstance,
): (activation: string) => string | { reply: string } | undefined {
    return (json: string) => {
        const parsed = JSON.parse(json) as KernelActivation;
        const lifted: WitActivation = {
            ports: parsed.ports.map((window) => ({
                port: window.port,
                envelopes: window.envelopes,
                newFrom: window.new_from,
                dropped: window.dropped,
            })),
            // Every field, always: the canonical ABI traps on a missing one,
            // not a degraded activation.
            deferred: parsed.deferred.map((window) => ({
                port: window.port,
                entries: window.entries.map((entry) => ({
                    index: entry.index,
                    payload: entry.payload,
                    deliverAfter: BigInt(entry.deliver_after),
                })),
            })),
            // option<u64>: null must lower to `undefined`, not BigInt(null) (0n —
            // present zero, not absence).
            now: parsed.now === null ? undefined : BigInt(parsed.now),
            // option<string>: the sync port's name on a sync-call activation.
            sync: parsed.sync === null ? undefined : parsed.sync,
        };
        return callReceive(() => instance.receive(lifted));
    };
}

/**
 * One call of a component's `receive`, answered in the kernel's vocabulary,
 * for either contract: `undefined` for ok with no reply, `{ reply }` for a
 * reply, an error string for err; a trap is rethrown. Err and trap are told
 * apart by the thrown value's own `payload` property (see `activationEntry`).
 */
function callReceive<R>(
    receive: () => R | undefined,
): string | { reply: R } | undefined {
    let reply: R | undefined;
    try {
        reply = receive();
    } catch (err) {
        if (
            typeof err === "object" &&
            err !== null &&
            Object.prototype.hasOwnProperty.call(err, "payload")
        ) {
            // The kernel reads a returned string as the err arm.
            return describeReceiveError((err as { payload: unknown }).payload);
        }
        throw err;
    }
    // `ok(none)` lifts to `undefined`, which is the kernel's own "ok, no
    // reply". `ok(some(reply))` becomes the reply object the kernel reads;
    // whether a reply was allowed at all is the kernel's call, made against
    // the activation's own `sync`.
    return reply === undefined ? undefined : { reply };
}

/**
 * The activation entry the loader registers: one fresh guest instance per call.
 *
 * `mint` builds the instance — the transpiled module's `instantiate` over the
 * kind's compiled cores and this instance's import table — and `entry` is the
 * contract's entry over it (`activationEntry` or `activationEntryBytes`). The
 * instance is used for exactly one activation and then dropped, which is what makes linear
 * memory activation-scoped on the page. Compilation is not repeated; only
 * instantiation is, and that is allocating the guest's initial memory and
 * running its start function.
 *
 * An instantiation that throws is that activation's **trap**: the throw leaves
 * the entry the way a trapping `receive` does, and the kernel reads it as
 * one — the activation did not run.
 */
export function perActivationEntry<I, A, R>(
    mint: () => I,
    entry: (instance: I) => (activation: A) => R,
): (activation: A) => R {
    return (activation: A) => entry(mint())(activation);
}

/**
 * The `brenn:processor@0.2.0` twin of `activationEntry`: the kernel hands the
 * record the glue destructures, already in its shape, so it goes to `receive`
 * untouched; a reply is the glue's `Body`, handed back as `{ reply }`, through
 * the same `callReceive`.
 *
 * Exported for the unit tests.
 */
export function activationEntryBytes(
    instance: BytesProcessorInstance,
): (activation: unknown) => string | { reply: Body } | undefined {
    return (activation: unknown) =>
        callReceive(() => instance.receive(activation));
}

/**
 * The operator's account of a `receive-error`. The variant lifts to
 * `{ tag, val }`; both arms carry a string, and neither is ever parsed — this is
 * the diagnostic that reaches the failure record for that activation.
 */
function describeReceiveError(payload: unknown): string {
    const variant = payload as { tag?: unknown; val?: unknown } | null;
    const tag =
        typeof variant?.tag === "string" ? variant.tag : "receive failed";
    return typeof variant?.val === "string" ? `${tag}: ${variant.val}` : tag;
}

/** The string contract's name, as the server displays and the kernel parses it. */
export const STRING_CONTRACT = "brenn:processor@0.1.0";
/** The byte contract's name, as the server displays and the kernel parses it. */
export const BYTES_CONTRACT = "brenn:processor@0.2.0";

/**
 * The activation entry for `component`, built for the contract its manifest
 * entry names, or null for a contract this page does not know. No default: a
 * wrong table would be read by the glue without complaint.
 */
function entryFor(
    kernel: KernelModule,
    component: ManifestComponent,
    mint: (imports: Record<string, Record<string, unknown>>) => unknown,
): ((activation: never) => unknown) | null {
    switch (component.contract) {
        case STRING_CONTRACT: {
            const imports = processorImports(kernel, component.instance);
            return perActivationEntry(
                () => mint(imports) as ProcessorInstance,
                activationEntry,
            );
        }
        case BYTES_CONTRACT:
            // The table is built per instantiation: its `Blob` class is the
            // one that instance's glue checks `open`'s answers against.
            return perActivationEntry(
                () =>
                    mint(
                        processorImportsBytes(kernel, component.instance),
                    ) as BytesProcessorInstance,
                activationEntryBytes,
            );
        default:
            return null;
    }
}

/**
 * Bring up one headless processor instance: resolve the kind's transpiled module
 * and compile its cores, build this instance's import table, and register an
 * activation entry that mints a fresh instance per call.
 *
 * Linear memory is activation-scoped, so nothing is instantiated here. The
 * instance an activation runs on is built at the top of the entry and dropped
 * when it returns: a component's statics, its heap and its `thread_local!`s do
 * not survive to the next activation, on this host or any other. A component
 * that needs state across activations publishes it on a retained `io` port and
 * reads it back out of that port's window.
 *
 * Every failure — import, core compilation, or a registration the kernel
 * refuses — is reported to the kernel, which marks the instance `failed` and
 * reports the death. There is no error card to render: a headless instance has
 * no wrapper, so the status row is the observable. One instance's failure is one
 * instance's; the surface keeps running.
 */
async function startProcessor(
    kernel: KernelModule,
    cache: ProcessorKindCache,
    component: ManifestComponent,
): Promise<void> {
    try {
        const mod = await cache.module(component.module);
        const getCoreModule = await cache.coreLookup(component.cores);
        const entry = entryFor(kernel, component, (imports) =>
            mod.instantiate(getCoreModule, imports),
        );
        if (entry === null) {
            throw new Error(
                `unknown component contract '${component.contract}'`,
            );
        }
        if (
            !kernel.brenn_processor_register(
                component.instance,
                entry,
                component.contract,
            )
        ) {
            // The kernel already reported why (unknown instance, wrong ABI, or a
            // duplicate registration) and marked nothing; say so and stop here
            // rather than leaving an instantiated-but-undelivered instance
            // looking live in the status table.
            kernel.brenn_processor_load_failed(
                component.instance,
                "activation registration refused",
            );
        }
    } catch (err) {
        const detail = describeError(err);
        console.error(
            `surface processor instance '${component.instance}' ` +
                `(kind '${component.kind}') failed to start: ${detail}`,
        );
        kernel.brenn_processor_load_failed(component.instance, detail);
    }
}

/**
 * Bring up the processor instances the kernel named, in parallel. Instances the
 * manifest does not carry are a broken deploy rather than a component fault —
 * reported to the kernel so the row goes `failed` like any other bring-up
 * failure.
 *
 * Exported for the unit tests.
 */
export async function startProcessors(
    kernel: KernelModule,
    manifest: SurfaceManifest,
    instances: string[],
    importModule: ModuleImporter = defaultImporter,
): Promise<void> {
    // Before anything is loaded: every declared instance owes its page a
    // verdict, and a withheld one's is already decided. Doing it first means the
    // kernel has the whole picture — including a withheld chrome, whose terminal
    // message must not be raced by a sibling's bring-up error card.
    const declared = new Set(instances);
    const withheld = new Set<string>();
    for (const held of manifest.withheld) {
        if (!declared.has(held.instance)) {
            // The manifest and the kernel disagree about which instances this
            // page runs, which is a broken deploy: say so rather than drop the
            // entry, because the page owes a verdict for every declared
            // instance and this one belongs to no declaration.
            console.error(
                `surface page manifest withholds instance '${held.instance}' ` +
                    `(kind '${held.kind}') the kernel did not ask to start`,
            );
            continue;
        }
        withheld.add(held.instance);
        console.error(
            `surface processor instance '${held.instance}' ` +
                `(kind '${held.kind}') is withheld: ${held.reason}`,
        );
        kernel.brenn_processor_withheld(held.instance, held.reason);
    }
    const cache = new ProcessorKindCache(importModule);
    await Promise.all(
        instances.map(async (instance) => {
            if (withheld.has(instance)) {
                // Already reported above, with the reason the backend wrote.
                return;
            }
            const component = manifest.components.find(
                (c) => c.instance === instance,
            );
            if (component === undefined) {
                kernel.brenn_processor_load_failed(
                    instance,
                    "no processor module in the page manifest",
                );
                return;
            }
            await startProcessor(kernel, cache, component);
        }),
    );
}

/**
 * Read the instance-id list off a `brenn-processor-start` detail.
 *
 * A malformed detail (no `instances` array) starts nothing, leaving every
 * declared processor row `Pending` forever — a page that looks like it is still
 * coming up rather than one that broke. The detail is kernel-authored, so a
 * malformed one is kernel↔bootstrap glue drift, the failure mode a same-repo
 * build skew produces; `reportDrift` (wired to the backend error channel in
 * production) carries it to telemetry rather than leaving it in a devtools
 * console nobody watches. A legitimately empty `instances` array is *not* drift
 * and reports nothing.
 */
export function processorStartInstances(
    detail: unknown,
    reportDrift?: (message: string) => void,
): string[] {
    const d = detail as { instances?: unknown } | null | undefined;
    if (!Array.isArray(d?.instances)) {
        const message =
            `surface: brenn-processor-start detail has no instances array ` +
            `(got ${typeof d?.instances}); no processors will start`;
        console.error(message);
        reportDrift?.(message);
        return [];
    }
    const instances: string[] = [];
    for (const i of d.instances) {
        if (typeof i === "string") {
            instances.push(i);
        } else {
            console.error(
                `surface: brenn-processor-start instances contained a ` +
                    `non-string entry (${typeof i}); skipping it`,
            );
        }
    }
    return instances;
}

/**
 * The kernel-to-bootstrap seam events, dispatched by the kernel on `window`.
 * Mirrored from the frozen contract (`brenn_surface_schema::contract`); the
 * bootstrap imports no Rust or generated types, so the names live here as
 * literals kept in step with that contract.
 */
const SURFACE_RELOAD_EVENT = "brenn-surface-reload";
const SURFACE_READY_EVENT = "brenn-surface-ready";
const SURFACE_FAILURE_EVENT = "brenn-surface-failure";
const PROCESSOR_START_EVENT = "brenn-processor-start";

/**
 * The reason to pass to `cappedReload` for a `brenn-surface-reload` seam event.
 * The kernel supplies `detail = { reason }`, but the kernel is a separately
 * deployed wasm artifact, so a missing or non-string reason falls back rather
 * than throwing. Exported for the unit tests.
 */
export function seamReloadReason(detail: unknown): string {
    const d = detail as { reason?: unknown } | null | undefined;
    return typeof d?.reason === "string" ? d.reason : "kernel reload";
}

/**
 * The message to render for a `brenn-surface-failure` seam event. The kernel
 * supplies `detail = { message }`, but it is a separately deployed wasm
 * artifact, so a missing or non-string message falls back rather than throwing.
 * Exported for the unit tests.
 */
export function seamFailureMessage(detail: unknown): string {
    const d = detail as { message?: unknown } | null | undefined;
    return typeof d?.message === "string"
        ? d.message
        : "This surface cannot start. Check the server logs.";
}

/**
 * Install the kernel-to-bootstrap seam listeners on `window`:
 * `brenn-surface-reload` (`detail = { reason }`) funnels every kernel-requested
 * reload — stale build, kernel panic, changed bindings — through `cappedReload`;
 * `brenn-surface-ready` resets the reload counter on the first successful
 * connect.
 *
 * Installed by `bootstrap` *before* `start()`: DOM dispatch is synchronous and
 * reaches only listeners registered at dispatch time, and the kernel's panic
 * hook (installed inside `start()`) can dispatch `brenn-surface-reload`
 * synchronously during `start()` itself — that must land on an already-installed
 * listener or the capped-reload guard never fires for the startup-death case.
 */
function installSeamListeners(
    kernel: KernelModule,
    manifest: SurfaceManifest,
    importModule: ModuleImporter,
): void {
    window.addEventListener(SURFACE_RELOAD_EVENT, (ev: Event) => {
        cappedReload(seamReloadReason((ev as CustomEvent).detail));
    });
    window.addEventListener(SURFACE_READY_EVENT, () => {
        resetReloadCount();
    });
    // Terminal by construction: no reload, and the counter is left alone. The
    // kernel raises this for a page a reload cannot fix, so spending the cap
    // would only end on a message naming neither the cause nor the cure.
    window.addEventListener(SURFACE_FAILURE_EVENT, (ev: Event) => {
        terminalFailureRendered = true;
        renderStaticFailure(seamFailureMessage((ev as CustomEvent).detail));
    });
    // `brenn-processor-start` names the headless instances to bring up. Dispatch
    // is synchronous and bring-up is not, so the handler cannot await: it starts
    // the work and lets the kernel's event loop continue. Every failure inside
    // reports itself to the kernel, so nothing is owed to this promise.
    window.addEventListener(PROCESSOR_START_EVENT, (ev: Event) => {
        const instances = processorStartInstances(
            (ev as CustomEvent).detail,
            // A malformed detail is glue drift: route it through the same
            // post-kernel error channel an uncaught error uses, so it reaches
            // backend telemetry instead of dying in the console.
            (message) => handleGlobalError(message, PROCESSOR_START_EVENT),
        );
        void startProcessors(kernel, manifest, instances, importModule);
    });
}

/**
 * The bootstrap sequence. Runs the boot steps in order: global handlers first
 * (so an error anywhere in the rest of boot is caught), page-input reads, module
 * loading, seam-listener installation, then `start()`. A null return from
 * `readPageInputs` (broken deploy — static failure already rendered) or
 * `loadKernel` (kernel load failed — `cappedReload` already fired) aborts the
 * sequence without calling `start()`.
 *
 * Exported so tests drive it with an injected importer; production calls it via
 * the guarded module-level invocation below.
 */
export async function bootstrap(
    importModule: ModuleImporter = defaultImporter,
): Promise<void> {
    installGlobalHandlers();
    const manifest = readSurfaceManifest();
    if (manifest === null) {
        return;
    }
    const kernel = await loadKernel(manifest.kernel, importModule);
    if (kernel === null) {
        return;
    }
    installSeamListeners(kernel, manifest, importModule);
    setKernelHandle(kernel.start());
}

// Module-level side effect: bootstrap a real surface page. The served page
// carries the manifest `<script>`, and the deferred module script runs after it
// is parsed, so its presence marks a genuine entry — and keeps this module
// import side-effect-free under unit tests, which import the named exports.
if (document.getElementById(MANIFEST_SCRIPT_ID) !== null) {
    void bootstrap();
}
