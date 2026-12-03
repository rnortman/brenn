// @vitest-environment happy-dom
//
// Pins the surface bootstrap reload-loop guard in `frontend/src/surface.ts`.

import {
    afterEach,
    beforeAll,
    beforeEach,
    describe,
    expect,
    it,
    vi,
} from "vitest";
import { expectConsoleError } from "./test-setup.js";
import {
    bootstrap,
    cappedReload,
    installGlobalHandlers,
    loadKernel,
    activationEntryBytes,
    type BlobsPublishRefusal,
    type Body,
    type ManifestComponent,
    processorStartInstances,
    startProcessors,
    type ModuleImporter,
    type PortRefusal,
    readSurfaceManifest,
    renderStaticFailure,
    resetReloadCount,
    seamFailureMessage,
    seamReloadReason,
    setKernelHandle,
    SURFACE_CHROME_DEATH_COUNT_KEY,
    SURFACE_RELOAD_COUNT_KEY,
    type SurfaceManifest,
} from "./surface.js";

/**
 * Runs `body` with `sessionStorage.setItem` replaced by `stub`, then restores
 * it. happy-dom's Storage is Proxy-backed, so a plain assignment or delete does
 * not restore the method; the restore installs a prototype passthrough via
 * defineProperty. Used to exercise the unpersistable-counter branch of
 * cappedReload (setItem that silently no-ops or throws).
 */
function withBrokenSetItem(stub: () => void, body: () => void): void {
    const proto = Object.getPrototypeOf(sessionStorage);
    Object.defineProperty(sessionStorage, "setItem", {
        configurable: true,
        writable: true,
        value: stub,
    });
    try {
        body();
    } finally {
        Object.defineProperty(sessionStorage, "setItem", {
            configurable: true,
            writable: true,
            value: function (this: Storage, key: string, val: string) {
                proto.setItem.call(this, key, val);
            },
        });
    }
}

describe("surface bootstrap capped-reload guard", () => {
    let reloadSpy: ReturnType<typeof vi.spyOn>;

    beforeEach(() => {
        sessionStorage.clear();
        document.body.innerHTML = '<div id="surface-root"></div>';
        // happy-dom exposes window.location but does not pre-stub reload.
        reloadSpy = vi
            .spyOn(window.location, "reload")
            .mockImplementation(() => {});
    });

    afterEach(() => {
        vi.restoreAllMocks();
        sessionStorage.clear();
        document.body.innerHTML = "";
        // Clears the terminal-failure latch the cap tests can set.
        setKernelHandle(null);
    });

    it("first reload: counter → 1, reload called once", () => {
        cappedReload("stale build");
        expect(sessionStorage.getItem(SURFACE_RELOAD_COUNT_KEY)).toBe("1");
        expect(reloadSpy).toHaveBeenCalledTimes(1);
    });

    it("increments across successive reloads up to the cap", () => {
        cappedReload("kernel load failed");
        cappedReload("kernel load failed");
        expect(sessionStorage.getItem(SURFACE_RELOAD_COUNT_KEY)).toBe("2");
        expect(reloadSpy).toHaveBeenCalledTimes(2);
    });

    it("at the cap: no reload, static failure rendered, counter not bumped", () => {
        sessionStorage.setItem(SURFACE_RELOAD_COUNT_KEY, "3");
        expectConsoleError(/surface bootstrap failure/);
        expectConsoleError(/surface reload cap reached/);

        cappedReload("kernel panic");

        expect(reloadSpy).not.toHaveBeenCalled();
        expect(sessionStorage.getItem(SURFACE_RELOAD_COUNT_KEY)).toBe("3");
        const root = document.getElementById("surface-root");
        expect(root?.textContent).toContain("couldn't start");
    });

    it("reset-on-ready clears the counter", () => {
        sessionStorage.setItem(SURFACE_RELOAD_COUNT_KEY, "2");
        resetReloadCount();
        expect(sessionStorage.getItem(SURFACE_RELOAD_COUNT_KEY)).toBeNull();
    });

    it("chrome-death reloads count on their own key, not the shared one", () => {
        cappedReload("chrome died");
        expect(sessionStorage.getItem(SURFACE_CHROME_DEATH_COUNT_KEY)).toBe(
            "1",
        );
        expect(sessionStorage.getItem(SURFACE_RELOAD_COUNT_KEY)).toBeNull();
        expect(reloadSpy).toHaveBeenCalledTimes(1);
    });

    it("reset-on-ready leaves the chrome-death counter alone (loop converges)", () => {
        // Each post-ready chrome-death reload reconnects, fires ready (reset),
        // then dies again. If the chrome-death counter reset here it would loop
        // forever; instead it accumulates to the cap and stops reloading.
        cappedReload("chrome died");
        resetReloadCount();
        cappedReload("chrome died");
        resetReloadCount();
        cappedReload("chrome died");
        resetReloadCount();
        expect(sessionStorage.getItem(SURFACE_CHROME_DEATH_COUNT_KEY)).toBe(
            "3",
        );
        expect(reloadSpy).toHaveBeenCalledTimes(3);

        // At the cap the next chrome death renders the static failure instead of
        // reloading.
        expectConsoleError(/surface bootstrap failure/);
        expectConsoleError(/surface reload cap reached/);
        cappedReload("chrome died");
        expect(reloadSpy).toHaveBeenCalledTimes(3);
        const root = document.getElementById("surface-root");
        expect(root?.textContent).toContain("couldn't start");
    });

    it("tolerant read: unparseable counter is treated as zero", () => {
        sessionStorage.setItem(SURFACE_RELOAD_COUNT_KEY, "not-a-number");
        cappedReload("stale build");
        // Treated as 0, so it increments to 1 and reloads (not stuck).
        expect(sessionStorage.getItem(SURFACE_RELOAD_COUNT_KEY)).toBe("1");
        expect(reloadSpy).toHaveBeenCalledTimes(1);
    });

    // setItem that never persists (silent no-op or throw) means the read-back
    // never confirms the increment, so the cap could never trip via the counter
    // and an unconditional reload would loop forever; cappedReload must instead
    // converge to the static failure. Both storage-failure shapes exercise the
    // same branch, so they share withBrokenSetItem and one assertion body.
    for (const [label, stub] of [
        ["silent no-op", () => {}],
        [
            "setItem throws",
            () => {
                throw new Error("storage disabled");
            },
        ],
    ] as const) {
        it(`unpersistable counter (${label}): converges to static failure, does not reload`, () => {
            expectConsoleError(/surface bootstrap failure/);
            expectConsoleError(/surface reload counter not persistable/);
            withBrokenSetItem(stub, () => {
                cappedReload("kernel load failed");
                expect(reloadSpy).not.toHaveBeenCalled();
                const root = document.getElementById("surface-root");
                expect(root?.textContent).toContain("close and reopen");
            });
        });
    }

    it("renderStaticFailure writes textContent, not markup", () => {
        expectConsoleError(/surface bootstrap failure/);
        renderStaticFailure("<b>boom</b>");
        const root = document.getElementById("surface-root");
        expect(root?.textContent).toBe("<b>boom</b>");
        expect(root?.querySelector("b")).toBeNull();
    });
});

describe("surface bootstrap global error handlers", () => {
    // The window listeners are installed once for the module's lifetime; each
    // test resets the module handle to null in beforeEach, so every test starts
    // in the pre-kernel state regardless of order (post-kernel tests set their own
    // stub handle).
    beforeAll(() => {
        installGlobalHandlers();
    });

    beforeEach(() => {
        document.body.innerHTML = '<div id="surface-root"></div>';
        sessionStorage.clear();
        setKernelHandle(null);
    });

    afterEach(() => {
        vi.restoreAllMocks();
        document.body.innerHTML = "";
        sessionStorage.clear();
        setKernelHandle(null);
    });

    it("pre-kernel: uncaught error renders a static failure into #surface-root", () => {
        expectConsoleError(/surface bootstrap failure/);
        window.dispatchEvent(
            new ErrorEvent("error", {
                message: "pre-kernel-boom",
                error: new Error("pre-kernel-boom"),
            }),
        );
        const root = document.getElementById("surface-root");
        expect(root?.textContent).toContain("pre-kernel-boom");
    });

    it("pre-kernel: unhandled rejection renders a static failure", () => {
        expectConsoleError(/surface bootstrap failure/);
        const rejection = new Event(
            "unhandledrejection",
        ) as unknown as PromiseRejectionEvent;
        Object.defineProperty(rejection, "reason", {
            value: new Error("rejected-boom"),
        });
        window.dispatchEvent(rejection);
        const root = document.getElementById("surface-root");
        expect(root?.textContent).toContain("rejected-boom");
    });

    it("post-kernel: forwards to log_error, logs a console trace, leaves the DOM untouched", () => {
        // A console trace must always exist: log_error is best-effort and
        // silently dropped when the WS is down.
        expectConsoleError(/surface uncaught \(post-kernel\)/);
        const logError = vi.fn();
        setKernelHandle({ log_error: logError });
        window.dispatchEvent(
            new ErrorEvent("error", {
                message: "post-kernel-boom",
                error: new Error("post-kernel-boom"),
            }),
        );
        expect(logError).toHaveBeenCalledTimes(1);
        expect(logError.mock.calls[0]?.[0]).toContain("post-kernel-boom");
        expect(logError.mock.calls[0]?.[1]).toBe("window.error");
        // The kernel owns the surface DOM post-kernel; the handler must not clobber it.
        expect(document.getElementById("surface-root")?.textContent).toBe("");
    });

    it("post-kernel: a throwing log_error is logged, never propagates out of the listener", () => {
        expectConsoleError(/surface uncaught \(post-kernel\)/);
        expectConsoleError(/surface log_error failed/);
        setKernelHandle({
            log_error: () => {
                throw new Error("report failed");
            },
        });
        expect(() =>
            window.dispatchEvent(
                new ErrorEvent("error", {
                    message: "x",
                    error: new Error("x"),
                }),
            ),
        ).not.toThrow();
    });

    it("pre-kernel: a non-Error object rejection is described as JSON", () => {
        expectConsoleError(/surface bootstrap failure/);
        const rejection = new Event(
            "unhandledrejection",
        ) as unknown as PromiseRejectionEvent;
        Object.defineProperty(rejection, "reason", { value: { code: 1 } });
        window.dispatchEvent(rejection);
        expect(document.getElementById("surface-root")?.textContent).toContain(
            '"code":1',
        );
    });

    it("pre-kernel: a circular rejection falls back to String() without throwing", () => {
        expectConsoleError(/surface bootstrap failure/);
        const circular: Record<string, unknown> = {};
        circular.self = circular;
        const rejection = new Event(
            "unhandledrejection",
        ) as unknown as PromiseRejectionEvent;
        Object.defineProperty(rejection, "reason", { value: circular });
        expect(() => window.dispatchEvent(rejection)).not.toThrow();
        expect(document.getElementById("surface-root")?.textContent).toContain(
            "[object Object]",
        );
    });

    it("pre-kernel: an ErrorEvent with no error uses the message/filename fallback", () => {
        expectConsoleError(/surface bootstrap failure/);
        window.dispatchEvent(
            new ErrorEvent("error", {
                message: "no-error-obj",
                filename: "surface.js",
                lineno: 7,
                colno: 3,
                error: null,
            }),
        );
        const text = document.getElementById("surface-root")?.textContent;
        expect(text).toContain("no-error-obj");
        expect(text).toContain("surface.js:7:3");
    });

    it("pre-kernel: a terminal cap message is not overwritten by a later error", () => {
        // At the cap, cappedReload renders the actionable message and latches;
        // a subsequent uncaught error (e.g. the wasm unwind out of start()) must
        // not clobber it with a raw error dump.
        expectConsoleError(/surface bootstrap failure/);
        expectConsoleError(/surface reload cap reached/);
        expectConsoleError(/surface uncaught \(pre-kernel, terminal\)/);
        sessionStorage.setItem(SURFACE_RELOAD_COUNT_KEY, "3");

        cappedReload("kernel panic");
        window.dispatchEvent(
            new ErrorEvent("error", {
                message: "late-boom",
                error: new Error("late-boom"),
            }),
        );

        const text = document.getElementById("surface-root")?.textContent;
        expect(text).toContain("couldn't start");
        expect(text).not.toContain("late-boom");
    });
});

describe("surface bootstrap page-input reads", () => {
    beforeEach(() => {
        document.body.innerHTML = '<div id="surface-root"></div>';
        document.head.innerHTML = "";
    });

    afterEach(() => {
        vi.restoreAllMocks();
        document.body.innerHTML = "";
        document.head.innerHTML = "";
    });

    function setPage(metasAndManifest: string): void {
        document.head.innerHTML = metasAndManifest;
    }

    const METAS =
        '<meta name="surface-slug" content="deskbar">' +
        '<meta name="brenn-build-id" content="build-xyz">';

    function manifestScript(json: string): string {
        return `<script type="application/json" id="brenn-surface-manifest">${json}</script>`;
    }

    it("reads a well-formed manifest", () => {
        setPage(
            METAS +
                manifestScript(
                    JSON.stringify({
                        kernel: "/surface-static/brenn_surface_kernel.js?v=build-xyz",
                        components: [
                            {
                                instance: "echo-stub",
                                kind: "echo-stub",
                                module: "/surface-static/brenn_echo_stub.js?v=build-xyz&instance=echo-stub",
                                cores: ["/surface-static/echo-stub.core.wasm?v=build-xyz"],
                                contract: "brenn:processor@0.1.0",
                            },
                        ],
                        withheld: [],
                    }),
                ),
        );
        const manifest = readSurfaceManifest();
        expect(manifest).not.toBeNull();
        expect(manifest?.kernel).toBe(
            "/surface-static/brenn_surface_kernel.js?v=build-xyz",
        );
        expect(manifest?.components).toEqual([
            {
                instance: "echo-stub",
                kind: "echo-stub",
                module: "/surface-static/brenn_echo_stub.js?v=build-xyz&instance=echo-stub",
                cores: ["/surface-static/echo-stub.core.wasm?v=build-xyz"],
                contract: "brenn:processor@0.1.0",
            },
        ]);
    });

    it("missing manifest script → static failure, returns null", () => {
        expectConsoleError(/surface bootstrap failure/);
        setPage(METAS);
        expect(readSurfaceManifest()).toBeNull();
        expect(document.getElementById("surface-root")?.textContent).toContain(
            "manifest",
        );
    });

    it("malformed manifest JSON → static failure, returns null", () => {
        expectConsoleError(/surface bootstrap failure/);
        setPage(METAS + manifestScript("{not valid json"));
        expect(readSurfaceManifest()).toBeNull();
    });

    it("manifest of the wrong top-level shape → static failure, returns null", () => {
        expectConsoleError(/surface bootstrap failure/);
        setPage(
            METAS +
                manifestScript(
                    JSON.stringify({ kernel: 123, components: "nope" }),
                ),
        );
        expect(readSurfaceManifest()).toBeNull();
    });

    it("manifest whose component entry carries no cores → static failure", () => {
        // A page built before the core list is one the loader cannot bring up:
        // the sync glue asks for cores it would have no way to answer for. A
        // rejected manifest is the reload path, not a silent empty list.
        expectConsoleError(/surface bootstrap failure/);
        setPage(
            METAS +
                manifestScript(
                    JSON.stringify({
                        kernel: "/surface-static/brenn_surface_kernel.js?v=b",
                        components: [
                            {
                                instance: "i",
                                kind: "k",
                                module: "/k.js",
                                contract: "brenn:processor@0.1.0",
                            },
                        ],
                        withheld: [],
                    }),
                ),
        );
        expect(readSurfaceManifest()).toBeNull();
    });

    it("manifest carrying no withheld list → static failure, returns null", () => {
        // A page built before the withheld list is one whose kernel would never
        // hear about a withheld instance: the row would sit `pending` with no
        // reason anywhere. A rejected manifest is the reload path.
        expectConsoleError(/surface bootstrap failure/);
        setPage(
            METAS +
                manifestScript(
                    JSON.stringify({
                        kernel: "/surface-static/brenn_surface_kernel.js?v=b",
                        components: [],
                    }),
                ),
        );
        expect(readSurfaceManifest()).toBeNull();
    });

    it("manifest with a malformed withheld entry → static failure, returns null", () => {
        expectConsoleError(/surface bootstrap failure/);
        setPage(
            METAS +
                manifestScript(
                    JSON.stringify({
                        kernel: "/surface-static/brenn_surface_kernel.js?v=b",
                        components: [],
                        withheld: [{ instance: "i", kind: "k" }],
                    }),
                ),
        );
        expect(readSurfaceManifest()).toBeNull();
    });

    it("manifest whose component entry names no contract → static failure", () => {
        // The glue cannot tell the contracts apart, so a page that does not say
        // which one an instance is on cannot build its import table at all.
        expectConsoleError(/surface bootstrap failure/);
        setPage(
            METAS +
                manifestScript(
                    JSON.stringify({
                        kernel: "/surface-static/brenn_surface_kernel.js?v=b",
                        components: [
                            { instance: "i", kind: "k", module: "/k.js", cores: [] },
                        ],
                        withheld: [],
                    }),
                ),
        );
        expect(readSurfaceManifest()).toBeNull();
    });

    it("manifest with a malformed component entry → static failure, returns null", () => {
        expectConsoleError(/surface bootstrap failure/);
        setPage(
            METAS +
                manifestScript(
                    JSON.stringify({
                        kernel: "/surface-static/brenn_surface_kernel.js?v=b",
                        components: [
                            {
                                instance: "i",
                                kind: 1,
                                module: "x",
                                cores: [],
                                contract: "brenn:processor@0.1.0",
                            },
                        ],
                        withheld: [],
                    }),
                ),
        );
        expect(readSurfaceManifest()).toBeNull();
    });
});

describe("surface bootstrap module loading", () => {
    let reloadSpy: ReturnType<typeof vi.spyOn>;

    beforeEach(() => {
        sessionStorage.clear();
        document.body.innerHTML = '<div id="surface-root"></div>';
        reloadSpy = vi
            .spyOn(window.location, "reload")
            .mockImplementation(() => {});
    });

    afterEach(() => {
        vi.restoreAllMocks();
        sessionStorage.clear();
        document.body.innerHTML = "";
    });

    const KERNEL_URL = "/surface-static/brenn_surface_kernel.js?v=b";

    function manifest(components: ManifestComponent[]): SurfaceManifest {
        return { kernel: KERNEL_URL, components, withheld: [] };
    }

    it("kernel import failure → cappedReload, returns null, components not loaded", async () => {
        expectConsoleError(/kernel module load failed/);
        const importModule = vi.fn(async () => {
            throw new Error("404");
        });
        const kernel = await loadKernel(
            manifest([
                {
                    instance: "echo-stub",
                    kind: "echo-stub",
                    module: "/x.js",
                    cores: [],
                    contract: "brenn:processor@0.1.0",
                },
            ]).kernel,
            importModule,
        );
        expect(kernel).toBeNull();
        expect(reloadSpy).toHaveBeenCalledTimes(1);
        // Only the kernel import was attempted; components are skipped.
        expect(importModule).toHaveBeenCalledTimes(1);
    });

    it("kernel init (wasm) throw → cappedReload, returns null", async () => {
        expectConsoleError(/kernel module load failed/);
        const importModule = vi.fn(async (url: string) => {
            if (url === KERNEL_URL) {
                return {
                    default: async () => {
                        throw new Error("wasm init");
                    },
                    start: vi.fn(),
                };
            }
            return { default: async () => {} };
        });
        const kernel = await loadKernel(manifest([]).kernel, importModule);
        expect(kernel).toBeNull();
        expect(reloadSpy).toHaveBeenCalledTimes(1);
    });

});

// Placed last: bootstrap() calls installGlobalHandlers(), adding window
// error/unhandledrejection listeners that persist for the module lifetime.
// These tests dispatch only the seam events, so the extra listeners are inert,
// but keeping the block last avoids perturbing the error-handler tests above.
describe("surface bootstrap orchestration", () => {
    let reloadSpy: ReturnType<typeof vi.spyOn>;

    const KERNEL_URL = "/surface-static/brenn_surface_kernel.js?v=b";

    beforeEach(() => {
        sessionStorage.clear();
        document.head.innerHTML = `<script type="application/json" id="brenn-surface-manifest">${JSON.stringify(
            { kernel: KERNEL_URL, components: [], withheld: [] },
        )}</script>`;
        document.body.innerHTML = '<div id="surface-root"></div>';
        reloadSpy = vi
            .spyOn(window.location, "reload")
            .mockImplementation(() => {});
    });

    afterEach(() => {
        vi.restoreAllMocks();
        sessionStorage.clear();
        document.head.innerHTML = "";
        document.body.innerHTML = "";
    });

    /** A stub importer whose kernel module runs `onStart` inside `start()`. */
    function kernelImporter(onStart: () => void): ModuleImporter {
        return vi.fn(async (url: string) => {
            if (url === KERNEL_URL) {
                return {
                    default: async () => {},
                    start: vi.fn(() => {
                        onStart();
                        return { log_error: vi.fn() };
                    }),
                };
            }
            return { default: async () => {} };
        });
    }

    it("installs seam listeners before start(): a synchronous reload dispatch is caught", async () => {
        // start() synchronously dispatches brenn-surface-reload — the panic-hook
        // startup-death case. The listener must already be installed.
        const start = vi.fn(() => {
            window.dispatchEvent(
                new CustomEvent("brenn-surface-reload", {
                    detail: { reason: "kernel panic" },
                }),
            );
            return { log_error: vi.fn() };
        });
        const importModule: ModuleImporter = vi.fn(async (url: string) => {
            if (url === KERNEL_URL) {
                return { default: async () => {}, start };
            }
            return { default: async () => {} };
        });

        await bootstrap(importModule);

        expect(start).toHaveBeenCalledTimes(1);
        // The seam listener funnelled the synchronous reload through cappedReload.
        expect(reloadSpy).toHaveBeenCalledTimes(1);
        expect(sessionStorage.getItem(SURFACE_RELOAD_COUNT_KEY)).toBe("1");
    });

    it("brenn-surface-ready resets the reload counter", async () => {
        sessionStorage.setItem(SURFACE_RELOAD_COUNT_KEY, "2");
        await bootstrap(
            kernelImporter(() => {
                window.dispatchEvent(new CustomEvent("brenn-surface-ready"));
            }),
        );
        expect(sessionStorage.getItem(SURFACE_RELOAD_COUNT_KEY)).toBeNull();
    });

    it("aborts before start() when the page has no manifest", async () => {
        expectConsoleError(/surface bootstrap failure/);
        document.head.innerHTML = "";
        const start = vi.fn(() => ({ log_error: vi.fn() }));
        const importModule: ModuleImporter = vi.fn(async () => ({
            default: async () => {},
            start,
        }));

        await bootstrap(importModule);

        expect(importModule).not.toHaveBeenCalled();
        expect(start).not.toHaveBeenCalled();
    });

    it("aborts before start() when the kernel module fails to load", async () => {
        expectConsoleError(/kernel module load failed/);
        const start = vi.fn(() => ({ log_error: vi.fn() }));
        const importModule: ModuleImporter = vi.fn(async (url: string) => {
            if (url === KERNEL_URL) {
                throw new Error("404");
            }
            return { default: async () => {}, start };
        });

        await bootstrap(importModule);

        expect(start).not.toHaveBeenCalled();
        // loadKernel routed the kernel failure through cappedReload.
        expect(reloadSpy).toHaveBeenCalledTimes(1);
    });

    it("brenn-surface-failure renders its message and reloads nothing", async () => {
        // `bootstrap` installs its seam listeners on `window` and they persist
        // for the module lifetime, so every bootstrap this file has already run
        // renders this message too. Silencing the console here keeps the
        // assertion about the behaviour rather than about test order.
        vi.spyOn(console, "error").mockImplementation(() => {});
        await bootstrap(
            kernelImporter(() => {
                window.dispatchEvent(
                    new CustomEvent("brenn-surface-failure", {
                        detail: {
                            message: "fleet is withheld: record v = 2",
                        },
                    }),
                );
            }),
        );
        expect(document.getElementById("surface-root")?.textContent).toBe(
            "fleet is withheld: record v = 2",
        );
        // Terminal, not capped: reloading cannot clear it, so the cap is not
        // spent and no navigation is asked for.
        expect(reloadSpy).not.toHaveBeenCalled();
        expect(sessionStorage.getItem(SURFACE_RELOAD_COUNT_KEY)).toBeNull();
    });

    it("a rendered terminal failure is not overwritten by a later uncaught error", async () => {
        // The latch the failure listener sets is read by the pre-kernel arm of
        // the global error handler, which is the arm a page reaches while
        // `start()` is still running — exactly when the kernel can already have
        // dispatched this seam event. Without it the actionable message is
        // replaced by whatever died next.
        vi.spyOn(console, "error").mockImplementation(() => {});
        // The state a page is in before `start()` returns, which an earlier
        // bootstrap in this block leaves behind it.
        setKernelHandle(null);
        await bootstrap(
            kernelImporter(() => {
                window.dispatchEvent(
                    new CustomEvent("brenn-surface-failure", {
                        detail: { message: "fleet is withheld: record v = 2" },
                    }),
                );
                // Still inside `start()`, so the kernel handle is not recorded
                // yet and this lands on the pre-kernel arm — the window the
                // latch exists for.
                const rejection = new Event(
                    "unhandledrejection",
                ) as unknown as PromiseRejectionEvent;
                Object.defineProperty(rejection, "reason", {
                    value: new Error("something-else-died"),
                });
                window.dispatchEvent(rejection);
            }),
        );

        expect(document.getElementById("surface-root")?.textContent).toBe(
            "fleet is withheld: record v = 2",
        );
    });

    it("seamFailureMessage falls back for a missing or non-string message", () => {
        expect(seamFailureMessage({ message: "withheld" })).toBe("withheld");
        expect(seamFailureMessage({})).toContain("cannot start");
        expect(seamFailureMessage(null)).toContain("cannot start");
    });
});

describe("surface seam reload reason", () => {
    it("uses a well-formed string reason", () => {
        expect(seamReloadReason({ reason: "stale build" })).toBe("stale build");
    });

    it("falls back to 'kernel reload' for missing/non-string detail", () => {
        expect(seamReloadReason(undefined)).toBe("kernel reload");
        expect(seamReloadReason(null)).toBe("kernel reload");
        expect(seamReloadReason({})).toBe("kernel reload");
        expect(seamReloadReason({ reason: 5 })).toBe("kernel reload");
    });
});

describe("surface processor start detail", () => {
    it("reads a well-formed instance list", () => {
        expect(processorStartInstances({ instances: ["a", "b"] })).toEqual([
            "a",
            "b",
        ]);
    });

    it("yields nothing for a missing or non-array detail, and skips non-strings — loudly", () => {
        expect(processorStartInstances(undefined)).toEqual([]);
        expect(processorStartInstances(null)).toEqual([]);
        expect(processorStartInstances({})).toEqual([]);
        expect(processorStartInstances({ instances: "a" })).toEqual([]);
        expect(processorStartInstances({ instances: ["a", 5] })).toEqual(["a"]);
        // A malformed same-page kernel detail is a bug, not a quiet no-op:
        // four missing/non-array cases plus the one non-string entry.
        expectConsoleError(/no instances array/);
        expectConsoleError(/no instances array/);
        expectConsoleError(/no instances array/);
        expectConsoleError(/no instances array/);
        expectConsoleError(/non-string entry/);
    });

    it("routes a malformed detail to the drift reporter, but not a legit-empty one", () => {
        const reportDrift = vi.fn();
        expect(processorStartInstances({}, reportDrift)).toEqual([]);
        expect(reportDrift).toHaveBeenCalledTimes(1);
        expect(reportDrift).toHaveBeenCalledWith(
            expect.stringMatching(/no instances array/),
        );
        expectConsoleError(/no instances array/);

        // A legitimately empty instance list is not drift: nothing reported.
        reportDrift.mockClear();
        expect(processorStartInstances({ instances: [] }, reportDrift)).toEqual(
            [],
        );
        expect(reportDrift).not.toHaveBeenCalled();
    });
});

describe("surface processor bring-up", () => {
    /** A kernel host seam recording what the loader asked of it. */
    function fakeKernel() {
        return {
            default: async () => {},
            start: vi.fn(),
            brenn_processor_publish: vi.fn(
                (_i: string, _p: string, _b: string, _u?: string) =>
                    undefined as PortRefusal | undefined,
            ),
            brenn_processor_publish_deferred: vi.fn(
                (_i: string, _p: string, _b: string, _d: bigint) =>
                    undefined as PortRefusal | undefined,
            ),
            brenn_processor_defer_cancel: vi.fn(
                (_i: string, _p: string, _x: number) =>
                    undefined as PortRefusal | undefined,
            ),
            brenn_processor_defer_edit: vi.fn(
                (
                    _i: string,
                    _p: string,
                    _x: number,
                    _b?: string,
                    _d?: bigint,
                ) => undefined as PortRefusal | undefined,
            ),
            brenn_processor_call: vi.fn(
                (_i: string, _p: string, _y: string) =>
                    undefined as string | undefined,
            ),
            brenn_processor_publish_body: vi.fn(
                (_i: string, _p: string, _b: Body, _u?: string) =>
                    undefined as PortRefusal | undefined,
            ),
            brenn_processor_publish_deferred_body: vi.fn(
                (_i: string, _p: string, _b: Body, _d: bigint) =>
                    undefined as PortRefusal | undefined,
            ),
            brenn_processor_defer_edit_body: vi.fn(
                (
                    _i: string,
                    _p: string,
                    _x: number,
                    _b?: Body,
                    _d?: bigint,
                ) => undefined as PortRefusal | undefined,
            ),
            brenn_processor_call_body: vi.fn(
                (_i: string, _p: string, _b: Body) =>
                    undefined as Body | undefined,
            ),
            brenn_processor_log: vi.fn(),
            brenn_processor_alert: vi.fn(),
            brenn_processor_config_get: vi.fn(
                (_i: string, _k: string) => undefined,
            ),
            brenn_processor_register: vi.fn(
                (_i: string, _e: (a: never) => unknown, _c: string) => true,
            ),
            brenn_processor_load_failed: vi.fn((_i: string, _d: string) => {}),
            brenn_processor_withheld: vi.fn((_i: string, _r: string) => {}),
            brenn_blobs_limits: vi.fn((_i: string) => ({
                maxReadBytes: 1048576,
                maxWriteBytes: 1048576,
            })),
            brenn_blobs_open: vi.fn(
                (_i: string, _p: string, _x: number, _n: string) => 7,
            ),
            brenn_blobs_size: vi.fn((_i: string, _h: number) => 3n),
            brenn_blobs_content_type: vi.fn(
                (_i: string, _h: number) => "image/png",
            ),
            brenn_blobs_read: vi.fn(
                (_i: string, _h: number, _o: bigint, _l: number) =>
                    new Uint8Array([0xff, 0x00]),
            ),
            brenn_blobs_drop: vi.fn((_i: string, _h: number) => {}),
            brenn_blobs_create: vi.fn((_i: string, _c: string) => 4),
            brenn_blobs_write: vi.fn(
                (_i: string, _w: number, _o: bigint, _b: Uint8Array) => {},
            ),
            brenn_blobs_seal: vi.fn((_i: string, _w: number) => 5),
            brenn_blobs_drop_writer: vi.fn((_i: string, _w: number) => {}),
            brenn_blobs_publish: vi.fn(
                (
                    _i: string,
                    _p: string,
                    _b: Body,
                    _n: string[],
                    _h: unknown[],
                    _u: string | undefined,
                    _d: bigint | undefined,
                ) => undefined as BlobsPublishRefusal | undefined,
            ),
            brenn_blobs_publish_parameterized: vi.fn(
                (
                    _i: string,
                    _p: string,
                    _b: Body,
                    _n: string[],
                    _h: unknown[],
                    _u: string | undefined,
                    _d: bigint | undefined,
                    _pn: string[],
                    _pv: string[],
                ): string => "00000000-0000-5000-8000-000000000001",
            ),
            brenn_mqtt_port_publish: vi.fn(
                (
                    _i: string,
                    _p: string,
                    _b: Body,
                    _n: string[],
                    _h: unknown[],
                    _u: string | undefined,
                    _d: bigint | undefined,
                    _pn: string[],
                    _pv: string[],
                    _q: number | undefined,
                    _r: boolean | undefined,
                    _l: unknown,
                ): string => "00000000-0000-5000-8000-000000000002",
            ),
            brenn_mqtt_port_outcome_port: vi.fn(
                (_i: string, _p: string): string | undefined => "acks",
            ),
            brenn_dom_root: vi.fn((_i: string) => 1n),
            brenn_dom_create_element: vi.fn((_i: string, _t: string) => 1n),
            brenn_dom_set_attribute: vi.fn(
                (_i: string, _n: bigint, _k: string, _v: string) => {},
            ),
            brenn_dom_remove_attribute: vi.fn(
                (_i: string, _n: bigint, _k: string) => {},
            ),
            brenn_dom_set_text: vi.fn(
                (_i: string, _n: bigint, _t: string) => {},
            ),
            brenn_dom_set_style_property: vi.fn(
                (_i: string, _n: bigint, _k: string, _v: string) => {},
            ),
            brenn_dom_remove_style_property: vi.fn(
                (_i: string, _n: bigint, _k: string) => {},
            ),
            brenn_dom_append: vi.fn((_i: string, _p: bigint, _c: bigint) => {}),
            brenn_dom_insert_before: vi.fn(
                (_i: string, _p: bigint, _c: bigint, _r?: bigint) => {},
            ),
            brenn_dom_remove: vi.fn((_i: string, _n: bigint) => {}),
            brenn_dom_value: vi.fn((_i: string, _n: bigint) => ""),
            brenn_dom_set_value: vi.fn(
                (_i: string, _n: bigint, _v: string) => {},
            ),
            brenn_dom_listen: vi.fn(
                (_i: string, _n: bigint, _e: string, _p: string) => {},
            ),
            brenn_dom_utc_offset_minutes: vi.fn(
                (_i: string, _e: bigint) => 0,
            ),
            brenn_dom_animate: vi.fn(
                (
                    _i: string,
                    _n: bigint,
                    _k: string,
                    _o: string,
                ): string | undefined => undefined,
            ),
            brenn_dom_prefers_reduced_motion: vi.fn((_i: string) => false),
            brenn_dom_instance: vi.fn((_i: string) => "p1"),
            brenn_dom_page_root: vi.fn((_i: string) => 1n),
            brenn_dom_page_body: vi.fn((_i: string) => 1n),
            brenn_dom_instance_wrapper: vi.fn(
                (_i: string, _of: string) => undefined,
            ),
            brenn_dom_parent: vi.fn((_i: string, _n: bigint) => undefined),
        };
    }

    const PROC_MODULE = "/surface-static/processor/counter/counter.js?v=b";

    it("a withheld instance is reported to the kernel and never loaded", async () => {
        expectConsoleError(/is withheld/);
        expectConsoleError(/is withheld/);
        const kernel = fakeKernel();
        const importModule = vi.fn(async () => ({
            instantiate: vi.fn(() => ({ receive: vi.fn() })),
        }));
        const withheldManifest: SurfaceManifest = {
            kernel: "/surface-static/brenn_surface_kernel.js?v=b",
            components: [processorEntry("p1"), processorEntry("p2")],
            withheld: [
                {
                    instance: "fleet-1",
                    kind: "fleet",
                    reason: "manifest declares v = 2, but this server reads v = 3",
                },
                {
                    instance: "fleet-2",
                    kind: "fleet",
                    reason: "manifest declares v = 2, but this server reads v = 3",
                },
            ],
        };

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            withheldManifest,
            ["fleet-1", "p1", "fleet-2", "p2"],
            importModule as unknown as ModuleImporter,
        );

        expect(kernel.brenn_processor_withheld).toHaveBeenCalledWith(
            "fleet-1",
            "manifest declares v = 2, but this server reads v = 3",
        );
        // Not also a load failure: the instance has a verdict already, and a
        // second one would overwrite the reason with "no module in the manifest".
        expect(kernel.brenn_processor_load_failed).not.toHaveBeenCalled();
        expect(
            kernel.brenn_processor_register.mock.calls.map((c) => c[0]).sort(),
        ).toEqual(["p1", "p2"]);
        // Every verdict before any bring-up, not merely both eventually: a
        // withheld chrome's terminal message must not be raced by a sibling's
        // bring-up error card, which is the whole reason the reports are not in
        // the same `Promise.all` the loads are.
        expect(
            Math.max(
                ...kernel.brenn_processor_withheld.mock.invocationCallOrder,
            ),
        ).toBeLessThan(
            Math.min(
                ...kernel.brenn_processor_register.mock.invocationCallOrder,
            ),
        );
    });

    it("a withheld entry for an instance the kernel did not name is logged", async () => {
        // A manifest/bindings skew: the field exists so every declared instance
        // gets a verdict, so an entry belonging to no declaration is a broken
        // deploy and has to be said out loud rather than skipped in silence.
        expectConsoleError(/the kernel did not ask to start/);
        const kernel = fakeKernel();
        const importModule = vi.fn(async () => ({
            instantiate: vi.fn(() => ({ receive: vi.fn() })),
        }));
        const skewed: SurfaceManifest = {
            kernel: "/surface-static/brenn_surface_kernel.js?v=b",
            components: [processorEntry("p1")],
            withheld: [
                {
                    instance: "ghost-1",
                    kind: "fleet",
                    reason: "manifest declares v = 2, but this server reads v = 3",
                },
            ],
        };

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            skewed,
            ["p1"],
            importModule as unknown as ModuleImporter,
        );

        expect(kernel.brenn_processor_withheld).not.toHaveBeenCalled();
        expect(
            kernel.brenn_processor_register.mock.calls.map((c) => c[0]),
        ).toEqual(["p1"]);
    });

    function manifest(components: ManifestComponent[]): SurfaceManifest {
        return {
            kernel: "/surface-static/brenn_surface_kernel.js?v=b",
            components,
            withheld: [],
        };
    }

    function processorEntry(instance: string): ManifestComponent {
        return {
            instance,
            kind: "counter",
            // The core-URL path is pinned by its own cases below.
            module: PROC_MODULE,
            cores: [],
            contract: "brenn:processor@0.1.0",
        };
    }

    /** The smallest well-formed activation: the shape, not the content. */
    const EMPTY_ACTIVATION = JSON.stringify({
        ports: [],
        deferred: [],
        now: null,
        sync: null,
    });

    /** The activation entry the loader registered for one instance. */
    function registeredEntry(
        kernel: ReturnType<typeof fakeKernel>,
        instance: string,
    ): (activation: string) => unknown {
        const call = kernel.brenn_processor_register.mock.calls.find(
            (c) => c[0] === instance,
        );
        if (call === undefined) {
            throw new Error(`no activation entry registered for ${instance}`);
        }
        expect(call[2]).toBe("brenn:processor@0.1.0");
        return call[1] as (activation: string) => unknown;
    }

    it("evaluates the kind's module once and instantiates once per activation", async () => {
        const kernel = fakeKernel();
        const receive = vi.fn();
        const instantiate = vi.fn(() => ({ receive }));
        const importModule = vi.fn(async () => ({ instantiate }));

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([processorEntry("p1"), processorEntry("p2")]),
            ["p1", "p2"],
            importModule as unknown as ModuleImporter,
        );

        expect(importModule).toHaveBeenCalledTimes(1);
        expect(instantiate).not.toHaveBeenCalled();
        expect(
            kernel.brenn_processor_register.mock.calls.map((c) => c[0]),
        ).toEqual(["p1", "p2"]);
        expect(kernel.brenn_processor_load_failed).not.toHaveBeenCalled();

        registeredEntry(kernel, "p1")(EMPTY_ACTIVATION);
        registeredEntry(kernel, "p1")(EMPTY_ACTIVATION);
        registeredEntry(kernel, "p2")(EMPTY_ACTIVATION);
        registeredEntry(kernel, "p2")(EMPTY_ACTIVATION);
        expect(instantiate).toHaveBeenCalledTimes(4);
        expect(receive).toHaveBeenCalledTimes(4);
        expect(importModule).toHaveBeenCalledTimes(1);
    });

    it("brings a 0.2.0 instance up on the byte import table and entry", async () => {
        const kernel = fakeKernel();
        let imports: Record<string, Record<string, unknown>> = {};
        const receive = vi.fn((_a: unknown): Body | undefined => ({
            contentType: "application/octet-stream",
            bytes: new Uint8Array([0xff, 0x00]),
        }));
        const instantiate = vi.fn(
            (_g: unknown, table: Record<string, Record<string, unknown>>) => {
                imports = table;
                return { receive };
            },
        );
        const importModule = vi.fn(async () => ({ instantiate }));

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([
                { ...processorEntry("b1"), contract: "brenn:processor@0.2.0" },
            ]),
            ["b1"],
            importModule as unknown as ModuleImporter,
        );

        const call = kernel.brenn_processor_register.mock.calls[0];
        expect(call?.[0]).toBe("b1");
        expect(call?.[2]).toBe("brenn:processor@0.2.0");
        const entry = call?.[1] as unknown as (a: unknown) => unknown;
        // The record goes to `receive` as the kernel built it, and the reply
        // comes back as the glue's own object.
        const activation = { ports: [], deferred: [], now: undefined, sync: "ask" };
        const answer = entry(activation);
        expect(receive).toHaveBeenCalledWith(activation);
        expect(answer).toEqual({ reply: receive.mock.results[0]?.value });

        const body: Body = { contentType: "text/csv", bytes: new Uint8Array([0x61]) };
        const ports = imports["brenn:processor/ports"] as Record<
            string,
            (...args: unknown[]) => unknown
        >;
        const calls = imports["brenn:processor/calls"] as Record<
            string,
            (...args: unknown[]) => unknown
        >;
        ports.publish?.("memo", body);
        ports.publishWithUrgency?.("memo", body, "high");
        ports.publishDeferred?.("timer", body, 5n);
        ports.deferEdit?.("timer", 0, body, undefined);
        calls.call?.("peer", body);
        expect(kernel.brenn_processor_publish_body.mock.calls).toEqual([
            ["b1", "memo", body, undefined],
            ["b1", "memo", body, "high"],
        ]);
        expect(kernel.brenn_processor_publish_deferred_body).toHaveBeenCalledWith(
            "b1",
            "timer",
            body,
            5n,
        );
        expect(kernel.brenn_processor_defer_edit_body).toHaveBeenCalledWith(
            "b1",
            "timer",
            0,
            body,
            undefined,
        );
        expect(kernel.brenn_processor_call_body).toHaveBeenCalledWith(
            "b1",
            "peer",
            body,
        );
        expect(kernel.brenn_processor_publish).not.toHaveBeenCalled();
        expect(kernel.brenn_processor_call).not.toHaveBeenCalled();
        // The interfaces both contracts share are the same entries.
        expect(Object.keys(imports).sort()).toEqual([
            "brenn:processor/alert",
            "brenn:processor/blobs",
            "brenn:processor/calls",
            "brenn:processor/config",
            "brenn:processor/dom",
            "brenn:processor/log",
            "brenn:processor/mqtt-port",
            "brenn:processor/page-dom",
            "brenn:processor/ports",
        ]);

        kernel.brenn_processor_publish_body.mockReturnValueOnce({
            tag: "invalid-body",
            val: "why",
        });
        expect(() => ports.publish?.("memo", body)).toThrow(
            expect.objectContaining({
                payload: { tag: "invalid-body", val: "why" },
            }),
        );
    });

    it("offers a 0.2.0 instance the blobs read side, fresh classes per instantiation", async () => {
        const kernel = fakeKernel();
        const tables: Record<string, Record<string, unknown>>[] = [];
        const instantiate = vi.fn(
            (_g: unknown, table: Record<string, Record<string, unknown>>) => {
                tables.push(table);
                return { receive: vi.fn() };
            },
        );
        const importModule = vi.fn(async () => ({ instantiate }));

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([
                { ...processorEntry("b1"), contract: "brenn:processor@0.2.0" },
            ]),
            ["b1"],
            importModule as unknown as ModuleImporter,
        );
        const entry = kernel.brenn_processor_register.mock
            .calls[0]?.[1] as unknown as (a: unknown) => unknown;
        const activation = { ports: [], deferred: [], now: undefined, sync: undefined };
        entry(activation);
        entry(activation);
        expect(tables).toHaveLength(2);

        type BlobClass = new (handle: number) => {
            size(): bigint;
            contentType(): string;
            read(offset: bigint, len: number): Uint8Array;
        };
        const first = tables[0]?.["brenn:processor/blobs"] as {
            limits: () => unknown;
            open: (port: string, index: number, name: string) => unknown;
            Blob: BlobClass;
        };
        const second = tables[1]?.["brenn:processor/blobs"] as {
            Blob: BlobClass;
        };
        // Each instantiation's glue checks `open`'s answer against its own class.
        expect(first.Blob).not.toBe(second.Blob);
        expect(Object.keys(first).sort()).toEqual([
            "Blob",
            "Writer",
            "create",
            "limits",
            "open",
            "publish",
            "publishParameterized",
        ]);

        expect(first.limits()).toEqual({ maxReadBytes: 1048576, maxWriteBytes: 1048576 });
        const blob = first.open("feed", 2, "frame") as InstanceType<BlobClass>;
        expect(blob).toBeInstanceOf(first.Blob);
        expect(kernel.brenn_blobs_open).toHaveBeenCalledWith("b1", "feed", 2, "frame");
        expect(blob.size()).toBe(3n);
        expect(blob.contentType()).toBe("image/png");
        expect(blob.read(1n, 2)).toEqual(new Uint8Array([0xff, 0x00]));
        expect(kernel.brenn_blobs_size).toHaveBeenCalledWith("b1", 7);
        expect(kernel.brenn_blobs_content_type).toHaveBeenCalledWith("b1", 7);
        expect(kernel.brenn_blobs_read).toHaveBeenCalledWith("b1", 7, 1n, 2);

        // The glue's drop path: `Symbol.dispose`, or its registered fallback.
        const disposeKey =
            (Symbol as unknown as { dispose?: symbol }).dispose ??
            Symbol.for("dispose");
        (blob as unknown as Record<symbol, () => void>)[disposeKey]?.();
        expect(kernel.brenn_blobs_drop).toHaveBeenCalledWith("b1", 7);

        // A refusal is the kernel's thrown envelope, passed through untouched.
        kernel.brenn_blobs_open.mockImplementationOnce(() => {
            throw { payload: { tag: "not-permitted" } };
        });
        expect(() => first.open("feed", 9, "frame")).toThrow(
            expect.objectContaining({ payload: { tag: "not-permitted" } }),
        );
    });

    it("offers a 0.2.0 instance the blobs producing side over handle numbers", async () => {
        const kernel = fakeKernel();
        const tables: Record<string, Record<string, unknown>>[] = [];
        const instantiate = vi.fn(
            (_g: unknown, table: Record<string, Record<string, unknown>>) => {
                tables.push(table);
                return { receive: vi.fn() };
            },
        );
        const importModule = vi.fn(async () => ({ instantiate }));
        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([
                { ...processorEntry("b1"), contract: "brenn:processor@0.2.0" },
            ]),
            ["b1"],
            importModule as unknown as ModuleImporter,
        );
        const entry = kernel.brenn_processor_register.mock
            .calls[0]?.[1] as unknown as (a: unknown) => unknown;
        entry({ ports: [], deferred: [], now: undefined, sync: undefined });

        type PageWriter = {
            write(offset: bigint, bytes: Uint8Array): void;
            seal(): unknown;
        };
        const blobs = tables[0]?.["brenn:processor/blobs"] as {
            create: (contentType: string) => PageWriter;
            publish: (
                port: string,
                body: Body,
                attachments: [string, unknown][],
                options: { urgency?: string; deliverAfter?: bigint },
            ) => void;
            Blob: new (handle: number) => unknown;
            Writer: new (handle: number) => PageWriter;
        };
        const disposeKey =
            (Symbol as unknown as { dispose?: symbol }).dispose ??
            Symbol.for("dispose");

        const writer = blobs.create("image/png");
        expect(writer).toBeInstanceOf(blobs.Writer);
        expect(kernel.brenn_blobs_create).toHaveBeenCalledWith("b1", "image/png");
        const bytes = new Uint8Array([1, 2, 3]);
        writer.write(8n, bytes);
        expect(kernel.brenn_blobs_write).toHaveBeenCalledWith("b1", 4, 8n, bytes);
        const sealed = writer.seal();
        // The glue checks `seal`'s answer against the `Blob` class it was given.
        expect(sealed).toBeInstanceOf(blobs.Blob);
        expect(kernel.brenn_blobs_seal).toHaveBeenCalledWith("b1", 4);
        (writer as unknown as Record<symbol, () => void>)[disposeKey]?.();
        expect(kernel.brenn_blobs_drop_writer).toHaveBeenCalledWith("b1", 4);

        const body: Body = { contentType: undefined, bytes: new Uint8Array([0]) };
        // A blob the glue fabricated carries no handle number; the kernel judges it.
        const fabricated = Object.create(blobs.Blob.prototype) as unknown;
        blobs.publish("out", body, [["a", sealed], ["b", fabricated]], {
            urgency: "high",
            deliverAfter: 9n,
        });
        expect(kernel.brenn_blobs_publish).toHaveBeenCalledWith(
            "b1",
            "out",
            body,
            ["a", "b"],
            [5, undefined],
            "high",
            9n,
        );

        // A refusal is returned by the kernel and thrown as the variant.
        kernel.brenn_blobs_publish.mockImplementationOnce(() => ({
            tag: "plain",
            val: { tag: "not-permitted" },
        }));
        expect(() =>
            blobs.publish("out", body, [], { urgency: undefined, deliverAfter: undefined }),
        ).toThrow(
            expect.objectContaining({
                payload: { tag: "plain", val: { tag: "not-permitted" } },
            }),
        );
        // A writer refusal is the kernel's thrown envelope, passed through.
        kernel.brenn_blobs_seal.mockImplementationOnce(() => {
            throw { payload: { tag: "gap", val: { offset: 0n, len: 8n } } };
        });
        expect(() => writer.seal()).toThrow(
            expect.objectContaining({
                payload: { tag: "gap", val: { offset: 0n, len: 8n } },
            }),
        );
    });

    it("offers a 0.2.0 instance the parameterized and typed publishes", async () => {
        const kernel = fakeKernel();
        const tables: Record<string, Record<string, unknown>>[] = [];
        const instantiate = vi.fn(
            (_g: unknown, table: Record<string, Record<string, unknown>>) => {
                tables.push(table);
                return { receive: vi.fn() };
            },
        );
        const importModule = vi.fn(async () => ({ instantiate }));
        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([
                { ...processorEntry("b1"), contract: "brenn:processor@0.2.0" },
            ]),
            ["b1"],
            importModule as unknown as ModuleImporter,
        );
        const entry = kernel.brenn_processor_register.mock
            .calls[0]?.[1] as unknown as (a: unknown) => unknown;
        entry({ ports: [], deferred: [], now: undefined, sync: undefined });

        type Options = {
            urgency?: string;
            deliverAfter?: bigint;
            parameters: [string, string][];
            qos?: number;
            retain?: boolean;
            lifetime?: unknown;
        };
        const blobs = tables[0]?.["brenn:processor/blobs"] as {
            publishParameterized: (
                port: string,
                body: Body,
                attachments: [string, unknown][],
                options: Options,
            ) => string;
            Blob: new (handle: number) => unknown;
        };
        const mqttPort = tables[0]?.["brenn:processor/mqtt-port"] as {
            publish: (
                port: string,
                body: Body,
                attachments: [string, unknown][],
                options: Options,
            ) => string;
            outcomePort: (port: string) => string | undefined;
        };
        expect(Object.keys(mqttPort).sort()).toEqual(["outcomePort", "publish"]);
        const body: Body = { contentType: undefined, bytes: new Uint8Array([0]) };
        const blob = new blobs.Blob(5);

        // Ok lifts the id the kernel answered.
        expect(
            blobs.publishParameterized("set", body, [["a", blob]], {
                urgency: "high",
                deliverAfter: 9n,
                parameters: [
                    ["room", "hall"],
                    ["lamp", "desk"],
                ],
            }),
        ).toBe("00000000-0000-5000-8000-000000000001");
        expect(kernel.brenn_blobs_publish_parameterized).toHaveBeenCalledWith(
            "b1",
            "set",
            body,
            ["a"],
            [5],
            "high",
            9n,
            ["room", "lamp"],
            ["hall", "desk"],
        );

        const lifetime = { tag: "seconds", val: 60 };
        expect(
            mqttPort.publish("set", body, [], {
                urgency: undefined,
                deliverAfter: undefined,
                parameters: [["room", "hall"]],
                qos: 1,
                retain: true,
                lifetime,
            }),
        ).toBe("00000000-0000-5000-8000-000000000002");
        expect(kernel.brenn_mqtt_port_publish).toHaveBeenCalledWith(
            "b1",
            "set",
            body,
            [],
            [],
            undefined,
            undefined,
            ["room"],
            ["hall"],
            1,
            true,
            lifetime,
        );

        // A refusal is the kernel's thrown envelope, and a trap its `Error`,
        // each passed through untouched.
        const refusal = {
            payload: { tag: "invalid-parameter", val: "parameter `room` is empty" },
        };
        kernel.brenn_blobs_publish_parameterized.mockImplementationOnce(() => {
            throw refusal;
        });
        expect(() =>
            blobs.publishParameterized("set", body, [], { parameters: [["room", ""]] }),
        ).toThrow(expect.objectContaining(refusal));
        kernel.brenn_mqtt_port_publish.mockImplementationOnce(() => {
            throw new Error("not declared `on mqtt`");
        });
        expect(() => mqttPort.publish("plain", body, [], { parameters: [], qos: 1 })).toThrow(
            /not declared `on mqtt`/,
        );

        expect(mqttPort.outcomePort("set")).toBe("acks");
        expect(kernel.brenn_mqtt_port_outcome_port).toHaveBeenCalledWith("b1", "set");
        kernel.brenn_mqtt_port_outcome_port.mockImplementationOnce(() => undefined);
        expect(mqttPort.outcomePort("spare")).toBeUndefined();
        kernel.brenn_mqtt_port_outcome_port.mockImplementationOnce(() => {
            throw new Error("not declared `on mqtt`");
        });
        expect(() => mqttPort.outcomePort("plain")).toThrow(/not declared `on mqtt`/);
    });

    it("fails an instance whose contract the page does not know", async () => {
        expectConsoleError(/instance 'x1'.*unknown component contract/);
        const kernel = fakeKernel();
        const importModule = vi.fn(async () => ({ instantiate: vi.fn() }));

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([
                { ...processorEntry("x1"), contract: "brenn:processor@9.9.9" },
            ]),
            ["x1"],
            importModule as unknown as ModuleImporter,
        );

        expect(kernel.brenn_processor_register).not.toHaveBeenCalled();
        expect(kernel.brenn_processor_load_failed).toHaveBeenCalledWith(
            "x1",
            expect.stringContaining(
                "unknown component contract 'brenn:processor@9.9.9'",
            ),
        );
    });

    it("a 0.2.0 entry tells a returned err from a trap by its payload", () => {
        const err = activationEntryBytes({
            receive: () => {
                throw { payload: { tag: "processing-failed", val: "nope" } };
            },
        });
        expect(err({})).toBe("processing-failed: nope");
        const trap = activationEntryBytes({
            receive: () => {
                throw new Error("unreachable");
            },
        });
        expect(() => trap({})).toThrow("unreachable");
        const none = activationEntryBytes({ receive: () => undefined });
        expect(none({})).toBeUndefined();
    });

    it("compiles each kind's cores once and answers the glue by basename", async () => {
        const kernel = fakeKernel();
        const compiled: string[] = [];
        const fetched: string[] = [];
        vi.spyOn(globalThis, "fetch").mockImplementation(((url: string) => {
            fetched.push(url);
            return Promise.resolve(new Response(null));
        }) as unknown as typeof fetch);
        vi.spyOn(WebAssembly, "compileStreaming").mockImplementation(
            (async (source: Promise<Response>) => {
                await source;
                return { core: fetched[fetched.length - 1] };
            }) as unknown as typeof WebAssembly.compileStreaming,
        );

        let lookup: ((name: string) => unknown) | undefined;
        const instantiate = vi.fn((getCoreModule: (n: string) => unknown) => {
            lookup = getCoreModule;
            compiled.push("instantiated");
            return { receive: vi.fn() };
        });
        const importModule = vi.fn(async () => ({ instantiate }));

        const withCores = (instance: string): ManifestComponent => ({
            ...processorEntry(instance),
            cores: [
                "/surface-static/processor/counter/counter.core.wasm?v=b",
                "/surface-static/processor/counter/counter.core2.wasm?v=b",
            ],
        });

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([withCores("p1"), withCores("p2")]),
            ["p1", "p2"],
            importModule as unknown as ModuleImporter,
        );

        // Cache is keyed by URL: the sibling pays for neither fetch nor compile.
        expect(fetched).toHaveLength(2);

        registeredEntry(kernel, "p1")(EMPTY_ACTIVATION);
        // The glue asks by the emitted file name; the URL's directory and its
        // `?v=` build stamp are the page's business, not the glue's.
        expect(lookup?.("counter.core2.wasm")).toEqual({
            core: "/surface-static/processor/counter/counter.core2.wasm?v=b",
        });
        // A name the manifest does not carry is build/server skew, and saying
        // so beats handing the glue an undefined it would fail on obscurely.
        expect(() => lookup?.("counter.core9.wasm")).toThrowError(
            /different builds/,
        );
    });

    it("an instantiation that throws is that activation's trap, not a bring-up failure", async () => {
        const kernel = fakeKernel();
        const instantiate = vi.fn(() => {
            throw new Error("core wasm rejected");
        });
        const importModule = vi.fn(async () => ({ instantiate }));

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([processorEntry("p1")]),
            ["p1"],
            importModule as unknown as ModuleImporter,
        );

        expect(kernel.brenn_processor_load_failed).not.toHaveBeenCalled();
        expect(() => registeredEntry(kernel, "p1")(EMPTY_ACTIVATION)).toThrowError(
            "core wasm rejected",
        );
    });

    it("closes each instance's imports over its own instance id", async () => {
        const kernel = fakeKernel();
        let captured: Record<string, Record<string, unknown>> | undefined;
        const importModule = vi.fn(async () => ({
            instantiate: (
                _core: unknown,
                imports: Record<string, Record<string, unknown>>,
            ) => {
                captured = imports;
                return { receive: vi.fn() };
            },
        }));

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([processorEntry("p1")]),
            ["p1"],
            importModule as unknown as ModuleImporter,
        );
        // The import table is built at bring-up and handed to every
        // instantiation; the guest that reads it exists only inside an
        // activation, so one is driven to get at it.
        registeredEntry(kernel, "p1")(EMPTY_ACTIVATION);

        const ports = captured?.["brenn:processor/ports"] as {
            publish: (port: string, payload: string) => void;
        };
        ports.publish("out", "{}");
        expect(kernel.brenn_processor_publish).toHaveBeenCalledWith(
            "p1",
            "out",
            "{}",
            undefined,
        );

        const config = captured?.["brenn:processor/config"] as {
            get: (key: string) => unknown;
        };
        config.get("greeting");
        expect(kernel.brenn_processor_config_get).toHaveBeenCalledWith(
            "p1",
            "greeting",
        );

        kernel.brenn_processor_call.mockReturnValueOnce("42");
        const calls = captured?.["brenn:processor/calls"] as {
            call: (port: string, payload: string) => string | undefined;
        };
        expect(calls.call("lookup", "{}")).toBe("42");
        expect(kernel.brenn_processor_call).toHaveBeenCalledWith(
            "p1",
            "lookup",
            "{}",
        );
    });

    // Every `brenn:processor/dom` and `brenn:processor/page-dom` shim, as
    // [interface, method, the component's arguments, the kernel export it
    // forwards to]. Pure argument plumbing is exactly the code that fails by
    // transposition, and the instance the closure supplies — the whole of the
    // confinement — is a leading argument no component can reach.
    const DOM_SHIMS: ReadonlyArray<
        readonly [string, string, readonly unknown[], string]
    > = [
        ["brenn:processor/dom", "root", [], "brenn_dom_root"],
        [
            "brenn:processor/dom",
            "createElement",
            ["div"],
            "brenn_dom_create_element",
        ],
        [
            "brenn:processor/dom",
            "setAttribute",
            [3n, "data-x", "v"],
            "brenn_dom_set_attribute",
        ],
        [
            "brenn:processor/dom",
            "removeAttribute",
            [3n, "data-x"],
            "brenn_dom_remove_attribute",
        ],
        ["brenn:processor/dom", "setText", [3n, "hi"], "brenn_dom_set_text"],
        [
            "brenn:processor/dom",
            "setStyleProperty",
            [3n, "color", "red"],
            "brenn_dom_set_style_property",
        ],
        [
            "brenn:processor/dom",
            "removeStyleProperty",
            [3n, "color"],
            "brenn_dom_remove_style_property",
        ],
        ["brenn:processor/dom", "append", [3n, 4n], "brenn_dom_append"],
        [
            "brenn:processor/dom",
            "insertBefore",
            [3n, 4n, 5n],
            "brenn_dom_insert_before",
        ],
        ["brenn:processor/dom", "remove", [3n], "brenn_dom_remove"],
        ["brenn:processor/dom", "value", [3n], "brenn_dom_value"],
        [
            "brenn:processor/dom",
            "setValue",
            [3n, "typed"],
            "brenn_dom_set_value",
        ],
        [
            "brenn:processor/dom",
            "listen",
            [3n, "click", "send"],
            "brenn_dom_listen",
        ],
        [
            "brenn:processor/dom",
            "utcOffsetMinutes",
            [1700000000000n],
            "brenn_dom_utc_offset_minutes",
        ],
        [
            "brenn:processor/dom",
            "animate",
            [3n, '[{"opacity":0}]', '{"duration":200}'],
            "brenn_dom_animate",
        ],
        [
            "brenn:processor/dom",
            "prefersReducedMotion",
            [],
            "brenn_dom_prefers_reduced_motion",
        ],
        ["brenn:processor/dom", "instance", [], "brenn_dom_instance"],
        ["brenn:processor/page-dom", "pageRoot", [], "brenn_dom_page_root"],
        ["brenn:processor/page-dom", "pageBody", [], "brenn_dom_page_body"],
        [
            "brenn:processor/page-dom",
            "instanceWrapper",
            ["chrome"],
            "brenn_dom_instance_wrapper",
        ],
        ["brenn:processor/page-dom", "parent", [3n], "brenn_dom_parent"],
    ];

    async function capturedImports(
        kernel: ReturnType<typeof fakeKernel>,
        instance = "p1",
    ): Promise<Record<string, Record<string, unknown>>> {
        let captured: Record<string, Record<string, unknown>> | undefined;
        const importModule = vi.fn(async () => ({
            instantiate: (
                _core: unknown,
                imports: Record<string, Record<string, unknown>>,
            ) => {
                captured = imports;
                return { receive: vi.fn() };
            },
        }));
        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([processorEntry(instance)]),
            [instance],
            importModule as unknown as ModuleImporter,
        );
        registeredEntry(kernel, instance)(EMPTY_ACTIVATION);
        if (captured === undefined) {
            throw new Error("the instance was never instantiated");
        }
        return captured;
    }

    it("forwards every dom and page-dom call with the closure's instance first", async () => {
        const kernel = fakeKernel();
        const captured = await capturedImports(kernel, "p1");

        for (const [iface, method, args, exportName] of DOM_SHIMS) {
            const shim = captured[iface]?.[method] as
                | ((...a: unknown[]) => unknown)
                | undefined;
            if (typeof shim !== "function") {
                throw new Error(`${iface}#${method} is not offered`);
            }
            // Arity is the negative case: the component supplies its own
            // arguments and has no parameter to name an instance with, so it
            // cannot address the kernel as anybody else.
            expect(shim.length).toBe(args.length);
            shim(...args);
            const forwarded = kernel[
                exportName as keyof typeof kernel
            ] as unknown as ReturnType<typeof vi.fn>;
            expect(forwarded).toHaveBeenCalledWith("p1", ...args);
        }
    });

    it("throws a browser-refused animation as animate-error's refused", async () => {
        const kernel = fakeKernel();
        kernel.brenn_dom_animate = vi.fn(
            (_i: string, _n: bigint, _k: string, _o: string) =>
                "Invalid easing",
        );
        const captured = await capturedImports(kernel, "p1");
        const dom = captured["brenn:processor/dom"] as {
            animate: (node: bigint, keyframes: string, options: string) => void;
        };
        let thrown: unknown;
        try {
            dom.animate(3n, "[]", "{}");
        } catch (err) {
            thrown = err;
        }
        expect(thrown).toEqual({
            payload: { tag: "refused", val: "Invalid easing" },
        });
    });

    it("omits an absent insert-before reference rather than inventing one", async () => {
        const kernel = fakeKernel();
        const captured = await capturedImports(kernel, "p1");
        const dom = captured["brenn:processor/dom"] as {
            insertBefore: (
                parent: bigint,
                child: bigint,
                reference: bigint | undefined,
            ) => void;
        };
        dom.insertBefore(1n, 2n, undefined);
        expect(kernel.brenn_dom_insert_before).toHaveBeenCalledWith(
            "p1",
            1n,
            2n,
            undefined,
        );
    });

    it("delegates the deferred family and throws its refusals as defer-error", async () => {
        const kernel = fakeKernel();
        kernel.brenn_processor_defer_cancel = vi.fn(
            (_i: string, _p: string, _x: number) =>
                ({ tag: "out-of-range" }) as PortRefusal | undefined,
        );
        let captured: Record<string, Record<string, unknown>> | undefined;
        const importModule = vi.fn(async () => ({
            instantiate: (
                _core: unknown,
                imports: Record<string, Record<string, unknown>>,
            ) => {
                captured = imports;
                return { receive: vi.fn() };
            },
        }));

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([processorEntry("p1")]),
            ["p1"],
            importModule as unknown as ModuleImporter,
        );
        registeredEntry(kernel, "p1")(EMPTY_ACTIVATION);

        const ports = captured?.["brenn:processor/ports"] as {
            publishDeferred: (
                port: string,
                payload: string,
                deliverAfter: bigint,
            ) => void;
            deferCancel: (port: string, index: number) => void;
            deferEdit: (
                port: string,
                index: number,
                payload: string | undefined,
                deliverAfter: bigint | undefined,
            ) => void;
        };

        ports.publishDeferred("out", "{}", 1_700_000_060_000n);
        expect(kernel.brenn_processor_publish_deferred).toHaveBeenCalledWith(
            "p1",
            "out",
            "{}",
            1_700_000_060_000n,
        );

        // Both `option` arguments of an edit, in both states: `undefined` is the
        // guest asking to leave that half alone, and must not become a value.
        ports.deferEdit("out", 1, "next", 1_700_000_120_000n);
        expect(kernel.brenn_processor_defer_edit).toHaveBeenCalledWith(
            "p1",
            "out",
            1,
            "next",
            1_700_000_120_000n,
        );
        ports.deferEdit("out", 1, undefined, undefined);
        expect(kernel.brenn_processor_defer_edit).toHaveBeenLastCalledWith(
            "p1",
            "out",
            1,
            undefined,
            undefined,
        );

        // A refusal from the control family carries a `defer-error` tag, which the
        // publish vocabulary has no spelling for — proof the shim forwards the
        // kernel's answer rather than a fixed set of its own.
        expect(() => ports.deferCancel("out", 7)).toThrowError(
            expect.objectContaining({
                payload: { tag: "out-of-range" },
            }) as Error,
        );
    });

    it("throws the publish-error variant so the glue lifts the err arm", async () => {
        const kernel = fakeKernel();
        kernel.brenn_processor_publish = vi.fn(
            (_i: string, _p: string, _b: string, _u?: string) =>
                ({ tag: "quota-exceeded" }) as PortRefusal | undefined,
        );
        let captured: Record<string, Record<string, unknown>> | undefined;
        const importModule = vi.fn(async () => ({
            instantiate: (
                _core: unknown,
                imports: Record<string, Record<string, unknown>>,
            ) => {
                captured = imports;
                return { receive: vi.fn() };
            },
        }));

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([processorEntry("p1")]),
            ["p1"],
            importModule as unknown as ModuleImporter,
        );
        registeredEntry(kernel, "p1")(EMPTY_ACTIVATION);

        const ports = captured?.["brenn:processor/ports"] as {
            publish: (port: string, payload: string) => void;
        };
        // The glue's `getErrorPayload` reads an own `payload` property; the tag
        // is the WIT variant name the guest sees.
        expect(() => ports.publish("out", "{}")).toThrowError(
            expect.objectContaining({
                payload: { tag: "quota-exceeded" },
            }) as Error,
        );

        // A refusal whose WIT variant has a payload carries the kernel's own
        // account of it through to the guest, untouched.
        kernel.brenn_processor_publish = vi.fn(
            (_i: string, _p: string, _b: string, _u?: string) =>
                ({
                    tag: "invalid-payload",
                    val: "payload 9 bytes exceeds max 8",
                }) as PortRefusal | undefined,
        );
        expect(() => ports.publish("out", "{}")).toThrowError(
            expect.objectContaining({
                payload: {
                    tag: "invalid-payload",
                    val: "payload 9 bytes exceeds max 8",
                },
            }) as Error,
        );
    });

    it("lifts the kernel's activation and tells err from trap at the shim", async () => {
        const kernel = fakeKernel();
        let entry: ((activation: string) => unknown) | undefined;
        kernel.brenn_processor_register = vi.fn(
            (_i: string, e: (a: string) => unknown) => {
                entry = e;
                return true;
            },
        ) as unknown as typeof kernel.brenn_processor_register;

        const seen: unknown[] = [];
        let behavior: "ok" | "reply" | "err" | "trap" = "ok";
        const receive = (activation: unknown): string | undefined => {
            seen.push(activation);
            if (behavior === "reply") {
                return '{"cancel":true}';
            }
            if (behavior === "err") {
                // What jco's ComponentError looks like at this boundary.
                const e = new Error("component error");
                Object.defineProperty(e, "payload", {
                    value: { tag: "processing-failed", val: "bad row" },
                });
                throw e;
            }
            if (behavior === "trap") {
                throw new Error("unreachable");
            }
            return undefined;
        };
        const importModule = vi.fn(async () => ({
            instantiate: () => ({ receive }),
        }));

        await startProcessors(
            kernel as unknown as Parameters<typeof startProcessors>[0],
            manifest([processorEntry("p1")]),
            ["p1"],
            importModule as unknown as ModuleImporter,
        );

        // A realistic envelope, hand-written, rather than an empty object: this
        // window is the one thing the lift passes through untouched, so the pin
        // is worth making on text shaped like what a kernel emits. Nothing
        // compares it against the kernel's real bytes — those are pinned
        // separately, in `surface-activation-golden.test.ts`.
        const envelope = JSON.stringify({
            message_id: "00000000-0000-0000-0000-0000901d0001",
            source: "src",
            channel: "brenn:site.bar.in",
            sender: "surface:deskbar",
            publish_ts: "2023-11-14T22:13:20Z",
            body: "the retained one",
            urgency: "normal",
            envelope_type: "brenn",
        });
        const activation = JSON.stringify({
            ports: [
                { port: "in", envelopes: [envelope], new_from: 1, dropped: 2 },
            ],
            deferred: [
                {
                    port: "out",
                    entries: [
                        {
                            index: 0,
                            payload: "ping",
                            deliver_after: 1_700_000_060_000,
                        },
                    ],
                },
            ],
            now: 1_700_000_000_000,
            sync: null,
        });

        // ok: the kernel reads undefined as "flush the buffer".
        expect(entry?.(activation)).toBeUndefined();
        // Every field, with the u64s as BigInts: the canonical ABI traps on a
        // missing field, not a smaller activation. Strict, so that a `sync` key
        // omitted rather than set to `undefined` fails here — the two are the
        // same to `toEqual` and are not the same to the lowering.
        expect(seen[0]).toStrictEqual({
            ports: [
                { port: "in", envelopes: [envelope], newFrom: 1, dropped: 2 },
            ],
            deferred: [
                {
                    port: "out",
                    entries: [
                        {
                            index: 0,
                            payload: "ping",
                            deliverAfter: 1_700_000_060_000n,
                        },
                    ],
                },
            ],
            now: 1_700_000_000_000n,
            sync: undefined,
        });

        // Absent `now` serializes as `null`; the shim must lower it to
        // `undefined`, not to 0n. Same for the sync port's name.
        expect(
            entry?.(
                JSON.stringify({
                    ports: [],
                    deferred: [],
                    now: null,
                    sync: null,
                }),
            ),
        ).toBeUndefined();
        expect(seen[1]).toStrictEqual({
            ports: [],
            deferred: [],
            now: undefined,
            sync: undefined,
        });

        // A sync-call activation carries its port's name, and the guest's
        // `ok(some(reply))` comes back as the reply object the kernel reads.
        // Whether a reply was allowed is the kernel's call, not this seam's.
        behavior = "reply";
        const syncActivation = JSON.stringify({
            ports: [
                { port: "brenn:mount", envelopes: ["{}"], new_from: 0, dropped: 0 },
            ],
            deferred: [],
            now: null,
            sync: "brenn:mount",
        });
        expect(entry?.(syncActivation)).toEqual({ reply: '{"cancel":true}' });
        expect(seen[2]).toStrictEqual({
            ports: [
                { port: "brenn:mount", envelopes: ["{}"], newFrom: 0, dropped: 0 },
            ],
            deferred: [],
            now: undefined,
            sync: "brenn:mount",
        });

        // err: a returned string — buffer discarded, instance lives.
        behavior = "err";
        expect(entry?.(activation)).toBe("processing-failed: bad row");

        // trap: rethrown — terminal for the instance.
        behavior = "trap";
        expect(() => entry?.(activation)).toThrowError("unreachable");
    });

    it("reports import, core-compilation, and registration failures to the kernel", async () => {
        const kernel = fakeKernel();
        kernel.brenn_processor_register = vi.fn(
            (instance: string) => instance !== "refused",
        ) as unknown as typeof kernel.brenn_processor_register;
        const importModule = vi.fn(async (url: string) => {
            if (url.includes("missing")) {
                throw new Error("404");
            }
            return { instantiate: () => ({ receive: vi.fn() }) };
        });
        vi.spyOn(globalThis, "fetch").mockImplementation(((url: string) =>
            Promise.resolve(
                new Response(null, { status: url.includes("bad") ? 404 : 200 }),
            )) as unknown as typeof fetch);
        vi.spyOn(WebAssembly, "compileStreaming").mockImplementation((async (
            source: Promise<Response>,
        ) => {
            const response = await source;
            if (!response.ok) {
                throw new Error("core wasm is not there");
            }
            return {};
        }) as unknown as typeof WebAssembly.compileStreaming);

        // Three bring-up failure modes: the glue does not import, a core does
        // not compile, or the kernel refuses the registration. An instantiation
        // that throws is an activation's trap, pinned above.
        expectConsoleError(/instance 'gone'.*failed to start/);
        expectConsoleError(/instance 'bad'.*failed to start/);
        {
            await startProcessors(
                kernel as unknown as Parameters<typeof startProcessors>[0],
                manifest([
                    {
                        instance: "gone",
                        kind: "counter",
                        module: "/missing.js",
                        cores: [],
                        contract: "brenn:processor@0.1.0",
                    },
                    {
                        instance: "bad",
                        kind: "counter",
                        module: PROC_MODULE,
                        cores: ["/bad.core.wasm?v=b"],
                        contract: "brenn:processor@0.1.0",
                    },
                    processorEntry("refused"),
                ]),
                ["gone", "bad", "refused", "undeclared"],
                importModule as unknown as ModuleImporter,
            );
        }

        const reported = kernel.brenn_processor_load_failed.mock.calls.map(
            (c) => c[0],
        );
        expect(reported.sort()).toEqual([
            "bad",
            "gone",
            "refused",
            "undeclared",
        ]);
    });

});
