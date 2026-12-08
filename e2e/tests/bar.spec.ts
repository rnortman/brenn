import { expect, test, type Locator, type Page } from "@playwright/test";
import {
  CHAIN_TIMEOUT,
  echoStubHost,
  openSurface,
  publishVia,
} from "./echo-stub";

/**
 * Browser e2e for the bar surface: the instances + layout + skins world.
 * Exercises, end-to-end through the real WASM shell/component bundle and the
 * live server bus, the flows the bar surface must support:
 *
 *  1. Bar loads → config-synthesised default layout (three protobar instances →
 *     `columns-3`), three panels visible, no stale/gap hint in any panel (empty
 *     durable channels + the snapshot-subscribe gap suppression).
 *  2. `bar` and `bar-pixel` each carry their own skin stylesheet + `data-skin`.
 *  3. Content published to one instance's channel renders only in that panel.
 *  4. The LLM switches the layout at runtime through the layout channel — all
 *     four layout kinds exercised (`columns-3` is the default from spec 1;
 *     `single`, `columns-2`, `main-side` are driven here).
 *  5. A malformed layout doc is rejected and the last-good layout stays — never
 *     a blank screen.
 *  6. Reload restores the retained layout and panel content (durable snapshot).
 *  7. A browser refusal of `dom.animate` reaches the component as a value: the
 *     instance reports it and keeps working.
 *  8. A press carries its pointer position, relative to the listening node,
 *     through the kernel's gesture body to the component.
 *  9. A click on a scrollback entry reaches the component through the one
 *     delegating listener on the scrollback, the gesture body's `child` naming
 *     the entry it came through.
 * 10. A kind's stylesheet is linked once in the head, before the skin's, and
 *     its rule applies to the kind's subtree.
 * 11. Each brenn skin's entry sheet is the last stylesheet link, its tokens
 *     reach `body`, and its first face loads through the import under the
 *     page's CSP.
 * 12. `bar-plain` wears `plain`, a skin offered by a second mount whose surface
 *     tree holds that skin alone.
 * 13. A kind's unlayered sheet wins over the skin layer and `Chrome`'s shell
 *     layer on a property each sets on the kind's host element with higher
 *     specificity.
 * 14. `bar` links the kernel's sheet, `Chrome`'s, protobar's and the skin's, in
 *     that order, and each applies; with `Chrome`'s sheet disabled, nothing
 *     else brenn links restores `Chrome`'s layout or viewport lock.
 * 15. A skin's rule wins over `Chrome`'s shell layer.
 * 16. The `meeting` page links the meeting kind's sheet and its structure
 *     applies.
 * 17. Under `Chrome` the panels end as far from the bottom edge as they start
 *     from the top: the toast container takes no grid row.
 * 18. The toast container floats over the panels' bottom-right corner, and a
 *     toast in it takes the tap.
 * 19. An instance's `position: fixed` descendant is clipped to its panel: the
 *     wrapper has a box, so the kernel's `contain: paint` acts.
 *
 * Runs single-worker in declaration order (playwright.config.ts) against the
 * `brenn.e2e.brenn` bar surfaces (`bar`, `bar-pixel`, `bar-plain`,
 * `bar-feeder`), the
 * `loopback` surface, one echo-stub reading its own output back, and the
 * `meeting` surface, one idle meeting panel. The bar
 * channels are durable with `retain_depth = 1` (latest-wins) and persist for
 * the whole server run, so spec 1 must run first against pristine empty
 * channels (this file sorts before `bytes.spec.ts` and
 * `surface-reload.spec.ts`); the later specs republish their own layout/content preconditions
 * so they do not depend on the exact retained state a prior spec left behind.
 *
 * Selectors are component/shell-authored marker attributes, never styling
 * hooks: the shell stamps `data-layout` on `#surface-root`, `data-panel` on an
 * assigned per-instance `section[data-instance]`, and renders the panel label
 * into a `header[data-panel-label]`; protobar writes `[data-protobar-message]`
 * and `[data-protobar-status]` (the latter carries the "gap — data may be
 * stale" hint when a real gap fires).
 */

/** The `#surface-root` element that carries `data-layout` / `data-skin`. */
function surfaceRoot(page: Page): Locator {
  return page.locator("#surface-root");
}

/** A bar instance's mount section (carries `data-panel` when assigned). */
function panel(page: Page, instance: string): Locator {
  return page.locator(`#surface-root > section[data-instance="${instance}"]`);
}

/** The protobar message node inside an instance's panel. */
function panelMessage(page: Page, instance: string): Locator {
  return panel(page, instance).locator("[data-protobar-message]");
}

test("bar loads the config-default layout with no stale hint on empty channels", async ({
  page,
}) => {
  // First spec, pristine run: the layout channel is empty, so the shell
  // synthesises the default from the three configured instances → columns-3,
  // with each instance's section assigned its slot and visible.
  await openSurface(page, "bar");
  await expect(surfaceRoot(page)).toHaveAttribute("data-layout", "columns-3", {
    timeout: CHAIN_TIMEOUT,
  });
  await expect(panel(page, "p1")).toHaveAttribute("data-panel", "a");
  await expect(panel(page, "p2")).toHaveAttribute("data-panel", "b");
  await expect(panel(page, "p3")).toHaveAttribute("data-panel", "c");

  // Empty content channels: every panel sits in its pre-first-message state and
  // — because the snapshot subscribe's self-inflicted BeyondRetained gap is
  // suppressed — none shows the stale/gap hint. Without suppression a
  // brand-new bar would carry a permanent false staleness warning.
  for (const instance of ["p1", "p2", "p3"]) {
    await expect(panelMessage(page, instance)).toHaveText("awaiting data", {
      timeout: CHAIN_TIMEOUT,
    });
    await expect(
      panel(page, instance).locator("[data-protobar-status]"),
    ).not.toContainText("gap");
  }
});

test("bar and bar-pixel each carry their own skin", async ({ context }) => {
  // The config-selectable skin swap: two surfaces, identical bindings, different
  // skin — proven by the emitted stylesheet link and the root's data-skin.
  const bench = await context.newPage();
  await openSurface(bench, "bar");
  await expect(surfaceRoot(bench)).toHaveAttribute("data-skin", "bench", {
    timeout: CHAIN_TIMEOUT,
  });
  await expect(
    bench.locator(
      'link[rel="stylesheet"][href^="/surface-static/skin/bench/bench.css?v="]',
    ),
  ).toHaveCount(1);
  await expect(
    bench.locator(
      'link[rel="stylesheet"][href^="/surface-static/skin/foundry/foundry.css?v="]',
    ),
  ).toHaveCount(0);

  const foundry = await context.newPage();
  await openSurface(foundry, "bar-pixel");
  await expect(surfaceRoot(foundry)).toHaveAttribute("data-skin", "foundry", {
    timeout: CHAIN_TIMEOUT,
  });
  await expect(
    foundry.locator(
      'link[rel="stylesheet"][href^="/surface-static/skin/foundry/foundry.css?v="]',
    ),
  ).toHaveCount(1);
  await expect(
    foundry.locator(
      'link[rel="stylesheet"][href^="/surface-static/skin/bench/bench.css?v="]',
    ),
  ).toHaveCount(0);

  await bench.close();
  await foundry.close();
});

test("content published to one channel renders only in its bound panel", async ({
  context,
}) => {
  // Bar connects and reaches its default layout before the publish, so this is
  // the live push chain (publish → ACL → fan-out → WS Deliver → client demux →
  // activation window → the p2 panel), not retained replay.
  const bar = await context.newPage();
  await openSurface(bar, "bar");
  await expect(surfaceRoot(bar)).toHaveAttribute("data-layout", "columns-3", {
    timeout: CHAIN_TIMEOUT,
  });

  const marker = "bar-content-only-in-p2";
  const feeder = await context.newPage();
  await openSurface(feeder, "bar-feeder");
  await publishVia(feeder, "feed-b", marker);

  // Renders in p2 (bound to brenn:bar-b)…
  await expect(panelMessage(bar, "p2")).toHaveText(marker, {
    timeout: CHAIN_TIMEOUT,
  });
  // …and nowhere else: this test's marker never reaches p1/p3. Asserting the
  // marker's absence (rather than the exact pristine "awaiting data" text) keeps
  // the isolation self-contained — it proves instance routing kept one channel's
  // content out of its siblings' panels without depending on bar-a/bar-c staying
  // globally empty across the whole suite run.
  await expect(panelMessage(bar, "p1")).not.toContainText(marker);
  await expect(panelMessage(bar, "p3")).not.toContainText(marker);

  await feeder.close();
  await bar.close();
});

test("the LLM switches the layout at runtime through the layout channel", async ({
  context,
}) => {
  const bar = await context.newPage();
  await openSurface(bar, "bar");
  await expect(surfaceRoot(bar)).toHaveAttribute("data-layout", "columns-3", {
    timeout: CHAIN_TIMEOUT,
  });

  const feeder = await context.newPage();
  await openSurface(feeder, "bar-feeder");

  // single: only slot a (p1) is assigned; the other instances stay mounted but
  // their sections lose data-panel and chrome's sheet hides them.
  await publishVia(
    feeder,
    "feed-layout",
    JSON.stringify({ v: 1, kind: "single", panels: { a: { instance: "p1" } } }),
  );
  await expect(surfaceRoot(bar)).toHaveAttribute("data-layout", "single", {
    timeout: CHAIN_TIMEOUT,
  });
  await expect(panel(bar, "p1")).toHaveAttribute("data-panel", "a");
  await expect(panel(bar, "p2")).toBeHidden();
  await expect(panel(bar, "p3")).toBeHidden();

  // columns-2: slots a (p1) and b (p2); p3 stays hidden.
  await publishVia(
    feeder,
    "feed-layout",
    JSON.stringify({
      v: 1,
      kind: "columns-2",
      panels: { a: { instance: "p1" }, b: { instance: "p2" } },
    }),
  );
  await expect(surfaceRoot(bar)).toHaveAttribute("data-layout", "columns-2", {
    timeout: CHAIN_TIMEOUT,
  });
  await expect(panel(bar, "p1")).toHaveAttribute("data-panel", "a");
  await expect(panel(bar, "p2")).toHaveAttribute("data-panel", "b");
  await expect(panel(bar, "p3")).toBeHidden();

  // main-side with labels + ratio: all three slots, plain-text labels rendered
  // into the panel-label header, and the ratio surfaced as the --surface-ratio
  // custom property on the root.
  await publishVia(
    feeder,
    "feed-layout",
    JSON.stringify({
      v: 1,
      kind: "main-side",
      panels: {
        a: { instance: "p1", label: "MAIN" },
        b: { instance: "p2", label: "TOP" },
        c: { instance: "p3", label: "BOTTOM" },
      },
      ratio: 0.6,
    }),
  );
  await expect(surfaceRoot(bar)).toHaveAttribute("data-layout", "main-side", {
    timeout: CHAIN_TIMEOUT,
  });
  await expect(panel(bar, "p1")).toHaveAttribute("data-panel", "a");
  await expect(panel(bar, "p2")).toHaveAttribute("data-panel", "b");
  await expect(panel(bar, "p3")).toHaveAttribute("data-panel", "c");
  await expect(
    panel(bar, "p1").locator("header[data-panel-label]"),
  ).toHaveText("MAIN");
  await expect(surfaceRoot(bar)).toHaveAttribute(
    "style",
    /--surface-ratio:\s*0\.6/,
  );

  await feeder.close();
  await bar.close();
});

test("a malformed layout doc is rejected and the last-good layout stays", async ({
  context,
}) => {
  const bar = await context.newPage();
  await openSurface(bar, "bar");

  const feeder = await context.newPage();
  await openSurface(feeder, "bar-feeder");

  // Establish a known-good layout first, so this spec does not depend on the
  // exact doc a prior spec left retained.
  await publishVia(
    feeder,
    "feed-layout",
    JSON.stringify({
      v: 1,
      kind: "columns-2",
      panels: { a: { instance: "p1" }, b: { instance: "p2" } },
    }),
  );
  await expect(surfaceRoot(bar)).toHaveAttribute("data-layout", "columns-2", {
    timeout: CHAIN_TIMEOUT,
  });

  // Arm a listener for the shell's rejection breadcrumb before publishing the bad
  // doc: on an invalid layout doc the shell drops it and logs `rejected layout
  // doc: <reason>` at warn on the bar page (ShellAction::Report → console.warn).
  // Awaiting that console message is a deterministic proof the malformed doc was
  // delivered, processed, and rejected — a fixed sleep would pass vacuously
  // whenever the publish → ACL → durable fan-out → WS deliver chain outran it on a
  // loaded runner (the same slow chain CHAIN_TIMEOUT exists for).
  const rejection = bar.waitForEvent("console", {
    predicate: (msg) =>
      msg.type() === "warning" && msg.text().includes("rejected layout doc"),
    timeout: CHAIN_TIMEOUT,
  });

  // A doc that parses as JSON but fails validation (unknown layout kind). The
  // shell rejects the whole doc atomically and keeps the last-good layout — a
  // kiosk never blanks or partially applies on bad LLM output.
  await publishVia(
    feeder,
    "feed-layout",
    JSON.stringify({
      v: 1,
      kind: "not-a-real-kind",
      panels: { a: { instance: "p1" } },
    }),
  );

  // Wait for the rejection to be observed, then assert nothing changed: the
  // layout is still columns-2 and its panels are still on screen.
  await rejection;
  await expect(surfaceRoot(bar)).toHaveAttribute("data-layout", "columns-2");
  await expect(panel(bar, "p1")).toHaveAttribute("data-panel", "a");
  await expect(panel(bar, "p2")).toHaveAttribute("data-panel", "b");

  await feeder.close();
  await bar.close();
});

test("reload restores the retained layout and panel content", async ({
  context,
  page,
}) => {
  // Establish a distinctive retained layout + content, overwriting whatever the
  // malformed-doc spec left on the layout channel (retain_depth = 1, latest
  // wins). Publish while `bar` is connected so both arrive live and become the
  // retained latest; then reload and prove the durable snapshot path restores
  // them with no republish.
  const feeder = await context.newPage();
  await openSurface(feeder, "bar-feeder");

  await openSurface(page, "bar");
  await expect(surfaceRoot(page)).toHaveAttribute("data-layout", /.+/, {
    timeout: CHAIN_TIMEOUT,
  });

  const contentMarker = "bar-reload-restores-this";
  await publishVia(
    feeder,
    "feed-layout",
    JSON.stringify({
      v: 1,
      kind: "main-side",
      panels: {
        a: { instance: "p1", label: "RELOADED" },
        b: { instance: "p2" },
        c: { instance: "p3" },
      },
    }),
  );
  await publishVia(feeder, "feed-b", contentMarker);

  // Live application, pre-reload.
  await expect(surfaceRoot(page)).toHaveAttribute("data-layout", "main-side", {
    timeout: CHAIN_TIMEOUT,
  });
  await expect(
    panel(page, "p1").locator("header[data-panel-label]"),
  ).toHaveText("RELOADED");
  await expect(panelMessage(page, "p2")).toHaveText(contentMarker, {
    timeout: CHAIN_TIMEOUT,
  });

  // A full reload is a fresh WS session that snapshot-subscribes each durable
  // channel (last_seq: 0) and replays the retained latest: the layout and the
  // panel content come back with nothing published here.
  await page.reload({ waitUntil: "load" });
  await expect(surfaceRoot(page)).toHaveAttribute("data-layout", "main-side", {
    timeout: CHAIN_TIMEOUT,
  });
  await expect(
    panel(page, "p1").locator("header[data-panel-label]"),
  ).toHaveText("RELOADED", { timeout: CHAIN_TIMEOUT });
  await expect(panelMessage(page, "p2")).toHaveText(contentMarker, {
    timeout: CHAIN_TIMEOUT,
  });

  await feeder.close();
});

test("a browser-refused animation is reported and the instance carries on", async ({
  context,
}) => {
  // echo-stub's `animate` button asks for an `ease-out-back` easing, which no
  // browser parses. The refusal must reach the guest as
  // `err(refused(message))`, which the component writes out; a trap would
  // error-card the instance instead.
  const bar = await context.newPage();
  await openSurface(bar, "bar");
  await expect(surfaceRoot(bar)).toHaveAttribute("data-layout", /.+/, {
    timeout: CHAIN_TIMEOUT,
  });

  const feeder = await context.newPage();
  await openSurface(feeder, "bar-feeder");
  const stub = echoStubHost(feeder, "feed-b");
  await expect(stub).toBeAttached({ timeout: CHAIN_TIMEOUT });
  await stub.evaluate((node: Element) => {
    const animate = node.querySelector("[data-echo-animate]");
    if (!(animate instanceof HTMLElement)) {
      throw new Error("the echo-stub's animate button is not rendered");
    }
    animate.dispatchEvent(new MouseEvent("click", { bubbles: true }));
  });

  await expect(stub.locator("[data-echo-animate-result]")).toHaveText(
    /^refused: .+/,
    { timeout: CHAIN_TIMEOUT },
  );
  await expect(stub.locator("[data-surface-error]")).toHaveCount(0);

  // Still live: its next publish reaches the panel bound to its channel.
  const marker = "bar-animate-refusal-survived";
  await publishVia(feeder, "feed-b", marker);
  await expect(panelMessage(bar, "p2")).toHaveText(marker, {
    timeout: CHAIN_TIMEOUT,
  });

  await feeder.close();
  await bar.close();
});

test("a press carries its position on the button to the component", async ({
  context,
}) => {
  // A real click, through the browser's input pipeline, at a known offset
  // into the send button. Playwright's offset is from the padding box and the
  // kernel subtracts the border box, so the button's border is added back;
  // echo-stub writes the result after its counters.
  const feeder = await context.newPage();
  await openSurface(feeder, "bar-feeder");
  const stub = echoStubHost(feeder, "feed-b");
  const send = stub.locator("[data-echo-send]");
  await expect(send).toBeVisible({ timeout: CHAIN_TIMEOUT });
  await send.click({ position: { x: 12, y: 3 } });
  const border = await send.evaluate((node: Element) => {
    const style = getComputedStyle(node);
    return {
      left: parseFloat(style.borderLeftWidth),
      top: parseFloat(style.borderTopWidth),
    };
  });

  const status = stub.locator("[data-echo-status]");
  await expect(status).toHaveText(/ at -?[\d.e-]+,-?[\d.e-]+$/, {
    timeout: CHAIN_TIMEOUT,
  });
  const match = / at (-?[\d.e-]+),(-?[\d.e-]+)$/.exec(
    (await status.textContent()) ?? "",
  );
  if (match === null) {
    throw new Error("the status line carries no position");
  }
  expect(Number(match[1])).toBeCloseTo(12 + border.left, 0);
  expect(Number(match[2])).toBeCloseTo(3 + border.top, 0);

  await feeder.close();
});

test("a click on a scrollback entry names it to the component through the delegating listener", async ({
  context,
}) => {
  // The loopback stub's output is its own input, so what it sends lands as a
  // scrollback entry. A real click on the newest entry walks the kernel's
  // gesture path from the target up to the scrollback's listener; echo-stub
  // looks the reported `child` up among its entries and writes its position.
  const loopback = await context.newPage();
  await openSurface(loopback, "loopback");
  // One instance places as `single`; a second would leave this case clicking
  // a hidden node, so say so here rather than time out below.
  await expect(surfaceRoot(loopback)).toHaveAttribute("data-layout", "single", {
    timeout: CHAIN_TIMEOUT,
  });
  const stub = echoStubHost(loopback, "echo-stub");
  const entries = stub.locator("[data-echo-scrollback] [data-echo-message]");

  const marker = `loopback-pick-${Date.now()}`;
  await publishVia(loopback, "echo-stub", marker);
  await expect(entries.filter({ hasText: marker })).toBeVisible({
    timeout: CHAIN_TIMEOUT,
  });
  // Counted at click time: earlier runs leave entries in the channel's
  // retained window, and the cap trims the DOM and the stub's entries together.
  const count = await entries.count();
  await entries.last().click();
  await expect(stub.locator("[data-echo-picked]")).toHaveText(
    `picked: ${count - 1}`,
    { timeout: CHAIN_TIMEOUT },
  );
  await expect(stub.locator("[data-surface-error]")).toHaveCount(0);

  // Still live: the next send lands as a new entry.
  const again = `${marker}-again`;
  await publishVia(loopback, "echo-stub", again);
  await expect(entries.filter({ hasText: again })).toBeVisible({
    timeout: CHAIN_TIMEOUT,
  });

  await loopback.close();
});

test("a kind's stylesheet is linked once before the skin and applies to its subtree", async ({
  context,
}) => {
  // echo-stub ships a sheet that sets `text-decoration-line` on its status
  // line, a property no brenn sheet sets there, so the computed value is the
  // kind's sheet and nothing else.
  const loopback = await context.newPage();
  await openSurface(loopback, "loopback");
  const sheet = loopback.locator(
    'head link[rel="stylesheet"][href*="processor/echo-stub/echo-stub.css"]',
  );
  await expect(sheet).toHaveCount(1);
  const hrefs = await loopback
    .locator('head link[rel="stylesheet"]')
    .evaluateAll((links: Element[]) =>
      links.map((link) => link.getAttribute("href") ?? ""),
    );
  const kindAt = hrefs.findIndex((href) => href.includes("echo-stub.css"));
  const skinAt = hrefs.findIndex((href) =>
    href.startsWith("/surface-static/skin/"),
  );
  expect(skinAt).toBeGreaterThan(kindAt);

  const status = echoStubHost(loopback, "echo-stub").locator(
    "[data-echo-status]",
  );
  await expect(status).toBeAttached({ timeout: CHAIN_TIMEOUT });
  await expect(status).toHaveCSS("text-decoration-line", "overline");

  await loopback.close();
});

/** Every stylesheet link's `href` in the page head, in document order. */
async function stylesheetHrefs(page: Page): Promise<string[]> {
  return page
    .locator('head link[rel="stylesheet"]')
    .evaluateAll((links: Element[]) =>
      links.map((link) => link.getAttribute("href") ?? ""),
    );
}

/** A custom property's computed value on `body`, trimmed. */
async function bodyToken(page: Page, token: string): Promise<string> {
  return page.evaluate(
    (name: string) =>
      getComputedStyle(document.body).getPropertyValue(name).trim(),
    token,
  );
}

for (const { slug, skin, face } of [
  { slug: "bar", skin: "bench", face: '16px "B612"' },
  { slug: "bar-pixel", skin: "foundry", face: '16px "Chivo"' },
]) {
  test(`${slug} links ${skin} last, reads its tokens and loads its first face`, async ({
    page,
  }) => {
    await openSurface(page, slug);
    await expect(surfaceRoot(page)).toHaveAttribute("data-skin", skin, {
      timeout: CHAIN_TIMEOUT,
    });
    const hrefs = await stylesheetHrefs(page);
    expect(hrefs.at(-1)).toMatch(
      new RegExp(`^/surface-static/skin/${skin}/${skin}\\.css\\?v=[0-9a-f]{16}$`),
    );

    // The entry sheet only imports the authored one, so a token on `body` is
    // the import having landed.
    await expect.poll(() => bodyToken(page, "--accent")).not.toBe("");

    // A face is fetched only when something asks for it; asking names the
    // `@font-face` rule inside the skin layer and fetches its `url()` relative
    // to the authored sheet, under `default-src 'self'`. A refused or missing
    // font leaves `load` with no faces and `check` false.
    const fonts = await page.evaluate(async (spec: string) => {
      const loaded = await document.fonts.load(spec);
      await document.fonts.ready;
      return {
        loaded: loaded.length,
        statuses: loaded.map((f) => f.status),
        check: document.fonts.check(spec),
      };
    }, face);
    expect(fonts.loaded).toBeGreaterThan(0);
    expect(fonts.statuses.every((status) => status === "loaded")).toBe(true);
    expect(fonts.check).toBe(true);
  });
}

test("bar-plain wears a skin offered by a mount holding only that skin", async ({
  page,
}) => {
  const statuses = new Map<string, number>();
  page.on("response", (response) => {
    const path = new URL(response.url()).pathname;
    if (path.startsWith("/surface-static/skin/plain/")) {
      statuses.set(path, response.status());
    }
  });

  await openSurface(page, "bar-plain");
  await expect(surfaceRoot(page)).toHaveAttribute("data-skin", "plain", {
    timeout: CHAIN_TIMEOUT,
  });
  const hrefs = await stylesheetHrefs(page);
  expect(hrefs.at(-1)).toMatch(
    /^\/surface-static\/skin\/plain\/plain\.css\?v=[0-9a-f]{16}$/,
  );

  // `--accent` is the fixture's own value, which neither brenn skin uses.
  await expect.poll(() => bodyToken(page, "--accent")).toBe("#c0ffee");
  expect(statuses.get("/surface-static/skin/plain/plain.css")).toBe(200);
  expect(statuses.get("/surface-static/skin/plain/plain.src.css")).toBe(200);
});

test("a kind's sheet outranks the skin and shell layers on its host element", async ({
  context,
}) => {
  // `loopback` wears `bench`. On echo-stub's host element, `bench` sets
  // `scrollbar-width: thin` and `Chrome`'s fill-and-scroll rule `min-height: 0`,
  // each from an ID-rooted selector; echo-stub's sheet sets `auto` and `1px`
  // from a lower specificity. Its winning on both is the layer order: unlayered
  // over `skin` and over `shell`. A skin import that landed unlayered would
  // leave `thin`, being linked later at higher specificity, and `Chrome`'s sheet
  // left unlayered would leave `0`.
  const loopback = await context.newPage();
  await openSurface(loopback, "loopback");
  await expect(surfaceRoot(loopback)).toHaveAttribute("data-skin", "bench", {
    timeout: CHAIN_TIMEOUT,
  });
  const content = echoStubHost(loopback, "echo-stub").locator("> *").first();
  await expect(content).toBeAttached({ timeout: CHAIN_TIMEOUT });
  // The skin's sheet has arrived through its import before the comparison.
  await expect.poll(() => bodyToken(loopback, "--accent")).not.toBe("");
  await expect(content).toHaveCSS("scrollbar-width", "auto");
  await expect(content).toHaveCSS("min-height", "1px");

  await loopback.close();
});

test("bar links each party's sheet in order, and Chrome's layout comes from Chrome's sheet alone", async ({
  page,
}) => {
  await openSurface(page, "bar");
  await expect(surfaceRoot(page)).toHaveAttribute("data-skin", "bench", {
    timeout: CHAIN_TIMEOUT,
  });
  const hrefs = await stylesheetHrefs(page);
  expect(hrefs).toHaveLength(4);
  expect(hrefs[0]).toMatch(/^\/static\/surface\.css\?v=/);
  expect(hrefs[1]).toMatch(
    /^\/surface-static\/processor\/chrome\/chrome\.css\?v=[0-9a-f]{16}$/,
  );
  expect(hrefs[2]).toMatch(
    /^\/surface-static\/processor\/protobar\/protobar\.css\?v=[0-9a-f]{16}$/,
  );
  expect(hrefs[3]).toMatch(
    /^\/surface-static\/skin\/bench\/bench\.css\?v=[0-9a-f]{16}$/,
  );

  await expect(surfaceRoot(page)).toHaveCSS("display", "grid");
  await expect(page.locator("body")).toHaveCSS("overflow", "hidden");
  await expect(panelMessage(page, "p1")).toHaveCSS("white-space", "pre-wrap", {
    timeout: CHAIN_TIMEOUT,
  });
  // `Chrome` gives every wrapper it places a box, which is what the kernel's
  // inline `contain: paint` acts on.
  const wrapper = panel(page, "p1").locator('> [data-kind="protobar"]');
  await expect(wrapper).toHaveCSS("display", "flex");

  // A page whose shell is not `Chrome` cannot be stood in brenn's tree without
  // a fixture shell kind, so this takes `Chrome`'s sheet away instead. The
  // kernel's sheet, protobar's and the skin's stay applied, and none of them
  // sets `display`, `overflow` or `height` on `<body>` or `#surface-root`.
  await page
    .locator('head link[rel="stylesheet"][href*="processor/chrome/chrome.css"]')
    .evaluate((link: Element) => {
      (link as HTMLLinkElement).disabled = true;
    });
  await expect(page.locator("body")).toHaveCSS("overflow", "visible");
  await expect(surfaceRoot(page)).toHaveCSS("display", "block");
  // With no shell rule on it, a placed wrapper is the browser's block box.
  await expect(wrapper).toHaveCSS("display", "block");
  await expect(panelMessage(page, "p1")).toHaveCSS("white-space", "pre-wrap");
});

test("a skin's rule outranks Chrome's shell layer", async ({ page }) => {
  // `plain` sets `min-width: 1px` on chrome's sections, where `Chrome`'s sheet
  // sets `0` from a selector of the same specificity linked earlier. The skin
  // winning is the layer order: `skin` over `shell`.
  await openSurface(page, "bar-plain");
  await expect(surfaceRoot(page)).toHaveAttribute("data-skin", "plain", {
    timeout: CHAIN_TIMEOUT,
  });
  await expect.poll(() => bodyToken(page, "--accent")).toBe("#c0ffee");
  await expect(panel(page, "p1")).toHaveCSS("min-width", "1px", {
    timeout: CHAIN_TIMEOUT,
  });
});

test("the meeting page links the meeting kind's sheet and its structure applies", async ({
  page,
}) => {
  await openSurface(page, "meeting");
  await expect(
    page.locator(
      'head link[rel="stylesheet"][href*="processor/meeting/meeting.css"]',
    ),
  ).toHaveCount(1);
  const root = page.locator("[data-meeting-root]");
  await expect(root).toBeAttached({ timeout: CHAIN_TIMEOUT });
  await expect(root).toHaveCSS("display", "flex");
  await expect(root).toHaveCSS("row-gap", "12px");
});

/** Opens `bar` and waits for a layout and the skin's tokens to be applied. */
async function openLaidOutBar(page: Page): Promise<void> {
  await openSurface(page, "bar");
  await expect(surfaceRoot(page)).toHaveAttribute("data-layout", /.+/, {
    timeout: CHAIN_TIMEOUT,
  });
  await expect(surfaceRoot(page)).toHaveAttribute("data-skin", "bench");
  await expect.poll(() => bodyToken(page, "--accent")).not.toBe("");
  await expect(panel(page, "p1")).toBeVisible({ timeout: CHAIN_TIMEOUT });
}

test("the panels end as far from the bottom edge as they start from the top", async ({
  page,
}) => {
  // The toast container is a child of `Chrome`'s grid; unless the kit's sheet
  // fixes it in a corner, out of the grid's flow, it takes an implicit row and
  // one gap below the panels. Measured over whatever layout the bar channel
  // holds, since every layout's panels span the grid's height.
  await openLaidOutBar(page);
  const margins = await page.evaluate(() => {
    const boxes = [
      ...document.querySelectorAll("#surface-root > section[data-panel]"),
    ]
      .map((section) => section.getBoundingClientRect())
      .filter((box) => box.height > 0);
    return {
      top: Math.min(...boxes.map((box) => box.top)),
      bottom: window.innerHeight - Math.max(...boxes.map((box) => box.bottom)),
    };
  });
  expect(margins.top).toBeGreaterThan(0);
  expect(Math.abs(margins.top - margins.bottom)).toBeLessThan(0.5);
});

test("the toast container floats over the panels' corner and a toast in it takes the tap", async ({
  page,
}) => {
  await openLaidOutBar(page);
  const container = page.locator("[data-surface-toasts]");
  await expect(container).toHaveCount(1);
  await expect(container).toHaveCSS("position", "fixed");
  await expect(container).toHaveCSS("pointer-events", "none");

  // No browser case can raise a kernel toast, so a toast-shaped element placed
  // in the real container stands in for one; what is under test is the
  // container's placement and hit-testing, not the toast's life.
  const probe = await page.evaluate(() => {
    const toasts = document.querySelector("[data-surface-toasts]");
    if (!toasts) throw new Error("no toast container");
    const toast = document.createElement("div");
    toast.setAttribute("data-surface-toast", "");
    toast.setAttribute("data-e2e-probe", "");
    toast.textContent = "a stand-in toast";
    toasts.appendChild(toast);
    const box = toast.getBoundingClientRect();
    const hit = document.elementFromPoint(
      box.left + box.width / 2,
      box.top + box.height / 2,
    );
    return {
      left: box.left,
      top: box.top,
      right: box.right,
      bottom: box.bottom,
      width: box.width,
      height: box.height,
      innerWidth: window.innerWidth,
      innerHeight: window.innerHeight,
      hitIsToast: hit !== null && toast.contains(hit),
    };
  });
  try {
    await expect(page.locator("[data-e2e-probe]")).toBeVisible();
    expect(probe.width).toBeGreaterThan(0);
    expect(probe.height).toBeGreaterThan(0);
    expect(probe.left).toBeGreaterThanOrEqual(probe.innerWidth / 2);
    expect(probe.top).toBeGreaterThanOrEqual(probe.innerHeight / 2);
    expect(probe.right).toBeLessThanOrEqual(probe.innerWidth);
    expect(probe.bottom).toBeLessThanOrEqual(probe.innerHeight);
    expect(probe.hitIsToast).toBe(true);
  } finally {
    await page.evaluate(() =>
      document.querySelector("[data-e2e-probe]")?.remove(),
    );
  }
});

test("an instance's fixed descendant is clipped to its panel", async ({
  page,
}) => {
  // The kernel declares `contain: paint` inline on every wrapper, which makes
  // a boxed wrapper the containing block for its `position: fixed`
  // descendants. A box-less wrapper would leave this element the viewport's.
  await openLaidOutBar(page);
  const boxes = await page.evaluate(() => {
    const section = document.querySelector(
      '#surface-root > section[data-instance="p1"]',
    );
    const wrapper = section?.querySelector(':scope > [data-kind="protobar"]');
    const host = wrapper?.firstElementChild;
    if (!section || !wrapper || !host) throw new Error("p1 is not placed");
    const fixed = document.createElement("div");
    fixed.style.position = "fixed";
    fixed.style.inset = "0";
    host.appendChild(fixed);
    const rect = (element: Element) => {
      const box = element.getBoundingClientRect();
      return {
        left: box.left,
        top: box.top,
        right: box.right,
        bottom: box.bottom,
      };
    };
    const style = getComputedStyle(section);
    const px = (property: string) =>
      parseFloat(style.getPropertyValue(property)) || 0;
    const outer = rect(section);
    const result = {
      fixed: rect(fixed),
      wrapper: rect(wrapper),
      host: rect(host),
      content: {
        left: outer.left + px("border-left-width") + px("padding-left"),
        right: outer.right - px("border-right-width") - px("padding-right"),
        bottom: outer.bottom - px("border-bottom-width") - px("padding-bottom"),
      },
      viewport: { width: window.innerWidth, height: window.innerHeight },
    };
    fixed.remove();
    return result;
  });

  const near = (a: number, b: number) => Math.abs(a - b) < 0.5;
  for (const edge of ["left", "top", "right", "bottom"] as const) {
    expect(
      near(boxes.fixed[edge], boxes.wrapper[edge]),
      `the fixed element's ${edge} is the wrapper's: ${JSON.stringify(boxes)}`,
    ).toBe(true);
    expect(
      near(boxes.host[edge], boxes.wrapper[edge]),
      `the host fills the wrapper at its ${edge}: ${JSON.stringify(boxes)}`,
    ).toBe(true);
  }
  expect(
    boxes.fixed.right - boxes.fixed.left,
    "the fixed element is narrower than the viewport",
  ).toBeLessThan(boxes.viewport.width);

  // The wrapper fills the section's content box. Its top is not compared: the
  // label header and the section's gap sit above it, and those are the skin's
  // and the label's.
  for (const edge of ["left", "right", "bottom"] as const) {
    expect(
      near(boxes.wrapper[edge], boxes.content[edge]),
      `the wrapper's ${edge} is the section's content edge: ${JSON.stringify(boxes)}`,
    ).toBe(true);
  }
});
