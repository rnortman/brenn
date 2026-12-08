import { expect, test, type Locator, type Page } from "@playwright/test";
import { CHAIN_TIMEOUT, echoStubHost, openSurface } from "./echo-stub";

/**
 * Browser e2e for the page-local viewport plane, `local:brenn/viewport`, on the
 * `viewport` surface of `brenn.e2e.brenn`: one echo-stub whose `messages` port
 * is bound to the plane at `push_depth = 1`, so each reading the kernel
 * publishes renders as one scrollback entry.
 *
 *  1. The page opened at one size: the stub's first entry is that size, in its
 *     mount activation's window.
 *  2. Resized to a phone's size: a second entry carries the new width and
 *     height.
 *  3. A resize event that leaves the size where it was: no third entry.
 *
 * The plane is per page, so nothing a prior spec left on the bus reaches it.
 * Named to sort before `surface-reload.spec.ts`, which rewrites the live
 * document.
 */

/** How long a resize burst takes to publish, with room to spare. */
const SETTLE_MS = 1_000;

/** The stub's scrollback entries. */
function entries(page: Page): Locator {
  return echoStubHost(page, "echo-stub").locator(
    "[data-echo-scrollback] [data-echo-message]",
  );
}

/**
 * The `(width, height)` a scrollback entry shows. An entry is the delivered
 * envelope as text, whose body is the plane's `{"v":1,"width":…,"height":…}`,
 * quoted or not depending on how the envelope spells a text body.
 */
async function sizeOf(entry: Locator): Promise<[number, number]> {
  const text = (await entry.textContent()) ?? "";
  const width = /\\?"width\\?":(\d+)/.exec(text);
  const height = /\\?"height\\?":(\d+)/.exec(text);
  if (!width || !height) {
    throw new Error(`the entry carries no viewport reading: ${text}`);
  }
  return [Number(width[1]), Number(height[1])];
}

test("each instance is told its tab's viewport at mount and on each change", async ({
  context,
}) => {
  const page = await context.newPage();
  await page.setViewportSize({ width: 1200, height: 800 });
  await openSurface(page, "viewport");

  // 1. The reading at mount.
  await expect(entries(page)).toHaveCount(1, { timeout: CHAIN_TIMEOUT });
  expect(await sizeOf(entries(page).nth(0))).toEqual([1200, 800]);

  // 2. A change of size publishes the new reading.
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(entries(page)).toHaveCount(2, { timeout: CHAIN_TIMEOUT });
  expect(await sizeOf(entries(page).nth(1))).toEqual([390, 844]);

  // 3. A resize that ends where it began publishes nothing. The listener is
  // the kernel's own; the event is real and the size is unchanged.
  await page.evaluate(() => window.dispatchEvent(new Event("resize")));
  await page.setViewportSize({ width: 390, height: 844 });
  await page.waitForTimeout(SETTLE_MS);
  await expect(entries(page)).toHaveCount(2);

  await expect(
    echoStubHost(page, "echo-stub").locator("[data-surface-error]"),
  ).toHaveCount(0);
  await page.close();
});
