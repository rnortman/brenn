/**
 * Set-up shared by tests that drive a whole `brenn-app` over a
 * `MockWebSocket`. A test file calls `useMockedPage()` once at its top level,
 * and `mountApp()` in each test, followed by `primeApp()` if the test needs an
 * open conversation.
 */

import { afterEach, beforeEach, vi } from "vitest";
import "../components/app.js";
import type { BrennApp } from "../components/app.js";
import { MockWebSocket } from "./mock-websocket.js";

/** Gives each test a page of the app "test" with a mocked WebSocket. */
export function useMockedPage(): void {
  const realWebSocket = globalThis.WebSocket;

  beforeEach(() => {
    MockWebSocket.instances = [];
    (globalThis as unknown as { WebSocket: unknown }).WebSocket = MockWebSocket;
    const slugMeta = document.createElement("meta");
    slugMeta.setAttribute("name", "app-slug");
    slugMeta.setAttribute("content", "test");
    document.head.appendChild(slugMeta);
  });

  afterEach(() => {
    (globalThis as unknown as { WebSocket: unknown }).WebSocket = realWebSocket;
    document.body.replaceChildren();
    document.head
      .querySelectorAll('meta[name="app-slug"], meta[name="initial-conversation-id"]')
      .forEach((el) => el.remove());
    vi.restoreAllMocks();
  });
}

/** Mount the app and advance past the WS open microtask. */
export async function mountApp(): Promise<{ app: BrennApp; ws: MockWebSocket }> {
  const app = document.createElement("brenn-app") as BrennApp;
  document.body.appendChild(app);
  await app.updateComplete;
  const ws = MockWebSocket.instances[0]!;
  await Promise.resolve(); // WS open microtask
  await app.updateComplete;
  return { app, ws };
}

/** Bring a mounted app to an open conversation, id 1, without any message. */
export async function primeApp(app: BrennApp, ws: MockWebSocket): Promise<void> {
  ws.deliver({
    type: "Welcome",
    username: "alice",
    user_id: 0,
    multiuser: false,
    singleton: true,
    available_models: [],
    default_model: "sonnet",
    attachment_targets: [],
    pwa_push_enabled: false,
    device_location_enabled: false,
  });
  ws.deliver({ type: "SetLayout", layout: { type: "SinglePane" } });
  await app.updateComplete;
  await app.updateComplete;
  ws.deliver({
    type: "ConversationSwitched",
    conversation_id: 1,
    state: "Idle",
    is_owner: true,
    shared: false,
    reload: false,
  });
  await app.updateComplete;
}
