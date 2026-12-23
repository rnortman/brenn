// @vitest-environment happy-dom
//
// The context figure belongs to one conversation: a switch to another clears
// it, a `ConversationSwitched` for the same one does not.

import { expect, it } from "vitest";
import type { MockWebSocket } from "../test-utils/mock-websocket.js";
import { mountApp, primeApp, useMockedPage } from "../test-utils/mount-app.js";

useMockedPage();

function switchTo(ws: MockWebSocket, conversationId: number, reload: boolean): void {
  ws.deliver({
    type: "ConversationSwitched",
    conversation_id: conversationId,
    state: "Idle",
    is_owner: true,
    shared: false,
    reload,
  });
}

it("only a switch to another conversation clears the context figure", async () => {
  const { app, ws } = await mountApp();
  await primeApp(app, ws);
  const usage = () => (app as unknown as { contextUsage: { usagePct: number } | null }).contextUsage;

  ws.deliver({
    type: "ContextUsage",
    usage_pct: 80,
    current_tokens: 160000,
    max_tokens: 200000,
    reminder_pct: 60,
    red_pct: 80,
    reminder_tokens: null,
    red_tokens: null,
  });
  expect(usage()?.usagePct).toBe(80);
  switchTo(ws, 1, false);
  switchTo(ws, 1, true);
  expect(usage()?.usagePct).toBe(80);
  switchTo(ws, 2, false);
  expect(usage()).toBeNull();
});
