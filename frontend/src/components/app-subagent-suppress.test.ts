// @vitest-environment happy-dom
//
// Subagent-labelled output is not rendered: live `AssistantMessage` and
// `ToolUseSummary`, the batched pre-layout replay, and `HistoryPage`. A
// suppressed message still advances the seq cursor, and a suppressed
// `AssistantMessage` leaves the primary agent's streaming element in place.

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import "./message-list.js";
import "./app.js";
import type { BrennMessageList } from "./message-list.js";
import { BrennApp } from "./app.js";
import { MockWebSocket } from "../test-utils/mock-websocket.js";
import type { SubagentRef } from "../generated/SubagentRef.js";
import { isSubagentOutput } from "../subagent-output.js";

interface AppInternals {
  messageList: BrennMessageList;
  lastSeq: number | null;
}

const LABEL: SubagentRef = {
  parent_tool_use_id: "toolu_agent",
  agent_id: "a1b2",
  subagent_type: "general-purpose",
  description: "Count files",
};

const realWebSocket = globalThis.WebSocket;

beforeEach(() => {
  MockWebSocket.instances = [];
  (globalThis as unknown as { WebSocket: unknown }).WebSocket =
    MockWebSocket as unknown;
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

async function mountApp(): Promise<{ app: BrennApp; ws: MockWebSocket }> {
  const app = document.createElement("brenn-app") as BrennApp;
  document.body.appendChild(app);
  await app.updateComplete;
  const ws = MockWebSocket.instances[0]!;
  await Promise.resolve(); // WS open microtask
  await app.updateComplete;
  return { app, ws };
}

function deliverWelcome(ws: MockWebSocket): void {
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
}

async function deliverLayoutAndSwitch(app: BrennApp, ws: MockWebSocket): Promise<void> {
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

function scrollEl(app: BrennApp): Element {
  const list = (app as unknown as AppInternals).messageList;
  return list.shadowRoot!.querySelector(".message-scroll")!;
}

describe("isSubagentOutput", () => {
  it("is true only for a message carrying a label", () => {
    expect(isSubagentOutput({ subagent: LABEL })).toBe(true);
    expect(isSubagentOutput({ subagent: null })).toBe(false);
    expect(isSubagentOutput({})).toBe(false);
  });
});

describe("subagent output suppression (live)", () => {
  it("a subagent AssistantMessage between StreamTokens renders nothing and keeps the streaming element", async () => {
    const { app, ws } = await mountApp();
    deliverWelcome(ws);
    await deliverLayoutAndSwitch(app, ws);
    const internals = app as unknown as AppInternals;

    ws.deliver({ type: "StreamToken", token: "partial " });
    ws.deliver({
      type: "AssistantMessage",
      content: "<p>from the subagent</p>",
      seq: 5,
      subagent: LABEL,
    });
    ws.deliver({ type: "StreamToken", token: "text" });
    await app.updateComplete;

    const container = scrollEl(app);
    expect(container.textContent).not.toContain("from the subagent");
    const streaming = container.querySelector(".msg-streaming");
    expect(streaming?.textContent).toContain("partial text");
    expect(internals.lastSeq).toBe(5);

    ws.deliver({
      type: "AssistantMessage",
      content: "<p>partial text</p>",
      seq: 6,
    });
    await app.updateComplete;
    expect(container.querySelector(".msg-streaming")).toBeNull();
    expect(container.querySelectorAll(".msg-assistant").length).toBe(1);
    expect(container.textContent).toContain("partial text");
  });

  it("a subagent ToolUseSummary renders nothing; a primary one renders", async () => {
    const { app, ws } = await mountApp();
    deliverWelcome(ws);
    await deliverLayoutAndSwitch(app, ws);
    const internals = app as unknown as AppInternals;
    const spy = vi.spyOn(internals.messageList, "appendToolUseSummary");

    ws.deliver({
      type: "ToolUseSummary",
      tool_name: "Bash",
      rendered_summary: "subagent ls",
      seq: 7,
      subagent: LABEL,
    });
    expect(spy).not.toHaveBeenCalled();
    expect(internals.lastSeq).toBe(7);

    ws.deliver({
      type: "ToolUseSummary",
      tool_name: "Bash",
      rendered_summary: "primary ls",
      seq: 8,
    });
    expect(spy).toHaveBeenCalledTimes(1);
    expect(spy.mock.calls[0]![1]).toBe("primary ls");
  });
});

describe("subagent output suppression (replay)", () => {
  it("the batched pre-layout replay leaves labelled items out", async () => {
    const { app, ws } = await mountApp();
    deliverWelcome(ws);
    // Frames before SetLayout are queued and flushed as one batch.
    ws.deliver({
      type: "AssistantMessage",
      content: "<p>subagent text</p>",
      seq: 1,
      subagent: LABEL,
    });
    ws.deliver({
      type: "ToolUseSummary",
      tool_name: "Bash",
      rendered_summary: "subagent card",
      seq: 2,
      subagent: LABEL,
    });
    ws.deliver({
      type: "AssistantMessage",
      content: "<p>primary text</p>",
      seq: 3,
    });
    ws.deliver({ type: "SetLayout", layout: { type: "SinglePane" } });
    await app.updateComplete;
    await app.updateComplete;

    const container = scrollEl(app);
    expect(container.textContent).toContain("primary text");
    expect(container.textContent).not.toContain("subagent text");
    expect(container.textContent).not.toContain("subagent card");
    expect(container.querySelectorAll(".msg-assistant").length).toBe(1);
  });

  it("a HistoryPage prepends only the primary agent's messages", async () => {
    const list = document.createElement("brenn-message-list") as BrennMessageList;
    document.body.appendChild(list);
    await list.updateComplete;
    const timestamp = new Date().toISOString();

    list.prependMessages([
      { seq: 1, role: "user", rendered_html: "<div>question</div>", timestamp, attachments: [] },
      {
        seq: 2,
        role: "assistant",
        rendered_html: "<p>subagent answer</p>",
        timestamp,
        attachments: [],
        subagent: LABEL,
      },
      { seq: 3, role: "assistant", rendered_html: "<p>primary answer</p>", timestamp, attachments: [] },
    ]);

    const container = list.shadowRoot!.querySelector(".message-scroll")!;
    expect(container.textContent).toContain("question");
    expect(container.textContent).toContain("primary answer");
    expect(container.textContent).not.toContain("subagent answer");
    expect(container.querySelectorAll(".msg").length).toBe(2);
  });
});

describe("subagent dialogs are not suppressed", () => {
  it("a labelled PermissionRequest and ToolCardRequest queue and show as unlabelled ones do", async () => {
    const { app, ws } = await mountApp();
    deliverWelcome(ws);
    await deliverLayoutAndSwitch(app, ws);
    const dialogs = app as unknown as {
      approvalQueue: Array<{ request_id: string }>;
      showCurrentApproval: () => void;
      updateApprovalCounter: () => void;
    };
    const show = vi.spyOn(dialogs, "showCurrentApproval").mockImplementation(() => {});
    const counter = vi.spyOn(dialogs, "updateApprovalCounter").mockImplementation(() => {});

    ws.deliver({
      type: "PermissionRequest",
      request_id: "req_sub_perm",
      tool_name: "Bash",
      tool_input: { command: "ls" },
      formatted_display: "<brenn-tool-approve></brenn-tool-approve>",
      subagent: LABEL,
    });
    ws.deliver({
      type: "ToolCardRequest",
      request_id: "req_sub_card",
      tool_name: "mcp__brenn__ProposeReconciliation",
      tool_input: {},
      formatted_display: "<div>card</div>",
      subagent: LABEL,
    });
    ws.deliver({
      type: "PermissionRequest",
      request_id: "req_pri_perm",
      tool_name: "Bash",
      tool_input: { command: "ls" },
      formatted_display: "<brenn-tool-approve></brenn-tool-approve>",
    });

    expect(dialogs.approvalQueue.map((a) => a.request_id)).toEqual([
      "req_sub_perm",
      "req_sub_card",
      "req_pri_perm",
    ]);
    expect(show).toHaveBeenCalledTimes(1);
    expect(counter).toHaveBeenCalledTimes(2);
  });
});
