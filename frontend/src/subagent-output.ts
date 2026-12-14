// The browser's single decision about subagent-labelled output.

import type { SubagentRef } from "./generated/SubagentRef.js";

/** A message the backend may label as a subagent's: `AssistantMessage`,
 *  `ToolUseSummary` and `HistoryPageMessage`. */
export interface MaybeSubagentLabelled {
  subagent?: SubagentRef | null;
}

// TODO(subagent-display): this hides subagent output until it is displayed attributed to its subagent.
/** True when the message is a subagent's output, which the chat does not
 *  render. Dialogs (`PermissionRequest`, `ToolCardRequest`) are never passed
 *  here: they render whoever asked. */
export function isSubagentOutput(msg: MaybeSubagentLabelled): boolean {
  return msg.subagent !== undefined && msg.subagent !== null;
}
