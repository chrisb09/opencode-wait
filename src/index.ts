import type { Plugin } from "@opencode-ai/plugin"
import type { Plugin as V2Plugin } from "@opencode/plugin"
import {
  createWaitTool,
  notifySessionUserMessage,
  subscribeSessionUserMessage,
  WAIT_TOOL_DESCRIPTION,
  type WaitToolInput,
  type UserMessageObservation,
} from "./wait-tool.js"
import { setup } from "./v2.js"

export { createWaitTool }
export type { WaitToolInput, UserMessageObservation }

export function createWaitPlugin(waitInput: WaitToolInput = {}): Plugin {
  return async (input) => ({
    tool: {
      wait: createWaitTool({
        onUserMessage: subscribeSessionUserMessage,
        ...waitInput,
        client: waitInput.client ?? input.client,
      }),
    },
    "tool.definition": async (hookInput, output) => {
      if (hookInput.toolID === "wait") {
        output.description = WAIT_TOOL_DESCRIPTION
      }
    },
    "chat.message": async (msgInput, output) => {
      const sessionID = msgInput.sessionID
      if (!sessionID) return
      const isSynthetic = (output.parts ?? []).some((p: any) => p && typeof p === "object" && p.synthetic === true)
      notifySessionUserMessage(sessionID, {
        id: msgInput.messageID ?? `msg-${Date.now()}`,
        created: Date.now(),
        synthetic: isSynthetic,
      })
    },
  })
}

export const WaitPlugin: Plugin = createWaitPlugin()

// Dual V1+V2 entrypoint: OpenCode V2 loads `setup(ctx)`, OpenCode V1 (>= 1.18.29)
// calls `server()` and receives the V1 hooks above.
const server = WaitPlugin

export default { id: "wait", setup, server } satisfies V2Plugin.Plugin & { server: typeof server }
