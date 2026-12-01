import type { Plugin } from "@opencode/plugin"

import {
  createWaitTool,
  notifySessionUserMessage,
  subscribeSessionUserMessage,
  WAIT_TOOL_DESCRIPTION,
  type WaitToolInput,
} from "./wait-tool.js"

const waitInputJsonSchema = {
  type: "object",
  properties: {
    seconds: {
      type: "number",
      description:
        "Maximum wait duration in seconds. Positive values are honored as requested; missing, invalid, or non-positive values complete immediately.",
    },
    until: {
      type: "string",
      description: "Event to wait for: 'new_user_message', 'port_signal', or 'file'.",
    },
    reason: {
      type: "string",
      description: "Explanation of why the agent is waiting (shown in live progress and status).",
    },
    port: {
      anyOf: [{ type: "number" }, { type: "string", enum: ["auto", "off"] }],
      description:
        "HTTP wake-up port. Defaults to 'auto' (40000 + hash(sessionID) % 4096). An external script or Slurm job wakes up the wait by running: curl -s 'http://<host>:<port>/wake?token=<sessionID>&exitCode=0' (details written to .opencode/wait-<sessionID>.json). Set to 'off' to disable.",
    },
    file: {
      type: "string",
      description:
        "Path to a completion sentinel file (e.g. 'job.done'). Have your Slurm job run 'echo $? > job.done' upon finishing; the wait detects the file, reads its content, removes it, and returns immediately.",
    },
    deleteFile: {
      type: "boolean",
      description: "Whether to delete the sentinel file after detecting it. Defaults to true.",
    },
    readContent: {
      type: "boolean",
      description: "Whether to read and return the sentinel file content upon wake-up. Defaults to true.",
    },
    pollIntervalSeconds: {
      type: "number",
      description: "Check interval in seconds for file sentinel (defaults to 5s, keeps CPU at 0%).",
    },
  },
  additionalProperties: false,
} as const

// Shape of the second argument to a V2 tool's execute(), per @opencode/plugin's
// ToolContext (session/message/agent ids, cancellation signal, progress reporter).
type V2ToolExecuteContext = {
  sessionID: string
  agent: string
  messageID: string
  id: string
  signal: AbortSignal
  progress: (update: Record<string, unknown>) => Promise<void>
}

type WaitArgs = Record<string, unknown>

export async function setup(ctx: Plugin.Context): Promise<Plugin.Cleanup | void> {
  // Plugin options from opencode.json(c) map onto the same WaitToolInput the V1
  // entry accepts programmatically. The onUserMessage registry and the session
  // client adapter are always host-owned and cannot be overridden.
  const waitOptions = (ctx.options ?? {}) as WaitToolInput
  // Synthetic user messages (e.g. other plugins calling ctx.session.synthetic) do not
  // run the prompt hook; watch the public event stream for them.
  const controller = new AbortController()
  void (async () => {
    try {
      for await (const event of ctx.event.subscribe({ types: ["session.synthetic"], signal: controller.signal })) {
        const sessionID = event.data.sessionID
        if (typeof sessionID !== "string" || sessionID.length === 0) continue
        notifySessionUserMessage(sessionID, {
          id: `synthetic-${event.id}`,
          created: event.created,
          synthetic: true,
        })
      }
    } catch {
      // Aborted or the event stream ended; nothing to clean up here.
    }
  })()

  // Real user prompts wake in-process at admission time, mirroring the V1 chat.message hook.
  await ctx.session.hook("prompt", (event) => {
    notifySessionUserMessage(event.sessionID, {
      id: event.messageID,
      created: Date.now(),
      synthetic: false,
    })
  })

  const listSessionMessages = {
    session: {
      messages: async (request: { path: { id: string } }) => {
        const messages = await ctx.session.context({ sessionID: request.path.id })
        return { data: messages }
      },
    },
  }

  const wait = createWaitTool({
    ...waitOptions,
    onUserMessage: subscribeSessionUserMessage,
    client: listSessionMessages,
  })

  await ctx.tool.transform((editor) => {
    editor.add({
      name: "wait",
      description: WAIT_TOOL_DESCRIPTION,
      input: waitInputJsonSchema,
      async execute(input: unknown, context: V2ToolExecuteContext) {
        const args = (input ?? {}) as WaitArgs
        // The V2 tool context has no directory; resolve the session's own location.
        let directory: string | undefined
        try {
          const session = await ctx.session.get({ sessionID: context.sessionID })
          const locationDirectory = (session as { location?: { directory?: unknown } }).location?.directory
          if (typeof locationDirectory === "string" && locationDirectory.length > 0) {
            directory = locationDirectory
          }
        } catch {
          directory = undefined
        }
        const directoryOrDefault = directory ?? ctx.location.directory

        const result = await wait.execute(args as Parameters<typeof wait.execute>[0], {
          sessionID: context.sessionID,
          messageID: context.messageID,
          agent: context.agent,
          directory: directoryOrDefault,
          worktree: directoryOrDefault,
          abort: context.signal,
          metadata: (update) => {
            const flat: Record<string, unknown> = { ...(update.metadata ?? {}) }
            if (update.title !== undefined) flat.title = update.title
            return context.progress(flat)
          },
          // Interactive permission asks are not wired through the V2 wait tool;
          // the wait tool never calls ask().
          ask: () => {
            throw new Error("ask is not available in the V2 wait tool")
          },
        })

        return { content: typeof result === "string" ? result : result.output }
      },
    })
  })

  return () => {
    controller.abort()
  }
}
