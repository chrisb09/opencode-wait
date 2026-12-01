import test from "node:test"
import assert from "node:assert/strict"
import fs from "node:fs/promises"
import path from "node:path"
import os from "node:os"

import WaitPluginEntry from "../dist/index.js"
import { setup } from "../dist/v2.js"

function makeEventQueue() {
  const pending = []
  const waiting = []
  let closed = false
  return {
    push(event) {
      if (waiting.length) waiting.shift()({ value: event, done: false })
      else pending.push(event)
    },
    close() {
      closed = true
      for (const resolve of waiting.splice(0)) resolve({ value: undefined, done: true })
    },
    iterable: {
      [Symbol.asyncIterator]() {
        return {
          next() {
            if (pending.length) return Promise.resolve({ value: pending.shift(), done: false })
            if (closed) return Promise.resolve({ value: undefined, done: true })
            return new Promise((resolve) => waiting.push(resolve))
          },
        }
      },
    },
  }
}

function createMockCtx(overrides = {}) {
  const eventQueue = makeEventQueue()
  const addedTools = []
  const promptHooks = []
  const progressUpdates = []
  const directory = overrides.sessionDirectory ?? "/tmp/project"
  const messages = overrides.messages ?? [
    { id: "m1", type: "user", time: { created: 1_700_000_000_000 }, text: "start the job" },
  ]

  const ctx = {
    location: { directory },
    options: overrides.options ?? {},
    event: {
      subscribe({ types, signal }) {
        assert.deepEqual(types, ["session.synthetic"])
        ctx.subscriptionSignal = signal
        return eventQueue.iterable
      },
    },
    session: {
      async hook(name, callback) {
        assert.equal(name, "prompt")
        promptHooks.push(callback)
        return { dispose: async () => {} }
      },
      async get({ sessionID }) {
        if (sessionID === "missing-session") throw new Error("session not found")
        return { id: sessionID, location: { directory } }
      },
      async context({ sessionID }) {
        if (sessionID === "missing-session") throw new Error("session not found")
        return messages
      },
    },
    tool: {
      async transform(callback) {
        callback({
          add(tool) {
            addedTools.push(tool)
          },
        })
        return { dispose: async () => {} }
      },
    },
  }
  return { ctx, eventQueue, addedTools, promptHooks, progressUpdates }
}

function createV2ToolContext(overrides = {}) {
  const controller = new AbortController()
  return {
    controller,
    context: {
      sessionID: "sess-v2-test",
      agent: "build",
      messageID: "m1",
      id: "call_1",
      signal: controller.signal,
      progress: async (update) => {
        overrides.onProgress?.(update)
      },
      ...overrides.context,
    },
  }
}

test("v2 setup registers the wait tool and returns a cleanup function", async () => {
  const { ctx, addedTools, promptHooks } = createMockCtx()

  const cleanup = await setup(ctx)

  assert.equal(typeof cleanup, "function")
  assert.equal(addedTools.length, 1)
  const tool = addedTools[0]
  assert.equal(tool.name, "wait")
  assert.match(tool.description, /unattended\/background waits/)
  assert.equal(tool.input.type, "object")
  assert.equal(tool.input.additionalProperties, false)
  assert.deepEqual(Object.keys(tool.input.properties).sort(), [
    "deleteFile",
    "file",
    "pollIntervalSeconds",
    "port",
    "readContent",
    "reason",
    "seconds",
    "until",
  ])
  assert.equal(typeof tool.execute, "function")
  // The prompt hook is registered for in-process wake-ups.
  assert.equal(promptHooks.length, 1)
})

test("v2 default export is the dual V1+V2 definition", async () => {
  assert.equal(typeof WaitPluginEntry, "object")
  assert.equal(WaitPluginEntry.id, "wait")
  assert.equal(WaitPluginEntry.setup, setup)
  assert.equal(typeof WaitPluginEntry.server, "function")
})

test("v2 wait execute returns content for a timed wait and reports flattened progress", async () => {
  const { ctx, addedTools, progressUpdates } = createMockCtx({
    options: {
      now: (() => {
        let tick = 0
        return () => 1_700_000_000_000 + tick++ * 30_000
      })(),
    },
  })
  await setup(ctx)
  const tool = addedTools[0]

  const { context } = createV2ToolContext({
    onProgress(update) {
      progressUpdates.push(update)
    },
  })

  const result = await tool.execute({ seconds: 30 }, context)

  assert.deepEqual(Object.keys(result), ["content"])
  assert.match(result.content, /^started: /)
  assert.match(result.content, /waited: 30s/)
  const last = progressUpdates[progressUpdates.length - 1]
  assert.match(last.title, /Waiting: /)
  assert.equal(last.status, "waiting")
  assert.equal(last.kind, "wait")
})

test("v2 prompt hook wakes a waiting session in-process", async () => {
  const { ctx, addedTools, promptHooks } = createMockCtx({
    options: { pollIntervalMs: 1 },
  })
  await setup(ctx)
  const tool = addedTools[0]

  const { context } = createV2ToolContext()
  const waitPromise = tool.execute({ until: "new_user_message" }, context)

  await new Promise((r) => setTimeout(r, 20))
  promptHooks[0]({ sessionID: "sess-v2-test", messageID: "m2", prompt: { text: "resume" }, delivery: "steer" })

  const result = await waitPromise
  assert.match(result.content, /ended: event/)
  assert.match(result.content, /message: m2/)
  assert.match(result.content, /reason: new user message/)
})

test("v2 synthetic session event wakes the wait with a synthetic reason", async () => {
  const { ctx, addedTools, eventQueue } = createMockCtx({
    options: { pollIntervalMs: 1 },
  })
  await setup(ctx)
  const tool = addedTools[0]

  const { context } = createV2ToolContext()
  const waitPromise = tool.execute({ until: "new_user_message" }, context)

  await new Promise((r) => setTimeout(r, 20))
  eventQueue.push({
    id: "evt-1",
    created: Date.now(),
    data: { sessionID: "sess-v2-test", text: "job finished" },
  })

  const result = await waitPromise
  assert.match(result.content, /ended: event/)
  assert.match(result.content, /reason: new user message \(synthetic\)/)
})

test("v2 wait resolves the sentinel file against the session directory", async () => {
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "opencode-wait-v2-"))
  const sentinelFile = path.join(tmpDir, "job.done")

  const { ctx, addedTools } = createMockCtx({
    options: { filePollIntervalMs: 20 },
    sessionDirectory: tmpDir,
  })
  await setup(ctx)
  const tool = addedTools[0]

  const { context } = createV2ToolContext()
  const waitPromise = tool.execute({ seconds: 3600, file: "job.done", reason: "batch" }, context)

  await new Promise((r) => setTimeout(r, 30))
  await fs.writeFile(sentinelFile, "0\n")

  const result = await waitPromise
  assert.match(result.content, /ended: file_ready/)
  assert.match(result.content, /content: 0/)
  await assert.rejects(fs.stat(sentinelFile), { code: "ENOENT" })
  await fs.rm(tmpDir, { recursive: true, force: true }).catch(() => {})
})

test("v2 wait rejects with AbortError when the context signal aborts", async () => {
  const { ctx, addedTools } = createMockCtx()
  await setup(ctx)
  const tool = addedTools[0]

  const { controller, context } = createV2ToolContext()
  const waitPromise = tool.execute({ seconds: 60, reason: "cancelled" }, context)

  setTimeout(() => controller.abort(), 20)

  await assert.rejects(waitPromise, (err) => err.name === "AbortError")
})

test("v2 cleanup aborts the synthetic event subscription", async () => {
  const { ctx, eventQueue, subscriptionSignalRef } = createMockCtx()
  const cleanup = await setup(ctx)

  assert.equal(ctx.subscriptionSignal.aborted, false)
  cleanup()
  assert.equal(ctx.subscriptionSignal.aborted, true)
  eventQueue.close()
})

test("v2 wait falls back to the plugin location directory when the session cannot be read", async () => {
  const { ctx, addedTools } = createMockCtx()
  await setup(ctx)
  const tool = addedTools[0]

  const { context } = createV2ToolContext({ context: { sessionID: "missing-session" } })
  const result = await tool.execute({ seconds: 1, port: "off" }, context)

  assert.match(result.content, /^started: /)
})
