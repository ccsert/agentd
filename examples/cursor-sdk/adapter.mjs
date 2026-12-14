import { realpath } from "node:fs/promises"
import { PROTOCOL_VERSION, RequestError } from "@agentclientprotocol/sdk"

function textOnly(blocks) {
  if (!Array.isArray(blocks) || !blocks.length ||
      !blocks.every(b => b?.type === "text" && typeof b.text === "string")) {
    throw RequestError.invalidParams()
  }
  return blocks.map(b => b.text).join("\n")
}

// ACP reports session totals. Do not substitute run.wait().usage (one turn).
async function sessionUsage(agent) {
  try {
    const { usage: u } = await agent.getUsage()
    if (![u.totalTokens, u.inputTokens, u.outputTokens].every(Number.isSafeInteger)) return {}
    return { usage: {
      totalTokens: u.totalTokens, inputTokens: u.inputTokens, outputTokens: u.outputTokens,
      cachedReadTokens: u.cacheReadTokens, cachedWriteTokens: u.cacheWriteTokens,
      thoughtTokens: u.reasoningTokens,
    } }
  } catch {
    return {}
  }
}

// Keep provider errors, raw tool inputs and configuration off the wire.
async function sdkCall(operation) {
  try {
    return await operation()
  } catch {
    throw RequestError.internalError(undefined, "Cursor SDK operation failed")
  }
}

export class CursorAdapter {
  constructor(connection, Agent) {
    this.connection = connection
    this.Agent = Agent
  }

  initialize() {
    return {
      protocolVersion: PROTOCOL_VERSION,
      agentCapabilities: { sessionCapabilities: { resume: {} }, _meta: { supportsSteer: true } },
    }
  }

  newSession(params) { return this.open(params) }
  resumeSession(params) {
    if (!params.sessionId) throw RequestError.invalidParams()
    return this.open(params, params.sessionId)
  }

  async open({ cwd, mcpServers }, id) {
    if (this.opening || this.agent || this.closed || mcpServers?.length) throw RequestError.invalidRequest()
    this.opening = true
    try {
      return await sdkCall(async () => {
        const root = await realpath(cwd)
        if (root !== await realpath(process.cwd())) throw new Error()
        const options = {
          local: { cwd: root, settingSources: [] },
          tools: ["read", "ls", "glob", "grep"],
        }
        if (id) {
          let cursor
          let found = false
          // Agent.get is cloud-only. Restrict lookup to the local workspace.
          for (let i = 0; i < 100; i++) {
            const page = await this.Agent.list({ runtime: "local", cwd: root, cursor, limit: 100 })
            const info = page.items.find(item => item.agentId === id)
            if (info) {
              found = info.runtime === "local" && !!info.cwd && await realpath(info.cwd) === root
              break
            }
            if (!page.nextCursor || page.nextCursor === cursor) break
            cursor = page.nextCursor
          }
          if (!found) throw new Error()
        }
        const agent = id ? await this.Agent.resume(id, options) : await this.Agent.create(options)
        if (this.closed || !agent.agentId || (id && agent.agentId !== id)) {
          agent.close()
          throw new Error()
        }
        this.agent = agent
        return id ? {} : { sessionId: agent.agentId }
      })
    } finally {
      this.opening = false
    }
  }

  check(id) {
    if (this.closed || !this.agent || this.agent.agentId !== id) throw RequestError.invalidParams()
  }

  async prompt({ sessionId, prompt }) {
    this.check(sessionId)
    if (this.turn) throw RequestError.invalidRequest()
    const input = textOnly(prompt)
    const turn = this.turn = { cancelled: false }
    try {
      return await sdkCall(async () => {
        const run = turn.run = await this.agent.send(input)
        if (turn.cancelled) await run.cancel()
        const emit = update => this.connection.sessionUpdate({ sessionId, update })
        const message = text => emit({ sessionUpdate: "agent_message_chunk", content: { type: "text", text } })
        let received = false
        for await (const event of run.stream()) {
          if (turn.cancelled) continue
          if (event.type === "assistant") {
            for (const block of event.message.content) {
              if (block.type !== "text" || !block.text) continue
              received = true
              await message(block.text)
            }
          } else if (event.type === "tool_call") {
            const started = event.status === "running"
            await emit({
              sessionUpdate: started ? "tool_call" : "tool_call_update",
              toolCallId: event.call_id, title: event.name,
              status: started ? "in_progress" : event.status === "completed" ? "completed" : "failed",
            })
          }
        }
        const result = await run.wait()
        if (turn.cancelled || result.status === "cancelled") return { stopReason: "cancelled" }
        if (result.status !== "finished") throw new Error()
        if (!received && result.result) await message(result.result)
        return { stopReason: "end_turn", ...await sessionUsage(this.agent) }
      })
    } catch (error) {
      if (turn.cancelled) return { stopReason: "cancelled" }
      await this.turn.run?.cancel().catch(() => {})
      throw error
    } finally {
      this.turn = undefined
    }
  }

  async extMethod(method, { sessionId, prompt }) {
    if (method !== "_session/steering") throw RequestError.methodNotFound(method)
    this.check(sessionId)
    const run = this.turn?.run
    if (!run || this.turn.cancelled) return { outcome: "promptRequired" }
    if (!run.steer) throw RequestError.methodNotFound(method)
    const text = textOnly(prompt)
    return sdkCall(async () => {
      const result = await run.steer(text)
      if (result === "complete_delivered") return { outcome: "injected" }
      if (result?.outcome === "queued") await result.run?.cancel()
      return { outcome: "promptRequired" }
    })
  }

  async cancel({ sessionId }) {
    this.check(sessionId)
    const turn = this.turn
    if (!turn || turn.cancelled) return
    turn.cancelled = true
    if (turn.run) await sdkCall(() => turn.run.cancel())
  }

  async close() {
    if (this.closed) return
    this.closed = true
    if (this.turn) this.turn.cancelled = true
    try {
      await this.turn?.run?.cancel()
    } finally {
      this.agent?.close()
    }
  }
}
