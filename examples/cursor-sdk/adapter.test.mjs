import assert from "node:assert/strict"
import test from "node:test"
import { AgentSideConnection, ClientSideConnection, PROTOCOL_VERSION } from "@agentclientprotocol/sdk"
import { CursorAdapter } from "./adapter.mjs"

const cwd = process.cwd()
const request = { cwd, mcpServers: [] }
const input = { sessionId: "session-a", prompt: [{ type: "text", text: "hello" }] }

function fixture() {
  const updates = []
  const run = {
    async *stream() {
      yield { type: "tool_call", call_id: "tool", name: "read", status: "running", args: "private" }
      yield { type: "tool_call", call_id: "tool", name: "read", status: "completed", result: "private" }
      yield { type: "assistant", message: { content: [{ type: "text", text: "world" }] } }
    },
    async wait() { return { status: "finished", result: "world" } },
    async cancel() { this.cancelled = true },
  }
  const agent = {
    agentId: input.sessionId,
    async send(text) { assert.equal(text, "hello"); return run },
    async getUsage() { return { usage: { inputTokens: 10, outputTokens: 3, totalTokens: 13 } } },
    close() { this.closed = true },
  }
  const Agent = {
    async create(options) { this.options = options; return agent },
    async list({ cursor }) {
      return cursor ? { items: [{ runtime: "local", cwd, agentId: agent.agentId }] } : { items: [], nextCursor: "p2" }
    },
    async resume(id, options) { this.options = options; return agent },
  }
  const adapter = new CursorAdapter({ sessionUpdate: data => updates.push(data.update) }, Agent)
  return { Agent, agent, run, adapter, updates }
}

test("official ACP client negotiates and streams one copy of text, tool events and session usage", async () => {
  const { Agent, updates } = fixture()
  const up = new TransformStream(), down = new TransformStream()
  let bridge
  const connection = new AgentSideConnection(c => bridge = new CursorAdapter(c, Agent),
    { readable: up.readable, writable: down.writable })
  const client = new ClientSideConnection(() => ({ sessionUpdate: p => updates.push(p.update) }),
    { readable: down.readable, writable: up.writable })
  const hello = await client.initialize({ protocolVersion: PROTOCOL_VERSION, clientCapabilities: {} })
  assert.ok(hello.agentCapabilities.sessionCapabilities.resume)
  assert.equal((await client.newSession(request)).sessionId, input.sessionId)
  assert.deepEqual(Agent.options.tools, ["read", "ls", "glob", "grep"])
  assert.deepEqual(Agent.options.local.settingSources, [])
  const response = await client.prompt(input)
  assert.equal(response.stopReason, "end_turn")
  assert.equal(response.usage.totalTokens, 13)
  assert.deepEqual(updates.map(u => u.sessionUpdate), ["tool_call", "tool_call_update", "agent_message_chunk"])
  assert.ok(!JSON.stringify(updates).includes("private"))
  assert.equal(updates[2].content.text, "world")
  assert.equal((await client.extMethod("_session/steering", input)).outcome, "promptRequired")
  await bridge.close()
  await up.writable.getWriter().close()
  await connection.closed
})

test("resume only from the workspace, reapply read-only tools, reject unsupported options", async () => {
  const { adapter, Agent, agent } = fixture()
  await assert.rejects(adapter.newSession({ cwd, mcpServers: [{}] }))
  await assert.rejects(adapter.resumeSession({ ...request, sessionId: "other" }))
  await adapter.resumeSession({ ...request, sessionId: input.sessionId })
  assert.deepEqual(Agent.options.tools, ["read", "ls", "glob", "grep"])
  await assert.rejects(adapter.newSession(request))
  await assert.rejects(adapter.prompt({ ...input, prompt: [{ type: "image" }] }))
  await assert.rejects(adapter.prompt({ ...input, sessionId: "other" }))
  await adapter.close()
  assert.ok(agent.closed)
})

test("steer must be acknowledged and cancellations must stop the run", async () => {
  const { adapter, run } = fixture()
  const started = Promise.withResolvers(), done = Promise.withResolvers()
  run.stream = async function* () { started.resolve(); await done.promise }
  run.cancel = async () => done.resolve()
  await adapter.newSession(request)
  const pending = adapter.prompt(input)
  await started.promise
  await assert.rejects(adapter.prompt(input))
  await assert.rejects(adapter.extMethod("_session/steering", input))
  run.steer = async () => "complete_delivered"
  assert.equal((await adapter.extMethod("_session/steering", input)).outcome, "injected")
  run.steer = async () => "revert_to_followup"
  assert.equal((await adapter.extMethod("_session/steering", input)).outcome, "promptRequired")
  await adapter.cancel(input)
  assert.equal((await pending).stopReason, "cancelled")
  await adapter.close()
})

test("cancel while send is pending, redact errors, preserve unknown usage", async () => {
  const { adapter, agent, run } = fixture()
  await adapter.newSession(request)
  const pending = adapter.prompt(input)
  await adapter.cancel(input)
  assert.equal((await pending).stopReason, "cancelled")
  assert.equal(run.cancelled, true)
  agent.getUsage = async () => { throw new Error("private") }
  assert.equal((await adapter.prompt(input)).usage, undefined)
  agent.send = async () => { throw new Error("private") }
  await assert.rejects(adapter.prompt(input), err => !String(err).includes("private"))
  await adapter.close()
})
