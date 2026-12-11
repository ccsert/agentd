import { createHash } from "node:crypto"
import { readFileSync } from "node:fs"
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent"
import { Type } from "typebox"

type Server = { locked: boolean; allowed?: string[] }
type Policy = {
  approval: "" | "auto" | "ask" | "auto_safe" | "unattended"
  questions: "" | "host" | "unattended"
  token: string
  servers: Record<string, Server>
}

const statusKey = "agentd-pi-managed-v1"
const questionTool = "agentd_ask_user"

// Pi limits provider-facing names to 64 characters and hashes collisions.
function matchesTool(name: string, server: string, raw: string): boolean {
  const plain = `mcp__${server}__${raw}`.replace(/[^A-Za-z0-9_]/g, "_")
  const hash = createHash("sha256").update(`${server}\0${raw}`).digest("hex").slice(0, 8)
  return (plain.length <= 64 && name === plain) || name === `${plain.slice(0, 55)}_${hash}`
}

export default function managed(pi: ExtensionAPI) {
  const policy: Policy = JSON.parse(readFileSync(new URL("./policy.json", import.meta.url), "utf8"))
  const servers = new Map(Object.entries(policy.servers))
  pi.on("session_start", (_event, ctx) => {
    if (ctx.mode !== "rpc") throw new Error("The agentd Pi policy requires RPC mode")
    if (servers.size > 0 && !pi.getCommands().some(({ name, sourceInfo }) => name === "mcp" && sourceInfo?.path === "builtin:mcp")) {
      throw new Error("The agentd Pi policy requires the built-in MCP extension")
    }
    ctx.ui.setStatus(statusKey, policy.token)
  })

  if (policy.questions === "host") {
    pi.registerTool({
      name: questionTool,
      label: "Ask the user",
      description: "Ask the user one question through the host. Supply choices for a single-selection question.",
      exposure: "model-only",
      parameters: Type.Object({
        question: Type.String(),
        options: Type.Optional(Type.Array(Type.String())),
      }, { additionalProperties: false }),
      async execute(_id, params, signal, _onUpdate, ctx) {
        const answer = params.options?.length
          ? await ctx.ui.select(params.question, params.options, { signal })
          : await ctx.ui.input(params.question, undefined, { signal })
        return {
          content: [{ type: "text", text: answer ?? "The question was declined." }],
          details: { answered: answer !== undefined },
        }
      },
    })
  }

  pi.on("tool_call", async (event, ctx) => {
    const { toolName, toolCallId, parentToolCallId } = event
    if (toolName === questionTool && policy.questions === "host" && !parentToolCallId) return

    const deny = (reason: string) => {
      ctx.ui.notify(JSON.stringify({ policy: policy.token, toolCallId, reason }), "warning")
      return { block: true, reason }
    }
    const tool = pi.getAllTools().find(({ name }) => name === toolName)
    const namespace = tool?.namespace?.name
    const serverKey = namespace?.startsWith("mcp__") ? namespace.slice(5) : undefined
    const server = serverKey === undefined ? undefined : servers.get(serverKey)
    const aliases = tool?.namespace?.aliases
    const rawServer = aliases?.length === 1 ? aliases[0] : undefined
    const bound = tool?.sourceInfo.path === "builtin:mcp" && rawServer !== undefined &&
      rawServer.replace(/-/g, "_") === serverKey && toolName.startsWith("mcp__")
    // A normalized name alone cannot prove which raw tool won a collision.
    // The pinned MCP extension only exposes exact configured raw names on a hidden server.
    const allowed = bound && (!server?.allowed?.length ||
      ((tool?.exposure === "direct" || tool?.exposure === "deferred") &&
        server.allowed.some((raw) => matchesTool(toolName, rawServer, raw))))
    if (server?.allowed?.length && !allowed) return deny("MCP tool is outside the server's allowed tools")

    if (policy.approval === "unattended") return deny("Pi tool call denied in unattended mode")
    if (policy.approval === "" || policy.approval === "auto") return
    if (policy.approval === "auto_safe" && server?.locked && allowed && toolCallId) return
    if (policy.questions !== "host" || !toolCallId) return deny("Pi tool call requires host approval")

    const parent = parentToolCallId ? ` (parent ${parentToolCallId})` : ""
    const args = JSON.stringify(event.input).slice(0, 2000)
    const approved = await ctx.ui.confirm(`Allow ${toolName}?`, `Call ${toolCallId}${parent}\n${args}`, { signal: ctx.signal })
    return approved ? undefined : { block: true, reason: "Host did not approve the Pi tool call" }
  })
}
