// Loaded only into the selected DSH process through its Cordis profile.
// Standard ACP output is still authoritative. This private notification carries
// visible text only, never reasoning, tool payloads or a request to run a model.
export const name = "agentd-assistant-preview"

export function apply(ctx) {
  ctx.on("agent/assistant-stream", ({agent, frame}) => {
    let text
    if (frame.type === "chunk" && frame.chunk.type === "text-delta") {
      text = frame.chunk.text
      if (!text) return
    } else if (frame.type !== "start" && !(frame.type === "end" &&
      (frame.outcome.kind === "abandoned" || frame.outcome.eventType !== "assistant/message"))) {
      return
    }
    const params = {sessionId: agent.session.id, attempt: frame.attemptId, type: frame.type, text}
    process.stdout.write(JSON.stringify({jsonrpc: "2.0", method: "_agentd/assistant_preview", params}) + "\n")
  })
}
