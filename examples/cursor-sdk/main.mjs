#!/usr/bin/env node
import { Readable, Writable } from "node:stream"
import { AgentSideConnection, ndJsonStream } from "@agentclientprotocol/sdk"
import { CursorAdapter } from "./adapter.mjs"

async function main() {
  const { Agent } = await import("@cursor/sdk")
  if (typeof Agent?.create !== "function" || typeof Agent?.resume !== "function") throw new Error()
  if (process.argv[2] === "--version") {
    console.log("agentd-cursor-sdk 0.1.0")
    return
  }
  let adapter
  const stream = ndJsonStream(Writable.toWeb(process.stdout), Readable.toWeb(process.stdin))
  const conn = new AgentSideConnection(c => (adapter = new CursorAdapter(c, Agent)), stream)
  try {
    await conn.closed
  } finally {
    await adapter.close()
  }
}

main().catch(() => {
  console.error("Cursor SDK adapter failed. Check the host SDK installation and configuration.")
  process.exitCode = 1
})
