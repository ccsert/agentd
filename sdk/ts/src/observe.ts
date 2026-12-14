import type { RuntimeCapabilities, UsageMetrics, RunState } from "./gen/agentd/v1/common_pb.js";
import { ControlEventKind as Control, SemanticEventKind as Semantic,
  type InteractionRequest, type RecordEnvelope } from "./gen/agentd/v1/record_pb.js";

export interface ToolActivity {
  callId: string;
  turnId: string;
  agentPath: readonly string[];
  nativeSessionId: string;
  name: string;
  status: "running" | "succeeded" | "failed" | "cancelled";
  argumentsJson?: string;
  resultJson?: string;
}

export interface RunView {
  lastSeq: bigint;
  /** A missing sequence means the history may not be complete. */
  hasGap: boolean;
  terminal?: RunState;
  capabilities?: RuntimeCapabilities;
  context?: { providerId: string; modelId: string; used?: bigint; window?: bigint };
  pending: InteractionRequest[];
  tools: ToolActivity[];
  children: { agentPath: readonly string[]; callId: string; childSessionId: string; status?: string; parentSessionId?: string }[];
}

function contextOf(previous: RunView["context"], usage: UsageMetrics): RunView["context"] {
  const modelId = usage.modelId || previous?.modelId || "";
  const providerId = usage.providerId || previous?.providerId || "";
  if ((previous?.modelId && previous.modelId !== modelId) ||
      (previous?.providerId && previous.providerId !== providerId)) previous = undefined;
  return { modelId, providerId, used: usage.contextUsedTokens || previous?.used,
    window: usage.contextWindowTokens || previous?.window };
}

/** Fold one ordered, persisted stream including any reconnect overlap.
 * Tool success refers to the outer call only. Never infer nested MCP calls from text.
 */
export function observeRun(records: Iterable<RecordEnvelope>): RunView {
  const view: RunView = { lastSeq: 0n, hasGap: false, pending: [], tools: [], children: [] };
  const pending = new Map<string, InteractionRequest>();
  const resolved = new Set<string>();
  const tools = new Map<string, ToolActivity>();
  const children = new Map<string, RunView["children"][number]>();
  let stream: string | undefined;
  let turn = "";
  for (const r of records) {
    const id = JSON.stringify([r.runId, r.streamId]);
    stream ??= id;
    if (stream !== id) throw new Error("observeRun requires one run and stream");
    if (r.seq <= view.lastSeq || view.terminal !== undefined) continue;
    if (r.seq !== view.lastSeq + 1n) view.hasGap = true;
    view.lastSeq = r.seq;
    const root = r.agentPath.length === 0;
    if (r.payload.case === "controlEvent") {
      const e = r.payload.value;
      const request = e.interaction;
      if (request?.requestId) {
        if (e.kind === Control.INTERACTION_RESOLVED) {
          resolved.add(request.requestId);
          pending.delete(request.requestId);
        } else if (e.kind === Control.INTERACTION_REQUESTED && !resolved.has(request.requestId)) {
          pending.set(request.requestId, request);
        }
      }
      if (!root) continue;
      if (e.kind === Control.TURN_STARTED) turn = r.turnId || String(r.seq);
      if (e.kind === Control.SESSION_OPENED || e.kind === Control.CAPABILITIES_UPDATED) view.capabilities = e.capabilities;
      if (e.usage) view.context = contextOf(view.context, e.usage);
      if (e.kind === Control.RUN_TERMINAL) {
        view.terminal = e.runState;
        pending.clear();
      }
      continue;
    }
    if (r.payload.case !== "semanticEvent") continue;
    const e = r.payload.value;
    if (e.kind === Semantic.SUBAGENT_LINKED) {
      // A status may arrive before the spawning tool is known. Native child
      // identity remains stable when its path gains a tool ID.
      const key = e.childSessionId ? JSON.stringify([e.childSessionId])
        : JSON.stringify([r.nativeSessionId, r.agentPath, r.turnId || turn, e.toolCallId]);
      const prior = children.get(key);
      children.set(key, { agentPath: r.agentPath.slice(), callId: e.toolCallId || prior?.callId || "",
        childSessionId: e.childSessionId, status: e.attributes.status || prior?.status,
        parentSessionId: e.attributes.parent_session_id || prior?.parentSessionId });
      continue;
    }
    if (!e.toolCallId || (e.kind !== Semantic.TOOL_CALL_STARTED &&
        e.kind !== Semantic.TOOL_CALL_DELTA && e.kind !== Semantic.TOOL_CALL_COMPLETED)) continue;
    const turnId = r.turnId || turn;
    const key = JSON.stringify([r.nativeSessionId, r.agentPath, turnId, e.toolCallId]);
    const call: ToolActivity = tools.get(key) ?? { callId: e.toolCallId, turnId, nativeSessionId: r.nativeSessionId,
      agentPath: r.agentPath.slice(), name: "", status: "running" };
    if (call.status !== "running") continue;
    if (e.toolName) call.name = e.toolName;
    if (e.argumentsJson) call.argumentsJson = e.argumentsJson;
    if (e.resultJson) call.resultJson = e.resultJson;
    if (e.kind === Semantic.TOOL_CALL_COMPLETED) {
      call.status = e.attributes.status === "cancelled" ? "cancelled" : e.isError ? "failed" : "succeeded";
    }
    tools.set(key, call);
  }
  view.pending = [...pending.values()];
  view.tools = [...tools.values()];
  view.children = [...children.values()];
  return view;
}
