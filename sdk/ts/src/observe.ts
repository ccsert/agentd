import { timestampMs } from "@bufbuild/protobuf/wkt";
import { sessionTreeOf, type ChildLink, type SessionTree } from "./session-tree.js";
import type { RunPhase } from "./diagnostics.js";
import { RunState, type FailureDetail, type RuntimeCapabilities, type UsageMetrics } from "./gen/agentd/v1/common_pb.js";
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
  children: ChildLink[];
}

export interface TurnActivity {
  turnId: string;
  agentPath: readonly string[];
  nativeSessionId: string;
  startedSeq?: bigint;
  endedSeq?: bigint;
  /** Opaque native anchor supplied by the runtime at root turn completion. */
  forkAnchor?: string;
  tools: ToolActivity[];
}

export interface ObservedRun extends RunView {
  turns: TurnActivity[];
  sessionTree: SessionTree;
  capabilityHistory: { seq: bigint; capabilities: RuntimeCapabilities }[];
  /** Inclusive missing ranges. Re-fold the ordered stream after backfill. */
  gaps: { fromSeq: bigint; toSeq: bigint }[];
  phase: RunPhase;
  lastProgressAtMs?: number;
  failure?: FailureDetail;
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
export function observeRun(records: Iterable<RecordEnvelope>): ObservedRun {
  const view: RunView = { lastSeq: 0n, hasGap: false, pending: [], tools: [], children: [] };
  const pending = new Map<string, InteractionRequest>();
  const resolved = new Set<string>();
  const tools = new Map<string, ToolActivity>();
  const children = new Map<string, ChildLink>();
  let stream: string | undefined;
  const turns = new Map<string, TurnActivity>();
  const currentTurns = new Map<string, TurnActivity>();
  const capabilityHistory: ObservedRun["capabilityHistory"] = [];
  const gaps: ObservedRun["gaps"] = [];
  let rootId = "";
  let phase: RunPhase = "unknown";
  let lastProgressAtMs: number | undefined;
  let failure: FailureDetail | undefined;

  // Native turn IDs are local to a session. A child without its own turn
  // boundary (e.g. an attributed tool invocation) shares the root turn.
  function turnOf(r: RecordEnvelope, event: "start" | "end" | "tool"): TurnActivity {
    const scope = r.agentPath.length ? JSON.stringify([r.nativeSessionId, r.agentPath]) : "";
    const current = currentTurns.get(scope);
    if (event !== "start" && current && (!r.turnId || current.turnId === r.turnId)) return current;
    const rootTurn = currentTurns.get("");
    if (event === "tool" && scope && !current && rootTurn && (!r.turnId || r.turnId === rootTurn.turnId)) return rootTurn;
    const turnId = r.turnId || (event === "start" ? String(r.seq) : "");
    const key = JSON.stringify([scope, turnId]);
    let turn = turns.get(key);
    if (!turn) {
      turn = { turnId, agentPath: r.agentPath.slice(), nativeSessionId: r.nativeSessionId, tools: [] };
      turns.set(key, turn);
    }
    if (event === "start" || !current) currentTurns.set(scope, turn);
    return turn;
  }

  for (const r of records) {
    const id = JSON.stringify([r.runId, r.streamId]);
    stream ??= id;
    if (stream !== id) throw new Error("observeRun requires one run and stream");
    if (r.seq <= view.lastSeq || view.terminal !== undefined) continue;
    if (r.seq !== view.lastSeq + 1n) {
      view.hasGap = true;
      gaps.push({ fromSeq: view.lastSeq + 1n, toSeq: r.seq - 1n });
    }
    view.lastSeq = r.seq;
    const root = r.agentPath.length === 0;
    if (root && r.nativeSessionId) rootId = r.nativeSessionId;
    const atMs = r.observedAt ? timestampMs(r.observedAt) : undefined;
    if (r.payload.case === "controlEvent") {
      const e = r.payload.value;
      const request = e.interaction;
      if (request?.requestId) {
        if (e.kind === Control.INTERACTION_RESOLVED) {
          resolved.add(request.requestId);
          if (pending.delete(request.requestId)) lastProgressAtMs = atMs;
        } else if (e.kind === Control.INTERACTION_REQUESTED && !resolved.has(request.requestId)) {
          pending.set(request.requestId, request);
        }
      }
      if (e.kind === Control.TURN_STARTED) {
        turnOf(r, "start").startedSeq ??= r.seq;
        if (root) phase = "active";
        lastProgressAtMs = atMs;
      } else if (e.kind === Control.TURN_ENDED) {
        const turn = turnOf(r, "end");
        turn.endedSeq = r.seq;
        if (root && e.forkAnchor) turn.forkAnchor = e.forkAnchor;
        if (root && currentTurns.get("") === turn && phase !== "draining") phase = "idle";
        lastProgressAtMs = atMs;
      }
      if (!root) continue;
      if (e.kind === Control.SESSION_OPENED && phase === "unknown") phase = "idle";
      if (e.kind === Control.SESSION_CLOSED || e.kind === Control.RUNTIME_ENDED) phase = "draining";
      if ((e.kind === Control.SESSION_OPENED || e.kind === Control.CAPABILITIES_UPDATED) && e.capabilities) {
        view.capabilities = e.capabilities;
        capabilityHistory.push({ seq: r.seq, capabilities: e.capabilities });
      }
      if (e.usage) view.context = contextOf(view.context, e.usage);
      if (e.kind === Control.RUN_TERMINAL) {
        phase = "terminal";
        view.terminal = e.runState;
        if (e.runState !== RunState.SUCCEEDED) failure = e.failure;
        pending.clear();
      }
      continue;
    }
    if (r.payload.case !== "semanticEvent") continue;
    const e = r.payload.value;
    if (e.kind !== Semantic.UNSPECIFIED && e.kind !== Semantic.USER_INPUT) lastProgressAtMs = atMs;
    if (e.kind === Semantic.SUBAGENT_LINKED) {
      // A status may arrive before the spawning tool is known. Native child
      // identity remains stable when its path gains a tool ID.
      const key = e.childSessionId ? JSON.stringify([e.childSessionId])
        : JSON.stringify([r.nativeSessionId, r.agentPath, r.turnId || currentTurns.get("")?.turnId, e.toolCallId]);
      const prior = children.get(key);
      children.set(key, { agentPath: r.agentPath.slice(), callId: e.toolCallId || r.spanId || prior?.callId || "",
        childSessionId: e.childSessionId, status: e.attributes.status || prior?.status,
        parentSessionId: e.attributes.parent_session_id || e.attributes.parent_thread_id || prior?.parentSessionId });
      continue;
    }
    if (!e.toolCallId || (e.kind !== Semantic.TOOL_CALL_STARTED &&
        e.kind !== Semantic.TOOL_CALL_DELTA && e.kind !== Semantic.TOOL_CALL_COMPLETED)) continue;
    const turn = turnOf(r, "tool");
    const turnId = turn.turnId;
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
    if (!tools.has(key)) turn.tools.push(call);
    tools.set(key, call);
  }
  view.pending = [...pending.values()];
  view.tools = [...tools.values()];
  view.children = [...children.values()];
  return { ...view, turns: [...turns.values()], sessionTree: sessionTreeOf(rootId, view.children),
    capabilityHistory, gaps, phase: pending.size ? "waiting" : phase, lastProgressAtMs, failure };
}
