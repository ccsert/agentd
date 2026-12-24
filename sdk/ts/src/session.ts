import type { MessageInitShape } from "@bufbuild/protobuf";
import type { CallOptions } from "@connectrpc/connect";
import type { AgentdDaemonClient } from "./client.js";
import {
  CleanupState,
  ModelWireAPI,
  RunState,
  SandboxLifecycleMode,
  WorkspaceMode,
  type FailureDetail,
  type McpServerSpecSchema,
  type RunSpecSchema,
  type SkillSpecSchema,
  type UsageMetrics,
} from "./gen/agentd/v1/common_pb.js";
import { ControlEventKind, SemanticEventKind } from "./gen/agentd/v1/record_pb.js";
import type { ResumableEventOptions } from "./stream.js";

/**
 * Per-Run model gateway configuration. Omit `wireApi` (or leave UNSPECIFIED)
 * to let claude, codex, opencode (ACP), and pi automatically adapt to a single
 * unified gateway root URL.
 */
export interface GatewayConfig {
  baseUrl: string;
  apiKey?: string;
  providerId?: string;
  wireApi?: ModelWireAPI;
  headers?: Record<string, string>;
}

export interface SandboxMountConfig {
  hostPath: string;
  containerPath: string;
  readOnly?: boolean;
}

export interface SandboxConfig {
  image?: string;
  runtime?: string;
  network?: string;
  workdir?: string;
  scopeId?: string;
  lifecycle?: SandboxLifecycleMode;
  idleTtlSeconds?: number;
  extraMounts?: SandboxMountConfig[];
  memoryMb?: number | bigint;
  cpus?: number;
  pidsLimit?: number;
  readOnlyRootfs?: boolean;
  forceNewContainer?: boolean;
}

export interface SessionOptions {
  runtime: string;
  model?: string;
  reasoningEffort?: string;
  systemInstructions?: string;
  approvalMode?: string;
  userQuestionsMode?: string;
  workdir?: string;
  gateway?: GatewayConfig;
  sandbox?: SandboxConfig;
  skills?: MessageInitShape<typeof SkillSpecSchema>[];
  mcpServers?: MessageInitShape<typeof McpServerSpecSchema>[];
  runCredentials?: Record<string, string>;
  sessionId?: string;
  nativeSessionHandle?: string;
}

export interface TurnCallOptions extends CallOptions {
  onDelta?: (text: string) => void;
  streamOptions?: ResumableEventOptions;
}

export interface TurnResult {
  runId: string;
  sessionId: string;
  streamId: string;
  nativeSessionHandle: string;
  text: string;
  state: RunState;
  cleanupState: CleanupState;
  failure?: FailureDetail;
  usage?: UsageMetrics;
}

export interface AgentSession {
  readonly sessionId: string;
  readonly nativeSessionHandle: string;
  send(prompt: string, callOptions?: TurnCallOptions): Promise<TurnResult>;
}

function randomId(): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  return `agentd-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

function buildRunSpec(options: SessionOptions, prompt: string): MessageInitShape<typeof RunSpecSchema> {
  const runtimeId = options.runtime.trim();
  if (!runtimeId) {
    throw new Error("runtime is required");
  }
  const spec: MessageInitShape<typeof RunSpecSchema> = {
    runId: randomId(),
    sessionId: options.sessionId?.trim() || randomId(),
    inputId: randomId(),
    runtimeId,
    model: options.model?.trim() ?? "",
    reasoningEffort: options.reasoningEffort?.trim() ?? "",
    systemInstructions: options.systemInstructions ?? "",
    approvalMode: options.approvalMode?.trim() || "auto",
    userQuestionsMode: options.userQuestionsMode?.trim() || "unattended",
    prompt,
    nativeSessionHandle: options.nativeSessionHandle?.trim() ?? "",
    closeAfterTurn: true,
    skills: options.skills ?? [],
    mcpServers: options.mcpServers ?? [],
    runCredentials: options.runCredentials ?? {},
  };

  if (options.gateway?.baseUrl?.trim()) {
    spec.modelProvider = {
      providerId: options.gateway.providerId?.trim() || "gateway",
      baseUrl: options.gateway.baseUrl.trim(),
      apiKey: options.gateway.apiKey ?? "",
      wireApi: options.gateway.wireApi ?? ModelWireAPI.MODEL_WIRE_API_UNSPECIFIED,
      headers: options.gateway.headers ?? {},
    };
  }

  if (options.sandbox) {
    const sb = options.sandbox;
    const hasLimits =
      sb.memoryMb !== undefined ||
      sb.cpus !== undefined ||
      sb.pidsLimit !== undefined ||
      sb.readOnlyRootfs !== undefined;
    spec.workspace = {
      mode: WorkspaceMode.DOCKER,
      localPath: options.workdir?.trim() ?? "",
      containerImage: sb.image?.trim() ?? "",
      networkMode: sb.network?.trim() ?? "",
      containerWorkdir: sb.workdir?.trim() ?? "",
      sandbox: {
        containerRuntime: sb.runtime?.trim() ?? "",
        lifecycleMode: sb.lifecycle ?? SandboxLifecycleMode.UNSPECIFIED,
        idleTtlSeconds: sb.idleTtlSeconds ?? 0,
        sandboxScopeId: sb.scopeId?.trim() ?? "",
        forceNewContainer: sb.forceNewContainer ?? false,
        limits: hasLimits
          ? {
              memoryMb: sb.memoryMb !== undefined ? BigInt(sb.memoryMb) : 0n,
              cpus: sb.cpus ?? 0,
              pidsLimit: sb.pidsLimit ?? 0,
              readOnlyRootfs: sb.readOnlyRootfs ?? true,
            }
          : undefined,
        extraMounts: (sb.extraMounts ?? []).map((m) => ({
          hostPath: m.hostPath,
          containerPath: m.containerPath,
          readOnly: m.readOnly ?? false,
        })),
      },
    };
  } else if (options.workdir?.trim()) {
    spec.workspace = {
      mode: WorkspaceMode.LOCAL_DIR,
      localPath: options.workdir.trim(),
    };
  }
  return spec;
}

/**
 * Runs a single turn to completion, streaming assistant text deltas and fetching
 * the nativeSessionHandle for optional cross-container cold resume.
 */
export async function runTurn(
  client: AgentdDaemonClient,
  options: SessionOptions,
  prompt: string,
  callOptions: TurnCallOptions = {},
): Promise<TurnResult> {
  const { onDelta, streamOptions, ...rpcOptions } = callOptions;
  const spec = buildRunSpec(options, prompt);
  const started = await client.startRun(spec, rpcOptions);
  const runId = started.runId;
  const sessionId = started.sessionId;
  const streamId = started.streamId;

  const chunks: string[] = [];
  let state = RunState.UNSPECIFIED;
  let cleanupState = CleanupState.UNSPECIFIED;
  let failure: FailureDetail | undefined;
  let usage: UsageMetrics | undefined;
  let sawTerminal = false;

  for await (const rec of client.subscribeEventsWithResume(
    { runId, streamId, afterSeq: 0n, follow: true },
    { ...streamOptions, signal: rpcOptions.signal },
  )) {
    if (rec.agentPath.length > 0) {
      continue;
    }
    if (rec.payload.case === "semanticEvent") {
      if (rec.payload.value.kind === SemanticEventKind.ASSISTANT_TEXT_DELTA && rec.payload.value.text) {
        chunks.push(rec.payload.value.text);
        onDelta?.(rec.payload.value.text);
      }
    } else if (rec.payload.case === "controlEvent") {
      if (rec.payload.value.kind === ControlEventKind.RUN_TERMINAL) {
        state = rec.payload.value.runState;
        cleanupState = rec.payload.value.cleanupState;
        failure = rec.payload.value.failure;
        usage = rec.payload.value.usage;
        sawTerminal = true;
        break;
      }
    }
  }

  let nativeSessionHandle = "";
  try {
    const run = await client.getRun(runId, rpcOptions);
    nativeSessionHandle = run.nativeSessionHandle;
    if (!sawTerminal) {
      state = run.state;
      cleanupState = run.cleanupState;
      failure = run.failure;
      usage = run.usage;
    }
  } catch {
    if (!sawTerminal) {
      throw new Error(`Event stream ended before RUN_TERMINAL for run ${runId}`);
    }
  }

  return {
    runId,
    sessionId,
    streamId,
    nativeSessionHandle,
    text: chunks.join("").trim(),
    state,
    cleanupState,
    failure,
    usage,
  };
}

/**
 * Creates a stateful session handle that automatically preserves sessionId and
 * nativeSessionHandle across turns (including cross-container cold resume).
 */
export function createSession(client: AgentdDaemonClient, options: SessionOptions): AgentSession {
  let sessionId = options.sessionId?.trim() || randomId();
  let nativeSessionHandle = options.nativeSessionHandle?.trim() ?? "";
  return {
    get sessionId() {
      return sessionId;
    },
    get nativeSessionHandle() {
      return nativeSessionHandle;
    },
    async send(prompt: string, callOptions?: TurnCallOptions): Promise<TurnResult> {
      const result = await runTurn(
        client,
        { ...options, sessionId, nativeSessionHandle },
        prompt,
        callOptions,
      );
      if (result.sessionId) {
        sessionId = result.sessionId;
      }
      if (result.nativeSessionHandle) {
        nativeSessionHandle = result.nativeSessionHandle;
      }
      return result;
    },
  };
}
