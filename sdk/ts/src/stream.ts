import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError, type CallOptions, type Client } from "@connectrpc/connect";
import { RunState } from "./gen/agentd/v1/common_pb.js";
import type { DaemonService, SubscribeEventsRequestSchema } from "./gen/agentd/v1/daemon_pb.js";
import { ControlEventKind, SemanticEventKind, type ControlEvent, type InteractionRequest, type RecordEnvelope } from "./gen/agentd/v1/record_pb.js";

export interface ResumableEventOptions extends CallOptions {
  /** Total reconnect budget for this subscription. Defaults to 5. */
  maxRetries?: number;
  /** Backoff before the first reconnect, in milliseconds. Defaults to 250. */
  initialBackoffMs?: number;
  /** Backoff cap, in milliseconds. Defaults to 5,000. */
  maxBackoffMs?: number;
  onReconnect?(info: { attempt: number; afterSeq: bigint; delayMs: number; error: unknown }): void;
}

export function isTerminalRunStatus(state: RunState): boolean {
  return state === RunState.SUCCEEDED || state === RunState.FAILED || state === RunState.CANCELLED
    || state === RunState.UNKNOWN_RECONCILING;
}

export function isInteractionRequested(record: RecordEnvelope): record is RecordEnvelope & {
  payload: { case: "controlEvent"; value: ControlEvent & { interaction: InteractionRequest } };
} {
  return record.payload.case === "controlEvent"
    && record.payload.value.kind === ControlEventKind.INTERACTION_REQUESTED
    && record.payload.value.interaction !== undefined;
}

export function extractTextDelta(record: RecordEnvelope): string | undefined {
  if (record.payload.case === "semanticEvent" && record.payload.value.kind === SemanticEventKind.ASSISTANT_TEXT_DELTA) {
    return record.payload.value.text;
  }
}

/** Replay or follow one stream. Reconnect from the last delivered sequence on transient errors. */
export async function* subscribeEventsWithResume(
  client: Pick<Client<typeof DaemonService>, "subscribeEvents">,
  request: MessageInitShape<typeof SubscribeEventsRequestSchema>,
  options: ResumableEventOptions = {},
): AsyncGenerator<RecordEnvelope> {
  const { maxRetries = 5, initialBackoffMs = 250, maxBackoffMs = 5_000, onReconnect, ...callOptions } = options;
  const { signal } = callOptions;
  if (!validInteger(maxRetries) || !validInteger(initialBackoffMs) || !validInteger(maxBackoffMs)
    || initialBackoffMs > maxBackoffMs || maxBackoffMs > 2_147_483_647) {
    throw new RangeError("Invalid subscription retry or backoff options");
  }
  const subscription = { ...request };
  let lastSeq = subscription.afterSeq ?? 0n;
  let delayMs = initialBackoffMs;
  for (let retries = 0; ; retries++) {
    signal?.throwIfAborted();
    let terminal: RecordEnvelope | undefined;
    let failure: unknown;
    try {
      for await (const { record } of client.subscribeEvents({ ...subscription, afterSeq: lastSeq }, callOptions)) {
        signal?.throwIfAborted();
        if (!record || record.seq <= lastSeq) continue;
        lastSeq = record.seq;
        if (record.agentPath.length === 0 && record.payload.case === "controlEvent" && record.payload.value.kind === ControlEventKind.RUN_TERMINAL) {
          terminal = record;
          break;
        }
        yield record;
        signal?.throwIfAborted();
      }
    } catch (error) {
      signal?.throwIfAborted();
      if (retries >= maxRetries || !isRetryable(error)) throw error;
      failure = error;
    }
    signal?.throwIfAborted();
    if (terminal) {
      yield terminal;
      return;
    }
    if (failure === undefined) return;
    onReconnect?.({ attempt: retries + 1, afterSeq: lastSeq, delayMs, error: failure });
    await backoff(delayMs, signal);
    delayMs = Math.min(delayMs * 2, maxBackoffMs);
  }
}

function validInteger(value: number): boolean {
  return Number.isSafeInteger(value) && value >= 0;
}

function isRetryable(error: unknown): boolean {
  const status = ConnectError.from(error);
  if (status.code === Code.Unavailable || status.code === Code.DeadlineExceeded) return true;
  if (status.code !== Code.Unknown) return false;
  // Connect-Web wraps Fetch network failures in UNKNOWN and reports a truncated stream without a trailer.
  const cause = status.cause;
  return cause === "missing EndStreamResponse" || cause === "missing trailer"
    || (cause instanceof TypeError && /^(failed to fetch|fetch failed|load failed|networkerror\b|terminated\b)/i.test(cause.message));
}

async function backoff(delayMs: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  if (delayMs === 0) return;
  await new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => {
      signal?.removeEventListener("abort", abort);
      resolve();
    }, delayMs);
    function abort() {
      clearTimeout(timeout);
      reject(signal?.reason);
    }
    signal?.addEventListener("abort", abort, { once: true });
  });
}
