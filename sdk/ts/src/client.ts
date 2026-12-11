import type { MessageInitShape } from "@bufbuild/protobuf";
import { createClient, type CallOptions, type Client, type Interceptor, type Transport } from "@connectrpc/connect";
import type { RunSpecSchema } from "./gen/agentd/v1/common_pb.js";
import {
  DaemonService,
  type AnswerInteractionRequestSchema,
  type AnswerInteractionResponse,
  type CancelRunRequestSchema,
  type CancelRunResponse,
  type GetRunResponse,
  type StartRunResponse,
  type SubscribeEventsRequestSchema,
} from "./gen/agentd/v1/daemon_pb.js";
import type { RecordEnvelope } from "./gen/agentd/v1/record_pb.js";
import { subscribeEventsWithResume, type ResumableEventOptions } from "./stream.js";

export function createDaemonClient(transport: Transport): Client<typeof DaemonService> {
  return createClient(DaemonService, transport);
}

/** Evaluates the token per RPC, unless the caller already supplied Authorization. */
export function createBearerAuthInterceptor(token: string | (() => string | Promise<string>)): Interceptor {
  return (next) => async (request) => {
    if (!request.header.has("Authorization")) {
      const value = typeof token === "string" ? token : await token();
      if (!value || /\s/.test(value)) {
        throw new Error("Expected a non-empty Bearer token without whitespace");
      }
      request.header.set("Authorization", `Bearer ${value}`);
    }
    return next(request);
  };
}

export type CancelRunInput = Omit<MessageInitShape<typeof CancelRunRequestSchema>, "$typeName" | "runId"> & {
  commandId: string;
};
export type AnswerInteractionInput = {
  commandId: string;
  sender?: MessageInitShape<typeof AnswerInteractionRequestSchema>["sender"];
  approved?: boolean;
  answerText?: string;
  selectedOptions?: string[];
};

/** Convenience methods over the full daemon client, which remains available as `raw`. */
export interface AgentdDaemonClient {
  raw: Client<typeof DaemonService>;
  startRun(spec: MessageInitShape<typeof RunSpecSchema>, options?: CallOptions & { idempotencyKey?: string }): Promise<StartRunResponse>;
  getRun(runId: string, options?: CallOptions): Promise<GetRunResponse>;
  cancelRun(runId: string, input: CancelRunInput, options?: CallOptions): Promise<CancelRunResponse>;
  answerInteraction(runId: string, requestId: string, input: AnswerInteractionInput, options?: CallOptions): Promise<AnswerInteractionResponse>;
  subscribeEventsWithResume(request: MessageInitShape<typeof SubscribeEventsRequestSchema>, options?: ResumableEventOptions): AsyncGenerator<RecordEnvelope>;
}

export function createAgentdClient(transport: Transport): AgentdDaemonClient {
  const raw = createDaemonClient(transport);
  return {
    raw,
    startRun(spec, { idempotencyKey, ...options } = {}) {
      return raw.startRun({ spec, idempotencyKey }, options);
    },
    getRun(runId, options) {
      return raw.getRun({ runId }, options);
    },
    cancelRun(runId, input, options) {
      return raw.cancelRun({ ...input, runId }, options);
    },
    answerInteraction(runId, requestId, input, options) {
      const { commandId, sender, ...answer } = input;
      return raw.answerInteraction({ runId, commandId, sender, answer: { ...answer, requestId } }, options);
    },
    subscribeEventsWithResume(request, options) {
      return subscribeEventsWithResume(raw, request, options);
    },
  };
}
