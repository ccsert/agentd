import assert from "node:assert/strict";
import test from "node:test";
import { create, toBinary } from "@bufbuild/protobuf";
import { Code, ConnectError, createRouterTransport } from "@connectrpc/connect";
import { encodeEnvelope } from "@connectrpc/connect/protocol";
import { createConnectTransport, createGrpcWebTransport } from "@connectrpc/connect-web";
import {
  ControlEventKind,
  DaemonService,
  RecordEnvelopeSchema,
  RunState,
  SemanticEventKind,
  SubscribeEventsResponseSchema,
  createAgentdClient,
  createBearerAuthInterceptor,
  createDaemonClient,
  extractTextDelta,
  isInteractionRequested,
  isTerminalRunStatus,
  subscribeEventsWithResume,
} from "../dist/index.js";

const noWait = { initialBackoffMs: 0 };
const runId = "run-1";

function routerClient(impl, token = "fixed") {
  return createAgentdClient(createRouterTransport((router) => router.service(DaemonService, impl), {
    transport: { interceptors: [createBearerAuthInterceptor(token)] },
  }));
}

function record(seq, event) {
  return create(RecordEnvelopeSchema, { runId, seq: BigInt(seq), payload: event });
}

function terminal(seq) {
  return record(seq, { case: "controlEvent", value: { kind: ControlEventKind.RUN_TERMINAL, runState: RunState.SUCCEEDED } });
}

async function collect(stream) {
  const records = [];
  for await (const item of stream) records.push(item);
  return records;
}

test("Bearer auth attaches to unary and streaming calls, refreshes, and preserves an explicit header", async () => {
  const received = [];
  let calls = 0;
  const client = routerClient({
    getStatus(_request, ctx) {
      received.push(ctx.requestHeader.get("authorization"));
      return {};
    },
    async *subscribeEvents(_request, ctx) {
      received.push(ctx.requestHeader.get("authorization"));
      yield {};
    },
  }, async () => `token-${++calls}`);
  await client.raw.getStatus({});
  await client.raw.getStatus({}, { headers: { Authorization: "Bearer explicit" } });
  await collect(client.subscribeEventsWithResume({ runId }));
  assert.deepEqual(received, ["Bearer token-1", "Bearer explicit", "Bearer token-2"]);
  assert.equal(calls, 2);
});

test("convenience calls preserve RPC fields and event helpers expose only their matching payloads", async () => {
  const client = routerClient({
    startRun(request, ctx) {
      assert.equal(ctx.requestHeader.get("Authorization"), "Bearer fixed");
      assert.equal(request.spec.prompt, "hello");
      assert.equal(request.idempotencyKey, "start-1");
      return { runId };
    },
    getRun(request) {
      assert.equal(request.runId, runId);
      return { state: RunState.RUNNING };
    },
    cancelRun(request) {
      assert.equal(request.runId, runId);
      assert.equal(request.commandId, "cancel-1");
      assert.equal(request.forceKill, true);
      return { result: { accepted: true } };
    },
    answerInteraction(request) {
      assert.equal(request.runId, runId);
      assert.equal(request.commandId, "cmd-1");
      assert.equal(request.sender.actorId, "operator");
      assert.equal(request.answer.requestId, "question-1");
      assert.equal(request.answer.approved, true);
      assert.equal(request.answer.answerText, "yes");
      assert.deepEqual(request.answer.selectedOptions, ["continue"]);
      return { result: { accepted: true } };
    },
  });
  const interaction = record(1, {
    case: "controlEvent", value: { kind: ControlEventKind.INTERACTION_REQUESTED, interaction: { requestId: "question-1" } },
  });
  assert.equal(isInteractionRequested(interaction), true);
  assert.equal(isInteractionRequested(terminal(2)), false);
  const delta = record(2, { case: "semanticEvent", value: { kind: SemanticEventKind.ASSISTANT_TEXT_DELTA, text: "hi" } });
  assert.equal(extractTextDelta(delta), "hi");
  assert.equal(extractTextDelta(interaction), undefined);
  assert.equal(isTerminalRunStatus(RunState.WAITING_INTERACTION), false);
  assert.equal(isTerminalRunStatus(RunState.FAILED), true);
  assert.equal(isTerminalRunStatus(RunState.UNKNOWN_RECONCILING), true);
  assert.equal((await client.startRun({ prompt: "hello" }, { idempotencyKey: "start-1" })).runId, runId);
  assert.equal((await client.getRun(runId)).state, RunState.RUNNING);
  const response = await client.answerInteraction(runId, interaction.payload.value.interaction.requestId, {
    commandId: "cmd-1", sender: { actorId: "operator" }, approved: true, answerText: "yes", selectedOptions: ["continue"],
  });
  assert.equal(response.result.accepted, true);
  assert.equal((await client.cancelRun(runId, { commandId: "cancel-1", forceKill: true })).result.accepted, true);
});

test("normally exhausted streams end without reconnecting and skip empty responses", async () => {
  const client = routerClient({ async *subscribeEvents() { yield {}; yield { record: record(1) }; } });
  const result = await collect(client.subscribeEventsWithResume({ runId }, { onReconnect: assert.fail }));
  assert.deepEqual(result.map((r) => r.seq), [1n]);
});

test("resumes a dropped stream from the last delivered sequence, skips duplicates, and closes at terminal", async () => {
  const requests = [];
  const reconnects = [];
  const cursor = 9007199254740993n;
  let closed = false;
  const client = { async *subscribeEvents(request) {
    requests.push(request);
    if (requests.length === 1) {
      yield { record: record(cursor) };
      yield { record: record(cursor + 1n) };
      throw new ConnectError("disconnected", Code.Unavailable);
    }
    try {
      yield { record: record(cursor + 1n) };
      yield { record: record(cursor) };
      yield { record: { ...terminal(cursor + 2n), agentPath: ["child"] } };
      yield { record: terminal(cursor + 3n) };
      assert.fail("read beyond terminal");
    } finally {
      closed = true;
    }
  } };
  const result = await collect(subscribeEventsWithResume(client, { streamId: "stream-1", afterSeq: cursor, follow: true }, {
    ...noWait, onReconnect: ({ attempt, afterSeq, delayMs }) => reconnects.push({ attempt, afterSeq, delayMs }),
  }));
  assert.deepEqual(requests, [
    { streamId: "stream-1", afterSeq: cursor, follow: true },
    { streamId: "stream-1", afterSeq: cursor + 1n, follow: true },
  ]);
  assert.deepEqual(result.map((r) => r.seq), [cursor + 1n, cursor + 2n, cursor + 3n]);
  assert.deepEqual(reconnects, [{ attempt: 1, afterSeq: cursor + 1n, delayMs: 0 }]);
  assert.equal(closed, true);
});

test("actual Connect-Web retries a Fetch network failure and an incomplete stream", async () => {
  let calls = 0;
  const transport = createConnectTransport({ baseUrl: "http://example.test", async fetch() {
    calls++;
    if (calls === 1) throw new TypeError("fetch failed");
    const message = encodeEnvelope(0, Buffer.from('{"record":{"seq":"1"}}'));
    const trailer = encodeEnvelope(2, Buffer.from('{}'));
    const body = calls === 2 ? message : Buffer.concat([message, trailer]);
    return new Response(body, { headers: { "Content-Type": "application/connect+json" } });
  } });
  const cursors = [];
  const result = await collect(subscribeEventsWithResume(createDaemonClient(transport), { runId }, {
    ...noWait, onReconnect: (info) => cursors.push(info.afterSeq),
  }));
  assert.equal(calls, 3);
  assert.deepEqual(cursors, [0n, 1n]);
  assert.deepEqual(result.map((r) => r.seq), [1n]);
});

test("actual gRPC-Web resumes when a connection closes before its trailers", async () => {
  let calls = 0;
  const message = create(SubscribeEventsResponseSchema, { record: record(1) });
  const frame = encodeEnvelope(0, toBinary(SubscribeEventsResponseSchema, message));
  const trailers = encodeEnvelope(128, Buffer.from("grpc-status: 0\r\n"));
  const transport = createGrpcWebTransport({ baseUrl: "http://example.test", async fetch() {
    const body = ++calls === 1 ? frame : Buffer.concat([frame, trailers]);
    return new Response(body, { headers: { "Content-Type": "application/grpc-web+proto" } });
  } });
  const cursors = [];
  const result = await collect(subscribeEventsWithResume(createDaemonClient(transport), { runId }, {
    ...noWait, onReconnect: (info) => cursors.push(info.afterSeq),
  }));
  assert.equal(calls, 2);
  assert.deepEqual(cursors, [1n]);
  assert.deepEqual(result.map((r) => r.seq), [1n]);
});

test("non-retryable statuses propagate immediately", async () => {
  for (const code of [Code.Unauthenticated, Code.PermissionDenied, Code.NotFound, Code.InvalidArgument, Code.Canceled]) {
    const error = new ConnectError("permanent failure", code);
    const client = { subscribeEvents() { throw error; } };
    await assert.rejects(collect(subscribeEventsWithResume(client, { runId }, { onReconnect: assert.fail })), (got) => got === error);
  }
});

test("deadline retries obey the total budget and exponential cap", async () => {
  const delays = [];
  const error = new ConnectError("expired", Code.DeadlineExceeded);
  const client = { subscribeEvents() { throw error; } };
  await assert.rejects(collect(subscribeEventsWithResume(client, { runId }, {
    maxRetries: 4, initialBackoffMs: 1, maxBackoffMs: 3, onReconnect: ({ delayMs }) => delays.push(delayMs),
  })), (got) => got === error);
  assert.deepEqual(delays, [1, 2, 3, 3]);
});

test("aborts an active RPC, even when waiting for the next event", async () => {
  const abort = new AbortController();
  const signal = abort.signal;
  const client = routerClient({ async *subscribeEvents(_request, ctx) {
    yield { record: record(1) };
    if (!ctx.signal.aborted) {
      await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve, { once: true }));
    }
  } });
  const events = client.subscribeEventsWithResume({ runId, follow: true }, { signal, onReconnect: assert.fail });
  assert.equal((await events.next()).value.seq, 1n);
  const waiting = events.next();
  abort.abort(new Error("stop"));
  await assert.rejects(waiting, (got) => got === signal.reason);
});

test("aborts backoff without starting another attempt", async () => {
  const abort = new AbortController();
  let calls = 0;
  let reconnect;
  const scheduled = new Promise((resolve) => { reconnect = resolve; });
  const client = { subscribeEvents() { calls++; throw new ConnectError("dropped", Code.Unavailable); } };
  const result = collect(subscribeEventsWithResume(client, { runId }, {
    signal: abort.signal, initialBackoffMs: 5_000, onReconnect: reconnect,
  }));
  await scheduled;
  abort.abort();
  await assert.rejects(result, (got) => got === abort.signal.reason);
  assert.equal(calls, 1);
});
