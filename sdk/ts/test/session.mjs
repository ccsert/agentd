import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { createRouterTransport } from "@connectrpc/connect";
import {
  CleanupState,
  ControlEventKind,
  DaemonService,
  ModelWireAPI,
  RecordEnvelopeSchema,
  RunState,
  SandboxLifecycleMode,
  SemanticEventKind,
  SubscribeEventsResponseSchema,
  WorkspaceMode,
  createAgentdClient,
  createSession,
} from "../dist/index.js";

test("createSession runs multi-turn sandbox turns with unified gateway and cold resume", async () => {
  const seenSpecs = [];
  const client = createAgentdClient(
    createRouterTransport((router) =>
      router.service(DaemonService, {
        startRun(req) {
          seenSpecs.push(req.spec);
          return {
            runId: req.spec.runId,
            sessionId: req.spec.sessionId,
            streamId: `stream-${req.spec.runId}`,
            state: RunState.RUNNING,
          };
        },
        async *subscribeEvents(req) {
          assert.equal(req.follow, true);
          yield create(SubscribeEventsResponseSchema, {
            record: create(RecordEnvelopeSchema, {
              runId: req.runId,
              seq: 1n,
              payload: {
                case: "semanticEvent",
                value: { kind: SemanticEventKind.ASSISTANT_TEXT_DELTA, text: "hello " },
              },
            }),
          });
          yield create(SubscribeEventsResponseSchema, {
            record: create(RecordEnvelopeSchema, {
              runId: req.runId,
              seq: 2n,
              payload: {
                case: "semanticEvent",
                value: { kind: SemanticEventKind.ASSISTANT_TEXT_DELTA, text: "world" },
              },
            }),
          });
          yield create(SubscribeEventsResponseSchema, {
            record: create(RecordEnvelopeSchema, {
              runId: req.runId,
              seq: 3n,
              payload: {
                case: "controlEvent",
                value: {
                  kind: ControlEventKind.RUN_TERMINAL,
                  runState: RunState.SUCCEEDED,
                  cleanupState: CleanupState.CONFIRMED,
                },
              },
            }),
          });
        },
        getRun(req) {
          return {
            runId: req.runId,
            nativeSessionHandle: "native-ts-1",
            state: RunState.SUCCEEDED,
            cleanupState: CleanupState.CONFIRMED,
          };
        },
      }),
    ),
  );

  const session = createSession(client, {
    runtime: "claude",
    model: "zcode/GLM-5.3-Flash",
    workdir: "/srv/users/alice",
    gateway: { baseUrl: "http://host.docker.internal:3425", apiKey: "gw-key" },
    sandbox: {
      image: "agentd-sandbox:local",
      scopeId: "user:alice",
      lifecycle: SandboxLifecycleMode.PER_RUN,
      memoryMb: 2048,
      cpus: 2,
      extraMounts: [{ hostPath: "/srv/shared", containerPath: "/shared", readOnly: false }],
    },
  });

  const deltas = [];
  const r1 = await session.send("turn 1", { onDelta: (d) => deltas.push(d) });
  assert.equal(r1.text, "hello world");
  assert.deepEqual(deltas, ["hello ", "world"]);
  assert.equal(r1.nativeSessionHandle, "native-ts-1");
  assert.equal(r1.cleanupState, CleanupState.CONFIRMED);

  const r2 = await session.send("turn 2");
  assert.equal(r2.state, RunState.SUCCEEDED);
  assert.equal(seenSpecs.length, 2);
  assert.equal(seenSpecs[0].modelProvider.wireApi, ModelWireAPI.MODEL_WIRE_API_UNSPECIFIED);
  assert.equal(seenSpecs[0].workspace.mode, WorkspaceMode.DOCKER);
  assert.equal(seenSpecs[0].workspace.sandbox.sandboxScopeId, "user:alice");
  assert.equal(seenSpecs[0].workspace.sandbox.limits.memoryMb, 2048n);
  assert.equal(seenSpecs[1].nativeSessionHandle, "native-ts-1");
  assert.equal(seenSpecs[1].sessionId, seenSpecs[0].sessionId);
});
