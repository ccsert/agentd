import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { equals, fromBinary, fromJsonString, toBinary, toJsonString } from "@bufbuild/protobuf";
import {
  CapabilityBundleSchema,
  CleanupState,
  CollaborationMode,
  CommandEnvelopeSchema,
  DeliveryMode,
  FailureCode,
  LocalSyncMode,
  RunOrigin,
  RunSpecSchema,
  RunState,
  WorkspaceMode,
} from "../dist/gen/agentd/v1/common_pb.js";
import { SyncLocalRunRequestSchema } from "../dist/gen/agentd/v1/control_plane_pb.js";
import { DaemonEventKind, DaemonEventSchema } from "../dist/gen/agentd/v1/daemon_pb.js";
import {
  ControlEventKind,
  RecordEnvelopeSchema,
  SemanticEventKind,
} from "../dist/gen/agentd/v1/record_pb.js";

const wireDir = new URL("../../../testdata/wire/", import.meta.url);
const manifest = JSON.parse(await readFile(new URL("manifest.json", wireDir), "utf8"));

const fixtures = {
  record_envelope_semantic: {
    schema: RecordEnvelopeSchema,
    check(record) {
      assert.equal(record.seq, 9223372036854775809n);
      assert.equal(record.parentStreamId, "stream-1");
      assertTimestamp(record.observedAt, 1735787045n, 123456789);
      assert.deepEqual(record.agentPath, ["agent-parent", "agent-child"]);
      assert.equal(record.redacted, true);
      assert.equal(record.payload.case, "semanticEvent");
      const event = record.payload.value;
      assert.equal(event.kind, SemanticEventKind.USER_INPUT);
      assert.equal(event.text, "复查配置 [REDACTED]");
      assertActor(event.sender);
      assert.deepEqual(event.attributes, { channel: "chat", format: "plain" });
    },
  },
  record_envelope_control: {
    schema: RecordEnvelopeSchema,
    check(record) {
      assert.equal(record.seq, 42n);
      assert.equal(record.redacted, false);
      assert.equal(record.payload.case, "controlEvent");
      const event = record.payload.value;
      assert.equal(event.kind, ControlEventKind.INTERACTION_REQUESTED);
      assert.equal(event.runState, RunState.WAITING_INTERACTION);
      assertUsage(event.usage);
      assert.equal(event.interaction.requestId, "request-9");
      assert.deepEqual(event.interaction.options, ["markdown", "text"]);
      assert.equal(event.interaction.allowMultiSelect, true);
      assert.equal(event.interaction.allowFreeText, false);
      assert.equal(event.failure.code, FailureCode.RATE_LIMITED);
      assert.equal(event.failure.retryable, true);
      assert.deepEqual(event.failure.details, { retryAfterSeconds: "30" });
    },
  },
  run_spec_hybrid: {
    schema: RunSpecSchema,
    check(run) {
      assert.equal(run.collaborationMode, CollaborationMode.SHARED);
      assert.equal(run.localSyncMode, LocalSyncMode.FULL_REDACTED);
      assert.equal(run.workspace.mode, WorkspaceMode.DOCKER);
      assert.equal(run.workspace.containerImage, "fixture-runner:1");
      assert.equal(run.workspace.containerWorkdir, "/workspace");
      assert.equal(run.workspace.networkMode, "none");
      assert.deepEqual(run.workspace.envVars, { LANG: "C.UTF-8", TERM: "dumb" });
      assert.equal(run.mcpServers.length, 1);
      assertLockedMcp(run.mcpServers[0]);
      assert.deepEqual(run.correlationRef, { key: "ref-42", namespace: "fixture" });
      assert.deepEqual(run.metadata, { source: "desktop", trace: "trace-7" });
    },
  },
  command_envelope_deliver: {
    schema: CommandEnvelopeSchema,
    check(command) {
      assert.equal(command.commandId, "command-3");
      assertTimestamp(command.issuedAt, 1735787046n, 120000000);
      assertActor(command.sender);
      assert.equal(command.command.case, "deliverInput");
      assert.equal(command.command.value.inputId, "input-4");
      assert.equal(command.command.value.mode, DeliveryMode.AFTER_TURN);
      assert.equal(command.command.value.content, "请继续\nKeep the summary brief.");
    },
  },
  capability_bundle: {
    schema: CapabilityBundleSchema,
    check(bundle) {
      assert.equal(bundle.bundleVersion, "bundle-8");
      assertTimestamp(bundle.updatedAt, 1735787045n, 123456789);
      assert.equal(bundle.mcpServers.length, 2);
      const [catalog, formatter] = bundle.mcpServers;
      assertLockedMcp(catalog);
      assert.equal(formatter.name, "formatter");
      assert.equal(formatter.transport, "stdio");
      assert.equal(formatter.locked, false);
      assert.deepEqual(formatter.args, ["--format", "text"]);
      assert.deepEqual(formatter.env, { LANG: "C.UTF-8" });
      assert.deepEqual(
        bundle.instructionLayers.map(({ id, priority, locked }) => ({ id, priority, locked })),
        [{ id: "base", priority: -10, locked: true }, { id: "session", priority: 20, locked: false }],
      );
      assert.deepEqual(bundle.policy.allowedRuntimes, ["fixture-runtime"]);
      assert.deepEqual(bundle.policy.deniedRuntimes, ["disabled-runtime"]);
      assert.deepEqual(bundle.policy.allowedModels, ["fixture-model"]);
      assert.deepEqual(bundle.policy.allowedWorkspaceModes, [WorkspaceMode.DOCKER, WorkspaceMode.GIT_WORKTREE]);
      assert.equal(bundle.policy.requireIsolatedRemoteWorkspace, true);
      assert.equal(bundle.policy.allowSharedLocalCollaboration, true);
      assert.equal(bundle.policy.maxDurationSeconds, 600);
      assert.equal(bundle.policy.minLocalSyncMode, LocalSyncMode.METADATA_USAGE);
      assert.equal(bundle.policy.maxLocalSyncMode, LocalSyncMode.FULL_REDACTED);
      assert.deepEqual(bundle.envDefaults, { LANG: "C.UTF-8", TERM: "dumb" });
      assert.deepEqual(bundle.metadata, { channel: "stable" });
    },
  },
  sync_local_run_request: {
    schema: SyncLocalRunRequestSchema,
    check(request) {
      assert.equal(request.machineId, "machine-7");
      assert.equal(request.finalSummary, "Run stopped after the time limit.");
      const { run } = request;
      assertLocalSharedRun(run);
      assert.equal(run.state, RunState.FAILED);
      assert.equal(run.cleanupState, CleanupState.CONFIRMED);
      assert.equal(run.latestSeq, 9007199254740995n);
      assert.equal(run.nativeSessionHandle, "native-session-7");
      assert.equal(run.workspaceSummary.headSha, "0123456789abcdef0123456789abcdef01234567");
      assertUsage(run.usage);
      assert.equal(run.failure.code, FailureCode.TIMEOUT);
      assert.equal(run.failure.retryable, false);
      assert.deepEqual(run.failure.details, { phase: "execution" });
      assertTimestamp(run.completedAt, 1735787047n, 654321000);
      assert.deepEqual(run.correlationRef, { key: "ref-42" });
      assert.deepEqual(run.metadata, { trace: "trace-7" });
    },
  },
  daemon_event: {
    schema: DaemonEventSchema,
    check(event) {
      assert.equal(event.kind, DaemonEventKind.COLLABORATION_UPDATED);
      assertTimestamp(event.occurredAt, 1735787046n, 120000000);
      assert.equal(event.capabilityBundleVersion, "bundle-8");
      assert.equal(event.connectedToControlPlane, true);
      assertLocalSharedRun(event.run);
      assert.equal(event.run.state, RunState.RUNNING);
      assertTimestamp(event.run.updatedAt, 1735787046n, 120000000);
    },
  },
};

function assertTimestamp(timestamp, seconds, nanos) {
  assert.equal(timestamp.seconds, seconds);
  assert.equal(timestamp.nanos, nanos);
}

function assertActor(actor) {
  assert.equal(actor.actorId, "actor-7");
  assert.equal(actor.displayName, "林");
  assert.equal(actor.kind, "human");
  assert.deepEqual(actor.metadata, { locale: "zh-CN", source: "desktop" });
}

function assertLockedMcp(server) {
  assert.equal(server.name, "catalog");
  assert.equal(server.transport, "http");
  assert.equal(server.endpoint, "https://mcp.example.test/catalog");
  assert.deepEqual(server.allowedTools, ["lookup", "list"]);
  assert.equal(server.locked, true);
}

function assertUsage(usage) {
  assert.equal(usage.inputTokens, 9007199254740993n);
  assert.equal(usage.outputTokens, 81n);
  assert.equal(usage.cacheReadTokens, 12n);
  assert.equal(usage.cacheWriteTokens, 4n);
  assert.equal(usage.estimatedCostUsd, 0.125);
  assert.equal(usage.includesChildren, true);
}

function assertLocalSharedRun(run) {
  assert.equal(run.runId, "run-7");
  assert.equal(run.origin, RunOrigin.LOCAL);
  assert.equal(run.collaborationMode, CollaborationMode.SHARED);
  assert.equal(run.localSyncMode, LocalSyncMode.FULL_REDACTED);
  assert.equal(run.workspaceSummary.mode, WorkspaceMode.DOCKER);
  assert.equal(run.workspaceSummary.workspaceRef, "sandbox-12");
  assertTimestamp(run.startedAt, 1735787045n, 123456789);
}

test("wire manifest covers every expected fixture", () => {
  assert.deepEqual(manifest.map(({ name }) => name).sort(), Object.keys(fixtures).sort());
});

for (const { name, message, binary, json } of manifest) {
  test(`wire: ${name}`, async () => {
    const { schema, check } = fixtures[name];
    assert.equal(schema.typeName, message);
    const [binaryData, jsonText] = await Promise.all([
      readFile(new URL(binary, wireDir)),
      readFile(new URL(json, wireDir), "utf8"),
    ]);
    const decodedBinary = fromBinary(schema, binaryData);
    const decodedJson = fromJsonString(schema, jsonText);
    assert.ok(equals(schema, decodedBinary, decodedJson), "binary and ProtoJSON differ");
    check(decodedBinary);
    assert.ok(
      equals(schema, fromBinary(schema, toBinary(schema, decodedJson)), decodedJson),
      "binary round trip differs",
    );
    assert.ok(
      equals(schema, fromJsonString(schema, toJsonString(schema, decodedBinary)), decodedBinary),
      "ProtoJSON round trip differs",
    );
  });
}
