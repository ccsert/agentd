import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { equals, fromBinary, fromJsonString, toBinary, toJsonString } from "@bufbuild/protobuf";
import {
  AgentVisibility,
  CapabilityBundleSchema,
  CleanupState,
  CollaborationMode,
  CommandEnvelopeSchema,
  DeliveryMode,
  FailureCode,
  LocalSyncMode,
  ManagedArtifactKind,
  ManagedArtifactStatus,
  ModelWireAPI,
  PluginKind,
  PluginLifecycleState,
  PluginOptionType,
  ModelCatalogIssue,
  ModelCatalogState,
  ProbeLevel,
  ProtocolFamily,
  RecoveryClassification,
  RunOrigin,
  RunSpecSchema,
  RunState,
  RuntimeAuthState,
  TrustTier,
  UsageScope,
  UsageSource,
  WorkspaceMode,
  WorkspaceSpecSchema,
  WorktreeCleanupPolicy,
} from "../dist/gen/agentd/v1/common_pb.js";
import {
  CompleteRunRequestSchema,
  EnrollMachineRequestSchema,
  EnrollMachineResponseSchema,
  HeartbeatRequestSchema,
  SyncLocalRunRequestSchema,
} from "../dist/gen/agentd/v1/control_plane_pb.js";
import {
  CheckMergeWorkspacesResponseSchema,
  CleanupRunWorkspaceResponseSchema,
  CompactRunRequestSchema,
  DaemonEventKind,
  DaemonEventSchema,
  GetStatusResponseSchema,
  ForkRunRequestSchema,
  GetRunDiffResponseSchema,
  ApplyWorkspaceMergeRequestSchema,
  ListManagedArtifactsResponseSchema,
  ListPluginsResponseSchema,
  ListRuntimeSessionsResponseSchema,
  ProbeRuntimesResponseSchema,
  ReloadPluginsRequestSchema,
  ReloadPluginsResponseSchema,
  RestoreWorkspaceSnapshotRequestSchema,
} from "../dist/gen/agentd/v1/daemon_pb.js";
import {
  ControlEventKind,
  RecordEnvelopeSchema,
  SemanticEventKind,
} from "../dist/gen/agentd/v1/record_pb.js";

import {
  BeforeDeliverInputResponseSchema,
  BeforeStartRunResponseSchema,
  EvaluateInteractionResponseSchema,
  InteractionHookAction,
} from "../dist/gen/agentd/v1/hook_plugin_pb.js";

const wireDir = new URL("../../../testdata/wire/", import.meta.url);
const manifest = JSON.parse(await readFile(new URL("manifest.json", wireDir), "utf8"));
const vaultPlaceholder = "{{agentd:secret:github_token}}";
const vaultValue = "fixture-secret-value-1";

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
  compact_run_request: {
    schema: CompactRunRequestSchema,
    check(request) {
      assert.equal(request.runId, "run-7");
      assert.equal(request.commandId, "compact-1");
      assert.equal(request.instructions, "Keep decisions and open questions.");
    },
  },
  multimodal_run_spec: {
    schema: RunSpecSchema,
    check(run) {
      assert.equal(run.runId, "run-multimodal");
      assert.equal(run.runtimeId, "codex");
      assert.equal(run.nativeSessionHandle, "native-session-7");
      assert.equal(run.forkSession, true);
      assert.deepEqual(run.inputParts.map((part) => part.kind), ["text", "image", "file_ref"]);
      const [text, image, file] = run.inputParts;
      assert.equal(text.text, "Compare the screenshot with the code.");
      assert.equal(image.mimeType, "image/png");
      assert.equal(image.dataBase64,
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGD4DwABBAEAX+XDSwAAAABJRU5ErkJggg==");
      assert.equal(file.path, "src/render.go");
      assert.equal(file.startLine, 12);
      assert.equal(file.endLine, 24);
      assert.equal(file.label, "Render entry point");

      assert.equal(run.mcpServers.length, 1);
      const [server] = run.mcpServers;
      assert.equal(server.name, "preview");
      assert.equal(server.transport, "http");
      assert.equal(server.endpoint, "https://mcp.example.test/preview");
      assert.equal(server.optional, true);
      assert.deepEqual(server.targetRuntimes, ["claude", "codex"]);
    },
  },
  fork_run_request: {
    schema: ForkRunRequestSchema,
    check(request) {
      assert.equal(request.sourceRunId, "run-7");
      const { overrideSpec } = request;
      assert.equal(overrideSpec.forkSession, true);
      assert.equal(overrideSpec.inputParts.length, 1);
      assert.equal(overrideSpec.inputParts[0].kind, "text");
      assert.equal(overrideSpec.inputParts[0].text, "Explore the fallback design.");
    },
  },
  list_runtime_sessions_response: {
    schema: ListRuntimeSessionsResponseSchema,
    check(response) {
      assert.equal(response.nextCursor, "next-page:fixture-2");
      assert.deepEqual(response.sessions.map(({ runtimeId, nativeSessionHandle, title, workdir, metadata }) =>
        ({ runtimeId, nativeSessionHandle, title, workdir, metadata })), [
        {
          runtimeId: "codex",
          nativeSessionHandle: "native-session-8",
          title: "Review screenshot",
          workdir: "/workspace/review",
          metadata: { model: "fixture-model", source: "terminal" },
        },
        {
          runtimeId: "codex",
          nativeSessionHandle: "native-session-7",
          title: "Inspect renderer",
          workdir: "/workspace/review",
          metadata: { source: "desktop" },
        },
      ]);
      assertTimestamp(response.sessions[0].updatedAt, 1735787047n, 654321000);
      assertTimestamp(response.sessions[1].updatedAt, 1735787045n, 123456789);
    },
  },
  daemon_heartbeat_disabled: {
    schema: GetStatusResponseSchema,
    check(status) {
      assert.equal(status.heartbeatProbeLevel, ProbeLevel.UNSPECIFIED);
      assert.equal(fromBinary(GetStatusResponseSchema, new Uint8Array()).heartbeatProbeLevel, undefined);
    },
  },
  probe_runtimes_response: {
    schema: ProbeRuntimesResponseSchema,
    check(response) {
      assert.deepEqual(response.runtimes.map((runtime) => runtime.runtimeId), ["pi", "cursor", "codex"]);
      const [pi, cursor, codex] = response.runtimes;
      assert.equal(pi.protocolFamily, ProtocolFamily.PI);
      assert.equal(pi.authState, RuntimeAuthState.UNKNOWN);
      assert.equal(pi.modelCatalogState, ModelCatalogState.AVAILABLE);
      assert.equal(cursor.modelCatalogState, ModelCatalogState.UNSUPPORTED);
      assert.equal(codex.authState, RuntimeAuthState.AUTHENTICATED);
      assert.equal(codex.modelCatalogState, ModelCatalogState.FAILED);
      assert.equal(codex.modelCatalogIssue, ModelCatalogIssue.TIMEOUT);
      assert.equal(pi.capabilities.supportsCompact, true);
      assert.equal(cursor.protocolFamily, ProtocolFamily.CURSOR);
      assert.equal(codex.protocolFamily, ProtocolFamily.CODEX);
      assert.equal(codex.capabilities.supportsFork, true);
      assert.equal(codex.capabilities.supportsSessionList, true);
      assert.equal(codex.capabilities.supportsImageInput, true);
    },
  },
  workspace_plugin_spec: {
    schema: WorkspaceSpecSchema,
    check(workspace) {
      assert.equal(workspace.mode, WorkspaceMode.PLUGIN);
      assert.equal(workspace.pluginDriver, "k8s-pod");
      assert.deepEqual(workspace.pluginOptions, { namespace: "agents", profile: "restricted" });
      assert.deepEqual(workspace.envVars, { CI: "true" });
    },
  },
  hook_before_start_run_response: {
    schema: BeforeStartRunResponseSchema,
    check(response) {
      assert.equal(response.allow, true);
      const { patch } = response;
      assert.ok(patch);
      assert.deepEqual(patch.extraEnv, { HOOK_ENABLED: "true" });
      assert.equal(patch.extraMcpServers.length, 1);
      const [server] = patch.extraMcpServers;
      assert.equal(server.name, "catalog");
      assert.equal(server.transport, "http");
      assert.equal(server.endpoint, "https://mcp.example.test/catalog");
      assert.equal(server.optional, true);
      assert.deepEqual(server.targetRuntimes, ["claude", "codex"]);
      assert.equal(patch.appendSystemInstructions, "Summarize findings in Chinese.");
      assert.deepEqual(patch.extraMetadata, { source: "hook" });
      assert.deepEqual(patch.extraCorrelationRef, { key: "ref-42" });
      assert.equal(patch.modelOverride, "fixture-model");
      assert.equal(patch.reasoningEffortOverride, "high");
      assert.equal(patch.maxDurationSecondsOverride, 300);
    },
  },
  hook_evaluate_interaction_response: {
    schema: EvaluateInteractionResponseSchema,
    check(response) {
      assert.equal(response.action, InteractionHookAction.AUTO_ANSWER);
      const { answer, responder } = response;
      assert.ok(answer);
      assert.equal(answer.requestId, "request-9");
      assert.equal(answer.approved, true);
      assert.equal(answer.answerText, "已批准");
      assert.deepEqual(answer.selectedOptions, ["markdown", "text"]);
      assert.ok(responder);
      assert.equal(responder.actorId, "actor-hook");
      assert.equal(responder.displayName, "策略助手");
      assert.equal(responder.kind, "hook");
      assert.deepEqual(responder.metadata, { source: "policy" });
    },
  },
  shadow_worktree_run_spec: {
    schema: RunSpecSchema,
    check(run) {
      assert.equal(run.workspace.mode, WorkspaceMode.GIT_WORKTREE);
      assert.equal(run.workspace.localPath, "/workspace/notes");
      assert.equal(run.workspace.allowShadowGit, true);
      assert.equal(run.workspace.shadowBaseId, "batch-42");
      assert.equal(run.workspaceGroup, "group-docs-42");
      assert.equal(run.agentVisibility, AgentVisibility.SIBLINGS_READONLY);
    },
  },
  get_run_diff_response: {
    schema: GetRunDiffResponseSchema,
    check(diff) {
      assert.equal(diff.runId, "run-docs-42");
      assert.equal(diff.workspaceDriver, "git_worktree");
      assert.equal(diff.shadowGit, true);
      assert.equal(diff.baseSha, "0123456789abcdef0123456789abcdef01234567");
      assert.equal(diff.headSha, "89abcdef0123456789abcdef0123456789abcdef");
      assert.equal(diff.branch, "fixture/docs");
      assert.equal(diff.dirty, true);
      assert.deepEqual(diff.files.map(({ path, status, additions, deletions }) =>
        ({ path, status, additions, deletions })), [
        { path: "docs/plan.md", status: "M", additions: 1, deletions: 1 },
        { path: "docs/notes.md", status: "A", additions: 1, deletions: 0 },
      ]);
      assert.equal(diff.patch,
        "--- a/docs/plan.md\n+++ b/docs/plan.md\n@@ -1 +1 @@\n-Draft\n+Final\n" +
        "--- /dev/null\n+++ b/docs/notes.md\n@@ -0,0 +1 @@\n+Notes\n");
      assert.equal(diff.patchTruncated, false);
    },
  },
  check_merge_workspaces_response: {
    schema: CheckMergeWorkspacesResponseSchema,
    check(merge) {
      assert.equal(merge.clean, false);
      assert.deepEqual(merge.conflictFiles, ["docs/plan.md"]);
      assert.deepEqual(merge.changedFiles, ["docs/plan.md", "docs/notes.md"]);
      assert.equal(merge.applied, false);
      assert.equal(merge.message, "Merge has conflicts");
      assert.deepEqual(merge.conflicts.map(({ path, reason }) => ({ path, reason })), [
        { path: "docs/plan.md", reason: "content conflict" },
      ]);
    },
  },
  apply_workspace_merge_request: {
    schema: ApplyWorkspaceMergeRequestSchema,
    check(apply) {
      assert.deepEqual(apply.runIds, ["run-docs-42", "run-notes-43"]);
      assert.equal(apply.expectedMergedTreeSha, "0123456789abcdef0123456789abcdef01234567");
      assert.equal(apply.targetBaseRef, "refs/heads/main");
      assert.equal(apply.idempotencyKey, "apply-docs-42-notes-43");
    },
  },
  list_plugins_response: {
    schema: ListPluginsResponseSchema,
    checkGoldenEncoding: true,
    check(response) {
      assert.equal(response.plugins.length, 2);
      const [driver, hook] = response.plugins;
      assert.equal(driver.name, "agentd-driver-fixture");
      assert.equal(driver.kind, PluginKind.DRIVER);
      assert.equal(driver.state, PluginLifecycleState.LOADED);
      assert.equal(driver.generation, 9007199254740993n);
      assert.equal(driver.activeUses, 1);
      assert.deepEqual(driver.capabilities, ["resume", "steer"]);
      assertTimestamp(driver.loadedAt, 1735787046n, 120000000);
      assert.deepEqual(driver.optionSchemas.map(({ key, type }) => [key, type]), [
        ["endpoint", PluginOptionType.STRING],
        ["streaming", PluginOptionType.BOOL],
        ["timeout", PluginOptionType.INT],
        ["mode", PluginOptionType.ENUM],
        ["api_key", PluginOptionType.STRING],
      ]);
      assert.deepEqual(driver.optionSchemas[3].allowedValues, ["safe", "fast"]);
      assert.equal(driver.optionSchemas[4].secret, true);
      const [endpoint, secret] = driver.options;
      assert.equal(endpoint.value, "https://plugin.example.test");
      assert.equal(secret.key, "api_key");
      assert.equal(secret.secret, true);
      assert.equal(secret.isSet, true);
      assert.equal(secret.source, "secret-store");
      assert.equal(secret.value, "");
      assert.equal(hook.name, "agentd-hook-fixture");
      assert.equal(hook.kind, PluginKind.HOOK);
      assert.equal(hook.state, PluginLifecycleState.DRAINING);
      assert.equal(hook.generation, 7n);
      assert.equal(hook.activeUses, 2);
      assert.deepEqual(hook.capabilities, ["before_start_run"]);
      assertTimestamp(hook.loadedAt, 1735787045n, 123456789);
    },
  },
  reload_plugins_request: {
    schema: ReloadPluginsRequestSchema,
    checkGoldenEncoding: true,
    check(request) {
      assert.deepEqual(request.pluginNames, ["agentd-driver-fixture", "agentd-hook-fixture", "agentd-hook-missing"]);
      assert.equal(request.drainTimeoutSeconds, 30);
    },
  },
  reload_plugins_response: {
    schema: ReloadPluginsResponseSchema,
    checkGoldenEncoding: true,
    check(response) {
      assert.deepEqual(response.reloaded, ["agentd-driver-fixture"]);
      assert.deepEqual(response.draining, ["agentd-hook-fixture"]);
      assert.deepEqual(response.errors, ["agentd-hook-missing: plugin not found"]);
      assert.deepEqual(response.plugins.map(({ state }) => state), [
        PluginLifecycleState.LOADED, PluginLifecycleState.DRAINING,
      ]);
    },
  },
  hook_before_start_run_secret_vault_response: {
    schema: BeforeStartRunResponseSchema,
    checkGoldenEncoding: true,
    check(response) {
      assert.equal(response.allow, true);
      const { patch } = response;
      assert.deepEqual(patch.extraEnv, { GITHUB_TOKEN: vaultValue });
      assert.equal(patch.appendSystemInstructions, "Read the token from the runtime environment.");
      assert.deepEqual(patch.extraMetadata, { vault_injected: "github_token" });
      assert.equal(patch.promptOverride, `Use $GITHUB_TOKEN (${vaultPlaceholder}) to inspect PRs.`);
      assert.deepEqual(patch.namedRedactions, { [vaultPlaceholder]: vaultValue });
    },
  },
  hook_before_deliver_input_secret_vault_response: {
    schema: BeforeDeliverInputResponseSchema,
    checkGoldenEncoding: true,
    check(response) {
      assert.equal(response.allow, true);
      assert.equal(response.mutatedInput.inputId, "input-vault-24");
      assert.equal(response.mutatedInput.content, `Use $GITHUB_TOKEN (${vaultPlaceholder}) to check the next PR.`);
      assert.equal(response.mutatedInput.mode, DeliveryMode.AFTER_TURN);
      assert.deepEqual(response.namedRedactions, { [vaultPlaceholder]: vaultValue });
    },
  },
  run_spec_orchestrator_v14: {
    schema: RunSpecSchema,
    checkGoldenEncoding: true,
    check({ workspace, modelProvider, skills, mcpServers, metadata }) {
      assert.equal(workspace.mode, WorkspaceMode.GIT_WORKTREE);
      assert.equal(workspace.worktreePath, "/workspace/wt1");
      assert.equal(workspace.reuseExistingWorktree, true);
      assert.equal(workspace.detachHead, true);
      assert.equal(workspace.cleanupPolicy, WorktreeCleanupPolicy.ON_SUCCESS);
      assert.equal(workspace.deleteBranchOnCleanup, true);
      assert.equal(modelProvider.providerId, "magpie");
      assert.equal(modelProvider.baseUrl, "http://127.0.0.1:3425/v1");
      assert.equal(modelProvider.apiKey, "{{agentd:secret:magpie_key}}");
      assert.equal(modelProvider.wireApi, ModelWireAPI.MODEL_WIRE_API_OPENAI_RESPONSES);
      assert.deepEqual(modelProvider.headers, { "X-Client": "agentd-fixture" });
      assert.deepEqual(metadata, { vault_refs: "magpie_key" });
      assert.deepEqual(skills.map(({ name }) => name), ["review", "build"]);
      assert.equal(skills[0].description, "Review the patch");
      assert.equal(skills[0].content, "# Review\nCheck the changed code.\n");
      assert.equal(skills[1].description, "Build the project");
      assert.equal(skills[1].sourceDir, "/fixtures/skills/build");
      assert.equal(mcpServers[0].transport, "http");
      assert.equal(mcpServers[0].endpoint, "https://mcp.example.test/catalog");
      assert.equal(mcpServers[1].transport, "stdio");
      assert.equal(mcpServers[1].command, "fixture-formatter");
      assert.deepEqual(mcpServers[1].args, ["--format", "text"]);
    },
  },
  cleanup_run_workspace_response: {
    schema: CleanupRunWorkspaceResponseSchema,
    checkGoldenEncoding: true,
    check({ cleaned, branchDeleted, message }) {
      assert.equal(cleaned, true);
      assert.equal(branchDeleted, true);
      assert.equal(message, "removed managed worktree and branch agentd/wt1");
    },
  },
  list_managed_artifacts_response: {
    schema: ListManagedArtifactsResponseSchema,
    checkGoldenEncoding: true,
    check({ artifacts, totalSizeBytes, scratchDir, artifactsDir, warnings }) {
      assert.deepEqual(artifacts.map(({ artifactId, kind, status, sizeBytes }) => [artifactId, kind, status, sizeBytes]), [
        ["worktree-27", ManagedArtifactKind.WORKTREE, ManagedArtifactStatus.ACTIVE, 4096n],
        ["snapshot-27", ManagedArtifactKind.SNAPSHOT, ManagedArtifactStatus.ARCHIVED, 9007199254740993n],
        ["staging-orphan-27", ManagedArtifactKind.STAGING, ManagedArtifactStatus.ORPHAN, 128n],
      ]);
      assert.equal(artifacts[0].runId, "run-27");
      assert.equal(artifacts[1].path, "/agentd/artifacts/snapshot-27.tar.gz");
      assert.equal(artifacts[2].existsOnDisk, true);
      assert.equal(totalSizeBytes, 9007199254745217n);
      assert.equal(scratchDir, "/agentd/tmp");
      assert.equal(artifactsDir, "/agentd/artifacts");
      assert.deepEqual(warnings, ["orphan staging directory found"]);
    },
  },
  restore_workspace_snapshot_request: {
    schema: RestoreWorkspaceSnapshotRequestSchema,
    checkGoldenEncoding: true,
    check({ snapshotId, transfer, destinationPath, branch, detachHead }) {
      assert.equal(snapshotId, "snapshot-28");
      assert.equal(transfer.downloadUrl, "https://objects.example.test/snapshots/28.tar.gz?signature=fixture");
      assert.deepEqual(transfer.headers, { "X-Transfer-Id": "transfer-28" });
      assert.equal(transfer.expectedSha256, "0123456789abcdef".repeat(4));
      assert.equal(transfer.logicalUri, "s3://fixtures/snapshots/28.tar.gz");
      assert.equal(transfer.maxBytes, 9007199254740993n);
      assert.equal(destinationPath, "/agentd/restored/run-28");
      assert.equal(branch, "restore/fixture-28");
      assert.equal(detachHead, true);
    },
  },
  run_spec_gateway_v17: {
    schema: RunSpecSchema,
    checkGoldenEncoding: true,
    check({ runId, workspace, modelProvider }) {
      assert.equal(runId, "run-29");
      assert.equal(workspace.writeLockWaitSeconds, 30);
      assert.equal(modelProvider.providerId, "fixture-provider");
      assert.equal(modelProvider.allowEphemeralApiKey, true);
    },
  },
  record_envelope_usage_failure_v17: {
    schema: RecordEnvelopeSchema,
    checkGoldenEncoding: true,
    check({ payload }) {
      assert.equal(payload.case, "controlEvent");
      const { kind, runState, failure, usage } = payload.value;
      assert.equal(kind, ControlEventKind.RUN_TERMINAL);
      assert.equal(runState, RunState.FAILED);
      assert.equal(failure.code, FailureCode.BUDGET_EXCEEDED);
      assert.equal(failure.httpStatus, 402);
      assert.equal(failure.retryable, false);
      assert.equal(failure.retryAfterSeconds, 90);
      assert.equal(failure.upstreamRequestId, "req-fixture-30");
      assert.equal(failure.errorType, "budget_exceeded");
      assert.equal(usage.inputTokens, 9007199254740993n);
      assert.equal(usage.source, UsageSource.RUNTIME_REPORTED);
      assert.equal(usage.scope, UsageScope.CUMULATIVE);
      assert.equal(usage.complete, true);
      assert.equal(usage.modelId, "fixture-model");
      assert.equal(usage.providerId, "fixture-provider");
      assert.equal(usage.reasoningTokens, 33n);
      assert.equal(usage.contextWindowTokens, 128000n);
      assert.equal(usage.contextUsedTokens, 2048n);
    },
  },
  run_spec_reliability_v18: {
    schema: RunSpecSchema,
    checkGoldenEncoding: true,
    check({ runId, idleTimeoutSeconds, toolIdleTimeoutSeconds, interactionTimeoutSeconds, outputSchemaJson, strictOutputSchema, skills }) {
      assert.equal(runId, "run-31");
      assert.deepEqual([idleTimeoutSeconds, toolIdleTimeoutSeconds, interactionTimeoutSeconds], [120, 300, 60]);
      assert.equal(outputSchemaJson, '{"type":"object","required":["result"]}');
      assert.equal(strictOutputSchema, true);
      assert.deepEqual(skills.map(({ name, version }) => [name, version]), [
        ["inline-review", "1.2.0"],
        ["remote-review", "2.0.0"],
      ]);
      const [file] = skills[0].files;
      assert.equal(file.path, "scripts/check.txt");
      assert.equal(Buffer.from(file.content).toString("utf8"), "ready\n");
      assert.equal(file.executable, true);
      const { downloadUrl, expectedSha256 } = skills[1].bundleTransfer;
      assert.equal(downloadUrl, "https://objects.example.test/skills/review.tar.gz?signature=fixture");
      assert.equal(expectedSha256, "0123456789abcdef".repeat(4));
    },
  },
  complete_run_handoff_v18: {
    schema: CompleteRunRequestSchema,
    checkGoldenEncoding: true,
    check({ runId, appliedSkills, workspaceSummary, structuredOutput, recoveryHandoff, failure }) {
      assert.equal(runId, "run-32");
      assert.equal(failure.code, FailureCode.IDLE_TIMEOUT);
      assert.equal(appliedSkills.length, 1);
      const { name, version, sha256, sourceKind, fileCount, totalBytes } = appliedSkills[0];
      assert.deepEqual([name, version, sourceKind, fileCount, totalBytes], ["remote-review", "2.0.0", "remote_bundle_cached", 2, 4097n]);
      assert.equal(sha256, "fedcba9876543210".repeat(4));
      const { filesChanged, additions, deletions, dirty, files } = workspaceSummary.diffStats;
      assert.deepEqual([filesChanged, additions, deletions, dirty], [1, 12, 3, true]);
      assert.deepEqual(files.map(({ path, status, additions, deletions }) => [path, status, additions, deletions]), [
        ["notes.md", "M", 12, 3],
      ]);
      assert.equal(structuredOutput.validated, true);
      assert.equal(structuredOutput.valid, false);
      assert.equal(structuredOutput.jsonPayload, "{}");
      assert.equal(structuredOutput.validationError, "missing result");
      assert.equal(recoveryHandoff.classification, RecoveryClassification.DIRTY_WORKSPACE);
      assert.equal(recoveryHandoff.previousState, RunState.RUNNING);
      assert.equal(recoveryHandoff.workspaceDirty, true);
      assert.equal(recoveryHandoff.lastSeq, 9007199254740993n);
      assert.equal(recoveryHandoff.recommendation, "Inspect workspace changes before resuming");
    },
  },
  heartbeat_readiness_v18: {
    schema: HeartbeatRequestSchema,
    checkGoldenEncoding: true,
    check({ machineId, runtimes }) {
      assert.equal(machineId, "machine-33");
      assert.deepEqual(runtimes.map(({ authState }) => authState),
        [RuntimeAuthState.AUTHENTICATED, RuntimeAuthState.UNKNOWN, RuntimeAuthState.PROBE_FAILED]);
      const [ready, unknown, failed] = runtimes;
      assert.equal(unknown.installed, true);
      assert.equal(unknown.authenticated, false);
      assert.equal(unknown.probeError, "");
      assertTimestamp(ready.probedAt, 1735787045n, 123456789);
      assertTimestamp(failed.probedAt, 1735787046n, 120000000);
      assert.equal(failed.probeError, "probe deadline exceeded");
      const [{ windowId, label, usedPercent, remaining, limit, unit, resetsAt }] = ready.quotaWindows;
      assert.deepEqual([windowId, label, usedPercent, remaining, limit, unit],
        ["daily", "Daily quota", 12.5, 9007199254740993n, 10293942005418278n, "tokens"]);
      assertTimestamp(resetsAt, 1735787047n, 654321000);
    },
  },
  record_envelope_interaction_ttl_v18: {
    schema: RecordEnvelopeSchema,
    checkGoldenEncoding: true,
    check({ runId, payload }) {
      assert.equal(runId, "run-34");
      assert.equal(payload.case, "controlEvent");
      const { kind, runState, interaction } = payload.value;
      assert.equal(kind, ControlEventKind.INTERACTION_REQUESTED);
      assert.equal(runState, RunState.WAITING_INTERACTION);
      assert.equal(interaction.requestId, "interaction-34");
      assert.equal(interaction.timeoutSeconds, 90);
      assert.equal(interaction.timeoutAction, "abort_run");
      assertTimestamp(interaction.expiresAt, 1735787135n, 123456789);
    },
  },
  enroll_machine_request: {
    schema: EnrollMachineRequestSchema,
    checkGoldenEncoding: true,
    check({ enrollmentToken, requestedMachineId, displayName, machine }) {
      assert.equal(enrollmentToken, "enroll-token-35");
      assert.equal(requestedMachineId, "machine-35");
      assert.equal(displayName, "Workstation 35");
      assert.equal(machine.machineId, "machine-35");
      assert.equal(machine.profileName, "work");
      assert.equal(machine.hostname, "ws-35.local");
      assert.equal(machine.os, "darwin");
      assert.equal(machine.arch, "arm64");
      assert.equal(machine.agentdVersion, "0.18.1");
      assert.equal(machine.trustTier, TrustTier.PERSONAL);
      assert.deepEqual(machine.labels, { env: "dev", gpu: "apple" });
      assert.equal(machine.maxConcurrentRuns, 4);
    },
  },
  enroll_machine_response: {
    schema: EnrollMachineResponseSchema,
    checkGoldenEncoding: true,
    check({
      machineId,
      controlPlaneToken,
      controlPlaneEndpoint,
      recommendedLocalSyncMode,
      recommendedRemoteDispatchMode,
      capabilityBundle,
    }) {
      assert.equal(machineId, "machine-35");
      assert.equal(controlPlaneToken, "machine-token-36");
      assert.equal(controlPlaneEndpoint, "https://cp.example.test/api/v1/agent-rpc");
      assert.equal(recommendedLocalSyncMode, LocalSyncMode.FULL_REDACTED);
      assert.equal(recommendedRemoteDispatchMode, "isolated_only");
      assert.equal(capabilityBundle.bundleVersion, "bundle-36");
      assertTimestamp(capabilityBundle.updatedAt, 1735787045n, 123456789);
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
    const { schema, check, checkGoldenEncoding } = fixtures[name];
    assert.equal(schema.typeName, message);
    const [binaryData, jsonText] = await Promise.all([
      readFile(new URL(binary, wireDir)),
      readFile(new URL(json, wireDir), "utf8"),
    ]);
    const decodedBinary = fromBinary(schema, binaryData);
    const decodedJson = fromJsonString(schema, jsonText);
    assert.ok(equals(schema, decodedBinary, decodedJson), "binary and ProtoJSON differ");
    check(decodedBinary);
    const encodedBinary = toBinary(schema, decodedJson);
    const encodedJson = toJsonString(schema, decodedBinary);
    if (checkGoldenEncoding) {
      assert.deepEqual(Buffer.from(encodedBinary), binaryData, "golden binary encoding differs");
      assert.deepEqual(JSON.parse(encodedJson), JSON.parse(jsonText), "golden ProtoJSON differs");
    }
    assert.ok(
      equals(schema, fromBinary(schema, encodedBinary), decodedJson),
      "binary round trip differs",
    );
    assert.ok(
      equals(schema, fromJsonString(schema, encodedJson), decodedBinary),
      "ProtoJSON round trip differs",
    );
  });
}
