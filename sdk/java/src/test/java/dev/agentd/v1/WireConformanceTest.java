package dev.agentd.v1;

import com.google.gson.JsonParser;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

class WireConformanceTest {
    private static final Path WIRE_DIR = Path.of("..", "..", "testdata", "wire");
    private static final String BINARY_SUFFIX = ".binpb";
    private static final String VAULT_PLACEHOLDER = "{{agentd:secret:github_token}}";
    private static final String VAULT_VALUE = "fixture-secret-value-1";

    private static final Map<String, Fixture<?>> FIXTURES = Map.ofEntries(
            Map.entry("record_envelope_semantic", new Fixture<>(RecordEnvelope.parser(), WireConformanceTest::assertSemantic)),
            Map.entry("record_envelope_control", new Fixture<>(RecordEnvelope.parser(), WireConformanceTest::assertControl)),
            Map.entry("run_spec_hybrid", new Fixture<>(RunSpec.parser(), WireConformanceTest::assertHybridRun)),
            Map.entry("command_envelope_deliver", new Fixture<>(CommandEnvelope.parser(), WireConformanceTest::assertDeliver)),
            Map.entry("capability_bundle", new Fixture<>(CapabilityBundle.parser(), WireConformanceTest::assertBundle)),
            Map.entry("sync_local_run_request", new Fixture<>(SyncLocalRunRequest.parser(), WireConformanceTest::assertSync)),
            Map.entry("daemon_event", new Fixture<>(DaemonEvent.parser(), WireConformanceTest::assertDaemonEvent)),
            Map.entry("compact_run_request", new Fixture<>(CompactRunRequest.parser(), WireConformanceTest::assertCompact)),
            Map.entry("multimodal_run_spec", new Fixture<>(RunSpec.parser(), WireConformanceTest::assertMultimodalRun)),
            Map.entry("fork_run_request", new Fixture<>(ForkRunRequest.parser(), WireConformanceTest::assertFork)),
            Map.entry("list_runtime_sessions_response",
                    new Fixture<>(ListRuntimeSessionsResponse.parser(), WireConformanceTest::assertRuntimeSessions)),
            Map.entry("daemon_heartbeat_disabled",
                    new Fixture<>(GetStatusResponse.parser(), status -> {
                        assertTrue(status.hasHeartbeatProbeLevel());
                        assertEquals(ProbeLevel.PROBE_LEVEL_UNSPECIFIED, status.getHeartbeatProbeLevel());
                        assertFalse(GetStatusResponse.getDefaultInstance().hasHeartbeatProbeLevel());
                    })),
            Map.entry("probe_runtimes_response",
                    new Fixture<>(ProbeRuntimesResponse.parser(), WireConformanceTest::assertRuntimes)),
            Map.entry("workspace_plugin_spec",
                    new Fixture<>(WorkspaceSpec.parser(), WireConformanceTest::assertWorkspacePlugin)),
            Map.entry("hook_before_start_run_response",
                    new Fixture<>(BeforeStartRunResponse.parser(), WireConformanceTest::assertBeforeStartRun)),
            Map.entry("hook_evaluate_interaction_response",
                    new Fixture<>(EvaluateInteractionResponse.parser(), WireConformanceTest::assertInteractionHook)),
            Map.entry("shadow_worktree_run_spec", new Fixture<>(RunSpec.parser(), WireConformanceTest::assertShadowRun)),
            Map.entry("get_run_diff_response",
                    new Fixture<>(GetRunDiffResponse.parser(), WireConformanceTest::assertRunDiff)),
            Map.entry("check_merge_workspaces_response",
                    new Fixture<>(CheckMergeWorkspacesResponse.parser(), WireConformanceTest::assertMergeCheck)),
            Map.entry("apply_workspace_merge_request",
                    new Fixture<>(ApplyWorkspaceMergeRequest.parser(), WireConformanceTest::assertMergeApply)),
            Map.entry("list_plugins_response",
                    new Fixture<>(ListPluginsResponse.parser(), WireConformanceTest::assertPlugins, true)),
            Map.entry("reload_plugins_request",
                    new Fixture<>(ReloadPluginsRequest.parser(), WireConformanceTest::assertReloadRequest, true)),
            Map.entry("reload_plugins_response",
                    new Fixture<>(ReloadPluginsResponse.parser(), WireConformanceTest::assertReloadResponse, true)),
            Map.entry("hook_before_start_run_secret_vault_response",
                    new Fixture<>(BeforeStartRunResponse.parser(), WireConformanceTest::assertVaultBeforeStartRun, true)),
            Map.entry("hook_before_deliver_input_secret_vault_response",
                    new Fixture<>(BeforeDeliverInputResponse.parser(), WireConformanceTest::assertVaultBeforeDeliverInput, true)),
            Map.entry("run_spec_orchestrator_v14",
                    new Fixture<>(RunSpec.parser(), WireConformanceTest::assertOrchestratorRun, true)),
            Map.entry("cleanup_run_workspace_response",
                    new Fixture<>(CleanupRunWorkspaceResponse.parser(), WireConformanceTest::assertWorkspaceCleanup, true)),
            Map.entry("list_managed_artifacts_response",
                    new Fixture<>(ListManagedArtifactsResponse.parser(), WireConformanceTest::assertManagedArtifacts, true)),
            Map.entry("restore_workspace_snapshot_request",
                    new Fixture<>(RestoreWorkspaceSnapshotRequest.parser(), WireConformanceTest::assertRestoreSnapshot, true)),
            Map.entry("run_spec_gateway_v17",
                    new Fixture<>(RunSpec.parser(), WireConformanceTest::assertGatewayRun, true)),
            Map.entry("record_envelope_usage_failure_v17",
                    new Fixture<>(RecordEnvelope.parser(), WireConformanceTest::assertUsageFailure, true)),
            Map.entry("run_spec_reliability_v18",
                    new Fixture<>(RunSpec.parser(), WireConformanceTest::assertReliabilityRun, true)),
            Map.entry("complete_run_handoff_v18",
                    new Fixture<>(CompleteRunRequest.parser(), WireConformanceTest::assertCompleteHandoff, true)),
            Map.entry("heartbeat_readiness_v18",
                    new Fixture<>(HeartbeatRequest.parser(), WireConformanceTest::assertHeartbeatReadiness, true)),
            Map.entry("record_envelope_interaction_ttl_v18",
                    new Fixture<>(RecordEnvelope.parser(), WireConformanceTest::assertInteractionTtl, true)),
            Map.entry("enroll_machine_request",
                    new Fixture<>(EnrollMachineRequest.parser(), WireConformanceTest::assertEnrollRequest, true)),
            Map.entry("enroll_machine_response",
                    new Fixture<>(EnrollMachineResponse.parser(), WireConformanceTest::assertEnrollResponse, true)));

    private static void assertReliabilityRun(RunSpec run) {
        assertEquals("run-31", run.getRunId());
        assertEquals(120, run.getIdleTimeoutSeconds());
        assertEquals(300, run.getToolIdleTimeoutSeconds());
        assertEquals(60, run.getInteractionTimeoutSeconds());
        assertEquals("{\"type\":\"object\",\"required\":[\"result\"]}", run.getOutputSchemaJson());
        assertTrue(run.getStrictOutputSchema());
        assertEquals(List.of("inline-review", "remote-review"),
                run.getSkillsList().stream().map(SkillSpec::getName).toList());
        assertEquals(List.of("1.2.0", "2.0.0"), run.getSkillsList().stream().map(SkillSpec::getVersion).toList());
        var file = run.getSkills(0).getFiles(0);
        assertEquals("scripts/check.txt", file.getPath());
        assertEquals("ready\n", file.getContent().toStringUtf8());
        assertTrue(file.getExecutable());
        var bundle = run.getSkills(1).getBundleTransfer();
        assertEquals("https://objects.example.test/skills/review.tar.gz?signature=fixture", bundle.getDownloadUrl());
        assertEquals("0123456789abcdef".repeat(4), bundle.getExpectedSha256());
    }

    private static void assertCompleteHandoff(CompleteRunRequest run) {
        assertEquals("run-32", run.getRunId());
        assertEquals(FailureCode.FAILURE_CODE_IDLE_TIMEOUT, run.getFailure().getCode());
        assertEquals(1, run.getAppliedSkillsCount());
        var receipt = run.getAppliedSkills(0);
        assertEquals("remote-review", receipt.getName());
        assertEquals("2.0.0", receipt.getVersion());
        assertEquals("fedcba9876543210".repeat(4), receipt.getSha256());
        assertEquals("remote_bundle_cached", receipt.getSourceKind());
        assertEquals(2, receipt.getFileCount());
        assertEquals(4097L, receipt.getTotalBytes());
        var diff = run.getWorkspaceSummary().getDiffStats();
        assertEquals(1, diff.getFilesChanged());
        assertEquals(12, diff.getAdditions());
        assertEquals(3, diff.getDeletions());
        assertTrue(diff.getDirty());
        assertEquals(1, diff.getFilesCount());
        var file = diff.getFiles(0);
        assertEquals("notes.md", file.getPath());
        assertEquals("M", file.getStatus());
        assertEquals(12, file.getAdditions());
        assertEquals(3, file.getDeletions());
        var output = run.getStructuredOutput();
        assertTrue(output.getValidated());
        assertFalse(output.getValid());
        assertEquals("{}", output.getJsonPayload());
        assertEquals("missing result", output.getValidationError());
        var handoff = run.getRecoveryHandoff();
        assertEquals(RecoveryClassification.RECOVERY_CLASSIFICATION_DIRTY_WORKSPACE, handoff.getClassification());
        assertEquals(RunState.RUN_STATE_RUNNING, handoff.getPreviousState());
        assertTrue(handoff.getWorkspaceDirty());
        assertEquals(9007199254740993L, handoff.getLastSeq());
        assertEquals("Inspect workspace changes before resuming", handoff.getRecommendation());
    }

    private static void assertHeartbeatReadiness(HeartbeatRequest heartbeat) {
        assertEquals("machine-33", heartbeat.getMachineId());
        assertEquals(3, heartbeat.getRuntimesCount());
        var ready = heartbeat.getRuntimes(0);
        assertEquals(RuntimeAuthState.RUNTIME_AUTH_STATE_AUTHENTICATED, ready.getAuthState());
        assertTimestamp(ready.getProbedAt(), 1735787045L, 123456789);
        assertEquals(1, ready.getQuotaWindowsCount());
        var quota = ready.getQuotaWindows(0);
        assertEquals("daily", quota.getWindowId());
        assertEquals("Daily quota", quota.getLabel());
        assertEquals(12.5, quota.getUsedPercent());
        assertEquals(9007199254740993L, quota.getRemaining());
        assertEquals(10293942005418278L, quota.getLimit());
        assertEquals("tokens", quota.getUnit());
        assertTimestamp(quota.getResetsAt(), 1735787047L, 654321000);
        var unknown = heartbeat.getRuntimes(1);
        assertEquals(RuntimeAuthState.RUNTIME_AUTH_STATE_UNKNOWN, unknown.getAuthState());
        assertTrue(unknown.getInstalled());
        assertEquals(false, unknown.getAuthenticated());
        assertEquals("", unknown.getProbeError());
        var failed = heartbeat.getRuntimes(2);
        assertEquals(RuntimeAuthState.RUNTIME_AUTH_STATE_PROBE_FAILED, failed.getAuthState());
        assertEquals("probe deadline exceeded", failed.getProbeError());
        assertTimestamp(failed.getProbedAt(), 1735787046L, 120000000);
    }

    private static void assertInteractionTtl(RecordEnvelope record) {
        assertEquals("run-34", record.getRunId());
        assertTrue(record.hasControlEvent());
        var event = record.getControlEvent();
        assertEquals(ControlEventKind.CONTROL_EVENT_KIND_INTERACTION_REQUESTED, event.getKind());
        assertEquals(RunState.RUN_STATE_WAITING_INTERACTION, event.getRunState());
        var interaction = event.getInteraction();
        assertEquals("interaction-34", interaction.getRequestId());
        assertEquals(90, interaction.getTimeoutSeconds());
        assertEquals("abort_run", interaction.getTimeoutAction());
        assertTimestamp(interaction.getExpiresAt(), 1735787135L, 123456789);
    }

    private static void assertEnrollRequest(EnrollMachineRequest req) {
        assertEquals("enroll-token-35", req.getEnrollmentToken());
        assertEquals("machine-35", req.getRequestedMachineId());
        assertEquals("Workstation 35", req.getDisplayName());
        var machine = req.getMachine();
        assertEquals("machine-35", machine.getMachineId());
        assertEquals("work", machine.getProfileName());
        assertEquals("ws-35.local", machine.getHostname());
        assertEquals("darwin", machine.getOs());
        assertEquals("arm64", machine.getArch());
        assertEquals("0.18.1", machine.getAgentdVersion());
        assertEquals(TrustTier.TRUST_TIER_PERSONAL, machine.getTrustTier());
        assertEquals(Map.of("env", "dev", "gpu", "apple"), machine.getLabelsMap());
        assertEquals(4, machine.getMaxConcurrentRuns());
    }

    private static void assertEnrollResponse(EnrollMachineResponse resp) {
        assertEquals("machine-35", resp.getMachineId());
        assertEquals("machine-token-36", resp.getControlPlaneToken());
        assertEquals("https://cp.example.test/api/v1/agent-rpc", resp.getControlPlaneEndpoint());
        assertEquals(LocalSyncMode.LOCAL_SYNC_MODE_FULL_REDACTED, resp.getRecommendedLocalSyncMode());
        assertEquals("isolated_only", resp.getRecommendedRemoteDispatchMode());
        assertEquals("bundle-36", resp.getCapabilityBundle().getBundleVersion());
        assertTimestamp(resp.getCapabilityBundle().getUpdatedAt(), 1735787045L, 123456789);
    }

    private static void assertGatewayRun(RunSpec run) {
        assertEquals("run-29", run.getRunId());
        assertEquals(30, run.getWorkspace().getWriteLockWaitSeconds());
        assertEquals("fixture-provider", run.getModelProvider().getProviderId());
        assertTrue(run.getModelProvider().getAllowEphemeralApiKey());
    }

    private static void assertUsageFailure(RecordEnvelope record) {
        assertTrue(record.hasControlEvent());
        var event = record.getControlEvent();
        assertEquals(ControlEventKind.CONTROL_EVENT_KIND_RUN_TERMINAL, event.getKind());
        assertEquals(RunState.RUN_STATE_FAILED, event.getRunState());
        var failure = event.getFailure();
        assertEquals(FailureCode.FAILURE_CODE_BUDGET_EXCEEDED, failure.getCode());
        assertEquals(402, failure.getHttpStatus());
        assertFalse(failure.getRetryable());
        assertEquals(90, failure.getRetryAfterSeconds());
        assertEquals("req-fixture-30", failure.getUpstreamRequestId());
        assertEquals("budget_exceeded", failure.getErrorType());
        var usage = event.getUsage();
        assertEquals(9007199254740993L, usage.getInputTokens());
        assertEquals(UsageSource.USAGE_SOURCE_RUNTIME_REPORTED, usage.getSource());
        assertEquals(UsageScope.USAGE_SCOPE_CUMULATIVE, usage.getScope());
        assertTrue(usage.getComplete());
        assertEquals("fixture-model", usage.getModelId());
        assertEquals("fixture-provider", usage.getProviderId());
        assertEquals(33L, usage.getReasoningTokens());
        assertEquals(128000L, usage.getContextWindowTokens());
        assertEquals(2048L, usage.getContextUsedTokens());
    }

    private static void assertManagedArtifacts(ListManagedArtifactsResponse response) {
        var artifacts = response.getArtifactsList();
        assertEquals(List.of("worktree-27", "snapshot-27", "staging-orphan-27"),
                artifacts.stream().map(ManagedArtifact::getArtifactId).toList());
        assertEquals(List.of(ManagedArtifactKind.MANAGED_ARTIFACT_KIND_WORKTREE,
                ManagedArtifactKind.MANAGED_ARTIFACT_KIND_SNAPSHOT, ManagedArtifactKind.MANAGED_ARTIFACT_KIND_STAGING),
                artifacts.stream().map(ManagedArtifact::getKind).toList());
        assertEquals(List.of(ManagedArtifactStatus.MANAGED_ARTIFACT_STATUS_ACTIVE,
                ManagedArtifactStatus.MANAGED_ARTIFACT_STATUS_ARCHIVED, ManagedArtifactStatus.MANAGED_ARTIFACT_STATUS_ORPHAN),
                artifacts.stream().map(ManagedArtifact::getStatus).toList());
        assertEquals(List.of(4096L, 9007199254740993L, 128L), artifacts.stream().map(ManagedArtifact::getSizeBytes).toList());
        assertEquals("run-27", artifacts.get(0).getRunId());
        assertEquals("/agentd/artifacts/snapshot-27.tar.gz", artifacts.get(1).getPath());
        assertTrue(artifacts.get(2).getExistsOnDisk());
        assertEquals(9007199254745217L, response.getTotalSizeBytes());
        assertEquals("/agentd/tmp", response.getScratchDir());
        assertEquals("/agentd/artifacts", response.getArtifactsDir());
        assertEquals(List.of("orphan staging directory found"), response.getWarningsList());
    }

    private static void assertRestoreSnapshot(RestoreWorkspaceSnapshotRequest request) {
        var transfer = request.getTransfer();
        assertEquals("snapshot-28", request.getSnapshotId());
        assertEquals("https://objects.example.test/snapshots/28.tar.gz?signature=fixture", transfer.getDownloadUrl());
        assertEquals(Map.of("X-Transfer-Id", "transfer-28"), transfer.getHeadersMap());
        assertEquals("0123456789abcdef".repeat(4), transfer.getExpectedSha256());
        assertEquals("s3://fixtures/snapshots/28.tar.gz", transfer.getLogicalUri());
        assertEquals(9007199254740993L, transfer.getMaxBytes());
        assertEquals("/agentd/restored/run-28", request.getDestinationPath());
        assertEquals("restore/fixture-28", request.getBranch());
        assertTrue(request.getDetachHead());
    }

    private static void assertOrchestratorRun(RunSpec run) {
        var workspace = run.getWorkspace();
        assertEquals(WorkspaceMode.WORKSPACE_MODE_GIT_WORKTREE, workspace.getMode());
        assertEquals("/workspace/wt1", workspace.getWorktreePath());
        assertTrue(workspace.getReuseExistingWorktree());
        assertTrue(workspace.getDetachHead());
        assertEquals(WorktreeCleanupPolicy.WORKTREE_CLEANUP_POLICY_ON_SUCCESS, workspace.getCleanupPolicy());
        assertTrue(workspace.getDeleteBranchOnCleanup());
        var provider = run.getModelProvider();
        assertEquals("magpie", provider.getProviderId());
        assertEquals("http://127.0.0.1:3425/v1", provider.getBaseUrl());
        assertEquals("{{agentd:secret:magpie_key}}", provider.getApiKey());
        assertEquals(ModelWireAPI.MODEL_WIRE_API_OPENAI_RESPONSES, provider.getWireApi());
        assertEquals(Map.of("X-Client", "agentd-fixture"), provider.getHeadersMap());
        assertEquals(Map.of("vault_refs", "magpie_key"), run.getMetadataMap());
        assertEquals(List.of("review", "build"), run.getSkillsList().stream().map(SkillSpec::getName).toList());
        assertEquals("Review the patch", run.getSkills(0).getDescription());
        assertEquals("# Review\nCheck the changed code.\n", run.getSkills(0).getContent());
        assertEquals("Build the project", run.getSkills(1).getDescription());
        assertEquals("/fixtures/skills/build", run.getSkills(1).getSourceDir());
        assertEquals("http", run.getMcpServers(0).getTransport());
        assertEquals("https://mcp.example.test/catalog", run.getMcpServers(0).getEndpoint());
        assertEquals("stdio", run.getMcpServers(1).getTransport());
        assertEquals("fixture-formatter", run.getMcpServers(1).getCommand());
        assertEquals(List.of("--format", "text"), run.getMcpServers(1).getArgsList());
    }

    private static void assertWorkspaceCleanup(CleanupRunWorkspaceResponse response) {
        assertTrue(response.getCleaned());
        assertTrue(response.getBranchDeleted());
        assertEquals("removed managed worktree and branch agentd/wt1", response.getMessage());
    }

    private static void assertVaultBeforeStartRun(BeforeStartRunResponse response) {
        assertTrue(response.getAllow());
        assertTrue(response.hasPatch());
        RunSpecPatch patch = response.getPatch();
        assertEquals(Map.of("GITHUB_TOKEN", VAULT_VALUE), patch.getExtraEnvMap());
        assertEquals("Read the token from the runtime environment.", patch.getAppendSystemInstructions());
        assertEquals(Map.of("vault_injected", "github_token"), patch.getExtraMetadataMap());
        assertEquals("Use $GITHUB_TOKEN (" + VAULT_PLACEHOLDER + ") to inspect PRs.", patch.getPromptOverride());
        assertEquals(Map.of(VAULT_PLACEHOLDER, VAULT_VALUE), patch.getNamedRedactionsMap());
    }

    private static void assertVaultBeforeDeliverInput(BeforeDeliverInputResponse response) {
        assertTrue(response.getAllow());
        assertTrue(response.hasMutatedInput());
        DeliverInputCommand input = response.getMutatedInput();
        assertEquals("input-vault-24", input.getInputId());
        assertEquals("Use $GITHUB_TOKEN (" + VAULT_PLACEHOLDER + ") to check the next PR.", input.getContent());
        assertEquals(DeliveryMode.DELIVERY_MODE_AFTER_TURN, input.getMode());
        assertEquals(Map.of(VAULT_PLACEHOLDER, VAULT_VALUE), response.getNamedRedactionsMap());
    }

    private static void assertMergeApply(ApplyWorkspaceMergeRequest request) {
        assertEquals(List.of("run-docs-42", "run-notes-43"), request.getRunIdsList());
        assertEquals("0123456789abcdef0123456789abcdef01234567", request.getExpectedMergedTreeSha());
        assertEquals("refs/heads/main", request.getTargetBaseRef());
        assertEquals("apply-docs-42-notes-43", request.getIdempotencyKey());
    }

    private static void assertPlugins(ListPluginsResponse response) {
        assertEquals(2, response.getPluginsCount());
        var driver = response.getPlugins(0);
        assertEquals("agentd-driver-fixture", driver.getName());
        assertEquals(PluginKind.PLUGIN_KIND_DRIVER, driver.getKind());
        assertEquals(PluginLifecycleState.PLUGIN_LIFECYCLE_STATE_LOADED, driver.getState());
        assertEquals(9007199254740993L, driver.getGeneration());
        assertEquals(1, driver.getActiveUses());
        assertEquals(List.of("resume", "steer"), driver.getCapabilitiesList());
        assertTimestamp(driver.getLoadedAt(), 1735787046L, 120000000);
        var schemas = driver.getOptionSchemasList();
        assertEquals(List.of("endpoint", "streaming", "timeout", "mode", "api_key"),
                schemas.stream().map(PluginOptionSchema::getKey).toList());
        assertEquals(List.of(PluginOptionType.PLUGIN_OPTION_TYPE_STRING, PluginOptionType.PLUGIN_OPTION_TYPE_BOOL,
                PluginOptionType.PLUGIN_OPTION_TYPE_INT, PluginOptionType.PLUGIN_OPTION_TYPE_ENUM,
                PluginOptionType.PLUGIN_OPTION_TYPE_STRING),
                schemas.stream().map(PluginOptionSchema::getType).toList());
        assertEquals(List.of("safe", "fast"), schemas.get(3).getAllowedValuesList());
        assertTrue(schemas.get(4).getSecret());
        assertEquals("https://plugin.example.test", driver.getOptions(0).getValue());
        var secret = driver.getOptions(1);
        assertEquals("api_key", secret.getKey());
        assertTrue(secret.getSecret());
        assertTrue(secret.getIsSet());
        assertEquals("secret-store", secret.getSource());
        assertEquals("", secret.getValue());

        var hook = response.getPlugins(1);
        assertEquals("agentd-hook-fixture", hook.getName());
        assertEquals(PluginKind.PLUGIN_KIND_HOOK, hook.getKind());
        assertEquals(PluginLifecycleState.PLUGIN_LIFECYCLE_STATE_DRAINING, hook.getState());
        assertEquals(7L, hook.getGeneration());
        assertEquals(2, hook.getActiveUses());
        assertEquals(List.of("before_start_run"), hook.getCapabilitiesList());
        assertTimestamp(hook.getLoadedAt(), 1735787045L, 123456789);
    }

    private static void assertReloadRequest(ReloadPluginsRequest request) {
        assertEquals(List.of("agentd-driver-fixture", "agentd-hook-fixture", "agentd-hook-missing"),
                request.getPluginNamesList());
        assertEquals(30, request.getDrainTimeoutSeconds());
    }

    private static void assertReloadResponse(ReloadPluginsResponse response) {
        assertEquals(List.of("agentd-driver-fixture"), response.getReloadedList());
        assertEquals(List.of("agentd-hook-fixture"), response.getDrainingList());
        assertEquals(List.of("agentd-hook-missing: plugin not found"), response.getErrorsList());
        assertEquals(List.of(PluginLifecycleState.PLUGIN_LIFECYCLE_STATE_LOADED,
                PluginLifecycleState.PLUGIN_LIFECYCLE_STATE_DRAINING),
                response.getPluginsList().stream().map(PluginRuntimeStatus::getState).toList());
    }

    @TestFactory
    List<DynamicTest> wireFixtures() throws IOException {
        List<String> discoveredNames;
        try (var files = Files.list(WIRE_DIR)) {
            discoveredNames = files.map(path -> path.getFileName().toString())
                    .filter(name -> name.endsWith(BINARY_SUFFIX))
                    .map(name -> name.substring(0, name.length() - BINARY_SUFFIX.length()))
                    .sorted()
                    .toList();
        }
        assertEquals(FIXTURES.keySet().stream().sorted().toList(), discoveredNames, "binary fixture names");
        return discoveredNames.stream()
                .map(name -> dynamicTest(name, () -> FIXTURES.get(name).verify(name)))
                .toList();
    }

    private record Fixture<T extends Message>(Parser<T> parser, Consumer<T> assertFields, boolean checkGoldenEncoding) {
        Fixture(Parser<T> parser, Consumer<T> assertFields) {
            this(parser, assertFields, false);
        }

        void verify(String name) throws IOException {
            byte[] binary = Files.readAllBytes(WIRE_DIR.resolve(name + BINARY_SUFFIX));
            String json = Files.readString(WIRE_DIR.resolve(name + ".json"));
            T fromBinary = parser.parseFrom(binary);
            var jsonBuilder = fromBinary.newBuilderForType();
            JsonFormat.parser().merge(json, jsonBuilder);
            Message fromJson = jsonBuilder.build();

            assertEquals(fromBinary, fromJson, "binary and ProtoJSON");
            assertFields.accept(fromBinary);
            byte[] encodedBinary = fromJson.toByteArray();
            String encodedJson = JsonFormat.printer().print(fromBinary);
            if (checkGoldenEncoding) {
                assertArrayEquals(binary, encodedBinary, "golden binary encoding");
                assertEquals(JsonParser.parseString(json), JsonParser.parseString(encodedJson), "golden ProtoJSON");
            }
            assertEquals(fromJson, parser.parseFrom(encodedBinary), "binary round trip");

            var roundTrip = fromBinary.newBuilderForType();
            JsonFormat.parser().merge(encodedJson, roundTrip);
            assertEquals(fromBinary, roundTrip.build(), "ProtoJSON round trip");
        }
    }

    private static void assertSemantic(RecordEnvelope record) {
        assertEquals("9223372036854775809", Long.toUnsignedString(record.getSeq()));
        assertEquals("stream-1", record.getParentStreamId());
        assertTimestamp(record.getObservedAt(), 1735787045L, 123456789);
        assertEquals(List.of("agent-parent", "agent-child"), record.getAgentPathList());
        assertTrue(record.getRedacted());
        assertTrue(record.hasSemanticEvent());
        var event = record.getSemanticEvent();
        assertEquals(SemanticEventKind.SEMANTIC_EVENT_KIND_USER_INPUT, event.getKind());
        assertEquals("复查配置 [REDACTED]", event.getText());
        assertActor(event.getSender());
        assertEquals(Map.of("channel", "chat", "format", "plain"), event.getAttributesMap());
    }

    private static void assertControl(RecordEnvelope record) {
        assertEquals(42L, record.getSeq());
        assertFalse(record.getRedacted());
        assertTrue(record.hasControlEvent());
        var event = record.getControlEvent();
        assertEquals(ControlEventKind.CONTROL_EVENT_KIND_INTERACTION_REQUESTED, event.getKind());
        assertEquals(RunState.RUN_STATE_WAITING_INTERACTION, event.getRunState());
        assertUsage(event.getUsage());
        assertEquals("request-9", event.getInteraction().getRequestId());
        assertEquals(List.of("markdown", "text"), event.getInteraction().getOptionsList());
        assertTrue(event.getInteraction().getAllowMultiSelect());
        assertFalse(event.getInteraction().getAllowFreeText());
        assertEquals(FailureCode.FAILURE_CODE_RATE_LIMITED, event.getFailure().getCode());
        assertTrue(event.getFailure().getRetryable());
        assertEquals(Map.of("retryAfterSeconds", "30"), event.getFailure().getDetailsMap());
    }

    private static void assertHybridRun(RunSpec run) {
        assertEquals(CollaborationMode.COLLABORATION_MODE_SHARED, run.getCollaborationMode());
        assertEquals(LocalSyncMode.LOCAL_SYNC_MODE_FULL_REDACTED, run.getLocalSyncMode());
        var workspace = run.getWorkspace();
        assertEquals(WorkspaceMode.WORKSPACE_MODE_DOCKER, workspace.getMode());
        assertEquals("fixture-runner:1", workspace.getContainerImage());
        assertEquals("/workspace", workspace.getContainerWorkdir());
        assertEquals("none", workspace.getNetworkMode());
        assertEquals(Map.of("LANG", "C.UTF-8", "TERM", "dumb"), workspace.getEnvVarsMap());
        assertEquals(1, run.getMcpServersCount());
        assertLockedMcp(run.getMcpServers(0));
        assertEquals(Map.of("key", "ref-42", "namespace", "fixture"), run.getCorrelationRefMap());
        assertEquals(Map.of("source", "desktop", "trace", "trace-7"), run.getMetadataMap());
    }

    private static void assertDeliver(CommandEnvelope command) {
        assertEquals("command-3", command.getCommandId());
        assertTimestamp(command.getIssuedAt(), 1735787046L, 120000000);
        assertActor(command.getSender());
        assertTrue(command.hasDeliverInput());
        assertEquals("input-4", command.getDeliverInput().getInputId());
        assertEquals(DeliveryMode.DELIVERY_MODE_AFTER_TURN, command.getDeliverInput().getMode());
        assertEquals("请继续\nKeep the summary brief.", command.getDeliverInput().getContent());
    }

    private static void assertBundle(CapabilityBundle bundle) {
        assertEquals("bundle-8", bundle.getBundleVersion());
        assertTimestamp(bundle.getUpdatedAt(), 1735787045L, 123456789);
        assertEquals(2, bundle.getMcpServersCount());
        assertLockedMcp(bundle.getMcpServers(0));
        var formatter = bundle.getMcpServers(1);
        assertEquals("formatter", formatter.getName());
        assertEquals("stdio", formatter.getTransport());
        assertFalse(formatter.getLocked());
        assertEquals(List.of("--format", "text"), formatter.getArgsList());
        assertEquals(Map.of("LANG", "C.UTF-8"), formatter.getEnvMap());

        var layers = bundle.getInstructionLayersList();
        assertEquals(List.of("base", "session"), layers.stream().map(InstructionLayer::getId).toList());
        assertEquals(List.of(-10, 20), layers.stream().map(InstructionLayer::getPriority).toList());
        assertEquals(List.of(true, false), layers.stream().map(InstructionLayer::getLocked).toList());

        var policy = bundle.getPolicy();
        assertEquals(List.of("fixture-runtime"), policy.getAllowedRuntimesList());
        assertEquals(List.of("disabled-runtime"), policy.getDeniedRuntimesList());
        assertEquals(List.of("fixture-model"), policy.getAllowedModelsList());
        assertEquals(List.of(WorkspaceMode.WORKSPACE_MODE_DOCKER, WorkspaceMode.WORKSPACE_MODE_GIT_WORKTREE),
                policy.getAllowedWorkspaceModesList());
        assertTrue(policy.getRequireIsolatedRemoteWorkspace());
        assertTrue(policy.getAllowSharedLocalCollaboration());
        assertEquals(600, policy.getMaxDurationSeconds());
        assertEquals(LocalSyncMode.LOCAL_SYNC_MODE_METADATA_USAGE, policy.getMinLocalSyncMode());
        assertEquals(LocalSyncMode.LOCAL_SYNC_MODE_FULL_REDACTED, policy.getMaxLocalSyncMode());
        assertEquals(Map.of("LANG", "C.UTF-8", "TERM", "dumb"), bundle.getEnvDefaultsMap());
        assertEquals(Map.of("channel", "stable"), bundle.getMetadataMap());
    }

    private static void assertSync(SyncLocalRunRequest request) {
        assertEquals("machine-7", request.getMachineId());
        assertEquals("Run stopped after the time limit.", request.getFinalSummary());
        var run = request.getRun();
        assertLocalSharedRun(run);
        assertEquals(RunState.RUN_STATE_FAILED, run.getState());
        assertEquals(CleanupState.CLEANUP_STATE_CONFIRMED, run.getCleanupState());
        assertEquals(9007199254740995L, run.getLatestSeq());
        assertEquals("native-session-7", run.getNativeSessionHandle());
        assertEquals("0123456789abcdef0123456789abcdef01234567", run.getWorkspaceSummary().getHeadSha());
        assertUsage(run.getUsage());
        assertEquals(FailureCode.FAILURE_CODE_TIMEOUT, run.getFailure().getCode());
        assertFalse(run.getFailure().getRetryable());
        assertEquals(Map.of("phase", "execution"), run.getFailure().getDetailsMap());
        assertTimestamp(run.getCompletedAt(), 1735787047L, 654321000);
        assertEquals(Map.of("key", "ref-42"), run.getCorrelationRefMap());
        assertEquals(Map.of("trace", "trace-7"), run.getMetadataMap());
    }

    private static void assertDaemonEvent(DaemonEvent event) {
        assertEquals(DaemonEventKind.DAEMON_EVENT_KIND_COLLABORATION_UPDATED, event.getKind());
        assertTimestamp(event.getOccurredAt(), 1735787046L, 120000000);
        assertEquals("bundle-8", event.getCapabilityBundleVersion());
        assertTrue(event.getConnectedToControlPlane());
        assertLocalSharedRun(event.getRun());
        assertEquals(RunState.RUN_STATE_RUNNING, event.getRun().getState());
        assertTimestamp(event.getRun().getUpdatedAt(), 1735787046L, 120000000);
    }

    private static void assertCompact(CompactRunRequest request) {
        assertEquals("run-7", request.getRunId());
        assertEquals("compact-1", request.getCommandId());
        assertEquals("Keep decisions and open questions.", request.getInstructions());
    }

    private static void assertMultimodalRun(RunSpec run) {
        assertEquals("run-multimodal", run.getRunId());
        assertEquals("codex", run.getRuntimeId());
        assertEquals("native-session-7", run.getNativeSessionHandle());
        assertTrue(run.getForkSession());
        assertEquals(List.of("text", "image", "file_ref"),
                run.getInputPartsList().stream().map(InputPart::getKind).toList());
        assertEquals("Compare the screenshot with the code.", run.getInputParts(0).getText());
        var image = run.getInputParts(1);
        assertEquals("image/png", image.getMimeType());
        assertEquals("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGD4DwABBAEAX+XDSwAAAABJRU5ErkJggg==",
                image.getDataBase64());
        var file = run.getInputParts(2);
        assertEquals("src/render.go", file.getPath());
        assertEquals(12, file.getStartLine());
        assertEquals(24, file.getEndLine());
        assertEquals("Render entry point", file.getLabel());

        assertEquals(1, run.getMcpServersCount());
        var server = run.getMcpServers(0);
        assertEquals("preview", server.getName());
        assertEquals("http", server.getTransport());
        assertEquals("https://mcp.example.test/preview", server.getEndpoint());
        assertTrue(server.getOptional());
        assertEquals(List.of("claude", "codex"), server.getTargetRuntimesList());
    }

    private static void assertFork(ForkRunRequest request) {
        assertEquals("run-7", request.getSourceRunId());
        assertTrue(request.hasOverrideSpec());
        var spec = request.getOverrideSpec();
        assertTrue(spec.getForkSession());
        assertEquals(1, spec.getInputPartsCount());
        assertEquals("text", spec.getInputParts(0).getKind());
        assertEquals("Explore the fallback design.", spec.getInputParts(0).getText());
    }

    private static void assertRuntimeSessions(ListRuntimeSessionsResponse response) {
        assertEquals("next-page:fixture-2", response.getNextCursor());
        assertEquals(List.of("native-session-8", "native-session-7"),
                response.getSessionsList().stream().map(RuntimeSessionInfo::getNativeSessionHandle).toList());
        for (var session : response.getSessionsList()) {
            assertEquals("codex", session.getRuntimeId());
            assertEquals("/workspace/review", session.getWorkdir());
        }
        var recent = response.getSessions(0);
        assertEquals("Review screenshot", recent.getTitle());
        assertEquals(Map.of("model", "fixture-model", "source", "terminal"), recent.getMetadataMap());
        assertTimestamp(recent.getUpdatedAt(), 1735787047L, 654321000);
        var older = response.getSessions(1);
        assertEquals("Inspect renderer", older.getTitle());
        assertEquals(Map.of("source", "desktop"), older.getMetadataMap());
        assertTimestamp(older.getUpdatedAt(), 1735787045L, 123456789);
    }

    private static void assertRuntimes(ProbeRuntimesResponse response) {
        assertEquals(List.of("pi", "cursor", "codex"),
                response.getRuntimesList().stream().map(RuntimeDescriptor::getRuntimeId).toList());
        var pi = response.getRuntimes(0);
        assertEquals(ProtocolFamily.PROTOCOL_FAMILY_PI, pi.getProtocolFamily());
        assertTrue(pi.getCapabilities().getSupportsCompact());
        assertEquals(ProtocolFamily.PROTOCOL_FAMILY_CURSOR, response.getRuntimes(1).getProtocolFamily());
        assertEquals(RuntimeAuthState.RUNTIME_AUTH_STATE_UNKNOWN, pi.getAuthState());
        assertEquals(ModelCatalogState.MODEL_CATALOG_STATE_AVAILABLE, pi.getModelCatalogState());
        assertEquals(ModelCatalogState.MODEL_CATALOG_STATE_UNSUPPORTED, response.getRuntimes(1).getModelCatalogState());
        var codex = response.getRuntimes(2);
        assertEquals(RuntimeAuthState.RUNTIME_AUTH_STATE_AUTHENTICATED, codex.getAuthState());
        assertEquals(ModelCatalogState.MODEL_CATALOG_STATE_FAILED, codex.getModelCatalogState());
        assertEquals(ModelCatalogIssue.MODEL_CATALOG_ISSUE_TIMEOUT, codex.getModelCatalogIssue());
        assertEquals(ProtocolFamily.PROTOCOL_FAMILY_CODEX, codex.getProtocolFamily());
        var capabilities = codex.getCapabilities();
        assertTrue(capabilities.getSupportsFork());
        assertTrue(capabilities.getSupportsSessionList());
        assertTrue(capabilities.getSupportsImageInput());
    }

    private static void assertWorkspacePlugin(WorkspaceSpec workspace) {
        assertEquals(WorkspaceMode.WORKSPACE_MODE_PLUGIN, workspace.getMode());
        assertEquals("k8s-pod", workspace.getPluginDriver());
        assertEquals(Map.of("namespace", "agents", "profile", "restricted"), workspace.getPluginOptionsMap());
        assertEquals(Map.of("CI", "true"), workspace.getEnvVarsMap());
    }

    private static void assertBeforeStartRun(BeforeStartRunResponse response) {
        assertTrue(response.getAllow());
        assertTrue(response.hasPatch());
        var patch = response.getPatch();
        assertEquals(Map.of("HOOK_ENABLED", "true"), patch.getExtraEnvMap());
        assertEquals(1, patch.getExtraMcpServersCount());
        var server = patch.getExtraMcpServers(0);
        assertEquals("catalog", server.getName());
        assertEquals("http", server.getTransport());
        assertEquals("https://mcp.example.test/catalog", server.getEndpoint());
        assertTrue(server.getOptional());
        assertEquals(List.of("claude", "codex"), server.getTargetRuntimesList());
        assertEquals("Summarize findings in Chinese.", patch.getAppendSystemInstructions());
        assertEquals(Map.of("source", "hook"), patch.getExtraMetadataMap());
        assertEquals(Map.of("key", "ref-42"), patch.getExtraCorrelationRefMap());
        assertEquals("fixture-model", patch.getModelOverride());
        assertEquals("high", patch.getReasoningEffortOverride());
        assertEquals(300, patch.getMaxDurationSecondsOverride());
    }

    private static void assertInteractionHook(EvaluateInteractionResponse response) {
        assertEquals(InteractionHookAction.INTERACTION_HOOK_ACTION_AUTO_ANSWER, response.getAction());
        assertTrue(response.hasAnswer());
        var answer = response.getAnswer();
        assertEquals("request-9", answer.getRequestId());
        assertTrue(answer.getApproved());
        assertEquals("已批准", answer.getAnswerText());
        assertEquals(List.of("markdown", "text"), answer.getSelectedOptionsList());
        assertTrue(response.hasResponder());
        var responder = response.getResponder();
        assertEquals("actor-hook", responder.getActorId());
        assertEquals("策略助手", responder.getDisplayName());
        assertEquals("hook", responder.getKind());
        assertEquals(Map.of("source", "policy"), responder.getMetadataMap());
    }

    private static void assertShadowRun(RunSpec run) {
        assertTrue(run.hasWorkspace());
        var workspace = run.getWorkspace();
        assertEquals(WorkspaceMode.WORKSPACE_MODE_GIT_WORKTREE, workspace.getMode());
        assertEquals("/workspace/notes", workspace.getLocalPath());
        assertTrue(workspace.getAllowShadowGit());
        assertEquals("batch-42", workspace.getShadowBaseId());
        assertEquals("group-docs-42", run.getWorkspaceGroup());
        assertEquals(AgentVisibility.AGENT_VISIBILITY_SIBLINGS_READONLY, run.getAgentVisibility());
    }

    private static void assertRunDiff(GetRunDiffResponse diff) {
        assertEquals("run-docs-42", diff.getRunId());
        assertEquals("git_worktree", diff.getWorkspaceDriver());
        assertTrue(diff.getShadowGit());
        assertEquals("0123456789abcdef0123456789abcdef01234567", diff.getBaseSha());
        assertEquals("89abcdef0123456789abcdef0123456789abcdef", diff.getHeadSha());
        assertEquals("fixture/docs", diff.getBranch());
        assertTrue(diff.getDirty());
        assertEquals(List.of(
                ChangedFile.newBuilder().setPath("docs/plan.md").setStatus("M").setAdditions(1).setDeletions(1).build(),
                ChangedFile.newBuilder().setPath("docs/notes.md").setStatus("A").setAdditions(1).build()),
                diff.getFilesList());
        assertEquals("--- a/docs/plan.md\n+++ b/docs/plan.md\n@@ -1 +1 @@\n-Draft\n+Final\n"
                + "--- /dev/null\n+++ b/docs/notes.md\n@@ -0,0 +1 @@\n+Notes\n", diff.getPatch());
        assertFalse(diff.getPatchTruncated());
    }

    private static void assertMergeCheck(CheckMergeWorkspacesResponse merge) {
        assertFalse(merge.getClean());
        assertEquals(List.of("docs/plan.md"), merge.getConflictFilesList());
        assertEquals(List.of("docs/plan.md", "docs/notes.md"), merge.getChangedFilesList());
        assertFalse(merge.getApplied());
        assertEquals("Merge has conflicts", merge.getMessage());
        assertEquals(List.of(MergeConflictDetail.newBuilder().setPath("docs/plan.md")
                .setReason("content conflict").build()), merge.getConflictsList());
    }

    private static void assertTimestamp(Timestamp timestamp, long seconds, int nanos) {
        assertEquals(seconds, timestamp.getSeconds(), "timestamp seconds");
        assertEquals(nanos, timestamp.getNanos(), "timestamp nanos");
    }

    private static void assertActor(ActorRef actor) {
        assertEquals("actor-7", actor.getActorId());
        assertEquals("林", actor.getDisplayName());
        assertEquals("human", actor.getKind());
        assertEquals(Map.of("locale", "zh-CN", "source", "desktop"), actor.getMetadataMap());
    }

    private static void assertLockedMcp(McpServerSpec server) {
        assertEquals("catalog", server.getName());
        assertEquals("http", server.getTransport());
        assertEquals("https://mcp.example.test/catalog", server.getEndpoint());
        assertEquals(List.of("lookup", "list"), server.getAllowedToolsList());
        assertTrue(server.getLocked());
    }

    private static void assertUsage(UsageMetrics usage) {
        assertEquals(9007199254740993L, usage.getInputTokens());
        assertEquals(81L, usage.getOutputTokens());
        assertEquals(12L, usage.getCacheReadTokens());
        assertEquals(4L, usage.getCacheWriteTokens());
        assertEquals(0.125, usage.getEstimatedCostUsd());
        assertTrue(usage.getIncludesChildren());
    }

    private static void assertLocalSharedRun(RunSummary run) {
        assertEquals("run-7", run.getRunId());
        assertEquals(RunOrigin.RUN_ORIGIN_LOCAL, run.getOrigin());
        assertEquals(CollaborationMode.COLLABORATION_MODE_SHARED, run.getCollaborationMode());
        assertEquals(LocalSyncMode.LOCAL_SYNC_MODE_FULL_REDACTED, run.getLocalSyncMode());
        assertEquals(WorkspaceMode.WORKSPACE_MODE_DOCKER, run.getWorkspaceSummary().getMode());
        assertEquals("sandbox-12", run.getWorkspaceSummary().getWorkspaceRef());
        assertTimestamp(run.getStartedAt(), 1735787045L, 123456789);
    }
}
