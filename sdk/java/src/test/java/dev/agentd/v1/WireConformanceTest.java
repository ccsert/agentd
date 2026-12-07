package dev.agentd.v1;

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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

class WireConformanceTest {
    private static final Path WIRE_DIR = Path.of("..", "..", "testdata", "wire");
    private static final String BINARY_SUFFIX = ".binpb";

    private static final Map<String, Fixture<?>> FIXTURES = Map.of(
            "record_envelope_semantic", new Fixture<>(RecordEnvelope.parser(), WireConformanceTest::assertSemantic),
            "record_envelope_control", new Fixture<>(RecordEnvelope.parser(), WireConformanceTest::assertControl),
            "run_spec_hybrid", new Fixture<>(RunSpec.parser(), WireConformanceTest::assertHybridRun),
            "command_envelope_deliver", new Fixture<>(CommandEnvelope.parser(), WireConformanceTest::assertDeliver),
            "capability_bundle", new Fixture<>(CapabilityBundle.parser(), WireConformanceTest::assertBundle),
            "sync_local_run_request", new Fixture<>(SyncLocalRunRequest.parser(), WireConformanceTest::assertSync),
            "daemon_event", new Fixture<>(DaemonEvent.parser(), WireConformanceTest::assertDaemonEvent));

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

    private record Fixture<T extends Message>(Parser<T> parser, Consumer<T> assertFields) {
        void verify(String name) throws IOException {
            T fromBinary = parser.parseFrom(Files.readAllBytes(WIRE_DIR.resolve(name + BINARY_SUFFIX)));
            var jsonBuilder = fromBinary.newBuilderForType();
            JsonFormat.parser().merge(Files.readString(WIRE_DIR.resolve(name + ".json")), jsonBuilder);
            Message fromJson = jsonBuilder.build();

            assertEquals(fromBinary, fromJson, "binary and ProtoJSON");
            assertFields.accept(fromBinary);
            assertEquals(fromJson, parser.parseFrom(fromJson.toByteArray()), "binary round trip");

            var roundTrip = fromBinary.newBuilderForType();
            JsonFormat.parser().merge(JsonFormat.printer().print(fromBinary), roundTrip);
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
