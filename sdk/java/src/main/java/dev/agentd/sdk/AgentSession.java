package dev.agentd.sdk;

import dev.agentd.v1.CleanupState;
import dev.agentd.v1.ContainerResourceLimits;
import dev.agentd.v1.ContainerSandboxSpec;
import dev.agentd.v1.ControlEventKind;
import dev.agentd.v1.DaemonServiceGrpc;
import dev.agentd.v1.FailureDetail;
import dev.agentd.v1.GetRunRequest;
import dev.agentd.v1.ModelProviderConfig;
import dev.agentd.v1.ModelWireAPI;
import dev.agentd.v1.RecordEnvelope;
import dev.agentd.v1.RunSpec;
import dev.agentd.v1.RunState;
import dev.agentd.v1.SandboxLifecycleMode;
import dev.agentd.v1.SandboxMount;
import dev.agentd.v1.SemanticEventKind;
import dev.agentd.v1.StartRunRequest;
import dev.agentd.v1.SubscribeEventsRequest;
import dev.agentd.v1.UsageMetrics;
import dev.agentd.v1.WorkspaceMode;
import dev.agentd.v1.WorkspaceSpec;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * High-level Java session facade over {@link DaemonServiceGrpc.DaemonServiceBlockingStub}.
 * Handles StartRun, resumable event streaming, assistant text aggregation, and automatic
 * {@code nativeSessionHandle} propagation for cross-container cold resume.
 */
public final class AgentSession {
  /**
   * Per-Run model gateway settings. Leaving {@code wireApi} set to
   * {@link ModelWireAPI#MODEL_WIRE_API_UNSPECIFIED} enables unified gateway auto-adaptation
   * across claude, codex, opencode (ACP), and pi.
   */
  public record Gateway(
      String baseUrl, String apiKey, String providerId, ModelWireAPI wireApi, Map<String, String> headers) {
    public static Gateway of(String baseUrl, String apiKey) {
      return new Gateway(baseUrl, apiKey, "gateway", ModelWireAPI.MODEL_WIRE_API_UNSPECIFIED, Map.of());
    }
  }

  public record Mount(String hostPath, String containerPath, boolean readOnly) {}

  public record Sandbox(
      String image,
      String runtime,
      String network,
      String workdir,
      String scopeId,
      SandboxLifecycleMode lifecycle,
      int idleTtlSeconds,
      List<Mount> extraMounts,
      long memoryMb,
      double cpus,
      int pidsLimit,
      Boolean readOnlyRootfs,
      boolean forceNewContainer) {
    public static Builder builder() {
      return new Builder();
    }

    public static final class Builder {
      private String image = "";
      private String runtime = "";
      private String network = "";
      private String workdir = "";
      private String scopeId = "";
      private SandboxLifecycleMode lifecycle = SandboxLifecycleMode.SANDBOX_LIFECYCLE_MODE_UNSPECIFIED;
      private int idleTtlSeconds;
      private final List<Mount> extraMounts = new ArrayList<>();
      private long memoryMb;
      private double cpus;
      private int pidsLimit;
      private Boolean readOnlyRootfs;
      private boolean forceNewContainer;

      public Builder image(String image) { this.image = nonNull(image); return this; }
      public Builder runtime(String runtime) { this.runtime = nonNull(runtime); return this; }
      public Builder network(String network) { this.network = nonNull(network); return this; }
      public Builder workdir(String workdir) { this.workdir = nonNull(workdir); return this; }
      public Builder scopeId(String scopeId) { this.scopeId = nonNull(scopeId); return this; }
      public Builder lifecycle(SandboxLifecycleMode lifecycle) {
        this.lifecycle = lifecycle == null ? SandboxLifecycleMode.SANDBOX_LIFECYCLE_MODE_UNSPECIFIED : lifecycle;
        return this;
      }
      public Builder idleTtlSeconds(int seconds) { this.idleTtlSeconds = seconds; return this; }
      public Builder addMount(String hostPath, String containerPath, boolean readOnly) {
        this.extraMounts.add(new Mount(hostPath, containerPath, readOnly));
        return this;
      }
      public Builder memoryMb(long memoryMb) { this.memoryMb = memoryMb; return this; }
      public Builder cpus(double cpus) { this.cpus = cpus; return this; }
      public Builder pidsLimit(int pidsLimit) { this.pidsLimit = pidsLimit; return this; }
      public Builder readOnlyRootfs(boolean readOnly) { this.readOnlyRootfs = readOnly; return this; }
      public Builder forceNewContainer(boolean force) { this.forceNewContainer = force; return this; }

      public Sandbox build() {
        return new Sandbox(
            image, runtime, network, workdir, scopeId, lifecycle, idleTtlSeconds,
            List.copyOf(extraMounts), memoryMb, cpus, pidsLimit, readOnlyRootfs, forceNewContainer);
      }
    }
  }

  public record Options(
      String runtime,
      String model,
      String reasoningEffort,
      String systemInstructions,
      String approvalMode,
      String userQuestionsMode,
      String workdir,
      Gateway gateway,
      Sandbox sandbox,
      Map<String, String> runCredentials,
      String sessionId,
      String nativeSessionHandle,
      ResumableEventStream.Options streamOptions) {
    public static Builder builder(String runtime) {
      return new Builder(runtime);
    }

    public static final class Builder {
      private final String runtime;
      private String model = "";
      private String reasoningEffort = "";
      private String systemInstructions = "";
      private String approvalMode = "auto";
      private String userQuestionsMode = "unattended";
      private String workdir = "";
      private Gateway gateway;
      private Sandbox sandbox;
      private final Map<String, String> runCredentials = new LinkedHashMap<>();
      private String sessionId = "";
      private String nativeSessionHandle = "";
      private ResumableEventStream.Options streamOptions = ResumableEventStream.Options.DEFAULT;

      private Builder(String runtime) {
        if (runtime == null || runtime.isBlank()) {
          throw new IllegalArgumentException("runtime is required");
        }
        this.runtime = runtime.trim();
      }

      public Builder model(String model) { this.model = nonNull(model); return this; }
      public Builder reasoningEffort(String effort) { this.reasoningEffort = nonNull(effort); return this; }
      public Builder systemInstructions(String instructions) { this.systemInstructions = nonNull(instructions); return this; }
      public Builder approvalMode(String mode) { this.approvalMode = nonNull(mode); return this; }
      public Builder userQuestionsMode(String mode) { this.userQuestionsMode = nonNull(mode); return this; }
      public Builder workdir(String workdir) { this.workdir = nonNull(workdir); return this; }
      public Builder gateway(Gateway gateway) { this.gateway = gateway; return this; }
      public Builder sandbox(Sandbox sandbox) { this.sandbox = sandbox; return this; }
      public Builder putCredential(String key, String value) { this.runCredentials.put(key, value); return this; }
      public Builder sessionId(String sessionId) { this.sessionId = nonNull(sessionId); return this; }
      public Builder nativeSessionHandle(String handle) { this.nativeSessionHandle = nonNull(handle); return this; }
      public Builder streamOptions(ResumableEventStream.Options options) {
        this.streamOptions = Objects.requireNonNull(options);
        return this;
      }

      public Options build() {
        return new Options(
            runtime, model, reasoningEffort, systemInstructions, approvalMode, userQuestionsMode,
            workdir, gateway, sandbox, Collections.unmodifiableMap(new LinkedHashMap<>(runCredentials)),
            sessionId, nativeSessionHandle, streamOptions);
      }
    }
  }

  public record TurnResult(
      String runId,
      String sessionId,
      String streamId,
      String nativeSessionHandle,
      String text,
      RunState state,
      CleanupState cleanupState,
      FailureDetail failure,
      UsageMetrics usage) {}

  private final DaemonServiceGrpc.DaemonServiceBlockingStub daemon;
  private final Options options;
  private String sessionId;
  private String nativeSessionHandle;

  private AgentSession(DaemonServiceGrpc.DaemonServiceBlockingStub daemon, Options options) {
    this.daemon = Objects.requireNonNull(daemon, "daemon");
    this.options = Objects.requireNonNull(options, "options");
    this.sessionId = options.sessionId().isBlank() ? UUID.randomUUID().toString() : options.sessionId().trim();
    this.nativeSessionHandle = options.nativeSessionHandle().trim();
  }

  public static AgentSession create(DaemonServiceGrpc.DaemonServiceBlockingStub daemon, Options options) {
    return new AgentSession(daemon, options);
  }

  public synchronized String sessionId() {
    return sessionId;
  }

  public synchronized String nativeSessionHandle() {
    return nativeSessionHandle;
  }

  public TurnResult send(String prompt) {
    return send(prompt, null);
  }

  public synchronized TurnResult send(String prompt, Consumer<String> onDelta) {
    RunSpec spec = buildRunSpec(prompt);
    var started = daemon.startRun(StartRunRequest.newBuilder().setSpec(spec).build());
    String runId = started.getRunId();
    String streamId = started.getStreamId();
    if (!started.getSessionId().isEmpty()) {
      sessionId = started.getSessionId();
    }

    var text = new StringBuilder();
    RunState state = RunState.RUN_STATE_UNSPECIFIED;
    CleanupState cleanup = CleanupState.CLEANUP_STATE_UNSPECIFIED;
    FailureDetail failure = null;
    UsageMetrics usage = null;
    boolean sawTerminal = false;

    var subReq = SubscribeEventsRequest.newBuilder()
        .setRunId(runId)
        .setStreamId(streamId)
        .setAfterSeq(0)
        .setFollow(true)
        .build();
    try (var stream = new ResumableEventStream(daemon, subReq, options.streamOptions())) {
      while (stream.hasNext()) {
        RecordEnvelope rec = stream.next();
        if (rec.getAgentPathCount() > 0) {
          continue;
        }
        if (rec.hasSemanticEvent()
            && rec.getSemanticEvent().getKind() == SemanticEventKind.SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA) {
          String chunk = rec.getSemanticEvent().getText();
          if (!chunk.isEmpty()) {
            text.append(chunk);
            if (onDelta != null) {
              onDelta.accept(chunk);
            }
          }
        } else if (rec.hasControlEvent()
            && rec.getControlEvent().getKind() == ControlEventKind.CONTROL_EVENT_KIND_RUN_TERMINAL) {
          var ctrl = rec.getControlEvent();
          state = ctrl.getRunState();
          cleanup = ctrl.getCleanupState();
          failure = ctrl.hasFailure() ? ctrl.getFailure() : null;
          usage = ctrl.hasUsage() ? ctrl.getUsage() : null;
          sawTerminal = true;
          break;
        }
      }
    }

    var run = daemon.getRun(GetRunRequest.newBuilder().setRunId(runId).build());
    if (!run.getNativeSessionHandle().isEmpty()) {
      nativeSessionHandle = run.getNativeSessionHandle();
    }
    if (!sawTerminal) {
      state = run.getState();
      cleanup = run.getCleanupState();
      failure = run.hasFailure() ? run.getFailure() : null;
      usage = run.hasUsage() ? run.getUsage() : null;
    }
    return new TurnResult(
        runId, sessionId, streamId, nativeSessionHandle, text.toString().trim(), state, cleanup, failure, usage);
  }

  private RunSpec buildRunSpec(String prompt) {
    var spec = RunSpec.newBuilder()
        .setRunId(UUID.randomUUID().toString())
        .setSessionId(sessionId)
        .setInputId(UUID.randomUUID().toString())
        .setRuntimeId(options.runtime())
        .setModel(options.model())
        .setReasoningEffort(options.reasoningEffort())
        .setSystemInstructions(options.systemInstructions())
        .setApprovalMode(options.approvalMode().isBlank() ? "auto" : options.approvalMode())
        .setUserQuestionsMode(options.userQuestionsMode().isBlank() ? "unattended" : options.userQuestionsMode())
        .setPrompt(nonNull(prompt))
        .setNativeSessionHandle(nativeSessionHandle)
        .setCloseAfterTurn(true)
        .putAllRunCredentials(options.runCredentials());

    if (options.gateway() != null && !options.gateway().baseUrl().isBlank()) {
      Gateway gw = options.gateway();
      var mp = ModelProviderConfig.newBuilder()
          .setProviderId(gw.providerId() == null || gw.providerId().isBlank() ? "gateway" : gw.providerId().trim())
          .setBaseUrl(gw.baseUrl().trim())
          .setApiKey(nonNull(gw.apiKey()))
          .setWireApi(gw.wireApi() == null ? ModelWireAPI.MODEL_WIRE_API_UNSPECIFIED : gw.wireApi());
      if (gw.headers() != null) {
        mp.putAllHeaders(gw.headers());
      }
      spec.setModelProvider(mp);
    }

    if (options.sandbox() != null) {
      Sandbox sb = options.sandbox();
      var sbProto = ContainerSandboxSpec.newBuilder()
          .setContainerRuntime(sb.runtime())
          .setLifecycleMode(sb.lifecycle())
          .setIdleTtlSeconds(sb.idleTtlSeconds())
          .setSandboxScopeId(sb.scopeId())
          .setForceNewContainer(sb.forceNewContainer());
      if (sb.memoryMb() > 0 || sb.cpus() > 0 || sb.pidsLimit() > 0 || sb.readOnlyRootfs() != null) {
        sbProto.setLimits(ContainerResourceLimits.newBuilder()
            .setMemoryMb(sb.memoryMb())
            .setCpus(sb.cpus())
            .setPidsLimit(sb.pidsLimit())
            .setReadOnlyRootfs(sb.readOnlyRootfs() == null || sb.readOnlyRootfs()));
      }
      for (Mount m : sb.extraMounts()) {
        sbProto.addExtraMounts(SandboxMount.newBuilder()
            .setHostPath(m.hostPath())
            .setContainerPath(m.containerPath())
            .setReadOnly(m.readOnly()));
      }
      spec.setWorkspace(WorkspaceSpec.newBuilder()
          .setMode(WorkspaceMode.WORKSPACE_MODE_DOCKER)
          .setLocalPath(options.workdir())
          .setContainerImage(sb.image())
          .setNetworkMode(sb.network())
          .setContainerWorkdir(sb.workdir())
          .setSandbox(sbProto));
    } else if (!options.workdir().isBlank()) {
      spec.setWorkspace(WorkspaceSpec.newBuilder()
          .setMode(WorkspaceMode.WORKSPACE_MODE_LOCAL_DIR)
          .setLocalPath(options.workdir()));
    }
    return spec.build();
  }

  private static String nonNull(String value) {
    return value == null ? "" : value;
  }
}
