package dev.agentd.example;

import com.google.protobuf.TextFormat;
import dev.agentd.sdk.AgentdClients;
import dev.agentd.sdk.ResumableEventStream;
import dev.agentd.v1.AbortRunRequest;
import dev.agentd.v1.CheckMergeWorkspacesRequest;
import dev.agentd.v1.CompactRunRequest;
import dev.agentd.v1.ControlEventKind;
import dev.agentd.v1.DaemonServiceGrpc.DaemonServiceBlockingStub;
import dev.agentd.v1.DeliverInputCommand;
import dev.agentd.v1.DeliverInputRequest;
import dev.agentd.v1.DeliveryMode;
import dev.agentd.v1.ForkRunRequest;
import dev.agentd.v1.GetEffectiveCapabilitiesRequest;
import dev.agentd.v1.GetRunDiffRequest;
import dev.agentd.v1.GetStatusRequest;
import dev.agentd.v1.ListRunsRequest;
import dev.agentd.v1.ListRuntimeSessionsRequest;
import dev.agentd.v1.ListSiblingRunsRequest;
import dev.agentd.v1.ProbeLevel;
import dev.agentd.v1.ProbeRuntimesRequest;
import dev.agentd.v1.RunSpec;
import dev.agentd.v1.RunState;
import dev.agentd.v1.RuntimeDescriptor;
import dev.agentd.v1.StartRunRequest;
import dev.agentd.v1.SubscribeEventsRequest;
import dev.agentd.v1.WorkspaceMode;
import dev.agentd.v1.WorkspaceSpec;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public final class DirectClientExample {
  private DirectClientExample() {}

  private static String envOr(String name, String fallback) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? fallback : value;
  }

  public static void main(String[] args) throws InterruptedException {
    String action = args.length == 0 ? "" : args[0];
    String id = args.length < 2 ? "" : args[1];
    String content = args.length < 3 ? "" : String.join(" ", Arrays.copyOfRange(args, 2, args.length));
    if (!List.of("status", "capabilities", "runs", "sessions", "probe", "models", "enroll", "run",
            "once", "events", "fork", "steer", "abort", "compact", "diff", "merge-check", "siblings")
        .contains(action)
        || (List.of("sessions", "run", "once", "events", "fork", "steer", "abort", "compact",
            "diff", "merge-check").contains(action) && id.isBlank())
        || (List.of("run", "once", "steer").contains(action) && content.isBlank())
        || (List.of("enroll", "models").contains(action) && args.length != 1)
        || (action.equals("events") && (args.length != 4 || args[2].isBlank()))) {
      throw new IllegalArgumentException(
          "usage: status | capabilities | runs [cursor] | sessions <runtime> [cursor] | probe | models | enroll"
              + " | once <runtime> <prompt> | events <run-id> <stream-id> <after-seq>"
              + " | run <runtime> <prompt> | fork <source-run-id> [prompt]"
              + " | steer <run-id> <message> | abort <run-id> [reason] | compact <run-id> [instructions]"
              + " | diff <run-id> | merge-check <run-id>... | siblings [run-id] [group]");
    }
    if (action.equals("enroll")) {
      Enrollment.run();
      return;
    }
    long afterSeq = action.equals("events") ? parseCursor(args[3]) : 0;

    String addr = envOr("AGENTD_ADDR", envOr("AGENTD_ENDPOINT", "127.0.0.1:17420"));
    URI uri = URI.create(addr.contains("://") ? addr : "http://" + addr);
    if (!"http".equals(uri.getScheme()) || uri.getHost() == null || uri.getPort() < 1) {
      throw new IllegalArgumentException("AGENTD_ADDR must be a plaintext HTTP host:port");
    }
    ManagedChannel channel = NettyChannelBuilder.forAddress(uri.getHost(), uri.getPort())
        .usePlaintext()
        .build();
    try {
      String token = envOr("AGENTD_LOCAL_TOKEN", System.getenv("AGENTD_RUN_TOKEN"));
      DaemonServiceBlockingStub daemon = token == null || token.isBlank()
          ? AgentdClients.blockingDaemon(channel) : AgentdClients.blockingDaemon(channel, token.strip());
      DaemonServiceBlockingStub unary = daemon.withDeadlineAfter(10, TimeUnit.SECONDS);
      switch (action) {
        case "status" -> System.out.println(unary.getStatus(GetStatusRequest.getDefaultInstance()));
        case "capabilities" -> System.out.println(unary.getEffectiveCapabilities(
            GetEffectiveCapabilitiesRequest.getDefaultInstance()));
        case "runs" -> System.out.println(unary.listRuns(ListRunsRequest.newBuilder()
            .setLimit(20)
            .setCursor(id)
            .build()));
        case "diff" -> System.out.println(unary.getRunDiff(GetRunDiffRequest.newBuilder()
            .setRunId(id).setIncludePatch(true).build()));
        case "merge-check" -> System.out.println(unary.checkMergeWorkspaces(CheckMergeWorkspacesRequest.newBuilder()
            .addAllRunIds(Arrays.asList(args).subList(1, args.length)).build()));
        case "siblings" -> System.out.println(unary.listSiblingRuns(ListSiblingRunsRequest.newBuilder()
            .setRunId(args.length > 1 ? id : envOr("AGENTD_RUN_ID", ""))
            .setWorkspaceGroup(args.length > 2 ? args[2] : envOr("AGENTD_WORKSPACE_GROUP", ""))
            .setLimit(20).build()));
        case "sessions" -> System.out.println(unary.listRuntimeSessions(ListRuntimeSessionsRequest.newBuilder()
            .setRuntimeId(id)
            .setLimit(20)
            .setCursor(args.length < 3 ? "" : args[2])
            .build()));
        case "probe" -> System.out.println(unary.probeRuntimes(ProbeRuntimesRequest.newBuilder()
            .setLevel(ProbeLevel.PROBE_LEVEL_LOCAL)
            .build()));
        case "models" -> showModels(daemon);
        case "run", "once" -> runAndFollow(daemon, unary, id, content, action.equals("once"));
        case "events" -> readEvents(daemon, id, args[2], afterSeq, false);
        case "fork" -> {
          var request = ForkRunRequest.newBuilder().setSourceRunId(id);
          if (!content.isBlank()) {
            request.setOverrideSpec(RunSpec.newBuilder().setPrompt(content).setInputId(newId()));
          }
          System.out.println(unary.forkRun(request.build()));
        }
        case "steer" -> {
          var response = unary.deliverInput(DeliverInputRequest.newBuilder()
              .setRunId(id)
              .setCommandId(newId())
              .setInput(DeliverInputCommand.newBuilder()
                  .setInputId(newId())
                  .setMode(DeliveryMode.DELIVERY_MODE_NOW)
                  .setContent(content))
              .build());
          System.out.println(response);
          if (!response.getResult().getAccepted()) {
            throw new IllegalStateException("command rejected");
          }
        }
        case "abort" -> {
          var response = unary.abortRun(AbortRunRequest.newBuilder()
              .setRunId(id)
              .setCommandId(newId())
              .setReason(content)
              .build());
          System.out.println(response);
          if (!response.getResult().getAccepted()) {
            throw new IllegalStateException("command rejected");
          }
        }
        case "compact" -> {
          var response = unary.compactRun(CompactRunRequest.newBuilder()
              .setRunId(id)
              .setCommandId(newId())
              .setInstructions(content)
              .build());
          System.out.println(response);
          if (!response.getResult().getAccepted()) {
            throw new IllegalStateException("command rejected");
          }
        }
        default -> throw new IllegalArgumentException("unknown action " + action);
      }
    } finally {
      channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private static void showModels(DaemonServiceBlockingStub daemon) {
    var result = daemon.withDeadlineAfter(60, TimeUnit.SECONDS).probeRuntimes(
        ProbeRuntimesRequest.newBuilder().setLevel(ProbeLevel.PROBE_LEVEL_MODELS).build());
    for (var runtime : result.getRuntimesList()) {
      var summary = RuntimeDescriptor.newBuilder()
          .setRuntimeId(runtime.getRuntimeId())
          .addAllModels(runtime.getModelsList())
          .setDefaultModel(runtime.getDefaultModel())
          .setModelCatalogStateValue(runtime.getModelCatalogStateValue())
          .setModelCatalogIssueValue(runtime.getModelCatalogIssueValue())
          .build();
      // Proto text omits empty strings. Keep an unknown default explicit.
      System.out.println(TextFormat.printer().emittingSingleLine(true).printToString(summary)
          + (summary.getDefaultModel().isEmpty() ? " default_model: \"\"" : ""));
    }
  }

  private static void runAndFollow(DaemonServiceBlockingStub daemon, DaemonServiceBlockingStub unary,
      String runtime, String prompt, boolean once) {
    RunSpec.Builder spec = RunSpec.newBuilder()
        .setRuntimeId(runtime)
        .setInputId(newId())
        .setPrompt(prompt);
    String workdir = System.getenv("AGENTD_WORKDIR");
    if (once) {
      spec.setCloseAfterTurn(true)
          .setModel(envOr("AGENTD_MODEL", "").strip())
          .setWorkspace(WorkspaceSpec.newBuilder().setMode(WorkspaceMode.WORKSPACE_MODE_EPHEMERAL));
    } else if (workdir != null && !workdir.isBlank()) {
      spec.setWorkspace(WorkspaceSpec.newBuilder()
          .setMode(WorkspaceMode.WORKSPACE_MODE_LOCAL_DIR)
          .setLocalPath(workdir));
    }
    var started = unary.startRun(StartRunRequest.newBuilder().setSpec(spec).build());
    System.out.println(started);
    readEvents(daemon, started.getRunId(), started.getStreamId(), 0, true);
  }

  private static long parseCursor(String value) {
    if (!value.matches("[0-9]+")) throw new IllegalArgumentException("expected unsigned decimal after-seq");
    return Long.parseUnsignedLong(value);
  }

  private static void readEvents(DaemonServiceBlockingStub daemon, String runId, String streamId,
      long afterSeq, boolean follow) {
    var request = SubscribeEventsRequest.newBuilder().setRunId(runId).setStreamId(streamId)
        .setAfterSeq(afterSeq).setFollow(follow).build();
    try (var records = new ResumableEventStream(daemon, request)) {
      while (records.hasNext()) {
        var record = records.next();
        if (!runId.equals(record.getRunId()) || !streamId.equals(record.getStreamId())) {
          throw new IllegalStateException("unexpected run or stream identity");
        }
        System.out.println(record);
        var control = record.getControlEvent();
        if (control.getKind() == ControlEventKind.CONTROL_EVENT_KIND_RUN_TERMINAL
            && (control.getRunState() == RunState.RUN_STATE_FAILED
                || control.getRunState() == RunState.RUN_STATE_CANCELLED)) {
          throw new IllegalStateException("run ended in " + control.getRunState());
        }
      }
    }
  }

  private static String newId() {
    return UUID.randomUUID().toString();
  }
}
