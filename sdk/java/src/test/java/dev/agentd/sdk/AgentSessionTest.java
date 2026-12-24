package dev.agentd.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.agentd.v1.CleanupState;
import dev.agentd.v1.ControlEvent;
import dev.agentd.v1.ControlEventKind;
import dev.agentd.v1.GetRunRequest;
import dev.agentd.v1.GetRunResponse;
import dev.agentd.v1.ModelWireAPI;
import dev.agentd.v1.RecordEnvelope;
import dev.agentd.v1.RunSpec;
import dev.agentd.v1.RunState;
import dev.agentd.v1.SandboxLifecycleMode;
import dev.agentd.v1.SemanticEvent;
import dev.agentd.v1.SemanticEventKind;
import dev.agentd.v1.StartRunRequest;
import dev.agentd.v1.StartRunResponse;
import dev.agentd.v1.SubscribeEventsResponse;
import dev.agentd.v1.WorkspaceMode;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class AgentSessionTest {
  @Test
  void runsMultiTurnSandboxSessionWithUnifiedGatewayAndColdResume() {
    var specs = new ArrayList<RunSpec>();
    var channel = new Channel() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
          MethodDescriptor<ReqT, RespT> method, CallOptions callOptions) {
        return new ClientCall<>() {
          private Listener<RespT> listener;
          private ReqT request;
          private List<RespT> streamResponses;
          private int streamIndex;
          private boolean closed;

          @Override
          public void start(Listener<RespT> responseListener, Metadata headers) {
            this.listener = responseListener;
          }

          @Override
          public void request(int numMessages) {
            if (streamResponses == null || closed) {
              return;
            }
            for (int i = 0; i < numMessages && !closed; i++) {
              if (streamIndex < streamResponses.size()) {
                listener.onMessage(streamResponses.get(streamIndex++));
              } else {
                closed = true;
                listener.onClose(Status.OK, new Metadata());
              }
            }
          }

          @Override
          public void cancel(String message, Throwable cause) {
            closed = true;
          }

          @Override
          public void halfClose() {
            String fullMethod = method.getFullMethodName();
            if (fullMethod.endsWith("/StartRun")) {
              StartRunRequest req = (StartRunRequest) request;
              specs.add(req.getSpec());
              @SuppressWarnings("unchecked")
              RespT resp = (RespT) StartRunResponse.newBuilder()
                  .setRunId(req.getSpec().getRunId())
                  .setSessionId(req.getSpec().getSessionId())
                  .setStreamId("stream-" + req.getSpec().getRunId())
                  .setState(RunState.RUN_STATE_RUNNING)
                  .build();
              listener.onMessage(resp);
              listener.onClose(Status.OK, new Metadata());
            } else if (fullMethod.endsWith("/SubscribeEvents")) {
              List<SubscribeEventsResponse> events = List.of(
                  SubscribeEventsResponse.newBuilder().setRecord(RecordEnvelope.newBuilder()
                      .setSeq(1).setSemanticEvent(SemanticEvent.newBuilder()
                          .setKind(SemanticEventKind.SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA)
                          .setText("hello "))).build(),
                  SubscribeEventsResponse.newBuilder().setRecord(RecordEnvelope.newBuilder()
                      .setSeq(2).setSemanticEvent(SemanticEvent.newBuilder()
                          .setKind(SemanticEventKind.SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA)
                          .setText("java"))).build(),
                  SubscribeEventsResponse.newBuilder().setRecord(RecordEnvelope.newBuilder()
                      .setSeq(3).setControlEvent(ControlEvent.newBuilder()
                          .setKind(ControlEventKind.CONTROL_EVENT_KIND_RUN_TERMINAL)
                          .setRunState(RunState.RUN_STATE_SUCCEEDED)
                          .setCleanupState(CleanupState.CLEANUP_STATE_CONFIRMED))).build());
              streamResponses = new ArrayList<>(events.size());
              for (var ev : events) {
                @SuppressWarnings("unchecked")
                RespT resp = (RespT) ev;
                streamResponses.add(resp);
              }
              request(1);
            } else if (fullMethod.endsWith("/GetRun")) {
              GetRunRequest req = (GetRunRequest) request;
              @SuppressWarnings("unchecked")
              RespT resp = (RespT) GetRunResponse.newBuilder()
                  .setRunId(req.getRunId())
                  .setNativeSessionHandle("native-java-1")
                  .setState(RunState.RUN_STATE_SUCCEEDED)
                  .setCleanupState(CleanupState.CLEANUP_STATE_CONFIRMED)
                  .build();
              listener.onMessage(resp);
              listener.onClose(Status.OK, new Metadata());
            }
          }

          @Override
          public void sendMessage(ReqT message) {
            this.request = message;
          }
        };
      }

      @Override
      public String authority() {
        return "localhost";
      }
    };

    var stub = AgentdClients.blockingDaemon(channel, "secret-token");
    var session = AgentSession.create(stub, AgentSession.Options.builder("codex")
        .model("zcode/GLM-5.3-Flash")
        .workdir("/srv/users/alice")
        .gateway(AgentSession.Gateway.of("http://host.docker.internal:3425", "gw-key"))
        .sandbox(AgentSession.Sandbox.builder()
            .image("agentd-sandbox:local")
            .scopeId("user:alice")
            .lifecycle(SandboxLifecycleMode.SANDBOX_LIFECYCLE_MODE_PER_RUN)
            .memoryMb(2048)
            .cpus(2.0)
            .addMount("/srv/shared", "/shared", false)
            .build())
        .build());

    var deltas = new StringBuilder();
    var r1 = session.send("turn 1", deltas::append);
    assertEquals("hello java", r1.text());
    assertEquals("hello java", deltas.toString());
    assertEquals("native-java-1", r1.nativeSessionHandle());
    assertEquals(CleanupState.CLEANUP_STATE_CONFIRMED, r1.cleanupState());

    var r2 = session.send("turn 2");
    assertEquals(RunState.RUN_STATE_SUCCEEDED, r2.state());
    assertEquals(2, specs.size());
    assertEquals(ModelWireAPI.MODEL_WIRE_API_UNSPECIFIED, specs.get(0).getModelProvider().getWireApi());
    assertEquals(WorkspaceMode.WORKSPACE_MODE_DOCKER, specs.get(0).getWorkspace().getMode());
    assertEquals("user:alice", specs.get(0).getWorkspace().getSandbox().getSandboxScopeId());
    assertEquals(2048, specs.get(0).getWorkspace().getSandbox().getLimits().getMemoryMb());
    assertTrue(specs.get(0).getWorkspace().getSandbox().getLimits().getReadOnlyRootfs());
    assertEquals("native-java-1", specs.get(1).getNativeSessionHandle());
    assertEquals(specs.get(0).getSessionId(), specs.get(1).getSessionId());
  }
}
