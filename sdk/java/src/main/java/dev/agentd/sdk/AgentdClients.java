package dev.agentd.sdk;

import dev.agentd.v1.AnswerInteractionCommand;
import dev.agentd.v1.AnswerInteractionRequest;
import dev.agentd.v1.AnswerInteractionResponse;
import dev.agentd.v1.ControlEventKind;
import dev.agentd.v1.ControlPlaneServiceGrpc;
import dev.agentd.v1.DaemonServiceGrpc;
import dev.agentd.v1.RecordEnvelope;
import io.grpc.Channel;
import java.util.function.Supplier;

/**
 * Ergonomic entry point for Java / Spring Boot applications integrating with agentd
 * over standard HTTP/2 gRPC.
 */
public final class AgentdClients {
  private AgentdClients() {}

  public static DaemonServiceGrpc.DaemonServiceBlockingStub blockingDaemon(Channel channel) {
    return DaemonServiceGrpc.newBlockingStub(channel);
  }

  public static DaemonServiceGrpc.DaemonServiceBlockingStub blockingDaemon(Channel channel, String token) {
    return blockingDaemon(channel).withInterceptors(new BearerAuthClientInterceptor(token));
  }

  public static DaemonServiceGrpc.DaemonServiceBlockingStub blockingDaemon(Channel channel, Supplier<String> token) {
    return blockingDaemon(channel).withInterceptors(new BearerAuthClientInterceptor(token));
  }

  public static DaemonServiceGrpc.DaemonServiceStub asyncDaemon(Channel channel) {
    return DaemonServiceGrpc.newStub(channel);
  }

  public static DaemonServiceGrpc.DaemonServiceStub asyncDaemon(Channel channel, String token) {
    return asyncDaemon(channel).withInterceptors(new BearerAuthClientInterceptor(token));
  }

  public static DaemonServiceGrpc.DaemonServiceStub asyncDaemon(Channel channel, Supplier<String> token) {
    return asyncDaemon(channel).withInterceptors(new BearerAuthClientInterceptor(token));
  }

  public static ControlPlaneServiceGrpc.ControlPlaneServiceStub asyncControlPlane(Channel channel) {
    return ControlPlaneServiceGrpc.newStub(channel);
  }

  /** Answers an interaction using the run and request IDs from its event. */
  public static AnswerInteractionResponse answerInteraction(
      DaemonServiceGrpc.DaemonServiceBlockingStub daemon, RecordEnvelope event,
      String commandId, AnswerInteractionCommand answer) {
    var control = event.getControlEvent();
    String requestId = control.getInteraction().getRequestId();
    if (control.getKind() != ControlEventKind.CONTROL_EVENT_KIND_INTERACTION_REQUESTED
        || requestId.isEmpty() || event.getRunId().isEmpty() || commandId.isBlank()) {
      throw new IllegalArgumentException("Expected an interaction request event and a command ID");
    }
    return daemon.answerInteraction(AnswerInteractionRequest.newBuilder()
        .setRunId(event.getRunId())
        .setCommandId(commandId)
        .setAnswer(answer.toBuilder().setRequestId(requestId))
        .build());
  }
}
