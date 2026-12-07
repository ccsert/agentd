package dev.agentd.sdk;

import dev.agentd.v1.ControlPlaneServiceGrpc;
import dev.agentd.v1.DaemonServiceGrpc;
import io.grpc.Channel;

/**
 * Ergonomic entry point for Java / Spring Boot applications integrating with agentd
 * over standard HTTP/2 gRPC.
 */
public final class AgentdClients {
  private AgentdClients() {}

  public static DaemonServiceGrpc.DaemonServiceBlockingStub blockingDaemon(Channel channel) {
    return DaemonServiceGrpc.newBlockingStub(channel);
  }

  public static DaemonServiceGrpc.DaemonServiceStub asyncDaemon(Channel channel) {
    return DaemonServiceGrpc.newStub(channel);
  }

  public static ControlPlaneServiceGrpc.ControlPlaneServiceStub asyncControlPlane(Channel channel) {
    return ControlPlaneServiceGrpc.newStub(channel);
  }
}
