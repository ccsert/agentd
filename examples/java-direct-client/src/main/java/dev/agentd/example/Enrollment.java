package dev.agentd.example;

import com.google.protobuf.TextFormat;
import dev.agentd.v1.ControlPlaneServiceGrpc;
import dev.agentd.v1.EnrollMachineRequest;
import dev.agentd.v1.EnrollMachineResponse;
import dev.agentd.v1.MachineDescriptor;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.MethodDescriptor;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.net.URI;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** A one-time RPC demonstration. The agentd CLI owns persistent Profile binding. */
final class Enrollment {
  private Enrollment() {}

  static void run() throws InterruptedException {
    String token = env("AGENTD_ENROLL_TOKEN");
    if (token.isEmpty()) throw new IllegalArgumentException("set AGENTD_ENROLL_TOKEN");
    URI endpoint = endpoint(env("AGENTD_CONTROL_PLANE_URL"));
    boolean tls = "https".equalsIgnoreCase(endpoint.getScheme());

    String id = env("AGENTD_MACHINE_ID");
    if (id.isEmpty()) id = UUID.randomUUID().toString();
    var request = EnrollMachineRequest.newBuilder()
        .setEnrollmentToken(token)
        .setRequestedMachineId(id)
        .setMachine(MachineDescriptor.newBuilder().setMachineId(id).setProfileName("java-direct-client"))
        .setDisplayName(env("AGENTD_DISPLAY_NAME"))
        .build();
    // Use a separate channel. No daemon credentials, redirects or application retries.
    int port = endpoint.getPort() == -1 ? (tls ? 443 : 80) : endpoint.getPort();
    var builder = NettyChannelBuilder.forAddress(endpoint.getHost(), port).disableRetry();
    if (tls) builder.useTransportSecurity();
    else builder.usePlaintext();
    String prefix = endpoint.getRawPath().replaceFirst("/+$", "");
    if (!prefix.isEmpty()) builder.intercept(new BasePath(prefix.substring(1)));
    var channel = builder.build();
    try {
      EnrollMachineResponse response;
      try {
        response = ControlPlaneServiceGrpc.newBlockingStub(channel)
            .withDeadlineAfter(15, TimeUnit.SECONDS).enrollMachine(request);
      } catch (RuntimeException failure) {
        // Error descriptions and trailers may echo the submitted token.
        throw new IllegalStateException("enrollment failed, check the control plane before retrying");
      }
      String machineId = response.getMachineId().strip();
      String machineToken = response.getControlPlaneToken().strip();
      if (machineId.isEmpty() || machineToken.isEmpty()
          || machineId.contains(token) || machineId.contains(machineToken)) {
        throw new IllegalStateException("invalid enrollment response");
      }
      if (!response.getControlPlaneEndpoint().isBlank()) endpoint(response.getControlPlaneEndpoint());
      // Build a fresh projection to avoid exposing other response fields or unknown wire data.
      System.out.println(TextFormat.printer().emittingSingleLine(true).printToString(
          MachineDescriptor.newBuilder().setMachineId(machineId).build()));
    } finally {
      channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private static String env(String key) {
    return System.getenv().getOrDefault(key, "").strip();
  }

  private static URI endpoint(String value) {
    URI uri;
    try {
      uri = URI.create(value.strip());
    } catch (IllegalArgumentException invalid) {
      throw new IllegalArgumentException("invalid control plane URL");
    }
    if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
        || uri.getHost() == null || uri.getRawUserInfo() != null || uri.getRawAuthority().endsWith(":")
        || uri.getPort() == 0 || uri.getPort() > 65535
        || uri.getRawQuery() != null || uri.getRawFragment() != null) {
      throw new IllegalArgumentException("expected an HTTP(S) control plane base URL");
    }
    if ("http".equalsIgnoreCase(uri.getScheme()) && !"localhost".equalsIgnoreCase(uri.getHost())
        && !"127.0.0.1".equals(uri.getHost()) && !"[::1]".equals(uri.getHost())) {
      throw new IllegalArgumentException("use HTTPS for remote enrollment");
    }
    return uri;
  }

  // gRPC normally addresses services at /. Preserve an explicitly configured gateway prefix.
  private record BasePath(String prefix) implements ClientInterceptor {
    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
        MethodDescriptor<ReqT, RespT> method, CallOptions options, Channel next) {
      var routed = method.toBuilder()
          .setFullMethodName(prefix + "/" + method.getFullMethodName()).build();
      return next.newCall(routed, options);
    }
  }
}
