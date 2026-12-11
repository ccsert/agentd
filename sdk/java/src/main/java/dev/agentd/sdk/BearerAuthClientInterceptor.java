package dev.agentd.sdk;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.util.Objects;
import java.util.function.Supplier;

/** Adds a local Bearer token per RPC. Preserves an Authorization header already present. */
public final class BearerAuthClientInterceptor implements ClientInterceptor {
  private static final Metadata.Key<String> AUTHORIZATION =
      Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

  private final Supplier<String> token;

  public BearerAuthClientInterceptor(String token) {
    this(() -> token);
  }

  public BearerAuthClientInterceptor(Supplier<String> token) {
    this.token = Objects.requireNonNull(token);
  }

  @Override
  public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
      MethodDescriptor<ReqT, RespT> method, CallOptions options, Channel next) {
    return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, options)) {
      @Override
      public void start(Listener<RespT> listener, Metadata headers) {
        if (!headers.containsKey(AUTHORIZATION)) {
          String value = token.get();
          if (value == null || value.isEmpty() || value.chars().anyMatch(Character::isWhitespace)) {
            throw new IllegalArgumentException("Expected a non-empty Bearer token without whitespace");
          }
          headers.put(AUTHORIZATION, "Bearer " + value);
        }
        super.start(listener, headers);
      }
    };
  }
}
