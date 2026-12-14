package dev.agentd.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.agentd.v1.AnswerInteractionCommand;
import dev.agentd.v1.AnswerInteractionRequest;
import dev.agentd.v1.AnswerInteractionResponse;
import dev.agentd.v1.ControlEvent;
import dev.agentd.v1.ControlEventKind;
import dev.agentd.v1.GetStatusRequest;
import dev.agentd.v1.GetStatusResponse;
import dev.agentd.v1.InteractionRequest;
import dev.agentd.v1.RecordEnvelope;
import dev.agentd.v1.RunState;
import dev.agentd.v1.SubscribeEventsRequest;
import dev.agentd.v1.SubscribeEventsResponse;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class DaemonClientTest {
  private static final Metadata.Key<String> AUTHORIZATION =
      Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
  private static final SubscribeEventsRequest REQUEST = SubscribeEventsRequest.newBuilder()
      .setStreamId("stream").setFollow(true).build();
  private static final ResumableEventStream.Options NO_WAIT = new ResumableEventStream.Options(2, 0, 0);

  @Test
  void attachesFixedAndRotatingBearerTokensAndHonorsExplicitHeader() {
    var response = new Script(Status.OK, GetStatusResponse.getDefaultInstance());
    var channel = new StubChannel(response, response, response, response);
    var counter = new AtomicInteger();
    var stub = AgentdClients.blockingDaemon(channel, () -> "rotating-" + counter.incrementAndGet());
    var request = GetStatusRequest.getDefaultInstance();
    var headers = new Metadata();
    headers.put(AUTHORIZATION, "Bearer explicit");
    stub.getStatus(request);
    stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers)).getStatus(request);
    stub.getStatus(request);
    AgentdClients.blockingDaemon(channel, "fixed").getStatus(request);
    assertEquals(List.of("Bearer rotating-1", "Bearer explicit", "Bearer rotating-2", "Bearer fixed"), channel.headers);
  }

  @Test
  void reconnectsFromUnsignedCursorAndClosesAtTerminal() {
    long cursor = Long.MAX_VALUE;
    var terminal = RecordEnvelope.newBuilder().setSeq(cursor + 3).setControlEvent(ControlEvent.newBuilder()
        .setKind(ControlEventKind.CONTROL_EVENT_KIND_RUN_TERMINAL)
        .setRunState(RunState.RUN_STATE_SUCCEEDED)).build();
    var child = terminal.toBuilder().setSeq(cursor + 2).addAgentPath("child").build();
    var channel = new StubChannel(
        new Script(Status.UNAVAILABLE, response(cursor), response(cursor + 1)),
        new Script(null, response(cursor + 1), response(cursor), SubscribeEventsResponse.newBuilder().setRecord(child).build(),
            SubscribeEventsResponse.newBuilder().setRecord(terminal).build()));
    try (var stream = new ResumableEventStream(AgentdClients.blockingDaemon(channel, "fixed"),
        REQUEST.toBuilder().setAfterSeq(cursor).build(), NO_WAIT)) {
      assertTrue(stream.hasNext());
      assertTrue(stream.hasNext());
      assertEquals(cursor + 1, stream.next().getSeq());
      assertEquals(child, stream.next());
      assertEquals(terminal, stream.next());
      assertFalse(stream.hasNext());
      assertThrows(NoSuchElementException.class, stream::next);
    }
    assertEquals(List.of(REQUEST.toBuilder().setAfterSeq(cursor).build(),
        REQUEST.toBuilder().setAfterSeq(cursor + 1).build()), channel.requests);
    assertEquals(List.of("Bearer fixed", "Bearer fixed"), channel.headers);
    assertEquals(0, channel.cancelled.getCount());
  }

  @Test
  void normallyExhaustedStreamDoesNotReconnect() {
    var channel = new StubChannel(new Script(Status.OK, SubscribeEventsResponse.getDefaultInstance(), response(1)));
    try (var stream = new ResumableEventStream(AgentdClients.blockingDaemon(channel), REQUEST)) {
      assertEquals(1, stream.next().getSeq());
      assertFalse(stream.hasNext());
    }
    assertEquals(List.of(REQUEST), channel.requests);
  }

  @Test
  void propagatesPermanentErrorsAndStopsWhenRetryBudgetIsExhausted() {
    for (Status status : List.of(Status.UNAUTHENTICATED, Status.PERMISSION_DENIED, Status.NOT_FOUND,
        Status.INVALID_ARGUMENT, Status.CANCELLED, Status.DEADLINE_EXCEEDED)) {
      var failure = new Script(status.withDescription("test failure"));
      var channel = new StubChannel(failure, failure, failure);
      try (var stream = new ResumableEventStream(AgentdClients.blockingDaemon(channel), REQUEST, NO_WAIT)) {
        var thrown = assertThrows(StatusRuntimeException.class, stream::hasNext);
        assertEquals(status.getCode(), thrown.getStatus().getCode());
        assertEquals("test failure", thrown.getStatus().getDescription());
        assertFalse(stream.hasNext());
      }
      assertEquals(status == Status.DEADLINE_EXCEEDED ? 3 : 1, channel.requests.size());
    }
  }

  @Test
  void closeCancelsAnActiveSubscriptionFromAnotherThread() throws Exception {
    var channel = new StubChannel(new Script(null));
    var executor = Executors.newSingleThreadExecutor();
    try (var stream = new ResumableEventStream(AgentdClients.blockingDaemon(channel), REQUEST)) {
      var result = executor.submit(stream::hasNext);
      assertTrue(channel.requested.await(5, TimeUnit.SECONDS));
      stream.close();
      assertFalse(result.get(5, TimeUnit.SECONDS));
    } finally {
      executor.shutdownNow();
    }
    assertEquals(List.of(REQUEST), channel.requests);
    assertEquals(0, channel.cancelled.getCount());
  }

  @Test
  void answersAnInteractionWithTheEventIdentity() {
    var channel = new StubChannel(new Script(Status.OK, AnswerInteractionResponse.getDefaultInstance()));
    var event = RecordEnvelope.newBuilder().setRunId("run").setControlEvent(ControlEvent.newBuilder()
        .setKind(ControlEventKind.CONTROL_EVENT_KIND_INTERACTION_REQUESTED)
        .setInteraction(InteractionRequest.newBuilder().setRequestId("interaction"))).build();
    var answer = AnswerInteractionCommand.newBuilder().setAnswerText("yes").setApproved(true)
        .addSelectedOptions("continue").build();
    AgentdClients.answerInteraction(AgentdClients.blockingDaemon(channel), event, "command", answer);
    assertEquals(List.of(AnswerInteractionRequest.newBuilder().setRunId("run").setCommandId("command")
        .setAnswer(answer.toBuilder().setRequestId("interaction")).build()), channel.requests);
  }

  private static SubscribeEventsResponse response(long seq) {
    return SubscribeEventsResponse.newBuilder().setRecord(RecordEnvelope.newBuilder().setSeq(seq)).build();
  }

  private record Script(Status completion, Object... responses) {}

  /** A local gRPC call stub that delivers scripted responses using ClientCall flow control. */
  private static final class StubChannel extends Channel {
    final List<String> headers = new ArrayList<>();
    final List<Object> requests = new ArrayList<>();
    final CountDownLatch requested = new CountDownLatch(1);
    final CountDownLatch cancelled = new CountDownLatch(1);
    private final Iterator<Script> scripts;

    StubChannel(Script... scripts) {
      this.scripts = List.of(scripts).iterator();
    }

    @Override
    public String authority() {
      return "test";
    }

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(MethodDescriptor<ReqT, RespT> method, CallOptions options) {
      Script script = scripts.next();
      Context context = Context.current();
      return new ClientCall<>() {
        private Listener<RespT> listener;
        private int demand;
        private int sent;
        private boolean ready;
        private boolean done;
        private final Context.CancellationListener cancellation = ignored -> cancel("context cancelled", null);

        @Override
        public synchronized void start(Listener<RespT> responseListener, Metadata metadata) {
          headers.add(metadata.get(AUTHORIZATION));
          listener = responseListener;
          context.addListener(cancellation, Runnable::run);
        }

        @Override
        public synchronized void request(int count) {
          demand += count;
          drain();
        }

        @Override
        public synchronized void cancel(String message, Throwable cause) {
          if (done) return;
          cancelled.countDown();
          complete(Status.CANCELLED.withDescription(message));
        }

        @Override
        public synchronized void halfClose() {
          ready = true;
          requested.countDown();
          drain();
        }

        @Override
        public void sendMessage(ReqT message) {
          requests.add(message);
        }

        @SuppressWarnings("unchecked")
        private void drain() {
          if (!ready || done) return;
          while (demand > 0 && sent < script.responses().length) {
            demand--;
            listener.onMessage((RespT) script.responses()[sent++]);
          }
          if (sent == script.responses().length && script.completion() != null) complete(script.completion());
        }

        private void complete(Status status) {
          done = true;
          context.removeListener(cancellation);
          listener.onClose(status, new Metadata());
        }
      };
    }
  }
}
