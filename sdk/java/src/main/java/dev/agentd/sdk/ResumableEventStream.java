package dev.agentd.sdk;

import dev.agentd.v1.ControlEventKind;
import dev.agentd.v1.DaemonServiceGrpc;
import dev.agentd.v1.RecordEnvelope;
import dev.agentd.v1.SubscribeEventsRequest;
import dev.agentd.v1.SubscribeEventsResponse;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Blocking replay or follow of one stream. One thread consumes the iterator. Any thread may
 * call {@link #close()} to cancel an active RPC or wake an iterator waiting to reconnect.
 */
public final class ResumableEventStream implements Iterator<RecordEnvelope>, AutoCloseable {
  /** Retry budget for the entire subscription, with delays in milliseconds. */
  public record Options(int maxRetries, long initialBackoffMs, long maxBackoffMs) {
    public static final Options DEFAULT = new Options(5, 250, 5_000);

    public Options {
      if (maxRetries < 0 || initialBackoffMs < 0 || maxBackoffMs < initialBackoffMs) {
        throw new IllegalArgumentException("Invalid subscription retry or backoff options");
      }
    }
  }

  private final DaemonServiceGrpc.DaemonServiceBlockingStub daemon;
  private final SubscribeEventsRequest request;
  private final Options options;
  private final Context.CancellableContext lifetime;
  private final CountDownLatch closed = new CountDownLatch(1);
  private Iterator<SubscribeEventsResponse> responses;
  private RecordEnvelope pending;
  private long lastSeq;
  private long backoffMs;
  private int retries;

  public ResumableEventStream(DaemonServiceGrpc.DaemonServiceBlockingStub daemon, SubscribeEventsRequest request) {
    this(daemon, request, Options.DEFAULT);
  }

  public ResumableEventStream(
      DaemonServiceGrpc.DaemonServiceBlockingStub daemon, SubscribeEventsRequest request, Options options) {
    this.daemon = Objects.requireNonNull(daemon);
    this.request = Objects.requireNonNull(request);
    this.options = Objects.requireNonNull(options);
    lastSeq = request.getAfterSeq();
    backoffMs = options.initialBackoffMs();
    lifetime = Context.current().withCancellation();
    lifetime.addListener(ignored -> closed.countDown(), Runnable::run);
  }

  @Override
  public boolean hasNext() {
    while (!lifetime.isCancelled()) {
      if (pending != null) return true;
      try {
        if (responses == null) {
          var resumed = request.toBuilder().setAfterSeq(lastSeq).build();
          responses = lifetime.call(() -> daemon.subscribeEvents(resumed));
        }
        if (!responses.hasNext()) {
          close();
          return false;
        }
        var response = responses.next();
        if (response.hasRecord() && Long.compareUnsigned(response.getRecord().getSeq(), lastSeq) > 0) {
          pending = response.getRecord();
        }
      } catch (StatusRuntimeException error) {
        if (lifetime.isCancelled()) return false;
        var code = error.getStatus().getCode();
        if (retries >= options.maxRetries()
            || (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED)) {
          close();
          throw error;
        }
        responses = null;
        retries++;
        waitToReconnect();
      } catch (RuntimeException error) {
        close();
        throw error;
      } catch (Exception error) {
        close();
        throw new IllegalStateException("Could not start event subscription", error);
      }
    }
    return false;
  }

  @Override
  public RecordEnvelope next() {
    if (!hasNext()) throw new NoSuchElementException();
    RecordEnvelope record = pending;
    pending = null;
    lastSeq = record.getSeq();
    if (record.getAgentPathCount() == 0 &&
        record.getControlEvent().getKind() == ControlEventKind.CONTROL_EVENT_KIND_RUN_TERMINAL) close();
    return record;
  }

  @Override
  public void close() {
    lifetime.cancel(null);
  }

  private void waitToReconnect() {
    try {
      closed.await(backoffMs, TimeUnit.MILLISECONDS);
    } catch (InterruptedException error) {
      close();
      Thread.currentThread().interrupt();
      throw Status.CANCELLED.withCause(error).asRuntimeException();
    }
    backoffMs += Math.min(backoffMs, options.maxBackoffMs() - backoffMs);
  }
}
