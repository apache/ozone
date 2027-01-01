/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hdds.scm;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.XceiverClientProtocolServiceGrpc.XceiverClientProtocolServiceStub;
import org.apache.ratis.thirdparty.io.grpc.ConnectivityState;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ClientCallStreamObserver;
import org.apache.ratis.thirdparty.io.grpc.stub.ClientResponseObserver;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * The pooled send streams of one datanode channel of {@link XceiverClientGrpc}:
 * keeps the idle streams for later requests, and ends them once they have been
 * idle for a while or the connection is no longer ready.
 */
final class PooledGrpcStreams {
  // well below the datanode's 15 minute maxConnectionIdle, which counts only while the connection has no open stream
  static final long IDLE_STREAM_TIMEOUT_NANOS = TimeUnit.MINUTES.toNanos(1);
  private final ManagedChannel channel;
  private final XceiverClientProtocolServiceStub stub;
  // Idle pooled streams, most recently used first. There are never more than the most requests in flight at once
  // (bounded by the client semaphore) within the last idle stream timeout; older idle streams are half-closed.
  private final ConcurrentLinkedDeque<PooledStream> idleStreams = new ConcurrentLinkedDeque<>();
  private final AtomicBoolean watchingState = new AtomicBoolean();
  private final long idleStreamTimeoutNanos;
  private final AtomicBoolean trimScheduled = new AtomicBoolean();

  PooledGrpcStreams(ManagedChannel channel, XceiverClientProtocolServiceStub stub, long idleStreamTimeoutNanos) {
    this.channel = channel;
    this.stub = stub;
    this.idleStreamTimeoutNanos = idleStreamTimeoutNanos;
  }

  /** Takes an idle pooled stream, or opens a new one. */
  PooledStream leaseStream() {
    for (PooledStream stream = idleStreams.poll(); stream != null; stream = idleStreams.poll()) {
      if (!stream.isClosed()) {
        return stream;
      }
    }
    if (watchingState.compareAndSet(false, true)) {
      onStateChange();
    }
    final PooledStream stream = new PooledStream(this);
    stub.withExecutor(stream).send(stream);
    return stream;
  }

  int getIdleStreamCount() {
    int count = 0;
    for (PooledStream stream : idleStreams) {
      if (!stream.isClosed()) {
        count++;
      }
    }
    return count;
  }

  void releaseStream(PooledStream stream) {
    if (stream.isClosed()) {
      return;
    }
    stream.setIdleSince(System.nanoTime());
    idleStreams.push(stream);
    if (channel.getState(false) != ConnectivityState.READY) {
      closeIdleStreams();
    } else {
      scheduleTrim(idleStreamTimeoutNanos);
    }
  }

  private void scheduleTrim(long delayNanos) {
    if (trimScheduled.compareAndSet(false, true)) {
      IdleStreamTrimmer.EXECUTOR.schedule(this::trimIdleStreams, delayNanos, TimeUnit.NANOSECONDS);
    }
  }

  /**
   * Half-closes the streams idle for longer than the timeout. An open stream
   * keeps the connection active on both ends, so without this a quiet client
   * would hold its streams, and the connection, which the datanode reaps only
   * after it has had no open stream for a while.
   */
  private void trimIdleStreams() {
    trimScheduled.set(false);
    final long now = System.nanoTime();
    // the least recently used streams are at the tail
    for (PooledStream oldest = idleStreams.pollLast(); oldest != null; oldest = idleStreams.pollLast()) {
      final long idleNanos = now - oldest.getIdleSince();
      if (idleNanos < idleStreamTimeoutNanos) {
        idleStreams.offerLast(oldest);
        scheduleTrim(idleStreamTimeoutNanos - idleNanos);
        return;
      }
      if (!oldest.isClosed()) {
        oldest.halfClose();
      }
    }
  }

  /**
   * Ends the idle streams once the connection is not ready, e.g. when the
   * datanode sends GOAWAY on shutdown, so that open streams do not hold up
   * its graceful shutdown. Later requests open new streams.
   */
  private void onStateChange() {
    final ConnectivityState state = channel.getState(false);
    if (state != ConnectivityState.READY) {
      closeIdleStreams();
    }
    if (state != ConnectivityState.SHUTDOWN) {
      channel.notifyWhenStateChanged(state, this::onStateChange);
    }
  }

  private void closeIdleStreams() {
    for (PooledStream stream = idleStreams.poll(); stream != null; stream = idleStreams.poll()) {
      if (!stream.isClosed()) {
        stream.halfClose();
      }
    }
  }

  /**
   * A send stream kept open across requests, so a request does not pay for
   * opening and closing an HTTP/2 stream. It carries one request at a time:
   * the datanode serves the requests of a stream in order and replies to each
   * one, so the next reply always belongs to the current request. The gRPC
   * callbacks run on the current request's {@link CallerRunsReplyFuture}, as
   * for a stream opened per request.
   */
  static final class PooledStream implements Executor,
      ClientResponseObserver<ContainerCommandRequestProto, ContainerCommandResponseProto> {
    private final PooledGrpcStreams owner;
    private ClientCallStreamObserver<ContainerCommandRequestProto> requestStream;
    private final AtomicReference<StreamObserver<ContainerCommandResponseProto>> current = new AtomicReference<>();
    private volatile CallerRunsReplyFuture currentFuture;
    private volatile boolean closed;
    private volatile long idleSinceNanos;

    PooledStream(PooledGrpcStreams owner) {
      this.owner = owner;
    }

    @Override
    public void beforeStart(ClientCallStreamObserver<ContainerCommandRequestProto> stream) {
      requestStream = stream;
    }

    void send(ContainerCommandRequestProto request, StreamObserver<ContainerCommandResponseProto> reply,
        CallerRunsReplyFuture future, long deadlineNanos) {
      future.setDeadline(deadlineNanos, () -> cancel(reply));
      currentFuture = future;
      current.set(reply);
      if (closed && current.compareAndSet(reply, null)) {
        // the stream ended after it was leased, before the request was attached, so its callbacks did not fail it
        currentFuture = null;
        reply.onError(Status.UNAVAILABLE.withDescription("pooled stream closed before the request was sent")
            .asRuntimeException());
        return;
      }
      requestStream.onNext(request);
    }

    @Override
    public void execute(Runnable task) {
      final CallerRunsReplyFuture future = current.get() != null ? currentFuture : null;
      if (future != null) {
        future.execute(task);
      } else {
        task.run();
      }
    }

    @Override
    public void onNext(ContainerCommandResponseProto value) {
      final StreamObserver<ContainerCommandResponseProto> reply = current.getAndSet(null);
      currentFuture = null;
      if (reply == null) {
        // no request is attached, e.g. it was abandoned just before this reply: never reuse the stream
        closed = true;
        requestStream.cancel("reply without a request", null);
        return;
      }
      // back in the pool before the permit is released, so the thread woken by the permit finds the stream
      owner.releaseStream(this);
      reply.onNext(value);
    }

    @Override
    public void onError(Throwable t) {
      closed = true;
      final StreamObserver<ContainerCommandResponseProto> reply = current.getAndSet(null);
      currentFuture = null;
      if (reply != null) {
        reply.onError(t);
      }
    }

    @Override
    public void onCompleted() {
      closed = true;
      final StreamObserver<ContainerCommandResponseProto> reply = current.getAndSet(null);
      currentFuture = null;
      if (reply != null) {
        reply.onCompleted();
      }
    }

    boolean isClosed() {
      return closed;
    }

    void setIdleSince(long nanos) {
      idleSinceNanos = nanos;
    }

    long getIdleSince() {
      return idleSinceNanos;
    }

    /** Ends an idle stream, the datanode then completes it. */
    void halfClose() {
      closed = true;
      requestStream.onCompleted();
    }

    /**
     * Called when the request timed out or its waiter gave up: fails the request and drops the stream, unless
     * its reply already returned the stream to the pool, where the stream may carry another request by now.
     */
    private void cancel(StreamObserver<ContainerCommandResponseProto> reply) {
      if (current.compareAndSet(reply, null)) {
        currentFuture = null;
        closed = true;
        requestStream.cancel("request abandoned by the client", null);
        reply.onError(Status.CANCELLED.withDescription("request abandoned by the client").asRuntimeException());
      }
    }
  }

  /**
   * Reply future that is also the gRPC call executor. The callbacks of the
   * call are queued and run by the thread waiting in {@link #get()}, so the
   * response is parsed and the future completed on the caller, without a
   * hand-off through gRPC's shared executor (as gRPC blocking stubs do).
   * Once the waiter returns, queued and later callbacks run directly.
   * Only {@code get} runs the callbacks and enforces the deadline: without a
   * caller in {@code get}, {@code join()} or a dependent stage never completes.
   */
  static final class CallerRunsReplyFuture
      extends CompletableFuture<ContainerCommandResponseProto> implements Executor {
    private static final Runnable WAKE_UP = () -> { };
    private final LinkedBlockingQueue<Runnable> tasks = new LinkedBlockingQueue<>();
    private boolean detached;
    // set by the blocking calls; a request on a pooled stream has no gRPC deadline but this one
    private long deadlineNanos;
    private Runnable onAbandon;

    /**
     * The waiter fails the request with DEADLINE_EXCEEDED once {@code deadline}
     * (in {@link System#nanoTime()}) passes, and runs {@code abandon} when it
     * times out or gives up before the reply.
     */
    void setDeadline(long deadline, Runnable abandon) {
      this.deadlineNanos = deadline;
      this.onAbandon = abandon;
    }

    // A pooled stream's callbacks may run on another request's waiter, so wake this one up.
    @Override
    public boolean complete(ContainerCommandResponseProto value) {
      final boolean completed = super.complete(value);
      execute(WAKE_UP);
      return completed;
    }

    @Override
    public boolean completeExceptionally(Throwable ex) {
      final boolean completed = super.completeExceptionally(ex);
      execute(WAKE_UP);
      return completed;
    }

    @Override
    public void execute(Runnable task) {
      synchronized (tasks) {
        if (!detached) {
          tasks.add(task);
          return;
        }
      }
      task.run();
    }

    @Override
    public ContainerCommandResponseProto get() throws InterruptedException, ExecutionException {
      try {
        if (onAbandon == null) {
          while (!isDone()) {
            tasks.take().run();
          }
        } else {
          runTasksUntil(deadlineNanos);
        }
      } finally {
        detach();
      }
      return super.get();
    }

    @Override
    public ContainerCommandResponseProto get(long time, TimeUnit unit)
        throws InterruptedException, ExecutionException, TimeoutException {
      final long deadline = System.nanoTime() + unit.toNanos(time);
      boolean timedOut = false;
      try {
        if (onAbandon != null && deadlineNanos - deadline <= 0) {
          runTasksUntil(deadlineNanos);
        } else {
          runTasksUntil(deadline, false);
          timedOut = !isDone();
        }
      } finally {
        detach();
      }
      if (timedOut) {
        throw new TimeoutException("timed out waiting for the reply");
      }
      return super.get(0, TimeUnit.NANOSECONDS);
    }

    /** Runs the queued callbacks until the reply arrives or the request deadline passes. */
    private void runTasksUntil(long deadline) throws InterruptedException {
      runTasksUntil(deadline, true);
    }

    private void runTasksUntil(long deadline, boolean requestDeadline) throws InterruptedException {
      while (!isDone()) {
        final long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
          if (requestDeadline) {
            // what the gRPC call deadline reports for a stream opened per request
            completeExceptionally(Status.DEADLINE_EXCEEDED.withDescription(
                "deadline exceeded waiting for the reply").asRuntimeException());
            onAbandon.run();
          }
          return;
        }
        final Runnable task = tasks.poll(remaining, TimeUnit.NANOSECONDS);
        if (task != null) {
          task.run();
        }
      }
    }

    private void detach() {
      if (!isDone() && onAbandon != null) {
        // the waiter was interrupted or timed out: nobody waits for the reply any more
        onAbandon.run();
      }
      synchronized (tasks) {
        detached = true;
      }
      for (Runnable task = tasks.poll(); task != null; task = tasks.poll()) {
        task.run();
      }
    }
  }

  /** Runs the idle stream trims of all channels; a single daemon thread created on first use. */
  private static final class IdleStreamTrimmer {
    private static final ScheduledExecutorService EXECUTOR = Executors.newSingleThreadScheduledExecutor(
        new ThreadFactoryBuilder().setDaemon(true).setNameFormat("XceiverClientGrpc-idle-stream-trimmer").build());
  }
}
