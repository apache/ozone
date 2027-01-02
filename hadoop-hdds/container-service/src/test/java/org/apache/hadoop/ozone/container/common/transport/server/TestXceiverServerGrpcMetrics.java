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

package org.apache.hadoop.ozone.container.common.transport.server;

import static org.apache.ozone.test.MetricsAsserts.assertCounter;
import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.XceiverClientProtocolServiceGrpc;
import org.apache.hadoop.hdds.protocol.datanode.proto.XceiverClientProtocolServiceGrpc.XceiverClientProtocolServiceStub;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.metrics2.AbstractMetric;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.impl.MetricsCollectorImpl;
import org.apache.hadoop.metrics2.impl.MsInfo;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.ContainerTestHelper;
import org.apache.hadoop.ozone.container.common.interfaces.ContainerDispatcher;
import org.apache.hadoop.ozone.util.MetricUtil;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.thirdparty.io.grpc.Attributes;
import org.apache.ratis.thirdparty.io.grpc.Context;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.ServerTransportFilter;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

class TestXceiverServerGrpcMetrics {

  @Test
  void reportsReadExecutorAndClientConnectionMetrics() throws Exception {
    ThreadPoolExecutor readExecutor = new ThreadPoolExecutor(1, 3, 60, TimeUnit.SECONDS,
        new LinkedBlockingQueue<>());
    CountDownLatch taskStarted = new CountDownLatch(1);
    CountDownLatch releaseTask = new CountDownLatch(1);
    XceiverServerGrpcMetrics metrics = new XceiverServerGrpcMetrics(readExecutor, "test-datanode");
    boolean registered = false;
    try {
      readExecutor.execute(() -> {
        taskStarted.countDown();
        try {
          releaseTask.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      assertTrue(taskStarted.await(10, TimeUnit.SECONDS));
      readExecutor.execute(() -> { });
      readExecutor.execute(() -> { });

      String sourceName = MetricUtil.getMetricsSourceName(XceiverServerGrpcMetrics.SOURCE_NAME, "test-datanode");
      assertNull(DefaultMetricsSystem.instance().getSource(sourceName));
      metrics.register();
      registered = true;
      ServerTransportFilter transportFilter = metrics.newTransportFilter();
      transportFilter.transportTerminated(null);
      transportFilter.transportReady(Attributes.EMPTY);
      transportFilter.transportReady(Attributes.EMPTY);
      transportFilter.transportTerminated(Attributes.EMPTY);

      MetricsCollectorImpl collector = new MetricsCollectorImpl();
      MetricsSource source = DefaultMetricsSystem.instance().getSource(sourceName);
      assertNotNull(source);
      source.getMetrics(collector, true);

      assertEquals(OzoneConsts.OZONE, collector.getRecords().get(0).context());
      // Prometheus rejects all metrics of the datanode if a label is repeated
      assertEquals(1, collector.getRecords().get(0).tags().stream()
          .filter(tag -> MsInfo.Context.name().equals(tag.name())).count());
      Iterable<AbstractMetric> all = collector.getRecords().get(0).metrics();
      assertEquals(1L, findLong(all, "ActiveReadExecutorThreads"));
      assertEquals(3L, findLong(all, "MaxReadExecutorThreads"));
      assertEquals(2L, findLong(all, "ReadExecutorQueueLength"));
      assertEquals(1L, findLong(all, "ActiveClientConnections"));
      metrics.unregister();
      registered = false;
      assertNull(DefaultMetricsSystem.instance().getSource(sourceName));
    } finally {
      releaseTask.countDown();
      readExecutor.shutdownNow();
      if (registered) {
        metrics.unregister();
      }
    }
  }

  @Test
  void recordsReadExecutorQueueTime() throws Exception {
    ThreadPoolExecutor readExecutor = new ThreadPoolExecutor(1, 1, 60, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    XceiverServerGrpcMetrics metrics = new XceiverServerGrpcMetrics(readExecutor, "test-datanode");
    try {
      Executor executor = XceiverServerGrpc.timedExecutor(readExecutor, metrics);
      CountDownLatch done = new CountDownLatch(2);
      executor.execute(done::countDown);
      executor.execute(done::countDown);
      assertTrue(done.await(10, TimeUnit.SECONDS));

      assertCounter("ReadExecutorQueueTimeNsNumOps", 2L, getMetrics(metrics));
    } finally {
      readExecutor.shutdownNow();
    }
  }

  @Test
  void unregistersMetricsWhenServerStops() throws Exception {
    DatanodeDetails datanode = MockDatanodeDetails.randomDatanodeDetails();
    String sourceName = MetricUtil.getMetricsSourceName(XceiverServerGrpcMetrics.SOURCE_NAME, datanode.getUuidString());
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OzoneConfigKeys.HDDS_CONTAINER_IPC_RANDOM_PORT, true);
    ThreadPoolExecutor readExecutor = new ThreadPoolExecutor(1, 1, 60, TimeUnit.SECONDS,
        new LinkedBlockingQueue<>());
    assertNull(DefaultMetricsSystem.instance().getSource(sourceName));
    XceiverServerGrpc server = new XceiverServerGrpc(datanode, conf, readExecutor,
        mock(ContainerDispatcher.class), null);
    try {
      assertNotNull(DefaultMetricsSystem.instance().getSource(sourceName));
      server.start();
    } finally {
      try {
        server.stop();
      } finally {
        readExecutor.shutdownNow();
      }
    }
    assertNull(DefaultMetricsSystem.instance().getSource(sourceName));
  }

  /** Checks against a real server that gRPC ends calls with the causes the counters rely on. */
  @Test
  void countsCallsEndedByDeadlineOrCancellationOnARealServer() throws Exception {
    Pipeline pipeline = MockPipeline.createSingleNodePipeline();
    DatanodeDetails datanode = pipeline.getFirstNode();
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OzoneConfigKeys.HDDS_CONTAINER_IPC_RANDOM_PORT, true);
    Semaphore dispatched = new Semaphore(0);
    Semaphore mayFinish = new Semaphore(0);
    ContainerDispatcher dispatcher = mock(ContainerDispatcher.class);
    when(dispatcher.dispatch(any(), any())).thenAnswer(invocation -> {
      dispatched.release();
      mayFinish.acquire();
      return ContainerTestHelper.getCreateContainerResponse(invocation.getArgument(0));
    });
    // With a single thread, gRPC handles the client's cancellation only after the dispatcher returns.
    ThreadPoolExecutor readExecutor = new ThreadPoolExecutor(1, 1, 60, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    XceiverServerGrpc server = new XceiverServerGrpc(datanode, conf, readExecutor, dispatcher, null);
    MetricsSource metrics = DefaultMetricsSystem.instance().getSource(
        MetricUtil.getMetricsSourceName(XceiverServerGrpcMetrics.SOURCE_NAME, datanode.getUuidString()));
    ManagedChannel channel = null;
    try {
      server.start();
      channel = NettyChannelBuilder.forAddress("localhost", server.getIPCPort()).usePlaintext().build();
      XceiverClientProtocolServiceStub stub = XceiverClientProtocolServiceGrpc.newStub(channel);
      ContainerCommandRequestProto request = ContainerTestHelper.getCreateContainerRequest(1L, pipeline);

      mayFinish.release();
      assertNull(send(stub, request).get(30, TimeUnit.SECONDS));
      assertTrue(dispatched.tryAcquire(30, TimeUnit.SECONDS));

      // The dispatcher holds the only thread, so the server's own deadline timer ends the call.
      CompletableFuture<Throwable> expired = send(stub.withDeadlineAfter(1, TimeUnit.SECONDS), request);
      assertTrue(dispatched.tryAcquire(30, TimeUnit.SECONDS));
      assertEquals(Status.Code.DEADLINE_EXCEEDED, Status.fromThrowable(expired.get(30, TimeUnit.SECONDS)).getCode());
      waitForCounters(metrics, 1L, 0L);
      mayFinish.release();

      Context.CancellableContext caller = Context.current().withCancellation();
      CompletableFuture<Throwable> cancelled = caller.call(() -> send(stub, request));
      assertTrue(dispatched.tryAcquire(30, TimeUnit.SECONDS));
      caller.cancel(null);
      assertEquals(Status.Code.CANCELLED, Status.fromThrowable(cancelled.get(30, TimeUnit.SECONDS)).getCode());
      // If the response were sent before the cancellation arrives, the call would end normally.
      GenericTestUtils.waitFor(() -> !readExecutor.getQueue().isEmpty(), 10, 30_000);
      mayFinish.release();
      waitForCounters(metrics, 1L, 1L);
    } finally {
      mayFinish.release(10);
      if (channel != null) {
        channel.shutdownNow();
      }
      server.stop();
      readExecutor.shutdownNow();
    }
  }

  /** Sends a request in a call of its own. The future has the error the call ended with, or null. */
  private static CompletableFuture<Throwable> send(XceiverClientProtocolServiceStub stub,
      ContainerCommandRequestProto request) {
    CompletableFuture<Throwable> end = new CompletableFuture<>();
    StreamObserver<ContainerCommandRequestProto> requests =
        stub.send(new StreamObserver<ContainerCommandResponseProto>() {
          @Override
          public void onNext(ContainerCommandResponseProto response) {
          }

          @Override
          public void onError(Throwable t) {
            end.complete(t);
          }

          @Override
          public void onCompleted() {
            end.complete(null);
          }
        });
    requests.onNext(request);
    requests.onCompleted();
    return end;
  }

  private static void waitForCounters(MetricsSource metrics, long deadlineExceeded, long cancelled) throws Exception {
    GenericTestUtils.waitFor(() -> getLongCounter("DeadlineExceededCalls", getMetrics(metrics)) == deadlineExceeded
        && getLongCounter("CancelledCalls", getMetrics(metrics)) == cancelled, 50, 30_000);
  }

  private static long findLong(Iterable<AbstractMetric> metrics, String name) {
    for (AbstractMetric metric : metrics) {
      if (metric.name().equals(name)) {
        return metric.value().longValue();
      }
    }
    throw new AssertionError("Metric not found: " + name);
  }
}
