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

package org.apache.hadoop.ozone.container.common.transport.server.ratis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.metrics2.AbstractMetric;
import org.apache.hadoop.metrics2.MetricsRecord;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.impl.MetricsCollectorImpl;
import org.apache.hadoop.metrics2.lib.MetricsAnnotations;
import org.apache.ratis.protocol.RaftGroupId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link CSMMetrics}.
 */
public class TestCSMMetrics {

  private CSMMetrics metrics;
  private MetricsSource source;

  @BeforeEach
  public void setUp() {
    metrics = new CSMMetrics(RaftGroupId.valueOf(UUID.randomUUID()));
    source = MetricsAnnotations.makeSource(metrics);
  }

  @Test
  public void testCSMMetricsIsUsedAsItsOwnSource() {
    assertSame(metrics, source);
  }

  @Test
  public void testLatencyRateNamesAreUnchanged() {
    metrics.incPipelineLatencyMs(ContainerProtos.Type.WriteChunk, 10);
    metrics.incPipelineLatencyMs(ContainerProtos.Type.WriteChunk, 20);
    metrics.recordQueueingDelay(ContainerProtos.Type.WriteChunk, 100);
    metrics.recordQueueingDelay(ContainerProtos.Type.WriteChunk, 300);
    metrics.recordApplyTransactionCompletionNs(40);
    metrics.recordApplyTransactionCompletionNs(60);
    metrics.recordWriteStateMachineCompletionNs(5);
    metrics.recordWriteStateMachineQueueingLatencyNs(7);
    metrics.recordUntilApplyTransactionNs(9);
    metrics.recordStartTransactionCompleteNs(11);

    Map<String, Number> values = snapshotMetrics();

    assertEquals(2L, values.get("WriteChunkMsNumOps").longValue());
    assertEquals(15.0, values.get("WriteChunkMsAvgTime").doubleValue(), 0.001);
    assertEquals(2L, values.get("TransactionLatencyMsNumOps").longValue());
    assertEquals(15.0, values.get("TransactionLatencyMsAvgTime").doubleValue(), 0.001);
    assertEquals(2L, values.get("QueueingDelayWriteChunkNsNumOps").longValue());
    assertEquals(200.0, values.get("QueueingDelayWriteChunkNsAvgTime").doubleValue(), 0.001);
    assertEquals(2L, values.get("ApplyTransactionNsNumOps").longValue());
    assertEquals(50.0, values.get("ApplyTransactionNsAvgTime").doubleValue(), 0.001);
    assertEquals(1L, values.get("WriteStateMachineDataNsNumOps").longValue());
    assertEquals(5.0, values.get("WriteStateMachineDataNsAvgTime").doubleValue(), 0.001);
    assertEquals(1L, values.get("WriteStateMachineQueueingLatencyNsNumOps").longValue());
    assertEquals(7.0, values.get("WriteStateMachineQueueingLatencyNsAvgTime").doubleValue(), 0.001);
    assertEquals(1L, values.get("UntilApplyTransactionNsNumOps").longValue());
    assertEquals(9.0, values.get("UntilApplyTransactionNsAvgTime").doubleValue(), 0.001);
    assertEquals(1L, values.get("StartTransactionCompleteNsNumOps").longValue());
    assertEquals(11.0, values.get("StartTransactionCompleteNsAvgTime").doubleValue(), 0.001);

    assertThat(values).doesNotContainKeys(
        "WriteChunkMsStdevTime",
        "ApplyTransactionNsStdevTime",
        "TransactionLatencyMsStdevTime");
  }

  @Test
  public void testRatesAreInTheRegistryRecord() {
    metrics.incNumWriteStateMachineOps();
    metrics.incPipelineLatencyMs(ContainerProtos.Type.WriteChunk, 5);
    metrics.recordApplyTransactionCompletionNs(3);

    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    source.getMetrics(collector, true);
    assertEquals(1, collector.getRecords().size());

    MetricsRecord record = collector.getRecords().get(0);
    assertEquals("CSMMetrics", record.name());
    Map<String, Number> values = new HashMap<>();
    for (AbstractMetric metric : record.metrics()) {
      values.put(metric.name(), metric.value());
    }
    assertEquals(1L, values.get("NumWriteStateMachineOps").longValue());
    assertEquals(1L, values.get("WriteChunkMsNumOps").longValue());
    assertEquals(1L, values.get("ApplyTransactionNsNumOps").longValue());
    assertThat(values).containsKeys("TransactionLatencyMsNumOps");
  }

  @Test
  public void testConcurrentApplyTransactionAddsAreCountedExactly()
      throws InterruptedException {
    int threads = 14;
    int addsPerThread = 1000;
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(threads);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int t = 0; t < threads; t++) {
        pool.submit(() -> {
          try {
            start.await();
            for (int i = 0; i < addsPerThread; i++) {
              metrics.recordApplyTransactionCompletionNs(1);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            done.countDown();
          }
        });
      }
      start.countDown();
      assertTrue(done.await(30, TimeUnit.SECONDS));
    } finally {
      pool.shutdown();
    }

    assertEquals((long) threads * addsPerThread,
        snapshotMetrics().get("ApplyTransactionNsNumOps").longValue());
  }

  private Map<String, Number> snapshotMetrics() {
    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    source.getMetrics(collector, true);
    Map<String, Number> values = new HashMap<>();
    for (MetricsRecord record : collector.getRecords()) {
      for (AbstractMetric metric : record.metrics()) {
        values.put(metric.name(), metric.value());
      }
    }
    return values;
  }
}
