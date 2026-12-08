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

package org.apache.hadoop.ozone.container.common.helpers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;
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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link ContainerMetrics}.
 */
public class TestContainerMetrics {

  private ContainerMetrics metrics;
  private MetricsSource source;

  @BeforeEach
  public void setUp() {
    metrics = new ContainerMetrics(new int[] {60});
    source = MetricsAnnotations.makeSource(metrics);
  }

  @AfterEach
  public void tearDown() {
    metrics.close();
  }

  @Test
  public void testContainerMetricsIsUsedAsItsOwnSource() {
    assertSame(metrics, source);
  }

  @Test
  public void testLatencyRateNamesAreUnchanged() {
    metrics.incContainerOpsLatencies(ContainerProtos.Type.WriteChunk, 10);
    metrics.incContainerOpsLatencies(ContainerProtos.Type.WriteChunk, 20);
    metrics.incContainerLocalOpsLatencies(ContainerProtos.Type.GetBlock, 100);
    metrics.incContainerLocalOpsLatencies(ContainerProtos.Type.GetBlock, 300);
    metrics.incContainerLocalOpsInQueueLatencies(ContainerProtos.Type.Echo, 40);
    metrics.incContainerLocalOpsInQueueLatencies(ContainerProtos.Type.Echo, 60);

    Map<String, Number> values = snapshotMetrics();

    assertEquals(2L, values.get("LatencyNsWriteChunkNumOps").longValue());
    assertEquals(15.0, values.get("LatencyNsWriteChunkAvgTime").doubleValue(), 0.001);
    assertEquals(2L, values.get("LocalLatencyNsGetBlockNumOps").longValue());
    assertEquals(200.0, values.get("LocalLatencyNsGetBlockAvgTime").doubleValue(), 0.001);
    assertEquals(2L, values.get("LocalInQueueLatencyNsEchoNumOps").longValue());
    assertEquals(50.0, values.get("LocalInQueueLatencyNsEchoAvgTime").doubleValue(), 0.001);

    assertThat(values).doesNotContainKeys(
        "LatencyNsWriteChunkStdevTime",
        "LocalLatencyNsGetBlockStdevTime",
        "LocalInQueueLatencyNsEchoStdevTime");
  }

  @Test
  public void testRatesAreInTheRegistryRecord() {
    metrics.incContainerOpsMetrics(ContainerProtos.Type.WriteChunk);
    metrics.incContainerOpsLatencies(ContainerProtos.Type.WriteChunk, 5);

    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    source.getMetrics(collector, true);
    assertEquals(1, collector.getRecords().size());

    MetricsRecord record = collector.getRecords().get(0);
    assertEquals("StorageContainerMetrics", record.name());
    Map<String, Number> values = new HashMap<>();
    for (AbstractMetric metric : record.metrics()) {
      values.put(metric.name(), metric.value());
    }
    assertEquals(1L, values.get("NumOps").longValue());
    assertEquals(1L, values.get("numWriteChunk").longValue());
    assertEquals(1L, values.get("LatencyNsWriteChunkNumOps").longValue());
    assertThat(values).containsKeys("WriteChunkNanos60sNumOps");
  }

  @Test
  public void testConcurrentOpsLatencyAddsAreCountedExactly() throws InterruptedException {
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
              metrics.incContainerOpsLatencies(ContainerProtos.Type.PutBlock, 1);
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
        snapshotMetrics().get("LatencyNsPutBlockNumOps").longValue());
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
