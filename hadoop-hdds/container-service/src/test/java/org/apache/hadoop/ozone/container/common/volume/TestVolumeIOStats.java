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

package org.apache.hadoop.ozone.container.common.volume;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.metrics2.AbstractMetric;
import org.apache.hadoop.metrics2.MetricsRecord;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.impl.MetricsCollectorImpl;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link VolumeIOStats}.
 */
public class TestVolumeIOStats {

  private VolumeIOStats stats;
  private MetricsSource source;

  @BeforeEach
  public void setUp() {
    DefaultMetricsSystem.instance().init("TestVolumeIOStats");
    stats = new VolumeIOStats("vol1", "/data/vol1", new int[] {60});
    source = stats;
  }

  @AfterEach
  public void tearDown() {
    stats.unregister();
    DefaultMetricsSystem.instance().stop();
    DefaultMetricsSystem.instance().shutdown();
  }

  @Test
  public void testVolumeIOStatsIsUsedAsItsOwnSource() {
    assertSame(stats, DefaultMetricsSystem.instance().getSource(stats.getMetricsSourceName()));
  }

  @Test
  public void testLatencyRateNamesAreUnchanged() {
    stats.incReadTime(10);
    stats.incReadTime(20);
    stats.incWriteTime(100);
    stats.incWriteTime(300);

    Map<String, Number> values = snapshotMetrics();

    assertEquals(2L, values.get("ReadTimeNumOps").longValue());
    assertEquals(15.0, values.get("ReadTimeAvgTime").doubleValue(), 0.001);
    assertEquals(2L, values.get("WriteTimeNumOps").longValue());
    assertEquals(200.0, values.get("WriteTimeAvgTime").doubleValue(), 0.001);

    assertThat(values).doesNotContainKeys("ReadTimeStdevTime", "WriteTimeStdevTime");
  }

  @Test
  public void testRatesAreInTheRegistryRecord() {
    stats.incReadBytes(42);
    stats.incReadOpCount();
    stats.incWriteBytes(24);
    stats.incWriteOpCount();
    stats.incReadTime(5);

    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    source.getMetrics(collector, true);
    assertEquals(1, collector.getRecords().size());

    MetricsRecord record = collector.getRecords().get(0);
    assertEquals("VolumeIOStats", record.name());
    Map<String, Number> values = new HashMap<>();
    for (AbstractMetric metric : record.metrics()) {
      values.put(metric.name(), metric.value());
    }
    assertEquals(42L, values.get("ReadBytes").longValue());
    assertEquals(1L, values.get("ReadOpCount").longValue());
    assertEquals(24L, values.get("WriteBytes").longValue());
    assertEquals(1L, values.get("WriteOpCount").longValue());
    assertEquals(1L, values.get("ReadTimeNumOps").longValue());
    assertThat(values).containsKeys("WriteTimeNumOps", "ReadLatency60sNumOps");
  }

  @Test
  public void testEmptyIntervalsDoNotNpeOnIncTime() {
    stats.unregister();
    VolumeIOStats emptyIntervals = new VolumeIOStats("vol2", "/data/vol2", new int[0]);
    try {
      assertDoesNotThrow(() -> {
        emptyIntervals.incReadTime(1);
        emptyIntervals.incWriteTime(1);
      });
      assertEquals(1L, emptyIntervals.getReadTime());
      assertEquals(1L, emptyIntervals.getWriteTime());
    } finally {
      emptyIntervals.unregister();
    }
  }

  @Test
  public void testConcurrentReadTimeAddsAreCountedExactly() throws InterruptedException {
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
              stats.incReadTime(1);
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
        snapshotMetrics().get("ReadTimeNumOps").longValue());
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
