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

package org.apache.hadoop.ozone.om;

import static org.apache.ozone.test.MetricsAsserts.getDoubleGauge;
import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.impl.MetricsCollectorImpl;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.MutableQuantiles;
import org.apache.hadoop.ozone.conf.OMClientConfig;
import org.apache.hadoop.ozone.om.OmClientMetrics.Handle;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.util.MetricUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;

/** Tests per-command statistics and shared OM client metrics ownership. */
class TestOmClientMetrics {
  @Test
  void recordsStatisticsForObservedCommands() {
    try (Handle handle = OmClientMetrics.acquireHandle(configuration(""))) {
      OmClientMetrics metrics = handle.metrics();
      assertThat(metricNames(metrics)).isEmpty();

      metrics.addLatency(Type.GetKeyInfo, 100_000);
      metrics.addLatency(Type.GetKeyInfo, 300_000);
      metrics.addLatency(Type.CommitKey, 700_000);

      MetricsRecordBuilder snapshot = getMetrics(metrics);
      assertThat(getLongCounter("GetKeyInfoLatencyNsNumOps", snapshot)).isEqualTo(2);
      assertThat(getDoubleGauge("GetKeyInfoLatencyNsAvgTime", snapshot)).isEqualTo(200_000);
      assertThat(getLongCounter("CommitKeyLatencyNsNumOps", snapshot)).isEqualTo(1);
      assertThat(metricNames(metrics)).noneMatch(name -> name.startsWith("ListKeys"));
    }
  }

  @Test
  void sharedSourceSurvivesOneOwnerAndCanBeReacquired() {
    OmClientMetrics previous;
    Handle first = OmClientMetrics.acquireHandle(configuration("60"));
    try (Handle second = OmClientMetrics.acquireHandle(configuration("300"))) {
      previous = first.metrics();
      assertThat(second.metrics()).isSameAs(previous);
      first.close();
      first.close();
      assertThat(DefaultMetricsSystem.instance().getSource(OmClientMetrics.SOURCE_NAME)).isSameAs(previous);
      second.metrics().addLatency(Type.ListKeys, 1);
      assertThat(metricNames(previous)).contains("ListKeysLatencyNs60sNumOps")
          .doesNotContain("ListKeysLatencyNs300sNumOps");
    } finally {
      first.close();
    }
    assertThat(DefaultMetricsSystem.instance().getSource(OmClientMetrics.SOURCE_NAME)).isNull();

    try (Handle next = OmClientMetrics.acquireHandle(configuration("300"))) {
      assertThat(next.metrics()).isNotSameAs(previous);
      first.close();
      assertThat(DefaultMetricsSystem.instance().getSource(OmClientMetrics.SOURCE_NAME)).isSameAs(next.metrics());
      next.metrics().addLatency(Type.ListKeys, 2);
      assertThat(getLongCounter("ListKeysLatencyNsNumOps", getMetrics(next.metrics()))).isEqualTo(1);
      assertThat(metricNames(next.metrics())).contains("ListKeysLatencyNs300sNumOps")
          .doesNotContain("ListKeysLatencyNs60sNumOps");
    }
  }

  @ParameterizedTest
  @MethodSource("percentilesIntervals")
  void parsesPercentilesIntervals(String value, int[] expected) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("ozone.om.client.metrics.percentiles.intervals.seconds", value);
    assertThat(conf.getObject(OMClientConfig.class).getMetricsPercentilesIntervals()).containsExactly(expected);
  }

  static Stream<Arguments> percentilesIntervals() {
    return Stream.of(
        Arguments.of("60, 300", new int[] {60, 300}),
        Arguments.of("  ", new int[0]),
        Arguments.of("0", new int[] {60}),
        Arguments.of("60,60", new int[] {60}),
        Arguments.of("invalid", new int[] {60}),
        Arguments.of(",", new int[] {60}));
  }

  @Test
  void emptyIntervalsDisablePercentiles() {
    try (Handle handle = OmClientMetrics.acquireHandle(configuration(""))) {
      handle.metrics().addLatency(Type.ListKeys, 1);
      assertThat(metricNames(handle.metrics())).contains("ListKeysLatencyNsNumOps")
          .noneMatch(name -> name.contains("Percentile"));
    }
  }

  @Test
  void concurrentFirstUseAndSnapshotsRetainEverySample() throws Exception {
    ExecutorService executor = Executors.newFixedThreadPool(5);
    CountDownLatch start = new CountDownLatch(1);
    try (Handle handle = OmClientMetrics.acquireHandle(new OMClientConfig())) {
      List<Future<?>> writers = new ArrayList<>();
      for (int thread = 0; thread < 4; thread++) {
        writers.add(executor.submit(() -> {
          start.await();
          for (int sample = 0; sample < 500; sample++) {
            handle.metrics().addLatency(Type.GetKeyInfo, 1);
          }
          return null;
        }));
      }
      Future<?> reader = executor.submit(() -> {
        start.await();
        for (int snapshot = 0; snapshot < 20; snapshot++) {
          metricNames(handle.metrics());
        }
        return null;
      });
      start.countDown();
      for (Future<?> writer : writers) {
        writer.get(10, TimeUnit.SECONDS);
      }
      reader.get(10, TimeUnit.SECONDS);
      assertThat(getLongCounter("GetKeyInfoLatencyNsNumOps", getMetrics(handle.metrics()))).isEqualTo(2_000);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void lastCloseStopsQuantilesAndIgnoresLaterSamples() {
    try (MockedStatic<MetricUtil> metricUtil = mockStatic(MetricUtil.class, CALLS_REAL_METHODS)) {
      Handle handle = OmClientMetrics.acquireHandle(configuration("60"));
      OmClientMetrics metrics = handle.metrics();
      metrics.addLatency(Type.GetKeyInfo, 1);

      handle.close();

      metricUtil.verify(() -> MetricUtil.stop(ArgumentMatchers.<Iterable<MutableQuantiles>>any()));
      Set<String> retiredMetrics = metricNames(metrics);
      metrics.addLatency(Type.CommitKey, 1);
      assertThat(metricNames(metrics)).isEqualTo(retiredMetrics);
      assertThat(DefaultMetricsSystem.instance().getSource(OmClientMetrics.SOURCE_NAME)).isNull();
    }
  }

  private static OMClientConfig configuration(String intervals) {
    OMClientConfig clientConfig = new OMClientConfig();
    clientConfig.setMetricsPercentilesIntervals(intervals);
    return clientConfig;
  }

  private static Set<String> metricNames(OmClientMetrics metrics) {
    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    metrics.getMetrics(collector, true);
    Set<String> names = new HashSet<>();
    collector.getRecords().forEach(record -> record.metrics().forEach(metric -> names.add(metric.name())));
    return names;
  }
}
