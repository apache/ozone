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

import java.io.Closeable;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.annotation.Metric;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableCounterLong;
import org.apache.hadoop.metrics2.lib.MutableGaugeInt;
import org.apache.hadoop.metrics2.lib.MutableQuantiles;
import org.apache.hadoop.ozone.util.ConcurrentMutableRate;
import org.apache.hadoop.ozone.util.ConcurrentMutableStat;
import org.apache.hadoop.ozone.util.MetricUtil;

/**
 * Storage Container DataNode metrics.
 *
 * <p>Op latency rates are held outside the {@link MetricsRegistry} as lock-free
 * {@link ConcurrentMutableRate}s, because they are updated on every container op
 * and {@code MutableStat.add} is synchronized. {@link #getMetrics} snapshots them
 * next to the registry, keeping the emitted metric names unchanged.
 */
@InterfaceAudience.Private
@Metrics(about = "Storage Container DataNode Metrics", context = "dfs")
public class ContainerMetrics implements Closeable, MetricsSource {
  public static final String STORAGE_CONTAINER_METRICS =
      "StorageContainerMetrics";
  @Metric private MutableCounterLong numOps;
  @Metric private MutableCounterLong containerDeleteFailedNonEmpty;
  @Metric private MutableCounterLong containerDeleteFailedBlockCountNotZero;
  @Metric private MutableCounterLong containerForceDelete;
  @Metric private MutableCounterLong numReadStateMachine;
  @Metric private MutableCounterLong bytesReadStateMachine;
  @Metric private MutableCounterLong numContainerReconciledWithoutChanges;
  @Metric private MutableCounterLong numContainerReconciledWithChanges;

  /** for remote requests. */
  private final EnumMap<ContainerProtos.Type, MutableCounterLong> numOpsArray;
  private final EnumMap<ContainerProtos.Type, MutableCounterLong> opsBytesArray;
  private final EnumMap<ContainerProtos.Type, MutableCounterLong> opsForClosedContainer;
  private final EnumMap<ContainerProtos.Type, ConcurrentMutableRate> opsLatency;
  private final EnumMap<ContainerProtos.Type, MutableQuantiles[]> opsLatQuantiles;

  /** for local short-circuit requests. */
  private final EnumMap<ContainerProtos.Type, MutableCounterLong> numLocalOpsArray;
  private final EnumMap<ContainerProtos.Type, MutableCounterLong> opsLocalBytesArray;
  private final EnumMap<ContainerProtos.Type, ConcurrentMutableRate> opsLocalLatencyNs;
  private final EnumMap<ContainerProtos.Type, ConcurrentMutableRate> opsLocalInQueueLatencyNs;

  @Metric("Number of domain socket connections established")
  private MutableCounterLong numLocalConnectionEstablished;
  @Metric("Number of domain socket connections rejected because the connection limit is reached")
  private MutableCounterLong numLocalConnectionRejected;
  @Metric("Number of open domain socket connections")
  private MutableGaugeInt numLocalConnectionOpen;
  private final ConcurrentMutableStat localConnectionLifetimeMs;
  private final MutableQuantiles[] localConnectionLifetimeMsQuantiles;
  private final ConcurrentMutableStat localConnectionRequests;
  private final MutableQuantiles[] localConnectionRequestsQuantiles;
  /** Time a domain socket connection waits for an in-flight slot or a response slot, recorded only when it waits. */
  private final ConcurrentMutableRate localConnectionInFlightWaitNs;
  private final MutableQuantiles[] localConnectionInFlightWaitNsQuantiles;
  private final ConcurrentMutableRate localConnectionResponseSlotWaitNs;
  private final MutableQuantiles[] localConnectionResponseSlotWaitNsQuantiles;

  // TODO: https://issues.apache.org/jira/browse/HDDS-13555
  @SuppressWarnings("PMD.SingularField")
  private MetricsRegistry registry;

  public ContainerMetrics(int[] intervals) {
    final int len = intervals.length;
    this.numOpsArray = new EnumMap<>(ContainerProtos.Type.class);
    this.opsBytesArray = new EnumMap<>(ContainerProtos.Type.class);
    this.opsForClosedContainer = new EnumMap<>(ContainerProtos.Type.class);
    this.opsLatency = new EnumMap<>(ContainerProtos.Type.class);
    this.opsLatQuantiles = new EnumMap<>(ContainerProtos.Type.class);
    this.registry = new MetricsRegistry("StorageContainerMetrics");

    for (ContainerProtos.Type type : ContainerProtos.Type.values()) {
      numOpsArray.put(type, registry.newCounter(
          "num" + type, "number of " + type + " ops", (long) 0));
      opsBytesArray.put(type, registry.newCounter(
          "bytes" + type, "bytes used by " + type + " op", (long) 0));
      opsForClosedContainer.put(type, registry.newCounter("bytesForClosedContainer" + type,
          "bytes used by " + type + " for closed container op", (long) 0));
      opsLatency.put(type, new ConcurrentMutableRate("latencyNs" + type, type + " op", false));

      MutableQuantiles[] latQuantiles = new MutableQuantiles[len];
      for (int j = 0; j < len; j++) {
        int interval = intervals[j];
        String quantileName = type + "Nanos" + interval + "s";
        latQuantiles[j] = registry.newQuantiles(quantileName,
            "latency of Container ops", "ops", "latencyNs", interval);
      }
      opsLatQuantiles.put(type, latQuantiles);
    }

    this.numLocalOpsArray = new EnumMap<>(ContainerProtos.Type.class);
    this.opsLocalBytesArray = new EnumMap<>(ContainerProtos.Type.class);
    this.opsLocalLatencyNs = new EnumMap<>(ContainerProtos.Type.class);
    this.opsLocalInQueueLatencyNs = new EnumMap<>(ContainerProtos.Type.class);

    List<ContainerProtos.Type> localTypeList = new ArrayList<>();
    localTypeList.add(ContainerProtos.Type.GetBlock);
    localTypeList.add(ContainerProtos.Type.Echo);
    for (ContainerProtos.Type type : localTypeList) {
      numLocalOpsArray.put(type, registry.newCounter(
          "numLocal" + type, "number of " + type + " ops", (long) 0));
      opsLocalBytesArray.put(type, registry.newCounter(
          "localBytes" + type, "bytes used by " + type + "op", (long) 0));
      opsLocalLatencyNs.put(type,
          new ConcurrentMutableRate("localLatencyNs" + type, type + " op", false));
      opsLocalInQueueLatencyNs.put(type,
          new ConcurrentMutableRate("localInQueueLatencyNs" + type, type + " op", false));
    }
    this.localConnectionLifetimeMs = new ConcurrentMutableStat("localConnectionLifetime",
        "lifetime of closed domain socket connections", "Connections", "Ms", false);
    this.localConnectionRequests = new ConcurrentMutableStat("localConnectionRequests",
        "requests received by closed domain socket connections", "Connections", "Requests", false);
    this.localConnectionLifetimeMsQuantiles = new MutableQuantiles[len];
    this.localConnectionRequestsQuantiles = new MutableQuantiles[len];
    this.localConnectionInFlightWaitNsQuantiles = new MutableQuantiles[len];
    this.localConnectionResponseSlotWaitNsQuantiles = new MutableQuantiles[len];
    for (int j = 0; j < len; j++) {
      int interval = intervals[j];
      localConnectionLifetimeMsQuantiles[j] = registry.newQuantiles("localConnectionLifetime" + interval + "s",
          "lifetime of closed domain socket connections", "Connections", "Ms", interval);
      localConnectionRequestsQuantiles[j] = registry.newQuantiles("localConnectionRequests" + interval + "s",
          "requests received by closed domain socket connections", "Connections", "Requests", interval);
      localConnectionInFlightWaitNsQuantiles[j] = registry.newQuantiles("localConnectionInFlightWait" + interval + "s",
          "time a domain socket connection waits for an in-flight request slot", "Waits", "Ns", interval);
      localConnectionResponseSlotWaitNsQuantiles[j] = registry.newQuantiles(
          "localConnectionResponseSlotWait" + interval + "s",
          "time a domain socket connection waits for a server wide response slot", "Waits", "Ns", interval);
    }
    this.localConnectionInFlightWaitNs = new ConcurrentMutableRate("localConnectionInFlightWaitNs",
        "time a domain socket connection waits for an in-flight request slot", false);
    this.localConnectionResponseSlotWaitNs = new ConcurrentMutableRate("localConnectionResponseSlotWaitNs",
        "time a domain socket connection waits for a server wide response slot", false);
  }

  public static ContainerMetrics create(ConfigurationSource conf) {
    MetricsSystem ms = DefaultMetricsSystem.instance();
    // Percentile measurement is off by default, by watching no intervals
    int[] intervals =
        conf.getInts(HddsConfigKeys.HDDS_METRICS_PERCENTILES_INTERVALS_KEY);
    return ms.register(STORAGE_CONTAINER_METRICS,
                       "Storage Container Node Metrics",
                       new ContainerMetrics(intervals));
  }

  public static void remove() {
    MetricsSystem ms = DefaultMetricsSystem.instance();
    ms.unregisterSource(STORAGE_CONTAINER_METRICS);
  }

  @Override
  public void close() {
    opsLatQuantiles.values().forEach(MetricUtil::stop);
    MetricUtil.stop(localConnectionLifetimeMsQuantiles);
    MetricUtil.stop(localConnectionRequestsQuantiles);
    MetricUtil.stop(localConnectionInFlightWaitNsQuantiles);
    MetricUtil.stop(localConnectionResponseSlotWaitNsQuantiles);
  }

  @Override
  public void getMetrics(MetricsCollector collector, boolean all) {
    MetricsRecordBuilder builder = collector.addRecord(registry.info());
    registry.snapshot(builder, all);
    for (ConcurrentMutableRate rate : opsLatency.values()) {
      rate.snapshot(builder, all);
    }
    for (ConcurrentMutableRate rate : opsLocalLatencyNs.values()) {
      rate.snapshot(builder, all);
    }
    for (ConcurrentMutableRate rate : opsLocalInQueueLatencyNs.values()) {
      rate.snapshot(builder, all);
    }
    localConnectionLifetimeMs.snapshot(builder, all);
    localConnectionRequests.snapshot(builder, all);
    localConnectionInFlightWaitNs.snapshot(builder, all);
    localConnectionResponseSlotWaitNs.snapshot(builder, all);
  }

  public void incContainerOpsMetrics(ContainerProtos.Type type) {
    numOps.incr();
    numOpsArray.get(type).incr();
  }

  public void incContainerOpsLatencies(ContainerProtos.Type type, long latencyNs) {
    opsLatency.get(type).add(latencyNs);
    for (MutableQuantiles q: opsLatQuantiles.get(type)) {
      q.add(latencyNs);
    }
  }

  public void incContainerBytesStats(ContainerProtos.Type type, long bytes) {
    opsBytesArray.get(type).incr(bytes);
  }

  public void incContainerLocalOpsMetrics(ContainerProtos.Type type) {
    numLocalOpsArray.get(type).incr();
  }

  public long getContainerLocalOpsMetrics(ContainerProtos.Type type) {
    return numLocalOpsArray.get(type).value();
  }

  public void incContainerLocalOpsLatencies(ContainerProtos.Type type, long nanoSeconds) {
    opsLocalLatencyNs.get(type).add(nanoSeconds);
  }

  public void incContainerLocalOpsInQueueLatencies(ContainerProtos.Type type, long nanoSeconds) {
    opsLocalInQueueLatencyNs.get(type).add(nanoSeconds);
  }

  public void incContainerLocalBytesStats(ContainerProtos.Type type, long bytes) {
    opsLocalBytesArray.get(type).incr(bytes);
  }

  public void incLocalConnectionEstablished() {
    numLocalConnectionEstablished.incr();
    numLocalConnectionOpen.incr();
  }

  public void incLocalConnectionRejected() {
    numLocalConnectionRejected.incr();
  }

  public void localConnectionClosed(long lifetimeMs, long requests) {
    numLocalConnectionOpen.decr();
    localConnectionLifetimeMs.add(lifetimeMs);
    localConnectionRequests.add(requests);
    for (MutableQuantiles q : localConnectionLifetimeMsQuantiles) {
      q.add(lifetimeMs);
    }
    for (MutableQuantiles q : localConnectionRequestsQuantiles) {
      q.add(requests);
    }
  }

  public void addLocalConnectionInFlightWaitNs(long nanoSeconds) {
    localConnectionInFlightWaitNs.add(nanoSeconds);
    for (MutableQuantiles q : localConnectionInFlightWaitNsQuantiles) {
      q.add(nanoSeconds);
    }
  }

  public void addLocalConnectionResponseSlotWaitNs(long nanoSeconds) {
    localConnectionResponseSlotWaitNs.add(nanoSeconds);
    for (MutableQuantiles q : localConnectionResponseSlotWaitNsQuantiles) {
      q.add(nanoSeconds);
    }
  }

  public long getLocalConnectionEstablished() {
    return numLocalConnectionEstablished.value();
  }

  public long getLocalConnectionRejected() {
    return numLocalConnectionRejected.value();
  }

  public int getLocalConnectionOpen() {
    return numLocalConnectionOpen.value();
  }

  public void incClosedContainerBytesStats(ContainerProtos.Type type, long bytes) {
    opsForClosedContainer.get(type).incr(bytes);
  }

  public void incContainerDeleteFailedBlockCountNotZero() {
    containerDeleteFailedBlockCountNotZero.incr();
  }

  public void incContainerDeleteFailedNonEmpty() {
    containerDeleteFailedNonEmpty.incr();
  }

  public void incContainersForceDelete() {
    containerForceDelete.incr();
  }

  public long getContainerDeleteFailedNonEmpty() {
    return containerDeleteFailedNonEmpty.value();
  }

  public long getContainerDeleteFailedBlockCountNotZero() {
    return containerDeleteFailedBlockCountNotZero.value();
  }

  public long getContainerForceDelete() {
    return containerForceDelete.value();
  }

  public void incNumReadStateMachine() {
    numReadStateMachine.incr();
  }

  public long getNumReadStateMachine() {
    return numReadStateMachine.value();
  }

  public void incBytesReadStateMachine(long bytes) {
    bytesReadStateMachine.incr(bytes);
  }

  public long getBytesReadStateMachine() {
    return bytesReadStateMachine.value();
  }

  public void incContainerReconciledWithoutChanges() {
    numContainerReconciledWithoutChanges.incr();
  }

  public void incContainerReconciledWithChanges() {
    numContainerReconciledWithChanges.incr();
  }
}
