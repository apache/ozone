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

package org.apache.hadoop.ozone.om.snapshot;

import java.util.EnumMap;
import java.util.Map;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableCounterLong;
import org.apache.hadoop.metrics2.lib.MutableRate;
import org.apache.hadoop.ozone.om.snapshot.diff.SnapDiffJobStats;
import org.apache.hadoop.ozone.om.snapshot.diff.SnapDiffJobStats.Stat;

/**
 * Aggregate metrics of the snapshot diff jobs: the job outcomes, the diff mode and the {@link SnapDiffJobStats} of
 * the optimized snapshot diff jobs. The counts of the job statistics are counters and the timers are rates.
 */
@InterfaceAudience.Private
public final class SnapshotDiffMetrics implements MetricsSource {
  private static final String SOURCE_NAME = SnapshotDiffMetrics.class.getSimpleName();

  private final MetricsRegistry registry = new MetricsRegistry(SOURCE_NAME);
  private final MutableCounterLong numJobsDone = registry.newCounter(
      "NumSnapDiffJobsDone", "Snapshot diff jobs that completed", 0L);
  private final MutableCounterLong numJobsCancelled = registry.newCounter(
      "NumSnapDiffJobsCancelled", "Snapshot diff jobs that were cancelled", 0L);
  private final MutableCounterLong numJobsRejected = registry.newCounter(
      "NumSnapDiffJobsRejected", "Snapshot diff jobs rejected for exceeding the parallel jobs limit", 0L);
  private final Map<Stat, MutableCounterLong> counters = new EnumMap<>(Stat.class);
  private final Map<Stat, MutableRate> rates = new EnumMap<>(Stat.class);

  private SnapshotDiffMetrics() {
    for (Stat stat : Stat.values()) {
      if (stat.isTimer()) {
        rates.put(stat, registry.newRate(stat.getMetricName(), stat.getDescription(), false));
      } else {
        counters.put(stat, registry.newCounter(stat.getMetricName(), stat.getDescription(), 0L));
      }
    }
  }

  public static SnapshotDiffMetrics create(String parent) {
    MetricsSystem ms = DefaultMetricsSystem.instance();
    return ms.register(SOURCE_NAME, parent, new SnapshotDiffMetrics());
  }

  public void unRegister() {
    DefaultMetricsSystem.instance().unregisterSource(SOURCE_NAME);
  }

  @Override
  public void getMetrics(MetricsCollector collector, boolean all) {
    registry.snapshot(collector.addRecord(SOURCE_NAME).setContext("dfs"), all);
  }

  /** Adds the statistics of one snapshot diff job to the aggregate metrics. */
  public void addJobStats(SnapDiffJobStats jobStats) {
    for (Stat stat : Stat.values()) {
      if (!jobStats.isRecorded(stat)) {
        continue;
      }
      if (stat.isTimer()) {
        rates.get(stat).add(jobStats.get(stat));
      } else {
        counters.get(stat).incr(jobStats.get(stat));
      }
    }
  }

  public void incNumJobsDone() {
    numJobsDone.incr();
  }

  public void incNumJobsCancelled() {
    numJobsCancelled.incr();
  }

  public void incNumJobsRejected() {
    numJobsRejected.incr();
  }

  public long getNumJobsDone() {
    return numJobsDone.value();
  }

  public long getNumJobsCancelled() {
    return numJobsCancelled.value();
  }

  public long getNumJobsRejected() {
    return numJobsRejected.value();
  }

  /** Returns the aggregate of a counting statistic. */
  public long getCount(Stat stat) {
    return counters.get(stat).value();
  }

  /** Returns the number of jobs for which a timer statistic was recorded. */
  public long getTimerOps(Stat stat) {
    return rates.get(stat).lastStat().numSamples();
  }
}
