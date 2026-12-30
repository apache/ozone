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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.ozone.om.snapshot.diff.SnapDiffJobStats;
import org.apache.hadoop.ozone.om.snapshot.diff.SnapDiffJobStats.Stat;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the aggregation of snapshot diff job statistics into {@link SnapshotDiffMetrics}.
 */
class TestSnapshotDiffMetrics {

  private SnapshotDiffMetrics metrics;

  @BeforeEach
  void setUp() {
    metrics = SnapshotDiffMetrics.create("test");
  }

  @AfterEach
  void tearDown() {
    metrics.unRegister();
  }

  @Test
  void testJobOutcomeCounters() {
    metrics.incNumJobsDone();
    metrics.incNumJobsDone();
    metrics.incNumJobsCancelled();
    metrics.incNumJobsRejected();

    assertEquals(2L, metrics.getNumJobsDone());
    assertEquals(1L, metrics.getNumJobsCancelled());
    assertEquals(1L, metrics.getNumJobsRejected());
  }

  @Test
  void testJobStatsAreAggregated() {
    SnapDiffJobStats first = new SnapDiffJobStats();
    first.add(Stat.DELTA_SST_FILES, 3L);
    first.add(Stat.DELTA_SST_BYTES, 1024L);
    first.add(Stat.RANDOM_LOOKUPS, 10L);
    first.add(Stat.JOB_TIME_MS, 50L);
    SnapDiffJobStats second = new SnapDiffJobStats();
    second.add(Stat.DELTA_SST_FILES, 2L);
    second.add(Stat.JOB_TIME_MS, 70L);
    second.add(Stat.ORDER_MS, 5L);

    metrics.addJobStats(first);
    metrics.addJobStats(second);

    assertEquals(5L, metrics.getCount(Stat.DELTA_SST_FILES));
    assertEquals(1024L, metrics.getCount(Stat.DELTA_SST_BYTES));
    assertEquals(10L, metrics.getCount(Stat.RANDOM_LOOKUPS));
    assertEquals(0L, metrics.getCount(Stat.CHILD_DELETES_AVOIDED));
    assertEquals(2L, metrics.getTimerOps(Stat.JOB_TIME_MS));
    // A timer of a stage that did not run is not recorded.
    assertEquals(1L, metrics.getTimerOps(Stat.ORDER_MS));
    assertEquals(0L, metrics.getTimerOps(Stat.CLASSIFY_MS));
  }

  @Test
  void testJobStatsSummary() {
    SnapDiffJobStats stats = new SnapDiffJobStats();
    stats.add(Stat.DELTA_SST_FILES, 2L);
    stats.add(Stat.DELTA_SST_FILES, 1L);
    stats.add(Stat.SCAN_FILE_MS, 0L);

    assertEquals(3L, stats.get(Stat.DELTA_SST_FILES));
    assertTrue(stats.isRecorded(Stat.SCAN_FILE_MS));
    assertFalse(stats.isRecorded(Stat.SCAN_DIRECTORY_MS));
    assertFalse(stats.isRecorded(Stat.ORDER_MS));
    assertEquals("SnapDiffDeltaSstFiles=3, SnapDiffScanFileTimeMs=0", stats.summary());
  }
}
