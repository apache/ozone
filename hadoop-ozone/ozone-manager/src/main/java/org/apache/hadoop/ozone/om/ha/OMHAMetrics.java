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

package org.apache.hadoop.ozone.om.ha;

import com.google.common.annotations.VisibleForTesting;
import java.util.function.BooleanSupplier;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsInfo;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.Interns;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.util.MetricUtil;

/**
 * Class to maintain metrics and info related to OM HA.
 */
@Metrics(about = "OzoneManager HA Metrics", context = OzoneConsts.OZONE)
public final class OMHAMetrics implements MetricsSource {

  public static final String SOURCE_NAME = OMHAMetrics.class.getSimpleName();
  private static final MetricsInfo OZONE_MANAGER_HA_LEADER_STATE =
      Interns.info("OzoneManagerHALeaderState", "Leader active state of OzoneManager node (1 leader, 0 follower)");
  private static final MetricsInfo NODE_ID = Interns.info("NodeId", "OM node Id");

  private final String sourceName;
  private final String currNodeId;
  private final BooleanSupplier isLeader;

  private OMHAMetrics(String sourceName, String currNodeId, BooleanSupplier isLeader) {
    this.sourceName = sourceName;
    this.currNodeId = currNodeId;
    this.isLeader = isLeader;
  }

  /**
   * Create and return OMHAMetrics instance.
   * @param isLeader checked for the current OM's leadership each time the metrics are read.
   * @return OMHAMetrics
   */
  public static OMHAMetrics create(String omServiceId, String omNodeId, BooleanSupplier isLeader) {
    String sourceName = MetricUtil.getMetricsSourceName(SOURCE_NAME, omServiceId, omNodeId);
    OMHAMetrics metrics = new OMHAMetrics(sourceName, omNodeId, isLeader);
    return DefaultMetricsSystem.instance()
        .register(sourceName, "Metrics for OM HA", metrics);
  }

  /**
   * Unregister the metrics instance.
   */
  public void unRegister() {
    DefaultMetricsSystem.instance().unregisterSource(sourceName);
  }

  @Override
  public void getMetrics(MetricsCollector collector, boolean all) {

    MetricsRecordBuilder recordBuilder = collector.addRecord(SOURCE_NAME);

    recordBuilder
        .tag(NODE_ID, currNodeId)
        .addGauge(OZONE_MANAGER_HA_LEADER_STATE, getOmhaInfoOzoneManagerHALeaderState());

    recordBuilder.endRecord();
  }

  @VisibleForTesting
  public String getOmhaInfoNodeId() {
    return currNodeId;
  }

  /**
   * @return the current node state (1 leader, 0 follower).
   */
  @VisibleForTesting
  public int getOmhaInfoOzoneManagerHALeaderState() {
    return isLeader.getAsBoolean() ? 1 : 0;
  }
}
