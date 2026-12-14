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

package org.apache.hadoop.hdds.scm.ha;

import com.google.common.annotations.VisibleForTesting;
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
 * SCM HA metrics.
 */
@Metrics(about = "SCM HA metrics", context = OzoneConsts.OZONE)
public final class SCMHAMetrics implements MetricsSource {

  private static final String SOURCE_NAME = SCMHAMetrics.class.getSimpleName();
  private static final MetricsInfo SCM_MANAGER_HA_LEADER_STATE =
      Interns.info("SCMHALeaderState", "Leader active state of SCM node (1 leader, 0 follower)");
  private static final MetricsInfo NODE_ID = Interns.info("NodeId", "SCM node Id");
  private final String sourceName;
  private final String currNodeId;
  private final SCMContext scmContext;

  private SCMHAMetrics(String sourceName, String currNodeId, SCMContext scmContext) {
    this.sourceName = sourceName;
    this.currNodeId = currNodeId;
    this.scmContext = scmContext;
  }

  /**
   * Creates and returns SCMHAMetrics instance.
   * @param nodeId ID of the current SCM, reported as the NodeId tag.
   * @param scmContext checked for the current SCM's leadership each time the metrics are read.
   * @return SCMHAMetrics
   */
  public static SCMHAMetrics create(String nodeId, SCMContext scmContext) {
    String sourceName = MetricUtil.getMetricsSourceName(SOURCE_NAME, nodeId);
    SCMHAMetrics metrics = new SCMHAMetrics(sourceName, nodeId, scmContext);
    return DefaultMetricsSystem.instance()
        .register(sourceName, "SCM HA metrics", metrics);
  }

  /**
   * Unregisters the metrics instance.
   */
  public void unRegister() {
    DefaultMetricsSystem.instance().unregisterSource(sourceName);
  }

  @Override
  public void getMetrics(MetricsCollector collector, boolean all) {
    MetricsRecordBuilder recordBuilder = collector.addRecord(SOURCE_NAME);
    recordBuilder
        .tag(NODE_ID, currNodeId)
        .addGauge(SCM_MANAGER_HA_LEADER_STATE, getSCMHAMetricsInfoLeaderState());
    recordBuilder.endRecord();
  }

  @VisibleForTesting
  public String getSCMHAMetricsInfoNodeId() {
    return currNodeId;
  }

  /**
   * @return the current node state (1 leader, 0 follower).
   */
  @VisibleForTesting
  public int getSCMHAMetricsInfoLeaderState() {
    return scmContext.isLeader() ? 1 : 0;
  }
}
