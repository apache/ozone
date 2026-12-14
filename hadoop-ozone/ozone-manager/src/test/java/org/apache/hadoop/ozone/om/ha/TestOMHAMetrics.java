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

import static org.apache.ozone.test.MetricsAsserts.assertGauge;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.commons.lang3.RandomStringUtils;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer.RaftServerStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link OMHAMetrics}.
 */
public class TestOMHAMetrics {

  private static final String LEADER_STATE = "OzoneManagerHALeaderState";
  private static final String NODE_ID =
      "om" + RandomStringUtils.secure().nextNumeric(5);

  private OMHAMetrics omhaMetrics;

  @AfterEach
  public void cleanUp() {
    if (omhaMetrics != null) {
      omhaMetrics.unRegister();
    }
  }

  @Test
  public void testGetMetricsWithLeader() {
    omhaMetrics = OMHAMetrics.create(null, NODE_ID, newRatisServer(RaftServerStatus.LEADER_AND_READY));

    assertGauge(LEADER_STATE, 1, getMetrics(omhaMetrics));
    assertEquals(1, omhaMetrics.getOmhaInfoOzoneManagerHALeaderState());
    assertEquals(NODE_ID, omhaMetrics.getOmhaInfoNodeId());
  }

  @Test
  public void testGetMetricsWithFollower() {
    omhaMetrics = OMHAMetrics.create(null, NODE_ID, newRatisServer(RaftServerStatus.NOT_LEADER));

    assertGauge(LEADER_STATE, 0, getMetrics(omhaMetrics));
    assertEquals(0, omhaMetrics.getOmhaInfoOzoneManagerHALeaderState());
  }

  @Test
  public void testGetMetricsFollowsLeadershipChanges() {
    OzoneManagerRatisServer ratisServer = newRatisServer(RaftServerStatus.NOT_LEADER);
    omhaMetrics = OMHAMetrics.create(null, NODE_ID, ratisServer);
    assertGauge(LEADER_STATE, 0, getMetrics(omhaMetrics));

    // This OM becomes leader: the same registered source reports it, whether or not the leader is ready.
    when(ratisServer.getLeaderStatus()).thenReturn(RaftServerStatus.LEADER_AND_NOT_READY);
    assertGauge(LEADER_STATE, 1, getMetrics(omhaMetrics));
    when(ratisServer.getLeaderStatus()).thenReturn(RaftServerStatus.LEADER_AND_READY);
    assertGauge(LEADER_STATE, 1, getMetrics(omhaMetrics));

    // This OM steps down: the same registered source reports it.
    when(ratisServer.getLeaderStatus()).thenReturn(RaftServerStatus.NOT_LEADER);
    assertGauge(LEADER_STATE, 0, getMetrics(omhaMetrics));
  }

  private static OzoneManagerRatisServer newRatisServer(RaftServerStatus status) {
    OzoneManagerRatisServer ratisServer = mock(OzoneManagerRatisServer.class);
    when(ratisServer.getLeaderStatus()).thenReturn(status);
    return ratisServer;
  }
}
