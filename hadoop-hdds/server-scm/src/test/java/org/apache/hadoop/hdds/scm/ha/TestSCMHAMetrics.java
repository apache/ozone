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

import static org.apache.ozone.test.MetricsAsserts.assertGauge;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link SCMHAMetrics}.
 */
class TestSCMHAMetrics {

  private static final String LEADER_STATE = "SCMHALeaderState";
  private static final String LAST_TXN_INFO_INDEX = "SCMHALastTransactionInfoIndex";
  private static final String LAST_FLUSH_TIME_MS = "SCMHALastFlushTimeMs";
  private static final String NODE_ID =
      "scm" + RandomStringUtils.secure().nextNumeric(5);

  private SCMHAMetrics scmhaMetrics;

  @AfterEach
  public void cleanup() {
    if (scmhaMetrics != null) {
      scmhaMetrics.unRegister();
    }
  }

  @Test
  public void testGetMetricsWithLeader() {
    // GIVEN AND WHEN
    scmhaMetrics = SCMHAMetrics.create(NODE_ID, newContext(true));

    // THEN
    assertGauge(LEADER_STATE, 1, getMetrics(scmhaMetrics));
    assertEquals(1, scmhaMetrics.getSCMHAMetricsInfoLeaderState());
    assertEquals(NODE_ID, scmhaMetrics.getSCMHAMetricsInfoNodeId());
  }

  @Test
  public void testGetMetricsWithFollower() {
    // GIVEN AND WHEN
    scmhaMetrics = SCMHAMetrics.create(NODE_ID, newContext(false));

    // THEN
    assertGauge(LEADER_STATE, 0, getMetrics(scmhaMetrics));
    assertEquals(0, scmhaMetrics.getSCMHAMetricsInfoLeaderState());
  }

  @Test
  public void testGetMetricsFollowsLeadershipChanges() {
    // GIVEN
    SCMContext scmContext = newContext(false);
    scmhaMetrics = SCMHAMetrics.create(NODE_ID, scmContext);
    assertGauge(LEADER_STATE, 0, getMetrics(scmhaMetrics));

    // WHEN this SCM becomes leader, THEN the same registered source reports it
    scmContext.updateLeaderAndTerm(true, 1);
    assertGauge(LEADER_STATE, 1, getMetrics(scmhaMetrics));

    // WHEN this SCM steps down, THEN the same registered source reports it
    scmContext.updateLeaderAndTerm(false, 0);
    assertGauge(LEADER_STATE, 0, getMetrics(scmhaMetrics));
  }

  @Test
  public void testGetMetricsWithFlushMetrics() {
    // GIVEN
    SCMHADBTransactionBuffer transactionBuffer = mock(SCMHADBTransactionBuffer.class);
    when(transactionBuffer.getLatestFlushState())
        .thenReturn(new SCMHADBTransactionBuffer.FlushState(123L, 456L));

    // WHEN
    scmhaMetrics = SCMHAMetrics.create(NODE_ID, newContext(true), transactionBuffer);
    getMetrics(scmhaMetrics);

    // THEN
    assertGauge(LAST_TXN_INFO_INDEX, 123L, getMetrics(scmhaMetrics));
    assertGauge(LAST_FLUSH_TIME_MS, 456L, getMetrics(scmhaMetrics));
    assertEquals(123L, scmhaMetrics.getSCMHAMetricsInfoLastTransactionInfoIndex());
    assertEquals(456L, scmhaMetrics.getSCMHAMetricsInfoLastFlushTimeMs());
  }

  private static SCMContext newContext(boolean isLeader) {
    return new SCMContext.Builder().setLeader(isLeader).setTerm(0).buildMaybeInvalid();
  }

}
