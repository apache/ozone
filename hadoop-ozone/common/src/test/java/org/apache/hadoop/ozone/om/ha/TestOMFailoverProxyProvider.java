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

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_NODES_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.ipc_.RPC;
import org.apache.hadoop.ipc_.RemoteException;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.exceptions.OMLocalLeaseReadException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests OMFailoverProxyProvider failover behaviour.
 */
public class TestOMFailoverProxyProvider {
  private static final String OM_SERVICE_ID = "om-service-test1";
  private static final String NODE_ID_BASE_STR = "omNode-";
  private static final String DUMMY_NODE_ADDR = "localhost:8080";
  private HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> provider;
  private long waitBetweenRetries;
  private int numNodes = 3;
  private OzoneConfiguration config;

  @BeforeEach
  public void init() throws Exception {
    config = new OzoneConfiguration();
    waitBetweenRetries = config.getLong(
        OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY,
        OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_DEFAULT);
    StringJoiner allNodeIds = new StringJoiner(",");
    for (int i = 1; i <= numNodes; i++) {
      String nodeId = NODE_ID_BASE_STR + i;
      config.set(ConfUtils.addKeySuffixes(OZONE_OM_ADDRESS_KEY, OM_SERVICE_ID,
          nodeId), DUMMY_NODE_ADDR);
      allNodeIds.add(nodeId);
    }
    config.set(ConfUtils.addKeySuffixes(OZONE_OM_NODES_KEY, OM_SERVICE_ID),
        allNodeIds.toString());
    provider = new HadoopRpcOMFailoverProxyProvider<>(config,
        UserGroupInformation.getCurrentUser(), OM_SERVICE_ID,
        OzoneManagerProtocolPB.class);
  }

  /**
   * Tests waitTime when fail over to next node.
   */
  @Test
  public void testWaitTimeWithNextNode() {
    failoverToNextNode(numNodes - 1, 0);
    // After 3 attempts done, wait time should be waitBetweenRetries.
    failoverToNextNode(1, waitBetweenRetries);
    // From 4th Attempt waitTime should reset to 0.
    failoverToNextNode(numNodes - 1, 0);
    // After 2nd round of 3attempts done, wait time should be
    // waitBetweenRetries.
    failoverToNextNode(1, waitBetweenRetries);
  }

  /**
   * Tests failover to next node and same node.
   */
  @Test
  public void testWaitTimeWithNextNodeAndSameNodeFailover() {
    failoverToNextNode(1, 0);
    // 1 Failover attempt to same OM, waitTime should increase.
    failoverToSameNode(2);
  }

  /**
   * Tests wait time should reset in the following case:
   * 1. Do a couple same node failover attempts.
   * 2. Next node failover should reset wait time to 0.
   */
  @Test
  public void testWaitTimeResetWhenNextNodeFailoverAfterSameNode() {
    // 2 failover attempts to same OM, waitTime should increase.
    failoverToSameNode(2);
    // Failover to next node, should reset waitTime to 0.
    failoverToNextNode(1, 0);
  }

  /**
   * Tests wait time should be 0 in the following case:
   * 1. Do failover to suggest new node.
   * 2. WaitTime should be 0.
   */
  @Test
  public void testWaitTimeWithSuggestedNewNode() {
    Collection<String> allNodeIds = config.getTrimmedStringCollection(ConfUtils.
        addKeySuffixes(OZONE_OM_NODES_KEY, OM_SERVICE_ID));
    allNodeIds.remove(provider.getCurrentProxyOMNodeId());
    assertTrue(!allNodeIds.isEmpty(),
        "This test needs at least 2 OMs");
    provider.setNextOmProxy(allNodeIds.iterator().next());
    assertEquals(0, provider.getWaitTime());
  }

  @Test
  public void testNotLeaderFailsOverToSuggestedLeader() throws Exception {
    final List<String> nodeIds = new ArrayList<>(provider.getOMProxyMap().getNodeIds());
    // Not the next node, which a failover without the suggested leader would try.
    final String suggestedLeader = nodeIds.get((nodeIds.indexOf(provider.getCurrentProxyOMNodeId()) + 2) % numNodes);

    final RetryPolicy.RetryAction action = provider.getRetryPolicy(10).shouldRetry(
        new ServiceException(new OMNotLeaderException("not the leader", suggestedLeader)), 0, 0, true);

    assertEquals(RetryPolicy.RetryAction.RetryDecision.FAILOVER_AND_RETRY, action.action);
    assertEquals(suggestedLeader, provider.getNextProxyOMNodeId());
  }

  /** Hadoop RPC recreates the exception from its message only, so the client does not get the suggested leader. */
  @Test
  public void testLocalLeaseReadFailureFallsBackToRoundRobin() throws Exception {
    final List<String> nodeIds = new ArrayList<>(provider.getOMProxyMap().getNodeIds());
    final String nextNode = nodeIds.get((nodeIds.indexOf(provider.getCurrentProxyOMNodeId()) + 1) % numNodes);
    final ServiceException failure = new ServiceException(new RemoteException(
        OMLocalLeaseReadException.class.getName(), "local lease check failed"));

    final OMLocalLeaseReadException unwrapped = OMFailoverProxyProviderBase.getLocalLeaseReadException(failure);
    assertNotNull(unwrapped);
    assertNull(unwrapped.getSuggestedLeaderNodeId());

    final RetryPolicy.RetryAction action = provider.getRetryPolicy(10).shouldRetry(failure, 0, 0, true);

    assertEquals(RetryPolicy.RetryAction.RetryDecision.FAILOVER_AND_RETRY, action.action);
    assertEquals(nextNode, provider.getNextProxyOMNodeId());
  }

  @Test
  public void testDownSuggestedLeaderFallsBackToRoundRobin() throws Exception {
    final List<String> nodeIds = new ArrayList<>(provider.getOMProxyMap().getNodeIds());
    final String suggestedLeader = nodeIds.get((nodeIds.indexOf(provider.getCurrentProxyOMNodeId()) + 2) % numNodes);
    final RetryPolicy retryPolicy = provider.getRetryPolicy(10);

    final Set<String> triedNodes = new HashSet<>();
    long waitTime = 0;
    for (int failovers = 0; failovers < 2 * numNodes && waitTime == 0; failovers++) {
      final String nodeId = provider.getCurrentProxyOMNodeId();
      triedNodes.add(nodeId);
      final Exception failure = nodeId.equals(suggestedLeader)
          ? new IOException("connection refused")
          : new ServiceException(new OMNotLeaderException("not the leader", suggestedLeader));
      waitTime = retryPolicy.shouldRetry(failure, 0, failovers, true).delayMillis;
      provider.performFailover(null);
    }

    assertEquals(numNodes, triedNodes.size());
    assertEquals(waitBetweenRetries, waitTime);
  }

  @Test
  public void testSuggestedLeaderIsTriedEvenIfAnEarlierRequestFailedOnIt() throws Exception {
    final RetryPolicy retryPolicy = provider.getRetryPolicy(10);
    final String newLeader = provider.getCurrentProxyOMNodeId();

    // An earlier request fails on the OM while it is down, and then succeeds on the next OM.
    retryPolicy.shouldRetry(new IOException("connection refused"), 0, 0, true);
    provider.performFailover(null);

    final RetryPolicy.RetryAction action = retryPolicy.shouldRetry(
        new ServiceException(new OMNotLeaderException("not the leader", newLeader)), 0, 0, true);

    assertEquals(0, action.delayMillis);
    assertEquals(newLeader, provider.getNextProxyOMNodeId());
  }

  /**
   * Tests waitTime reset after same node failover.
   */
  @Test
  public void testWaitTimeResetWhenAllNodeFailoverAndSameNode() {
    // Next node failover wait time should be 0.
    failoverToNextNode(numNodes - 1, 0);
    // Once all numNodes failover done, waitTime should be waitBetweenRetries
    failoverToNextNode(1, waitBetweenRetries);
    // 4 failover attempts to same OM, waitTime should increase.
    failoverToSameNode(4);
    // Next node failover should reset wait time.
    failoverToNextNode(numNodes - 1, 0);
    failoverToNextNode(1, waitBetweenRetries);
  }

  /**
   * Tests that OM proxies do not retry connect timeouts on the same OM, since the provider fails over to the next OM.
   */
  @Test
  public void testNoConnectRetriesOnTimeouts() {
    OzoneManagerProtocolPB proxy = provider.getProxy().getProxy();
    assertEquals(0, RPC.getConnectionIdForProxy(proxy).getMaxRetriesOnSocketTimeouts());
  }

  /**
   * Tests waitTime with a single OM: Round Robin failover (e.g. on connection
   * failure) selects the same OM again, and should not increase the wait time.
   */
  @Test
  public void testWaitTimeWithSingleNode() throws IOException {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_OM_ADDRESS_KEY, DUMMY_NODE_ADDR);
    provider = new HadoopRpcOMFailoverProxyProvider<>(conf, UserGroupInformation.getCurrentUser(), null,
        OzoneManagerProtocolPB.class);

    failoverToNextNode(3, waitBetweenRetries);
    // Retry on the same OM based on response from OM, waitTime should increase.
    failoverToSameNode(2);
    // Round Robin failover again should reset waitTime.
    failoverToNextNode(1, waitBetweenRetries);
    // The next retry on the same OM should start from the base waitTime again.
    failoverToSameNode(1);
  }

  /**
   * Ensure listener nodes are excluded from provider's proxy list.
   */
  @Test
  public void testExcludesListenerNodes() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    StringJoiner allNodeIds = new StringJoiner(",");
    for (int i = 1; i <= numNodes; i++) {
      String nodeId = NODE_ID_BASE_STR + i;
      conf.set(ConfUtils.addKeySuffixes(OZONE_OM_ADDRESS_KEY, OM_SERVICE_ID,
          nodeId), DUMMY_NODE_ADDR);
      allNodeIds.add(nodeId);
    }
    conf.set(ConfUtils.addKeySuffixes(OZONE_OM_NODES_KEY, OM_SERVICE_ID),
        allNodeIds.toString());
    // Mark one of the nodes as listener (omNode-2)
    String listenerNode = NODE_ID_BASE_STR + 2;
    conf.set(ConfUtils.addKeySuffixes(
        org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_LISTENER_NODES_KEY,
        OM_SERVICE_ID), listenerNode);

    try (HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> providerWithListeners =
             new HadoopRpcOMFailoverProxyProvider<>(conf,
                 UserGroupInformation.getCurrentUser(), OM_SERVICE_ID,
                 OzoneManagerProtocolPB.class)) {
      // Verify listener node is not included in proxy map
      assertNotNull(providerWithListeners.getOMProxyMap().get(NODE_ID_BASE_STR + 1));
      assertNotNull(providerWithListeners.getOMProxyMap().get(NODE_ID_BASE_STR + 3));
      assertNull(providerWithListeners.getOMProxyMap().get(listenerNode));
    }
  }

  @Test
  public void testConfiguredIpv6Address() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_OM_ADDRESS_KEY, "[2001:db8::10]:9862");

    try (HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> ipv6Provider =
             new HadoopRpcOMFailoverProxyProvider<>(conf,
                 UserGroupInformation.getCurrentUser(), null,
                 OzoneManagerProtocolPB.class)) {
      List<OMProxyInfo<OzoneManagerProtocolPB>> proxies =
          ipv6Provider.getOMProxies();
      assertEquals(1, proxies.size());
      assertEquals("[2001:db8::10]:9862",
          proxies.get(0).getAddressString());
    }
  }

  @Test
  public void testOMProxyMap() {
    final String serviceID = "service0";
    final List<OMProxyInfo<Integer>> list = new ArrayList<>();
    for (int i = 0; i < numNodes; i++) {
      list.add(OMProxyInfo.newInstance(i, serviceID, "node" + i, "0.0.0.0:800" + i));
    }

    for (int i = 0; i < 9; i++) {
      Collections.shuffle(list);
      final OMProxyInfo.OrderedMap<Integer> map = new OMProxyInfo.OrderedMap<>(list);
      final Iterator<String> m = map.getNodeIds().iterator();
      for (OMProxyInfo<Integer> info : list) {
        assertTrue(m.hasNext());
        assertEquals(info.getNodeId(), m.next());
      }
      assertFalse(m.hasNext());
    }
  }

  /**
   * Failover to next node and wait time should be same as waitTimeAfter.
   */
  private void failoverToNextNode(int numNextNodeFailoverTimes,
                                  long waitTimeAfter) {
    for (int attempt = 0; attempt < numNextNodeFailoverTimes; attempt++) {
      provider.selectNextOmProxy();
      assertEquals(waitTimeAfter, provider.getWaitTime());
      provider.performFailover(null);
    }
  }

  /**
   * Failover to same node and wait time will be attempt*waitBetweenRetries.
   */
  private void failoverToSameNode(int numSameNodeFailoverTimes) {
    provider.performFailover(null);
    for (int attempt = 1; attempt <= numSameNodeFailoverTimes; attempt++) {
      provider.setNextOmProxy(provider.getCurrentProxyOMNodeId());
      assertEquals(attempt * waitBetweenRetries,
          provider.getWaitTime());
    }
  }

  /**
   * Tests canonical delegation token service name in is consistently ordered.
   */
  @Test
  public void testCanonicalTokenServiceName() throws IOException {
    OzoneConfiguration ozoneConf = new OzoneConfiguration();
    ArrayList<String> nodeAddrs = new ArrayList<>(
        Arrays.asList("4.3.2.1:9862", "2.1.0.5:9862", "3.2.1.0:9862"));
    assertEquals(numNodes, nodeAddrs.size());

    StringJoiner allNodeIds = new StringJoiner(",");
    for (int i = 1; i <= numNodes; i++) {
      String nodeId = NODE_ID_BASE_STR + i;
      ozoneConf.set(
          ConfUtils.addKeySuffixes(OZONE_OM_ADDRESS_KEY, OM_SERVICE_ID,
              nodeId), nodeAddrs.get(i - 1));
      allNodeIds.add(nodeId);
    }
    ozoneConf.set(ConfUtils.addKeySuffixes(OZONE_OM_NODES_KEY, OM_SERVICE_ID),
        allNodeIds.toString());
    try (HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> prov =
             new HadoopRpcOMFailoverProxyProvider<>(ozoneConf,
                 UserGroupInformation.getCurrentUser(),
                 OM_SERVICE_ID,
                 OzoneManagerProtocolPB.class)) {
      Text dtService = prov.getCurrentProxyDelegationToken();

      Collections.sort(nodeAddrs);
      String expectedDtService = String.join(",", nodeAddrs);
      assertEquals(expectedDtService, dtService.toString());
    }
  }

}
