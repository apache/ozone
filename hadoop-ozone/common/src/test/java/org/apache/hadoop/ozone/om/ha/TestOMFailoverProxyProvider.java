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
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_PORT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_NODES_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.ipc_.RPC;
import org.apache.hadoop.ipc_.RemoteException;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRoleInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceListResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServicePort;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.security.OzoneDelegationTokenSelector;
import org.apache.hadoop.ozone.security.OzoneTokenIdentifier;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.Token;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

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

  /**
   * A Hadoop RPC client receives OMNotLeaderException as a RemoteException, which is unwrapped by
   * {@link RemoteException#unwrapRemoteException()} with only the message. The suggested leader known to the client
   * is parsed from the message, so the client fails over to it directly instead of to the next OM node.
   */
  @Test
  public void testNotLeaderFromRemoteExceptionFailsOverToKnownSuggestedLeader() throws Exception {
    final List<String> nodeIds = new ArrayList<>(provider.getOMProxyMap().getNodeIds());
    final String current = provider.getCurrentProxyOMNodeId();
    final String suggestedLeader = nodeIds.get((nodeIds.indexOf(current) + 2) % numNodes);
    final ServiceException failure = newNotLeaderException(current, suggestedLeader);
    final IOException unwrapped = ((RemoteException) failure.getCause()).unwrapRemoteException();
    assertEquals(suggestedLeader, assertInstanceOf(OMNotLeaderException.class, unwrapped).getSuggestedLeaderNodeId());

    final RetryPolicy.RetryAction action = provider.getRetryPolicy(10).shouldRetry(failure, 0, 0, true);

    assertEquals(RetryPolicy.RetryAction.RetryDecision.FAILOVER_AND_RETRY, action.action);
    provider.performFailover(null);
    assertEquals(suggestedLeader, provider.getCurrentProxyOMNodeId());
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

  /**
   * Test OM Leader exception message handle. One example message is:
   * org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException): OM:om152 is not the leader.
   *    Suggested leader is OM:om156[quasar-ushehp-3.vpc.eng.*.com/10.82.214.108]
   */
  @Test
  public void testOMNotLeaderExceptionFromMessage() {
    final RaftPeerId current = RaftPeerId.valueOf("om1");
    final RaftPeerId leader = RaftPeerId.valueOf("om4");

    OMNotLeaderException e = new OMNotLeaderException(
        new OMNotLeaderException(current, leader, "host4/1.2.3.4").getMessage());
    assertEquals("om4", e.getSuggestedLeaderNodeId());
    assertEquals("host4/1.2.3.4", e.getSuggestedLeaderAddress());

    e = new OMNotLeaderException(new OMNotLeaderException(current, leader).getMessage());
    assertEquals("om4", e.getSuggestedLeaderNodeId());
    assertNull(e.getSuggestedLeaderAddress());

    e = new OMNotLeaderException(new OMNotLeaderException(current).getMessage());
    assertNull(e.getSuggestedLeaderNodeId());
    assertNull(e.getSuggestedLeaderAddress());

    // RaftPeer#getAddress brackets IPv6 hosts
    e = new OMNotLeaderException(new OMNotLeaderException(current, leader, "[2001:db8::4]").getMessage());
    assertEquals("om4", e.getSuggestedLeaderNodeId());
    assertEquals("[2001:db8::4]", e.getSuggestedLeaderAddress());
  }

  /**
   * The suggested leader is a newly added OM unknown to the client.
   * The client should refresh the OM nodes from the service list of the OM
   * which returned OMNotLeaderException and fail over to the new leader.
   * The decommissioned OM and the listener OM should not be in the refreshed OM nodes.
   */
  @Test
  public void testRefreshOmProxiesWhenSuggestedLeaderIsUnknown() throws Exception {
    final String newLeader = NODE_ID_BASE_STR + 4;
    try (ServiceListProvider p = new ServiceListProvider(newConfWithDistinctAddresses())) {
      p.response = newServiceListResponse(
          newOmServiceInfo(NODE_ID_BASE_STR + 1, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 3, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(newLeader, RaftPeerRole.LEADER),
          newOmServiceInfo(NODE_ID_BASE_STR + 5, RaftPeerRole.LISTENER));
      final OMProxyInfo<OzoneManagerProtocolPB> node1 = p.getOMProxyMap().get(NODE_ID_BASE_STR + 1);
      final String current = p.getCurrentProxyOMNodeId();

      RetryPolicy.RetryAction action = p.getRetryPolicy(10)
          .shouldRetry(newNotLeaderException(current, newLeader), 0, 0, false);

      assertEquals(RetryPolicy.RetryAction.RetryDecision.FAILOVER_AND_RETRY, action.action);
      assertEquals(Collections.singletonList(current), p.requestedNodeIds);
      assertEquals(new HashSet<>(Arrays.asList(NODE_ID_BASE_STR + 1, NODE_ID_BASE_STR + 3, newLeader)),
          p.getOMProxyMap().getNodeIds());
      assertEquals("localhost:9864", p.getOMProxyMap().get(newLeader).getAddressString());
      // the existing OM node keeps the configured address
      assertSame(node1, p.getOMProxyMap().get(NODE_ID_BASE_STR + 1));
      assertEquals("127.0.0.1:9861", node1.getAddressString());
      final String dtService = p.getCurrentProxyDelegationToken().toString();
      assertTrue(dtService.contains(":9864"), dtService);
      assertFalse(dtService.contains(":9862"), dtService);

      p.performFailover(null);
      assertEquals(newLeader, p.getCurrentProxyOMNodeId());
    }
  }

  /**
   * The refreshed OM addresses are added to an Ozone token issued for the previous OM set,
   * so it can be selected for a newly added OM. A token for another service is left unchanged.
   */
  @Test
  public void testRefreshUpdatesDelegationTokenService() throws Exception {
    final String newLeader = NODE_ID_BASE_STR + 4;
    final UserGroupInformation ugi = UserGroupInformation.createRemoteUser("tokenUser");
    try (ServiceListProvider p = new ServiceListProvider(newConfWithDistinctAddresses(), ugi)) {
      final Text previous = new Text(p.getCurrentProxyDelegationToken());
      final Token<OzoneTokenIdentifier> token = new Token<>(new byte[] {1}, new byte[] {2},
          OzoneTokenIdentifier.KIND_NAME, previous);
      final Token<OzoneTokenIdentifier> other = new Token<>(new byte[] {3}, new byte[] {4},
          OzoneTokenIdentifier.KIND_NAME, new Text("other-cluster:9862"));
      ugi.addToken(token);
      ugi.addToken(other);
      p.response = newServiceListResponse(
          newOmServiceInfo(NODE_ID_BASE_STR + 1, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 3, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(newLeader, RaftPeerRole.LEADER));

      p.getRetryPolicy(10).shouldRetry(newNotLeaderException(p.getCurrentProxyOMNodeId(), newLeader), 0, 0, false);

      assertEquals(new Text(previous + "," + p.getOMProxyMap().get(newLeader).getDelegationTokenService()),
          token.getService());
      final Text newLeaderService = p.getOMProxyMap().get(newLeader).getDelegationTokenService();
      assertNotNull(new OzoneDelegationTokenSelector().selectToken(newLeaderService, ugi.getTokens()));
      assertEquals(new Text("other-cluster:9862"), other.getService());
    }
  }

  /**
   * A token of this OM service is updated even when its service differs from the client's OM set,
   * e.g. it was issued to a client configured with other OMs. A token of another OM service is unchanged.
   */
  @Test
  public void testRefreshUpdatesTokenIssuedForDifferentOmSet() throws Exception {
    final String newLeader = NODE_ID_BASE_STR + 4;
    final UserGroupInformation ugi = UserGroupInformation.createRemoteUser("tokenUser");
    try (ServiceListProvider p = new ServiceListProvider(newConfWithDistinctAddresses(), ugi)) {
      final String unknownOm = "10.0.0.9:9869";
      final Token<OzoneTokenIdentifier> token =
          newOzoneToken(OM_SERVICE_ID, "127.0.0.1:9861,127.0.0.1:9862," + unknownOm);
      final Text previous = new Text(p.getCurrentProxyDelegationToken());
      final Token<OzoneTokenIdentifier> other = newOzoneToken("other-service", previous.toString());
      ugi.addToken(token);
      ugi.addToken(other);
      p.response = newServiceListResponse(
          newOmServiceInfo(NODE_ID_BASE_STR + 1, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 3, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(newLeader, RaftPeerRole.LEADER));

      assertTrue(p.refreshOmProxies(p.getCurrentProxyOMNodeId()));

      final String service = token.getService().toString();
      for (OMProxyInfo<OzoneManagerProtocolPB> info : p.getOMProxies()) {
        assertTrue(service.contains(info.getDelegationTokenService().toString()), service);
      }
      assertTrue(service.contains(unknownOm), service);
      assertEquals(previous, other.getService());
    }
  }

  /**
   * A token of another cluster with the same OM service id, e.g. in cross-cluster distcp, shares no OM address
   * with this client. It is unchanged, so that it is not selected for the OMs of this cluster.
   */
  @Test
  public void testRefreshKeepsTokenOfOtherClusterWithSameOmServiceId() throws Exception {
    final String newLeader = NODE_ID_BASE_STR + 4;
    final UserGroupInformation ugi = UserGroupInformation.createRemoteUser("tokenUser");
    try (ServiceListProvider p = new ServiceListProvider(newConfWithDistinctAddresses(), ugi)) {
      final Token<OzoneTokenIdentifier> token =
          newOzoneToken(OM_SERVICE_ID, p.getCurrentProxyDelegationToken().toString());
      final Text remoteService = new Text("10.0.1.1:9862,10.0.1.2:9862,10.0.1.3:9862");
      final Token<OzoneTokenIdentifier> remote = newOzoneToken(OM_SERVICE_ID, remoteService.toString());
      ugi.addToken(token);
      ugi.addToken(remote);
      p.response = newServiceListResponse(
          newOmServiceInfo(NODE_ID_BASE_STR + 1, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 3, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(newLeader, RaftPeerRole.LEADER));

      assertTrue(p.refreshOmProxies(p.getCurrentProxyOMNodeId()));

      final Text newLeaderService = p.getOMProxyMap().get(newLeader).getDelegationTokenService();
      assertTrue(token.getService().toString().contains(newLeaderService.toString()), token.getService().toString());
      assertEquals(remoteService, remote.getService());
    }
  }

  /**
   * Two clients share a UGI. The second refresh still updates the token rewritten by the first refresh.
   */
  @Test
  public void testSuccessiveRefreshesWithSharedUgi() throws Exception {
    final UserGroupInformation ugi = UserGroupInformation.createRemoteUser("tokenUser");
    try (ServiceListProvider p1 = new ServiceListProvider(newConfWithDistinctAddresses(), ugi);
         ServiceListProvider p2 = new ServiceListProvider(newConfWithDistinctAddresses(), ugi)) {
      final Token<OzoneTokenIdentifier> token =
          newOzoneToken(OM_SERVICE_ID, p1.getCurrentProxyDelegationToken().toString());
      ugi.addToken(token);

      p1.response = newServiceListResponse(
          newOmServiceInfo(NODE_ID_BASE_STR + 1, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 3, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 4, RaftPeerRole.LEADER));
      assertTrue(p1.refreshOmProxies(p1.getCurrentProxyOMNodeId()));
      assertNotEquals(p2.getCurrentProxyDelegationToken(), token.getService());

      p2.response = newServiceListResponse(
          newOmServiceInfo(NODE_ID_BASE_STR + 1, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 3, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 5, RaftPeerRole.LEADER));
      assertTrue(p2.refreshOmProxies(p2.getCurrentProxyOMNodeId()));

      final OzoneDelegationTokenSelector selector = new OzoneDelegationTokenSelector();
      assertNotNull(selector.selectToken(
          p1.getOMProxyMap().get(NODE_ID_BASE_STR + 4).getDelegationTokenService(), ugi.getTokens()));
      assertNotNull(selector.selectToken(
          p2.getOMProxyMap().get(NODE_ID_BASE_STR + 5).getDelegationTokenService(), ugi.getTokens()));
    }
  }

  private static Token<OzoneTokenIdentifier> newOzoneToken(String omServiceId, String service) {
    final OzoneTokenIdentifier identifier = new OzoneTokenIdentifier(new Text("owner"), new Text("renewer"),
        new Text("owner"));
    identifier.setOmServiceId(omServiceId);
    return new Token<>(identifier.getBytes(), new byte[] {2}, OzoneTokenIdentifier.KIND_NAME, new Text(service));
  }

  /**
   * An older OM follower rejects ServiceList. The OM nodes should be unchanged
   * and the client should fail over to the next OM as before.
   */
  @Test
  public void testServiceListUnavailableKeepsOmProxies() throws Exception {
    try (ServiceListProvider p = new ServiceListProvider(newConfWithDistinctAddresses())) {
      p.exception = new IOException("ServiceList rejected");
      final Set<String> nodeIds = new HashSet<>(p.getOMProxyMap().getNodeIds());
      final String current = p.getCurrentProxyOMNodeId();

      RetryPolicy.RetryAction action = p.getRetryPolicy(10)
          .shouldRetry(newNotLeaderException(current, NODE_ID_BASE_STR + 4), 0, 0, false);

      assertEquals(RetryPolicy.RetryAction.RetryDecision.FAILOVER_AND_RETRY, action.action);
      assertEquals(Collections.singletonList(current), p.requestedNodeIds);
      assertEquals(nodeIds, p.getOMProxyMap().getNodeIds());
      p.performFailover(null);
      assertNotEquals(current, p.getCurrentProxyOMNodeId());
    }
  }

  /**
   * An older OM follower rejects ServiceList with OMNotLeaderException on every refresh, so it is not logged.
   * Other failures are logged.
   */
  @Test
  public void testServiceListRejectedByNotLeaderIsNotLogged() throws Exception {
    final String failure = "Failed to get the service list";
    try (ServiceListProvider p = new ServiceListProvider(newConfWithDistinctAddresses());
         LogCapturer logs = LogCapturer.captureLogs(OMFailoverProxyProviderBase.class)) {
      final String current = p.getCurrentProxyOMNodeId();
      final OMNotLeaderException notLeader = new OMNotLeaderException(RaftPeerId.valueOf(current));

      // Hadoop RPC
      p.exception = new RemoteException(OMNotLeaderException.class.getName(), notLeader.getMessage());
      assertFalse(p.refreshOmProxies(current));
      assertFalse(logs.getOutput().contains(failure), logs.getOutput());

      // gRPC
      p.exception = notLeader;
      assertFalse(p.refreshOmProxies(current));
      assertFalse(logs.getOutput().contains(failure), logs.getOutput());

      p.exception = new IOException("ServiceList rejected");
      assertFalse(p.refreshOmProxies(current));
      assertTrue(logs.getOutput().contains(failure), logs.getOutput());
    }
  }

  /**
   * The suggested leader is known to the client, the service list should not be requested.
   */
  @Test
  public void testNoRefreshWhenSuggestedLeaderIsKnown() throws Exception {
    try (ServiceListProvider p = new ServiceListProvider(newConfWithDistinctAddresses())) {
      final String current = p.getCurrentProxyOMNodeId();
      final String leader = current.equals(NODE_ID_BASE_STR + 1) ? NODE_ID_BASE_STR + 2 : NODE_ID_BASE_STR + 1;

      p.getRetryPolicy(10).shouldRetry(newNotLeaderException(current, leader), 0, 0, false);

      assertTrue(p.requestedNodeIds.isEmpty());
    }
  }

  @Test
  public void testGrpcRefreshOmProxiesWhenSuggestedLeaderIsUnknown() throws Exception {
    final String newLeader = NODE_ID_BASE_STR + 4;
    try (GrpcServiceListProvider p = new GrpcServiceListProvider(newConfWithDistinctAddresses())) {
      p.response = newServiceListResponse(
          newOmServiceInfo(NODE_ID_BASE_STR + 1, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 3, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(newLeader, RaftPeerRole.LEADER),
          newOmServiceInfo(NODE_ID_BASE_STR + 5, RaftPeerRole.LISTENER));
      final String current = p.getCurrentProxyOMNodeId();

      RetryPolicy.RetryAction action = p.getRetryPolicy(10)
          .shouldRetry(newGrpcNotLeaderException(current, newLeader), 0, 0, false);

      assertEquals(RetryPolicy.RetryAction.RetryDecision.FAILOVER_AND_RETRY, action.action);
      assertEquals(Collections.singletonList(current), p.requestedNodeIds);
      assertEquals(new HashSet<>(Arrays.asList(NODE_ID_BASE_STR + 1, NODE_ID_BASE_STR + 3, newLeader)),
          p.getOMProxyMap().getNodeIds());
      assertEquals("localhost:8981", p.getOMProxyMap().get(newLeader).getAddressString());

      p.performFailover(null);
      assertEquals(newLeader, p.getCurrentProxyOMNodeId());
    }
  }

  @Test
  public void testGrpcServiceListUnavailableKeepsOmProxies() throws Exception {
    try (GrpcServiceListProvider p = new GrpcServiceListProvider(newConfWithDistinctAddresses())) {
      p.exception = new IOException("ServiceList rejected");
      final Set<String> nodeIds = new HashSet<>(p.getOMProxyMap().getNodeIds());
      final String current = p.getCurrentProxyOMNodeId();

      RetryPolicy.RetryAction action = p.getRetryPolicy(10)
          .shouldRetry(newGrpcNotLeaderException(current, NODE_ID_BASE_STR + 4), 0, 0, false);

      assertEquals(RetryPolicy.RetryAction.RetryDecision.FAILOVER_AND_RETRY, action.action);
      assertEquals(Collections.singletonList(current), p.requestedNodeIds);
      assertEquals(nodeIds, p.getOMProxyMap().getNodeIds());
    }
  }

  @Test
  public void testRefreshOmProxiesRemovesDecommissionedOmHadoopRpc() throws Exception {
    try (ServiceListProvider p = new ServiceListProvider(newConfWithDistinctAddresses())) {
      assertDecommissionedOmRemoved(p);
    }
  }

  /**
   * Creating the {@link OMProxyInfo} of a new OM node resolves its address. A slow DNS lookup must not hold
   * the provider lock, which is needed by other threads, e.g. a LOCAL_LEASE follower read selecting a node.
   */
  @Test
  public void testRefreshResolvesNewOmOutsideProviderLock() throws Exception {
    final String newOm = NODE_ID_BASE_STR + 4;
    final CountDownLatch resolving = new CountDownLatch(1);
    final CountDownLatch released = new CountDownLatch(1);
    try (ServiceListProvider p = new ServiceListProvider(newConfWithDistinctAddresses());
         MockedStatic<OMProxyInfo> omProxyInfo = mockStatic(OMProxyInfo.class, CALLS_REAL_METHODS)) {
      omProxyInfo.when(() -> OMProxyInfo.newInstance(any(), any(), eq(newOm), any())).thenAnswer(invocation -> {
        resolving.countDown();
        if (!released.await(5, TimeUnit.SECONDS)) {
          throw new AssertionError("The provider lock is held while resolving the new OM address");
        }
        return invocation.callRealMethod();
      });
      p.response = newServiceListResponse(
          newOmServiceInfo(NODE_ID_BASE_STR + 1, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 2, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(NODE_ID_BASE_STR + 3, RaftPeerRole.FOLLOWER),
          newOmServiceInfo(newOm, RaftPeerRole.LEADER));
      final String current = p.getCurrentProxyOMNodeId();
      final CompletableFuture<String> otherThread = CompletableFuture.supplyAsync(() -> {
        try {
          assertTrue(resolving.await(5, TimeUnit.SECONDS));
          return p.getCurrentProxyOMNodeId();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        } finally {
          released.countDown();
        }
      });

      assertTrue(p.refreshOmProxies(current));

      assertEquals(current, otherThread.get(5, TimeUnit.SECONDS));
      assertTrue(p.getOMProxyMap().getNodeIds().contains(newOm));
      assertEquals(current, p.getCurrentProxyOMNodeId());
    }
  }

  @Test
  public void testRefreshOmProxiesRemovesDecommissionedOmGrpc() throws Exception {
    try (GrpcServiceListProvider p = new GrpcServiceListProvider(newConfWithDistinctAddresses())) {
      assertDecommissionedOmRemoved(p);
    }
  }

  private void assertDecommissionedOmRemoved(OMFailoverProxyProviderBase<?> p) {
    final String decommissioned = NODE_ID_BASE_STR + 2;
    final OMResponse serviceList = newServiceListResponse(
        newOmServiceInfo(NODE_ID_BASE_STR + 1, RaftPeerRole.FOLLOWER),
        newOmServiceInfo(NODE_ID_BASE_STR + 3, RaftPeerRole.LEADER));
    if (p instanceof ServiceListProvider) {
      ((ServiceListProvider) p).response = serviceList;
    } else if (p instanceof GrpcServiceListProvider) {
      ((GrpcServiceListProvider) p).response = serviceList;
    } else {
      throw new IllegalStateException("Unexpected provider type: " + p.getClass());
    }
    assertTrue(p.refreshOmProxies(p.getCurrentProxyOMNodeId()));
    assertEquals(new HashSet<>(Arrays.asList(NODE_ID_BASE_STR + 1, NODE_ID_BASE_STR + 3)),
        p.getOMProxyMap().getNodeIds());
    assertFalse(p.getOMProxyMap().getNodeIds().contains(decommissioned));
  }

  /** A provider which returns the given service list response, or throws the given exception. */
  private static class ServiceListProvider extends HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> {
    private final List<String> requestedNodeIds = new ArrayList<>();
    private OMResponse response;
    private IOException exception;

    ServiceListProvider(OzoneConfiguration conf) throws IOException {
      this(conf, UserGroupInformation.getCurrentUser());
    }

    ServiceListProvider(OzoneConfiguration conf, UserGroupInformation ugi) throws IOException {
      super(conf, ugi, OM_SERVICE_ID, OzoneManagerProtocolPB.class);
    }

    @Override
    protected OMResponse submitRequestDirectly(String nodeId, OMRequest request) throws IOException {
      assertEquals(Type.ServiceList, request.getCmdType());
      requestedNodeIds.add(nodeId);
      if (exception != null) {
        throw exception;
      }
      return response;
    }
  }

  private static class GrpcServiceListProvider extends GrpcOMFailoverProxyProvider {
    private final List<String> requestedNodeIds = new ArrayList<>();
    private OMResponse response;
    private IOException exception;

    GrpcServiceListProvider(OzoneConfiguration conf) throws IOException {
      super(conf, UserGroupInformation.getCurrentUser(), OM_SERVICE_ID, address -> null);
    }

    @Override
    protected OMResponse submitRequestDirectly(String nodeId, OMRequest request) throws IOException {
      assertEquals(Type.ServiceList, request.getCmdType());
      requestedNodeIds.add(nodeId);
      if (exception != null) {
        throw exception;
      }
      return response;
    }
  }

  /** @return a config of the OM nodes 1 to 3 with addresses 127.0.0.1:9861 to 127.0.0.1:9863. */
  private OzoneConfiguration newConfWithDistinctAddresses() {
    OzoneConfiguration conf = new OzoneConfiguration();
    StringJoiner allNodeIds = new StringJoiner(",");
    for (int i = 1; i <= numNodes; i++) {
      String nodeId = NODE_ID_BASE_STR + i;
      conf.set(ConfUtils.addKeySuffixes(OZONE_OM_ADDRESS_KEY, OM_SERVICE_ID, nodeId), "127.0.0.1:" + (9860 + i));
      conf.setInt(ConfUtils.addKeySuffixes(OZONE_OM_GRPC_PORT_KEY, OM_SERVICE_ID, nodeId), 9860 + i);
      allNodeIds.add(nodeId);
    }
    conf.set(ConfUtils.addKeySuffixes(OZONE_OM_NODES_KEY, OM_SERVICE_ID), allNodeIds.toString());
    return conf;
  }

  /** @return an OM service info with RPC address localhost:986x where x is the last digit of the node id. */
  private static ServiceInfo newOmServiceInfo(String nodeId, RaftPeerRole role) {
    final int port = 9860 + Integer.parseInt(nodeId.substring(nodeId.length() - 1));
    return ServiceInfo.newBuilder()
        .setNodeType(HddsProtos.NodeType.OM)
        .setHostname("localhost")
        .addServicePorts(ServicePort.newBuilder().setType(ServicePort.Type.RPC).setValue(port))
        .setOmRole(OMRoleInfo.newBuilder().setNodeId(nodeId).setServerRole(role.name()))
        .build();
  }

  private static OMResponse newServiceListResponse(ServiceInfo... serviceInfos) {
    return OMResponse.newBuilder()
        .setCmdType(Type.ServiceList)
        .setStatus(Status.OK)
        .setServiceListResponse(ServiceListResponse.newBuilder().addAllServiceInfo(Arrays.asList(serviceInfos)))
        .build();
  }

  /** @return the exception received by the client side when the OM is not the leader. */
  private static ServiceException newNotLeaderException(String current, String suggestedLeader) {
    final String message = new OMNotLeaderException(RaftPeerId.valueOf(current), RaftPeerId.valueOf(suggestedLeader),
        "localhost/127.0.0.1").getMessage();
    return new ServiceException(new RemoteException(OMNotLeaderException.class.getName(), message));
  }

  /** @return the gRPC client-side OMNotLeaderException (unwrapped in the cause chain). */
  private static ServiceException newGrpcNotLeaderException(String current, String suggestedLeader) {
    return new ServiceException(new OMNotLeaderException(RaftPeerId.valueOf(current),
        RaftPeerId.valueOf(suggestedLeader)));
  }
}
