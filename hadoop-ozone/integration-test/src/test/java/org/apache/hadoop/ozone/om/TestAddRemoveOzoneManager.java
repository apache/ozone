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

import static org.apache.hadoop.hdds.security.SecurityConfig.OZONE_TEST_AUTHORIZATION_ENABLED;
import static org.apache.hadoop.ozone.OzoneConsts.SCM_DUMMY_SERVICE_ID;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_DECOMMISSIONED_NODES_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_RATIS_SERVER_FAILURE_TIMEOUT_DURATION_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_RATIS_SERVER_REQUEST_TIMEOUT_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_S3_GPRC_SERVER_ENABLED;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_TRANSPORT_CLASS;
import static org.apache.hadoop.ozone.om.OzoneManagerHATests.createKey;
import static org.apache.ozone.test.OzoneTestBase.uniqueObjectName;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

import com.google.common.collect.Lists;
import java.io.File;
import java.io.FileFilter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdfs.server.common.Storage;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.MiniOzoneHAClusterImpl;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase;
import org.apache.hadoop.ozone.om.helpers.OMNodeDetails;
import org.apache.hadoop.ozone.om.protocolPB.GrpcOmTransportFactory;
import org.apache.hadoop.ozone.om.protocolPB.Hadoop3OmTransportFactory;
import org.apache.hadoop.ozone.om.protocolPB.OMAdminProtocolClientSideImpl;
import org.apache.hadoop.ozone.om.protocolPB.OmTransportFactory;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.StringUtils;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ozone.test.tag.Flaky;
import org.apache.ratis.grpc.server.GrpcLogAppender;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.SetConfigurationRequest;
import org.apache.ratis.protocol.exceptions.ReconfigurationInProgressException;
import org.apache.ratis.server.RaftConfiguration;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.leader.FollowerInfo;
import org.apache.ratis.util.CodeInjectionForTesting;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.event.Level;

/**
 * Test for OM bootstrap process.
 */
public class TestAddRemoveOzoneManager {

  private MiniOzoneHAClusterImpl cluster = null;
  private ObjectStore objectStore;
  private OzoneConfiguration conf;
  private long lastTransactionIndex;
  private UserGroupInformation user;

  private static final String OM_SERVICE_ID = "om-add-remove";
  private static final String VOLUME_NAME;
  private static final String BUCKET_NAME;

  static {
    VOLUME_NAME = uniqueObjectName("volume");
    BUCKET_NAME = uniqueObjectName("bucket");
  }

  private OzoneClient client;

  private void setupCluster(int numInitialOMs) throws Exception {
    setupCluster(numInitialOMs, false, Hadoop3OmTransportFactory.class);
  }

  private void setupCluster(int numInitialOMs, boolean enableTestAuthorization) throws Exception {
    setupCluster(numInitialOMs, enableTestAuthorization, Hadoop3OmTransportFactory.class);
  }

  private void setupCluster(int numInitialOMs, boolean enableTestAuthorization,
      Class<? extends OmTransportFactory> transportFactory) throws Exception {
    conf = new OzoneConfiguration();
    if (enableTestAuthorization) {
      conf.setBoolean(OZONE_TEST_AUTHORIZATION_ENABLED, true);
    }
    conf.set(OZONE_OM_TRANSPORT_CLASS, transportFactory.getName());
    if (GrpcOmTransportFactory.class.equals(transportFactory)) {
      conf.setBoolean(OZONE_OM_S3_GPRC_SERVER_ENABLED, true);
    }
    conf.setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, 5);
    cluster = MiniOzoneCluster.newHABuilder(conf)
        .setSCMServiceId(SCM_DUMMY_SERVICE_ID)
        .setOMServiceId(OM_SERVICE_ID)
        .setNumOfOzoneManagers(numInitialOMs)
        .build();
    cluster.waitForClusterToBeReady();
    conf = cluster.getConf();
    client = OzoneClientFactory.getRpcClient(OM_SERVICE_ID, conf);
    objectStore = client.getObjectStore();

    // Perform some transactions
    objectStore.createVolume(VOLUME_NAME);
    OzoneVolume volume = objectStore.getVolume(VOLUME_NAME);
    volume.createBucket(BUCKET_NAME);
    OzoneBucket bucket = volume.getBucket(BUCKET_NAME);
    createKey(bucket);

    lastTransactionIndex = cluster.getOMLeader().getOmRatisServer()
        .getOmStateMachine().getLastAppliedTermIndex().getIndex();
  }

  @AfterEach
  public void shutdown() throws Exception {
    IOUtils.closeQuietly(client);
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  static List<String> getCurrentPeersFromRaftConf(OzoneManagerRatisServer omRatisServer) {
    return omRatisServer.getServerDivision().getRaftConf().getCurrentPeers().stream()
        .map(RaftPeer::getId)
        .map(RaftPeerId::toString)
        .collect(Collectors.toList());
  }

  private void assertNewOMExistsInPeerList(String nodeId) throws Exception {
    // Check that new peer exists in all OMs peers list and also in their Ratis
    // server's peer list
    for (OzoneManager om : cluster.getOzoneManagersList()) {
      assertTrue(om.doesPeerExist(nodeId), "New OM node " + nodeId
          + " not present in Peer list of OM " + om.getOMNodeId());
      assertTrue(om.getOmRatisServer().doesPeerExist(nodeId), "New OM node " + nodeId
          + " not present in Peer list of OM " + om.getOMNodeId() + " RatisServer");
      assertThat(getCurrentPeersFromRaftConf(om.getOmRatisServer()))
          .withFailMessage("New OM node " + nodeId + " not present in " + om.getOMNodeId() + "'s RaftConf")
          .contains(nodeId);
    }

    OzoneManager newOM = cluster.getOzoneManager(nodeId);
    GenericTestUtils.waitFor(() ->
        newOM.getOmRatisServer().getLastAppliedTermIndex().getIndex()
            >= lastTransactionIndex, 100, 100000);

    // Check Ratis Dir for log files
    File[] logFiles = getRatisLogFiles(newOM);
    assertThat(logFiles.length).withFailMessage("There are no ratis logs in new OM ")
        .isGreaterThan(0);
  }

  private void assertNewOMExistsInListenerList(String nodeId) throws Exception {
    // Check that new peer exists in all OMs Peer list and also in their Ratis
    // server's listener list
    for (OzoneManager om : cluster.getOzoneManagersList()) {
      assertTrue(om.doesPeerExist(nodeId), "New OM node " + nodeId + " not present in Peer list " +
          "of OM " + om.getOMNodeId());
      assertTrue(om.getOmRatisServer().doesPeerExist(nodeId),
          "New OM node " + nodeId + " not present in Peer list of OM " + om.getOMNodeId() + " RatisServer");
      assertTrue(om.getOmRatisServer().getCurrentListenersFromRaftConf().contains(nodeId),
          "New OM node " + nodeId + " not present in OM " + om.getOMNodeId() + "RatisServer's RaftConf");
    }

    OzoneManager newOM = cluster.getOzoneManager(nodeId);
    GenericTestUtils.waitFor(() ->
        newOM.getOmRatisServer().getLastAppliedTermIndex().getIndex()
            >= lastTransactionIndex, 100, 100000);

    // Check Ratis Dir for log files
    File[] logFiles = getRatisLogFiles(newOM);
    assertTrue(logFiles.length > 0, "There are no ratis logs in new OM ");
  }

  private File[] getRatisLogFiles(OzoneManager om) {
    OzoneManagerRatisServer newOMRatisServer = om.getOmRatisServer();
    File ratisDir = new File(newOMRatisServer.getRatisStorageDir(),
        newOMRatisServer.getRaftGroupId().getUuid().toString());
    File ratisLogDir = new File(ratisDir, Storage.STORAGE_DIR_CURRENT);
    return ratisLogDir.listFiles(new FileFilter() {
      @Override
      public boolean accept(File pathname) {
        return pathname.getName().startsWith("log");
      }
    });
  }

  private List<String> testBootstrapOMs(int numNewOMs) throws Exception {
    List<String> newOMNodeIds = new ArrayList<>(numNewOMs);
    for (int i = 1; i <= numNewOMs; i++) {
      String nodeId =  "omNode-bootstrap-" + i;
      cluster.bootstrapOzoneManager(nodeId);
      assertNewOMExistsInPeerList(nodeId);
      newOMNodeIds.add(nodeId);
    }
    return newOMNodeIds;
  }

  private List<String> testBootstrapListenerOMs(int numNewOMs) throws Exception {
    List<String> newOMNodeIds = new ArrayList<>(numNewOMs);
    for (int i = 1; i <= numNewOMs; i++) {
      String nodeId =  "omNode-bootstrap-listener-" + i;
      cluster.bootstrapOzoneManager(nodeId, true, false, true);
      assertNewOMExistsInListenerList(nodeId);
      newOMNodeIds.add(nodeId);
    }
    return newOMNodeIds;
  }

  /**
   * 1. Add 2 new OMs to an existing 1 node OM cluster.
   * 2. Verify that one of the new OMs becomes the leader by stopping the old
   * OM.
   */
  @Test
  public void testBootstrap() throws Exception {
    // With admin authorization on, the new OMs are admitted as the user that runs the OMs.
    setupCluster(1, true);
    OzoneManager oldOM = cluster.getOzoneManager();

    // 1. Add 2 new OMs to an existing 1 node OM cluster.
    List<String> newOMNodeIds = testBootstrapOMs(2);

    // 2. Verify that one of the new OMs becomes the leader by stopping the
    // old OM.
    cluster.stopOzoneManager(oldOM.getOMNodeId());

    // Wait for Leader Election timeout
    Thread.sleep(OZONE_OM_RATIS_SERVER_REQUEST_TIMEOUT_DEFAULT
        .toLong(TimeUnit.MILLISECONDS) * 3);

    // Verify that one of the new OMs is the leader
    cluster.waitForLeaderOM();
    OzoneManager omLeader = cluster.getOMLeader();

    assertThat(newOMNodeIds)
        .withFailMessage("New Bootstrapped OM not elected Leader even though" + " other OMs are down")
        .contains(omLeader.getOMNodeId());

    // Perform some read and write operations with new OM leader
    IOUtils.closeQuietly(client);
    client = OzoneClientFactory.getRpcClient(OM_SERVICE_ID, cluster.getConf());
    objectStore = client.getObjectStore();

    OzoneVolume volume = objectStore.getVolume(VOLUME_NAME);
    OzoneBucket bucket = volume.getBucket(BUCKET_NAME);
    String key = createKey(bucket);

    assertNotNull(bucket.getKey(key));
  }

  static Stream<Class<? extends OmTransportFactory>> omTransportFactories() {
    return Stream.of(Hadoop3OmTransportFactory.class, GrpcOmTransportFactory.class);
  }

  /**
   * 1. Create a client which only knows the initial OM.
   * 2. Add 2 new OMs and transfer the leadership to a new OM.
   * 3. Verify that the client can still read and write: on OMNotLeaderException
   *    from the initial OM (now a follower), the client refreshes the OM nodes
   *    from the service list of the initial OM and fails over to the new leader.
   * 4. Decommission the initial OM and verify it is no longer in the client's failover provider.
   */
  @ParameterizedTest(name = "transport={0}")
  @MethodSource("omTransportFactories")
  public void testClientFailoverToBootstrappedLeader(Class<? extends OmTransportFactory> transportFactory)
      throws Exception {
    // 1. The client created in setupCluster only knows the initial OM.
    setupCluster(1, false, transportFactory);
    OzoneManager oldOM = cluster.getOzoneManager();
    String oldOmNodeId = oldOM.getOMNodeId();

    // 2. Add 2 new OMs and transfer the leadership to a new OM.
    List<String> newOMNodeIds = testBootstrapOMs(2);
    OmTestUtil.syncOmHaKeysFromCluster(cluster, conf, OM_SERVICE_ID);
    String newLeaderId = newOMNodeIds.get(0);
    oldOM.transferLeadership(newLeaderId);
    GenericTestUtils.waitFor(() -> {
      try {
        return newLeaderId.equals(cluster.getOMLeader().getOMNodeId())
            && newLeaderId.equals(String.valueOf(oldOM.getOmRatisServer().getLeaderId()));
      } catch (Exception e) {
        return false;
      }
    }, 100, 30000);

    // 3. The client can still read and write.
    OzoneVolume volume = objectStore.getVolume(VOLUME_NAME);
    OzoneBucket bucket = volume.getBucket(BUCKET_NAME);
    String key = createKey(bucket);
    assertNotNull(bucket.getKey(key));

    OMFailoverProxyProviderBase<?> failoverProvider = OmTestUtil.getOmFailoverProxyProviderBase(objectStore);
    assertTrue(failoverProvider.getOMProxyMap().getNodeIds().contains(oldOmNodeId));
    assertTrue(failoverProvider.getOMProxyMap().getNodeIds().contains(newLeaderId));

    // 4. Decommission the initial OM.
    cluster.stopOzoneManager(oldOmNodeId);
    user = UserGroupInformation.getCurrentUser();
    conf = cluster.getConf();
    decommissionOM(oldOmNodeId);

    // failoverProvider should refresh from the service list and drop the decommissioned OM.
    assertTrue(failoverProvider.refreshOmProxies(failoverProvider.getCurrentProxyOMNodeId()));
    assertFalse(failoverProvider.getOMProxyMap().getNodeIds().contains(oldOmNodeId));

    key = createKey(bucket);
    assertNotNull(bucket.getKey(key));
  }

  /**
   * Tests the following scenarios:
   * 1. Bootstrap without updating config on any existing OM -> fail
   * 2. Force bootstrap without upating config on any OM -> fail
   */
  @Test
  public void testBootstrapWithoutConfigUpdate() throws Exception {
    // Setup 1 node cluster
    setupCluster(1);
    cluster.setupExitManagerForTesting();
    OzoneManager existingOM = cluster.getOzoneManager(0);
    String existingOMNodeId = existingOM.getOMNodeId();

    LogCapturer omLog = LogCapturer.captureLogs(OzoneManager.class);
    LogCapturer miniOzoneClusterLog = LogCapturer.captureLogs(MiniOzoneHAClusterImpl.class);

    /***************************************************************************
     * 1. Bootstrap without updating config on any existing OM -> fail
     **************************************************************************/

    // Bootstrap a new node without updating the configs on existing OMs.
    // This should result in the bootstrap failing.
    final String newNodeId = "omNode-bootstrap-1";
    Exception e =
        assertThrows(Exception.class, () -> cluster.bootstrapOzoneManager(newNodeId, false, false),
            "Bootstrap should have failed as configs are not updated on all OMs.");
    assertEquals(OmUtils.getOMAddressListPrintString(
        Lists.newArrayList(existingOM.getNodeDetails())) + " do not have or" +
        " have incorrect information of the bootstrapping OM. Update their " +
        "ozone-site.xml before proceeding.", e.getMessage());
    assertThat(omLog.getOutput()).contains("Remote OM config check " +
        "failed on OM " + existingOMNodeId);
    assertThat(miniOzoneClusterLog.getOutput()).contains(newNodeId +
        " - System Exit");

    /***************************************************************************
     * 2. Force bootstrap without updating config on any OM -> fail
     **************************************************************************/

    // Force Bootstrap a new node without updating the configs on existing OMs.
    // This should avoid the bootstrap check but the bootstrap should fail
    // eventually as the SetConfiguration request cannot succeed.

    miniOzoneClusterLog.clearOutput();
    omLog.clearOutput();

    String newNodeId1 = "omNode-bootstrap-2";
    try {
      cluster.bootstrapOzoneManager(newNodeId1, false, true);
    } catch (IOException ex) {
      assertThat(omLog.getOutput()).contains("Couldn't add OM " +
          newNodeId1 + " to peer list.");
      assertThat(miniOzoneClusterLog.getOutput()).contains(
          existingOMNodeId + " - System Exit: There is no OM configuration " +
              "for node ID " + newNodeId1 + " in ozone-site.xml.");

      // Verify that the existing OM has stopped.
      assertFalse(cluster.getOzoneManager(existingOMNodeId).isRunning());
    }
  }

  /**
   * Tests the following scenarios:
   * 1. Stop 1 OM and update configs on rest, bootstrap new node -> fail
   * 2. Force bootstrap (with 1 node down and updated configs on rest) -> pass
   */
  @Flaky("HDDS-11358")
  @Test
  public void testForceBootstrap() throws Exception {
    GenericTestUtils.setLogLevel(GrpcLogAppender.LOG, Level.ERROR);
    GenericTestUtils.setLogLevel(FollowerInfo.LOG, Level.ERROR);
    // Setup a 3 node cluster and stop 1 OM.
    setupCluster(3);
    OzoneManager downOM = cluster.getOzoneManager(2);
    String downOMNodeId = downOM.getOMNodeId();
    cluster.stopOzoneManager(downOMNodeId);

    // Set a smaller value for OM Metadata and Client protocol retry attempts
    OzoneConfiguration config = cluster.getConf();
    config.setInt(OMConfigKeys.OZONE_OM_ADMIN_PROTOCOL_MAX_RETRIES_KEY, 2);
    config.setInt(
        OMConfigKeys.OZONE_OM_ADMIN_PROTOCOL_WAIT_BETWEEN_RETRIES_KEY, 100);

    LogCapturer omLog = LogCapturer.captureLogs(OzoneManager.class);
    LogCapturer miniOzoneClusterLog = LogCapturer.captureLogs(MiniOzoneHAClusterImpl.class);

    /***************************************************************************
     * 1. Force bootstrap (with 1 node down and updated configs on rest) -> pass
     **************************************************************************/

    // Update configs on all active OMs and Bootstrap a new node
    final String newNodeId = "omNode-bootstrap-1";
    IOException e =
        assertThrows(IOException.class, () -> cluster.bootstrapOzoneManager(newNodeId, true, false),
            "Bootstrap should have failed as configs are not updated on all OMs.");
    assertEquals(OmUtils.getOMAddressListPrintString(
        Lists.newArrayList(downOM.getNodeDetails())) + " do not have or " +
        "have incorrect information of the bootstrapping OM. Update their " +
        "ozone-site.xml before proceeding.", e.getMessage());
    assertThat(omLog.getOutput()).contains("Remote OM " + downOMNodeId +
        " configuration returned null");
    assertThat(omLog.getOutput()).contains("Remote OM config check " +
        "failed on OM " + downOMNodeId);
    assertThat(miniOzoneClusterLog.getOutput()).contains(newNodeId +
        " - System Exit");

    /***************************************************************************
     * 2. Force bootstrap (with 1 node down and updated configs on rest) -> pass
     **************************************************************************/

    miniOzoneClusterLog.clearOutput();
    omLog.clearOutput();

    // Update configs on all active OMs and Force Bootstrap a new node
    String newNodeId1 = "omNode-bootstrap-2";
    cluster.bootstrapOzoneManager(newNodeId1, true, true);
    OzoneManager newOM = cluster.getOzoneManager(newNodeId1);

    // Verify that the newly bootstrapped OM is running
    assertTrue(newOM.isRunning());
  }

  /**
   * Tests:
   * 1. Start a Listener OM.
   * 2. Decommission the Listener OM.
   */
  @Test
  public void testBootstrapListenerOM() throws Exception {
    setupCluster(3);
    user = UserGroupInformation.getCurrentUser();

    List<String> newOMNodeIds = testBootstrapListenerOMs(1);

    for (String omId: newOMNodeIds) {
      OzoneManager newOM = cluster.getOzoneManager(omId);
      assertTrue(newOM.isRunning());
    }

    // Verify that we can read/ write to the cluster with only 1 OM.
    OzoneVolume volume = objectStore.getVolume(VOLUME_NAME);
    OzoneBucket bucket = volume.getBucket(BUCKET_NAME);
    String key = createKey(bucket);

    assertNotNull(bucket.getKey(key));

    for (String omId: newOMNodeIds) {
      cluster.stopOzoneManager(omId);
      decommissionOM(omId);
    }
  }

  /**
   * Decommissioning Tests:
   * 1. Stop an OM and decommission it from a 3 node cluster
   * 2. Decommission another OM without stopping it.
   * 3.
   */
  @Test
  @Flaky("HDDS-14017")
  public void testDecommission() throws Exception {
    try {
      setupCluster(3, true);

      user = UserGroupInformation.createUserForTesting("user", new String[]{});
      // Stop the 3rd OM and decommission it using non-privileged user
      String omNodeId3 = cluster.getOzoneManager(2).getOMNodeId();
      cluster.stopOzoneManager(omNodeId3);
      // decommission should fail
      assertThrows(IOException.class, () -> decommissionOM(omNodeId3));

      // Switch to admin user
      user = UserGroupInformation.getCurrentUser();
      // Stop the 3rd OM and decommission it
      cluster.stopOzoneManager(omNodeId3);
      decommissionOM(omNodeId3);

      // Decommission the non leader OM and then stop it. Stopping OM before will
      // lead to no quorum and there will not be a elected leader OM to process
      // the decommission request.
      String omNodeId2;
      if (cluster.getOMLeader().getOMNodeId().equals(
          cluster.getOzoneManager(1).getOMNodeId())) {
        omNodeId2 = cluster.getOzoneManager(0).getOMNodeId();
      } else {
        omNodeId2 = cluster.getOzoneManager(1).getOMNodeId();
      }
      decommissionOM(omNodeId2);
      cluster.stopOzoneManager(omNodeId2);

      // Verify that we can read/ write to the cluster with only 1 OM.
      OzoneVolume volume = objectStore.getVolume(VOLUME_NAME);
      OzoneBucket bucket = volume.getBucket(BUCKET_NAME);
      String key = createKey(bucket);

      assertNotNull(bucket.getKey(key));

    } finally {
      conf.setBoolean(OZONE_TEST_AUTHORIZATION_ENABLED, false);
    }
  }

  /**
   * Decommission given OM and verify that the other OM's peer nodes are
   * updated after decommissioning.
   */
  private void decommissionOM(String decommNodeId) throws Exception {
    Collection<String> decommNodes = conf.getTrimmedStringCollection(
        OZONE_OM_DECOMMISSIONED_NODES_KEY);
    decommNodes.add(decommNodeId);
    conf.set(OZONE_OM_DECOMMISSIONED_NODES_KEY, StringUtils.join(",", decommNodes));
    List<OzoneManager> activeOMs = new ArrayList<>();
    for (OzoneManager om : cluster.getOzoneManagersList()) {
      String omNodeId = om.getOMNodeId();
      if (cluster.isOMActive(omNodeId)) {
        om.setConfiguration(conf);
        activeOMs.add(om);
      }
    }

    // Create OMAdmin protocol client to send decommission request
    OMAdminProtocolClientSideImpl omAdminProtocolClient =
        OMAdminProtocolClientSideImpl.createProxyForOMHA(conf, user,
            OM_SERVICE_ID);
    OMNodeDetails decommNodeDetails = new OMNodeDetails.Builder()
        .setOMNodeId(decommNodeId)
        .setHostAddress("localhost")
        .build();
    omAdminProtocolClient.decommission(decommNodeDetails);

    // Verify decomm node is removed from the HA ring
    GenericTestUtils.waitFor(() -> {
      for (OzoneManager om : activeOMs) {
        if (om.getPeerNodes().stream().anyMatch(node -> node.getNodeId().equals(decommNodeId))) {
          return false;
        }
      }
      return true;
    }, 100, 100000);

    // Wait for new leader election if required
    cluster.waitForLeaderOM();
  }

  /**
   * Test that listener OMs cannot become leaders even when all voting OMs are
   * down.
   * This test verifies the core safety property of listener nodes.
   */
  @Test
  public void testListenerCannotBecomeLeader() throws Exception {
    // Setup cluster with 2 voting OMs
    setupCluster(2);
    user = UserGroupInformation.getCurrentUser();

    // Add 2 listener OMs
    List<String> listenerNodeIds = testBootstrapListenerOMs(2);

    // Verify all listeners are running
    for (String omId : listenerNodeIds) {
      OzoneManager listenerOM = cluster.getOzoneManager(omId);
      assertTrue(listenerOM.isRunning());
      // Verify the node is actually a listener
      assertTrue(listenerOM.getOmRatisServer()
          .getCurrentListenersFromRaftConf().contains(omId));
    }

    // Stop all voting OMs
    List<String> votingOMs = new ArrayList<>();
    for (OzoneManager om : cluster.getOzoneManagersList()) {
      if (!listenerNodeIds.contains(om.getOMNodeId())) {
        votingOMs.add(om.getOMNodeId());
        cluster.stopOzoneManager(om.getOMNodeId());
      }
    }

    // Wait for election timeout
    Thread.sleep(OZONE_OM_RATIS_SERVER_REQUEST_TIMEOUT_DEFAULT
        .toLong(TimeUnit.MILLISECONDS) * 3);

    // Verify no listener became leader (cluster should have no leader)
    for (String listenerId : listenerNodeIds) {
      OzoneManager listenerOM = cluster.getOzoneManager(listenerId);
      assertFalse(listenerOM.isLeaderReady(),
          "Listener OM " + listenerId + " should not become leader");
    }
  }

  /**
   * Test mixed cluster behavior with both followers and listeners.
   * Verifies that the cluster operates correctly with mixed node types.
   */
  @Test
  public void testMixedFollowersAndListeners() throws Exception {
    // Setup cluster with 3 voting OMs
    setupCluster(3);
    user = UserGroupInformation.getCurrentUser();

    // Add 1 voting OM and 2 listener OMs
    List<String> newVotingOMs = testBootstrapOMs(1);
    List<String> listenerOMs = testBootstrapListenerOMs(2);

    // Verify total cluster size
    assertEquals(6, cluster.getOzoneManagersList().size(),
        "Cluster should have 6 OMs total (4 voting + 2 listeners)");

    // Verify listeners are in the listener list
    for (String listenerId : listenerOMs) {
      for (OzoneManager om : cluster.getOzoneManagersList()) {
        if (om.isRunning()) {
          List<String> listeners = om.getOmRatisServer()
              .getCurrentListenersFromRaftConf();
          assertTrue(listeners.contains(listenerId),
              "OM " + om.getOMNodeId() + " should have " + listenerId +
                  " in its listener list");
        }
      }
    }

    // Verify voting OMs are NOT in the listener list
    for (String votingId : newVotingOMs) {
      for (OzoneManager om : cluster.getOzoneManagersList()) {
        if (om.isRunning()) {
          List<String> listeners = om.getOmRatisServer()
              .getCurrentListenersFromRaftConf();
          assertFalse(listeners.contains(votingId),
              "Voting OM " + votingId + " should not be in listener list");
        }
      }
    }

    // Perform operations to ensure cluster works
    OzoneVolume volume = objectStore.getVolume(VOLUME_NAME);
    OzoneBucket bucket = volume.getBucket(BUCKET_NAME);
    String key = createKey(bucket);
    assertNotNull(bucket.getKey(key));

    // Verify listeners are receiving updates by checking their last applied index
    long leaderLastIndex = cluster.getOMLeader().getOmRatisServer()
        .getLastAppliedTermIndex().getIndex();
    for (String listenerId : listenerOMs) {
      OzoneManager listenerOM = cluster.getOzoneManager(listenerId);
      GenericTestUtils.waitFor(() -> {
        long listenerIndex = listenerOM.getOmRatisServer()
            .getLastAppliedTermIndex().getIndex();
        // Listener should be close to leader's index (allowing some lag)
        return listenerIndex == leaderLastIndex;
      }, 500, 10000);
    }
  }

  /**
   * Test removing a listener OM from the cluster.
   * Verifies that listeners can be safely removed.
   */
  @Test
  public void testRemoveListenerOM() throws Exception {
    // Setup cluster with 3 voting OMs
    setupCluster(3);
    user = UserGroupInformation.getCurrentUser();

    // Add 2 listener OMs
    List<String> listenerNodeIds = testBootstrapListenerOMs(2);
    String listenerToRemove = listenerNodeIds.get(0);

    // Verify listener is present in all OMs
    for (OzoneManager om : cluster.getOzoneManagersList()) {
      if (om.isRunning()) {
        assertTrue(om.getOmRatisServer()
            .getCurrentListenersFromRaftConf().contains(listenerToRemove));
      }
    }

    // Decommission the listener OM
    decommissionOM(listenerToRemove);

    // Verify listener is removed from all OMs
    GenericTestUtils.waitFor(() -> {
      for (OzoneManager om : cluster.getOzoneManagersList()) {
        if (om.isRunning() && !om.getOMNodeId().equals(listenerToRemove)) {
          try {
            if (om.getOmRatisServer()
                .getCurrentListenersFromRaftConf().contains(listenerToRemove)) {
              return false;
            }
          } catch (IOException e) {
            return false;
          }
        }
      }
      return true;
    }, 100, 30000);

    // Verify remaining listener is still functioning
    String remainingListener = listenerNodeIds.get(1);
    OzoneManager remainingListenerOM = cluster.getOzoneManager(remainingListener);
    assertTrue(remainingListenerOM.isRunning());

    // Verify cluster still works
    OzoneVolume volume = objectStore.getVolume(VOLUME_NAME);
    OzoneBucket bucket = volume.getBucket(BUCKET_NAME);
    String key = createKey(bucket);
    assertNotNull(bucket.getKey(key));
  }

  @Test
  public void testBootstrapSurvivesLeadershipLoss() throws Exception {
    // Setup cluster with 3 voting OMs
    setupCluster(3);

    OzoneManager leader = cluster.waitForLeaderOM();
    List<String> expectedPeers = cluster.getOzoneManagersList().stream()
        .map(OzoneManager::getOMNodeId).collect(Collectors.toList());
    String slowFollower = expectedPeers.stream().filter(id -> !id.equals(leader.getOMNodeId())).findFirst().get();
    String newNodeId = "om-bootstrap-leadership-loss";
    expectedPeers.add(newNodeId);

    // Keep the new OM alive during the forced election.
    cluster.getConf().setTimeDuration(OZONE_OM_RATIS_SERVER_FAILURE_TIMEOUT_DURATION_KEY, 60, TimeUnit.SECONDS);
    cluster.getConf().setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY,
        OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_DEFAULT);

    String appendEntries = "RaftServerImpl.appendEntries";
    AtomicBoolean newOMWasSentChange = new AtomicBoolean();
    CountDownLatch releaseAppends = new CountDownLatch(1);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      // Block one follower while keeping the old quorum available.
      // Also block the new OM at the membership change, so the new quorum becomes unavailable.
      CodeInjectionForTesting.put(appendEntries, (localId, remoteId, args) -> {
        String local = String.valueOf(localId);
        if (local.equals(newNodeId) && args.length > 1 && args[1] instanceof AppendEntriesRequestProto
            && ((AppendEntriesRequestProto) args[1]).getEntriesList().stream().anyMatch(
                entry -> entry.hasConfigurationEntry() && entry.getConfigurationEntry().getPeersList().stream()
                    .anyMatch(peer -> peer.getId().toStringUtf8().equals(newNodeId)))) {
          newOMWasSentChange.set(true);
        }
        if (local.equals(slowFollower) || (local.equals(newNodeId) && newOMWasSentChange.get())) {
          try {
            if (!releaseAppends.await(120, TimeUnit.SECONDS)) {
              throw new IllegalStateException("Timed out waiting to release AppendEntries");
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        return false;
      });

      // Resume replication once the old leader steps down.
      Future<?> release = executor.submit(() -> {
        try {
          GenericTestUtils.waitFor(() -> newOMWasSentChange.get() && !leader.isLeaderReady(), 20, 120000);
        } finally {
          releaseAppends.countDown();
        }
        return null;
      });

      // Spy on the old leader's RaftServer; keep the real Ratis result.
      OzoneManagerRatisServer ratisServer = leader.getOmRatisServer();
      RaftServer server = spy((RaftServer) FieldUtils.readField(ratisServer, "server", true));
      FieldUtils.writeField(ratisServer, "server", server, true);

      // Delay the failure reply until the new leader has applied the membership change.
      // This keeps bootstrap retries from racing with the election.
      AtomicBoolean leadershipLossReply = new AtomicBoolean();
      doAnswer(invocation -> {
        RaftClientReply reply = (RaftClientReply) invocation.callRealMethod();
        if (reply.getNotLeaderException() != null) {
          leadershipLossReply.set(true);
          GenericTestUtils.waitFor(() -> {
            OzoneManager newLeader = cluster.getOMLeader();
            if (newLeader == null || newLeader == leader) {
              return false;
            }
            OzoneManagerRatisServer newRatisServer = newLeader.getOmRatisServer();
            RaftConfiguration configuration = newRatisServer.getServerDivision().getRaftConf();
            return configuration.getPreviousPeers().isEmpty()
                && getCurrentPeersFromRaftConf(newRatisServer).containsAll(expectedPeers)
                && newRatisServer.getLastAppliedTermIndex().getIndex() >= configuration.getLogEntryIndex();
          }, 100, 120000);
        }
        return reply;
      }).when(server).setConfiguration(any(SetConfigurationRequest.class));

      // Bootstrap must recover from the real leadership loss.
      cluster.bootstrapOzoneManager(newNodeId, true, false);
      release.get(120, TimeUnit.SECONDS);

      assertTrue(leadershipLossReply.get(), "Ratis must return a real leadership-loss reply");
      assertTrue(newOMWasSentChange.get(), "New OM must receive the membership change before leadership is lost");

      // All OMs must agree on the four members, with the new OM still running.
      GenericTestUtils.waitFor(() -> cluster.getOMLeader() != null && cluster.getOzoneManagersList().stream()
          .allMatch(om -> om.getOmRatisServer().getServerDivision().getRaftConf().getPreviousPeers().isEmpty()
              && getCurrentPeersFromRaftConf(om.getOmRatisServer()).containsAll(expectedPeers)), 100, 120000);
      assertTrue(cluster.getOzoneManager(newNodeId).isRunning());
      assertNewOMExistsInPeerList(newNodeId);
      for (OzoneManager om : cluster.getOzoneManagersList()) {
        assertThat(getCurrentPeersFromRaftConf(om.getOmRatisServer()))
            .containsExactlyInAnyOrderElementsOf(expectedPeers);
      }
    } finally {
      // Release blocked RPCs even if bootstrap fails.
      releaseAppends.countDown();
      CodeInjectionForTesting.remove(appendEntries);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS), "Leadership watcher did not stop");
    }
  }

  @Test
  public void testBootstrapRetriesAfterRpcTimeout() throws Exception {
    // Setup cluster with 1 voting OM.
    setupCluster(1);
    OzoneManager leader = cluster.waitForLeaderOM();

    // Control the first two replies while letting Ratis perform the actual change.
    OzoneManagerRatisServer ratisServer = leader.getOmRatisServer();
    RaftServer server = spy((RaftServer) FieldUtils.readField(ratisServer, "server", true));
    FieldUtils.writeField(ratisServer, "server", server, true);

    // Shorten the bootstrap client's RPC timeout.
    cluster.getConf().setTimeDuration("ozone.om.client.rpc.timeout", 3, TimeUnit.SECONDS);
    cluster.getConf().setBoolean("ipc.client.ping", false);

    String newNodeId = "om-bootstrap-timeout";
    AtomicInteger attempts = new AtomicInteger();
    CountDownLatch releaseFirstRequest = new CountDownLatch(1);
    CountDownLatch firstRequestFinished = new CountDownLatch(1);
    doAnswer(invocation -> {
      int attempt = attempts.incrementAndGet();
      if (attempt == 1) {
        try {
          // Hold the real RPC open until its timeout causes a second request.
          assertTrue(releaseFirstRequest.await(60, TimeUnit.SECONDS), "Client did not retry the timed-out RPC");
          return invocation.callRealMethod();
        } finally {
          firstRequestFinished.countDown();
        }
      }

      // The retry sees an in-progress change while the original request resumes.
      if (attempt == 2) {
        assertEquals(1L, firstRequestFinished.getCount(), "First request must still be pending at retry");
        releaseFirstRequest.countDown();
        throw new ReconfigurationInProgressException("Injected configuration change in progress after RPC timeout");
      }
      return invocation.callRealMethod();
    }).when(server).setConfiguration(any(SetConfigurationRequest.class));

    try {
      // Bootstrap must retry both failures and finish normally.
      cluster.bootstrapOzoneManager(newNodeId, true, false);

      // Verify the new OM is running and appears exactly once in the ring.
      assertTrue(attempts.get() >= 3, "Bootstrap must retry both the timeout and the in-progress response");
      assertTrue(cluster.getOzoneManager(newNodeId).isRunning());
      assertNewOMExistsInPeerList(newNodeId);
      for (OzoneManager om : cluster.getOzoneManagersList()) {
        assertThat(getCurrentPeersFromRaftConf(om.getOmRatisServer()))
            .containsExactlyInAnyOrder(leader.getOMNodeId(), newNodeId);
      }
    } finally {
      // Let the original RPC finish before shutting down the cluster.
      releaseFirstRequest.countDown();
      if (attempts.get() > 0) {
        assertTrue(firstRequestFinished.await(30, TimeUnit.SECONDS), "First request did not finish");
      }
    }
  }

}
