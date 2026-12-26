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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_DEFAULT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ServiceException;
import java.net.ConnectException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.io.IOUtils;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdfs.LogVerificationAppender;
import org.apache.hadoop.ipc_.RPC;
import org.apache.hadoop.ipc_.Server;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.MiniOzoneHAClusterImpl;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.exceptions.OMLeaderNotReadyException;
import org.apache.hadoop.ozone.om.ha.HadoopRpcOMFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.HadoopRpcOMFollowerReadFailoverProxyProvider;
import org.apache.hadoop.ozone.om.helpers.OmMultipartInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadCompleteInfo;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer.RaftServerStatus;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReadConsistencyHint;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReadConsistencyProto;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceListRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.log4j.Logger;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.util.CodeInjectionForTesting;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * Ozone Manager HA follower read tests that stop/restart one or more OM nodes.
 * @see TestOzoneManagerHAFollowerReadWithAllRunning
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TestOzoneManagerHAFollowerReadWithStoppedNodes extends OzoneManagerHAFollowerReadTests {

  // Ratis LeaderStateImpl.APPEND_PLACEHOLDER, run by a new leader before it appends its first entry
  private static final String LEADER_APPEND_PLACEHOLDER = "LeaderState.placeholder";

  /**
   * After restarting OMs we need to wait
   * for a leader to be elected and ready.
   */
  @BeforeEach
  void setup() throws Exception {
    waitForLeaderToBeReady();
  }

  /**
   * Restart all OMs after each test.
   */
  @AfterEach
  void resetCluster() throws Exception {
    MiniOzoneHAClusterImpl cluster = getCluster();
    if (cluster != null) {
      cluster.restartOzoneManager();
    }
  }

  /**
   * Test client request succeeds when one OM node is down.
   */
  @Test
  void oneOMDown() throws Exception {
    OzoneManager currentLeader = getCluster().getOMLeader();
    OzoneManager stoppedOM = getCluster().getOzoneManagersList().stream()
        .filter(om -> om != currentLeader).findFirst().get();
    changeFollowerReadInitialProxy(stoppedOM.getOMNodeId());

    getCluster().stopOzoneManager(stoppedOM.getOMNodeId());
    waitForLeaderToBeReady();

    createVolumeTest(true);
    createKeyTest(true);

    OzoneManager newLeader = getCluster().transferOMLeadershipToAnotherNode(currentLeader);
    assertNotEquals(currentLeader, newLeader);
    assertNotEquals(stoppedOM, newLeader);
    assertTrue(newLeader.isRunning());
  }

  /**
   * Test client request fails when 2 OMs are down.
   */
  @Test
  void twoOMDown() throws Exception {
    changeFollowerReadInitialProxy(1);

    getCluster().stopOzoneManager(1);
    getCluster().stopOzoneManager(2);

    // Write requests will fail with OMNotLeaderException
    createVolumeTest(false);
    createKeyTest(false);

    // Read requests will fail with either ReadIndexException or ReadException
    listVolumes(false);
  }

  @Test
  void testMultipartUpload() throws Exception {

    // Happy scenario when all OM's are up.
    OzoneBucket ozoneBucket = setupBucket();

    String keyName = UUID.randomUUID().toString();
    String uploadID = initiateMultipartUpload(ozoneBucket, keyName);

    createMultipartKeyAndReadKey(ozoneBucket, keyName, uploadID);

    testMultipartUploadWithOneOmNodeDown();
  }

  private void testMultipartUploadWithOneOmNodeDown() throws Exception {
    OzoneBucket ozoneBucket = setupBucket();

    String keyName = UUID.randomUUID().toString();
    String uploadID = initiateMultipartUpload(ozoneBucket, keyName);

    // After initiate multipartupload, shutdown leader OM.
    // Stop leader OM, to see when the OM leader changes
    // multipart upload is happening successfully or not.

    HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> omFailoverProxyProvider =
        OmTestUtil.getFailoverProxyProvider(getObjectStore());
    HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
        OmTestUtil.getFollowerReadFailoverProxyProvider(getObjectStore());

    // The omFailoverProxyProvider will point to the current leader OM node.
    String leaderOMNodeId = omFailoverProxyProvider.getCurrentProxyOMNodeId();

    // Also change the initial follower read proxy to the current leader OM node
    changeFollowerReadInitialProxy(leaderOMNodeId);

    // Stop one of the ozone manager, to see when the OM leader changes
    // multipart upload is happening successfully or not.
    getCluster().stopOzoneManager(leaderOMNodeId);
    waitForLeaderToBeReady();

    createMultipartKeyAndReadKey(ozoneBucket, keyName, uploadID);

    String newLeaderOMNodeId =
        omFailoverProxyProvider.getCurrentProxyOMNodeId();

    assertNotEquals(leaderOMNodeId, newLeaderOMNodeId);
    assertNotEquals(leaderOMNodeId, followerReadFailoverProxyProvider.getCurrentProxy().getNodeId());
  }

  private String initiateMultipartUpload(OzoneBucket ozoneBucket,
      String keyName) throws Exception {

    OmMultipartInfo omMultipartInfo =
        ozoneBucket.initiateMultipartUpload(keyName,
            ReplicationType.RATIS,
            ReplicationFactor.ONE);

    String uploadID = omMultipartInfo.getUploadID();
    assertNotNull(uploadID);
    return uploadID;
  }

  private void createMultipartKeyAndReadKey(OzoneBucket ozoneBucket,
      String keyName, String uploadID) throws Exception {

    String value = "random data";
    OzoneOutputStream ozoneOutputStream = ozoneBucket.createMultipartKey(
        keyName, value.length(), 1, uploadID);
    ozoneOutputStream.write(value.getBytes(UTF_8), 0, value.length());
    ozoneOutputStream.getMetadata().put(OzoneConsts.ETAG, DigestUtils.md5Hex(value));
    ozoneOutputStream.close();


    Map<Integer, String> partsMap = new HashMap<>();
    partsMap.put(1, ozoneOutputStream.getCommitUploadPartInfo().getETag());
    OmMultipartUploadCompleteInfo omMultipartUploadCompleteInfo =
        ozoneBucket.completeMultipartUpload(keyName, uploadID, partsMap);

    assertNotNull(omMultipartUploadCompleteInfo);
    assertNotNull(omMultipartUploadCompleteInfo.getHash());


    try (OzoneInputStream ozoneInputStream = ozoneBucket.readKey(keyName)) {
      byte[] fileContent = new byte[value.getBytes(UTF_8).length];
      IOUtils.readFully(ozoneInputStream, fileContent);
      assertEquals(value, new String(fileContent, UTF_8));
    }
  }

  @Test
  void testLeaderOmProxyProviderFailoverOnConnectionFailure() throws Exception {
    ObjectStore objectStore = getObjectStore();
    HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> omFailoverProxyProvider =
        OmTestUtil.getFailoverProxyProvider(objectStore);

    createVolumeTest(true);
    String firstProxyNodeId = omFailoverProxyProvider.getCurrentProxyOMNodeId();

    // On stopping the current OM Proxy, the next connection attempt should
    // failover to a another OM proxy.
    getCluster().stopOzoneManager(firstProxyNodeId);
    waitForLeaderToBeReady();

    // Next request to the proxy provider should result in a failover
    createVolumeTest(true);
    GenericTestUtils.waitFor(
        () -> !firstProxyNodeId.equals(omFailoverProxyProvider.getCurrentProxyOMNodeId()),
        100, (int) (OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_DEFAULT * 5));

    // Get the new OM Proxy NodeId
    String newProxyNodeId = omFailoverProxyProvider.getCurrentProxyOMNodeId();

    // Verify that a failover occurred. the new proxy nodeId should be
    // different from the old proxy nodeId.
    assertNotEquals(firstProxyNodeId, newProxyNodeId);
  }

  @Test
  void testFollowerReadOmProxyProviderFailoverOnConnectionFailure() throws Exception {
    ObjectStore objectStore = getObjectStore();
    HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
        OmTestUtil.getFollowerReadFailoverProxyProvider(objectStore);
    String firstProxyNodeId = followerReadFailoverProxyProvider.getCurrentProxy().getNodeId();

    objectStore.getClientProxy().listVolumes(null, null, 1000);

    // On stopping the current OM Proxy, the next connection attempt should
    // failover to another OM proxy.
    getCluster().stopOzoneManager(firstProxyNodeId);
    waitForLeaderToBeReady();

    // Next request to the proxy provider should result in a failover
    objectStore.getClientProxy().listVolumes(null, null, 1000);

    // Get the new OM Proxy NodeId
    String newProxyNodeId = followerReadFailoverProxyProvider.getCurrentProxy().getNodeId();

    // Verify that a failover occurred. the new proxy nodeId should be
    // different from the old proxy nodeId.
    assertNotEquals(firstProxyNodeId, newProxyNodeId);
    assertTrue(followerReadFailoverProxyProvider.isOmServiceSupportsFollowerRead());
  }

  @Test
  void testFollowerReadSkipsStoppedFollower() throws Exception {
    ObjectStore objectStore = getObjectStore();
    HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
        OmTestUtil.getFollowerReadFailoverProxyProvider(objectStore);

    String leaderOMNodeId = getCluster().getOMLeader().getOMNodeId();
    List<String> followerOmNodeIds = new ArrayList<>();
    for (OzoneManager om : getCluster().getOzoneManagersList()) {
      if (!om.getOMNodeId().equals(leaderOMNodeId)) {
        followerOmNodeIds.add(om.getOMNodeId());
      }
    }
    assertFalse(followerOmNodeIds.isEmpty());

    String stoppedFollowerNodeId = followerOmNodeIds.get(0);
    getCluster().stopOzoneManager(stoppedFollowerNodeId);

    followerReadFailoverProxyProvider.changeInitialProxyForTest(stoppedFollowerNodeId);
    objectStore.getClientProxy().listVolumes(null, null, 10);

    assertNotEquals(stoppedFollowerNodeId,
        followerReadFailoverProxyProvider.getCurrentProxy().getNodeId());
  }

  /**
   * With local lease on and the server log limit at -1, an OM serves a read from its local DB without a Raft round
   * trip only as a ready leader or as a follower of a known leader. The next leader is held after its election,
   * before it appends its first entry, so it stays not ready, and the other OM, which voted for it, knows no leader
   * (as a follower or as a candidate).
   */
  @Test
  void testLocalLeaseReadRequiresKnownLeader() throws Exception {
    List<OzoneManager> oms = getCluster().getOzoneManagersList();
    OzoneManager oldLeader = getCluster().getOMLeader();
    OzoneManager follower = oms.stream().filter(om -> om != oldLeader).findFirst().get();
    GenericTestUtils.waitFor(
        () -> follower.getOmRatisServer().getServerDivision().getInfo().getLeaderId() != null, 100, 10000);
    List<Long> logLimits = new ArrayList<>();
    for (OzoneManager om : oms) {
      logLimits.add(om.getConfig().getFollowerReadLocalLeaseLogLimit());
      om.getConfig().setFollowerReadLocalLeaseLogLimit(-1);
    }

    AtomicReference<String> newLeaderId = new AtomicReference<>();
    CountDownLatch release = new CountDownLatch(1);
    try {
      assertServedFromLocalDb(oldLeader);
      assertServedFromLocalDb(follower);

      CodeInjectionForTesting.put(LEADER_APPEND_PLACEHOLDER, (localId, remoteId, args) -> {
        String peerId = String.valueOf(localId);
        // SCM and datanode Ratis servers in this JVM run the same injection point
        if (oms.stream().anyMatch(om -> om.getOMNodeId().equals(peerId)) && newLeaderId.compareAndSet(null, peerId)) {
          try {
            release.await(60, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        return true;
      });
      getCluster().stopOzoneManager(oldLeader.getOMNodeId());
      GenericTestUtils.waitFor(() -> newLeaderId.get() != null, 100, 30000);
      OzoneManager newLeader = getCluster().getOzoneManager(newLeaderId.get());
      OzoneManager voter = oms.stream().filter(om -> om != oldLeader && om != newLeader).findFirst().get();
      GenericTestUtils.waitFor(
          () -> newLeader.getOmRatisServer().getLeaderStatus() == RaftServerStatus.LEADER_AND_NOT_READY, 100, 10000);
      GenericTestUtils.waitFor(
          () -> voter.getOmRatisServer().getServerDivision().getInfo().getLeaderId() == null, 100, 10000);

      ServiceException notReady = assertThrows(ServiceException.class,
          () -> submitServiceList(newLeader));
      assertThat(notReady).hasCauseInstanceOf(OMLeaderNotReadyException.class);
      // With the default log limit, it must not compare its applied index with its own commit index
      ReadConsistencyHint localLease = ReadConsistencyHint.newBuilder()
          .setReadConsistency(ReadConsistencyProto.LOCAL_LEASE)
          .setLocalLeaseContext(ReadConsistencyHint.LocalLeaseContext.newBuilder()
              .setLogLimit(logLimits.get(0)))
          .build();
      ServiceException localLeaseNotReady = assertThrows(ServiceException.class,
          () -> submitServiceList(newLeader, localLease));
      assertThat(localLeaseNotReady).hasCauseInstanceOf(OMLeaderNotReadyException.class);
      // Not served locally, so it goes to the linearizable read, which needs a leader
      ServiceException noLeader = assertThrows(ServiceException.class,
          () -> submitServiceList(voter));
      assertThat(noLeader).hasCauseInstanceOf(ReadIndexException.class);
    } finally {
      release.countDown();
      CodeInjectionForTesting.remove(LEADER_APPEND_PLACEHOLDER);
      for (int i = 0; i < oms.size(); i++) {
        oms.get(i).getConfig().setFollowerReadLocalLeaseLogLimit(logLimits.get(i));
      }
    }
  }

  private static void assertServedFromLocalDb(OzoneManager om) throws Exception {
    long served = om.getMetrics().getNumFollowerReadLocalLeaseSuccess();
    assertThat(submitServiceList(om).getSuccess()).isTrue();
    assertThat(om.getMetrics().getNumFollowerReadLocalLeaseSuccess()).isGreaterThan(served);
  }

  private static OMResponse submitServiceList(OzoneManager om) throws ServiceException {
    return submitServiceList(om, null);
  }

  private static OMResponse submitServiceList(OzoneManager om, ReadConsistencyHint hint) throws ServiceException {
    OMRequest.Builder request = OMRequest.newBuilder()
        .setCmdType(Type.ServiceList)
        .setServiceListRequest(ServiceListRequest.newBuilder())
        .setClientId(ClientId.randomId().toString())
        .setVersion(ClientVersion.CURRENT.serialize());
    if (hint != null) {
      request.setReadConsistencyHint(hint);
    }
    // A read through Raft takes the client and call IDs from the RPC call
    Server.getCurCall().set(new Server.Call(1, 1, null, null, RPC.RpcKind.RPC_PROTOCOL_BUFFER,
        ClientId.randomId().toByteString().toByteArray()));
    try {
      return om.getOmServerProtocol().submitRequest(null, request.build());
    } finally {
      Server.getCurCall().remove();
    }
  }

  @Test
  @Order(Integer.MAX_VALUE - 1)
  void testIncrementalWaitTimeWithSameNodeFailover() throws Exception {
    long waitBetweenRetries = getConf().getLong(
        OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY,
        OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_DEFAULT);
    HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> omFailoverProxyProvider =
        OmTestUtil.getFailoverProxyProvider(getObjectStore());

    // The omFailoverProxyProvider will point to the current leader OM node.
    String leaderOMNodeId = omFailoverProxyProvider.getCurrentProxyOMNodeId();

    getCluster().stopOzoneManager(leaderOMNodeId);
    waitForLeaderToBeReady();
    createKeyTest(true); // failover should happen to new node

    long numTimesTriedToSameNode = omFailoverProxyProvider.getWaitTime()
        / waitBetweenRetries;
    omFailoverProxyProvider.setNextOmProxy(omFailoverProxyProvider.
        getCurrentProxyOMNodeId());
    assertEquals((numTimesTriedToSameNode + 1) * waitBetweenRetries,
        omFailoverProxyProvider.getWaitTime());
  }

  @Test
  @Order(Integer.MAX_VALUE)
  void testOMRetryProxy() {
    int maxFailoverAttempts = getOzoneClientFailoverMaxAttempts();
    // Stop all the OMs.
    for (int i = 0; i < getNumOfOMs(); i++) {
      getCluster().stopOzoneManager(i);
    }

    final LogVerificationAppender appender = new LogVerificationAppender();
    final Logger logger = Logger.getRootLogger();
    logger.addAppender(appender);

    // After making N (set maxRetries value) connection attempts to OMs,
    // the RpcClient should give up.
    assertThrows(ConnectException.class, () -> createVolumeTest(true));
    assertEquals(1,
        appender.countLinesWithMessage("Failed to connect to OMs:"));
    assertEquals(maxFailoverAttempts,
        appender.countLinesWithMessage("Trying to failover"));
    assertEquals(1, appender.countLinesWithMessage("Attempted " +
        maxFailoverAttempts + " failovers."));
  }

  private void changeFollowerReadInitialProxy(int omIndex) {
    // Change the initial proxy to the OM to be stopped to test follower read failover
    HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
        OmTestUtil.getFollowerReadFailoverProxyProvider(getObjectStore());
    followerReadFailoverProxyProvider.changeInitialProxyForTest(getCluster().getOzoneManager(omIndex).getOMNodeId());
  }

  private void changeFollowerReadInitialProxy(String omNodeId) {
    HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
        OmTestUtil.getFollowerReadFailoverProxyProvider(getObjectStore());
    followerReadFailoverProxyProvider.changeInitialProxyForTest(omNodeId);
  }

}
