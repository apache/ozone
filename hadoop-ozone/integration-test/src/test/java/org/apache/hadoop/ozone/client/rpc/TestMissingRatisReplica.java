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

package org.apache.hadoop.ozone.client.rpc;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DEADNODE_INTERVAL;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_STALENODE_INTERVAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.HashMap;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.scm.XceiverClientManager;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.container.ContainerActionsHandler;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.ozone.HddsDatanodeService;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.io.KeyOutputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.container.ContainerTestHelper;
import org.apache.hadoop.ozone.container.OzoneTestHelper;
import org.apache.hadoop.ozone.container.common.transport.server.ratis.ContainerStateMachine;
import org.apache.hadoop.ozone.container.common.transport.server.ratis.XceiverServerRatis;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.KeyValueContainerUtil;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.tag.Unhealthy;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests writes to intentionally deleted containers after a datanode restart. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TestMissingRatisReplica {
  private MiniOzoneCluster cluster;
  private OzoneClient client;
  private XceiverClientManager clientManager;

  @BeforeAll
  void setUp() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setTimeDuration(OZONE_SCM_STALENODE_INTERVAL, 60, TimeUnit.SECONDS);
    conf.setTimeDuration(OZONE_SCM_DEADNODE_INTERVAL, 120, TimeUnit.SECONDS);
    conf.setLong(OzoneConfigKeys.HDDS_RATIS_SNAPSHOT_THRESHOLD_KEY, 1);
    conf.set("hdds.scm.wait.time.after.safemode.exit", "1s");
    conf.set("hdds.heartbeat.interval", "1s");
    conf.set("hdds.container.report.interval", "2s");
    conf.set("hdds.scm.replication.thread.interval", "2s");
    conf.set("ozone.scm.expired.container.replica.op.scrub.interval", "1s");
    conf.set("hdds.node.report.interval", "2s");
    conf.set("hdds.scm.replication.event.timeout", "20s");
    conf.set("hdds.scm.replication.event.timeout.datanode.offset", "5s");
    conf.set("hdds.scm.replication.under.replicated.interval", "2s");
    cluster = MiniOzoneCluster.newBuilder(conf).setNumDatanodes(4).build();
    cluster.waitForClusterToBeReady();
    cluster.waitForPipelineTobeReady(HddsProtos.ReplicationFactor.THREE, 60000);
    client = OzoneClientFactory.getRpcClient(conf);
    clientManager = new XceiverClientManager(conf);
    client.getObjectStore().createVolume("testdeleted");
    client.getObjectStore().getVolume("testdeleted").createBucket("testdeleted");
  }

  @AfterAll
  void tearDown() throws Exception {
    if (clientManager != null) {
      clientManager.close();
    }
    if (client != null) {
      client.close();
    }
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  @Order(1)
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void followerMissingAfterRestart(boolean closeFirst) throws Exception {
    OmKeyLocationInfo location = writeKey(closeFirst ? "key-a-closed" : "key-a-open");
    Pipeline pipeline = location.getPipeline();
    long id = location.getContainerID();
    ContainerManager cm = cluster.getStorageContainerManager().getContainerManager();
    long other = cm.getMatchingContainer(1024, "other-owner", pipeline).getContainerID();
    assertNotEquals(id, other);
    var req = ContainerTestHelper.getWriteChunkRequest(pipeline, ContainerTestHelper.getTestBlockID(id), 32);
    if (closeFirst) {
      cluster.getStorageContainerManager().getReplicationManager().sendCloseContainerEvent(ContainerID.valueOf(id));
      for (var peer : pipeline.getNodes()) {
        var containers = cluster.getHddsDatanodes().get(cluster.getHddsDatanodeIndex(peer))
            .getDatanodeStateMachine().getContainer().getContainerSet();
        GenericTestUtils.waitFor(() -> containers.getContainer(id) != null
            && containers.getContainer(id).getContainerState() == ContainerProtos.ContainerDataProto.State.CLOSED,
            100, 30000);
      }
    }
    int follower = -1;
    for (DatanodeDetails peer : pipeline.getNodes()) {
      int index = cluster.getHddsDatanodeIndex(peer);
      HddsDatanodeService dn = cluster.getHddsDatanodes().get(index);
      XceiverServerRatis server = (XceiverServerRatis) dn.getDatanodeStateMachine().getContainer().getWriteChannel();
      if (!server.getServerDivision(pipeline.getId().getGroupId()).getInfo().isLeader()) {
        follower = index;
        break;
      }
    }
    assertTrue(follower >= 0);
    HddsDatanodeService dn = cluster.getHddsDatanodes().get(follower);
    GenericTestUtils.waitFor(() -> dn.getDatanodeStateMachine().getContainer().getContainerSet()
        .getContainer(id) != null, 100, 30000);
    ((ContainerStateMachine) OzoneTestHelper.getStateMachine(dn, pipeline)).takeSnapshot();
    loseContainer(dn, id);
    cluster.restartHddsDatanode(follower, false);
    HddsDatanodeService restarted = cluster.getHddsDatanodes().get(follower);
    GenericTestUtils.waitFor(() -> restarted.getDatanodeStateMachine().getContainer().getContainerSet()
        .getMissingContainerSet().contains(id), 100, 60000);
    var server = (XceiverServerRatis) restarted.getDatanodeStateMachine().getContainer().getWriteChannel();
    assertFalse(server.getServerDivision(pipeline.getId().getGroupId()).getInfo().isLeader());
    XceiverClientSpi ratis = clientManager.acquireClient(pipeline);
    try {
      ContainerProtos.Result reply = sendCommandResult(ratis, req);
      org.slf4j.LoggerFactory.getLogger(getClass()).info("HDDS-17729 follower missing, client response {}", reply);
      assertEquals(closeFirst ? ContainerProtos.Result.CONTAINER_NOT_OPEN : ContainerProtos.Result.SUCCESS, reply);
      if (!closeFirst) {
        assertEquals(ContainerProtos.Result.SUCCESS,
            ratis.sendCommand(ContainerTestHelper.getPutBlockRequest(req)).getResult());
      }
      var writeB = ContainerTestHelper.getWriteChunkRequest(pipeline, ContainerTestHelper.getTestBlockID(other), 32);
      assertEquals(ContainerProtos.Result.SUCCESS, ratis.sendCommand(writeB).getResult());
      assertEquals(ContainerProtos.Result.SUCCESS, ratis.sendCommand(ContainerTestHelper.getPutBlockRequest(writeB))
          .getResult());
      try {
        waitForRepair(cm, id);
      } finally {
        org.slf4j.LoggerFactory.getLogger(getClass()).info("Final SCM state {} replicas {}",
            cm.getContainer(ContainerID.valueOf(id)), cm.getContainerReplicas(ContainerID.valueOf(id)));
      }
      if (!closeFirst) {
        var read = ContainerTestHelper.getReadChunkRequest(pipeline, req.getWriteChunk());
        for (var replica : cm.getContainerReplicas(ContainerID.valueOf(id))) {
          var node = cluster.getHddsDatanode(replica.getDatanodeDetails());
          var response = node.getDatanodeStateMachine().getContainer().getDispatcher().dispatch(read, null);
          assertEquals(ContainerProtos.Result.SUCCESS, response.getResult());
          var actual = org.apache.ratis.thirdparty.com.google.protobuf.ByteString.EMPTY;
          for (var buffer : response.getReadChunk().getDataBuffers().getBuffersList()) {
            actual = actual.concat(buffer);
          }
          assertEquals(req.getWriteChunk().getData(), actual);
        }
      }
      assertTrue(cluster.getStorageContainerManager().getPipelineManager().getPipeline(pipeline.getId()).isOpen());
    } finally {
      clientManager.releaseClient(ratis, false);
    }
  }

  @Order(2)
  @Test
  void leaderMissingRejectsWriteAndKeepsPipeline() throws Exception {
    OmKeyLocationInfo location = writeKey("leader-missing");
    Pipeline pipeline = location.getPipeline();
    long id = location.getContainerID();
    var cm = cluster.getStorageContainerManager().getContainerManager();
    long other = cm.getMatchingContainer(1024, "leader-other", pipeline).getContainerID();
    HddsDatanodeService leader = null;
    for (DatanodeDetails peer : pipeline.getNodes()) {
      var dn = cluster.getHddsDatanode(peer);
      var server = (XceiverServerRatis) dn.getDatanodeStateMachine().getContainer().getWriteChannel();
      if (server.getServerDivision(pipeline.getId().getGroupId()).getInfo().isLeader()) {
        leader = dn;
        break;
      }
    }
    org.junit.jupiter.api.Assertions.assertNotNull(leader);
    var ozone = leader.getDatanodeStateMachine().getContainer();
    loseContainer(leader, id);
    assertTrue(ozone.getContainerSet().getMissingContainerSet().contains(id));
    XceiverClientSpi ratis = clientManager.acquireClient(pipeline);
    try {
      var request = ContainerTestHelper.getWriteChunkRequest(pipeline, ContainerTestHelper.getTestBlockID(id), 32);
      assertEquals(ContainerProtos.Result.CONTAINER_MISSING, sendCommandResult(ratis, request));
      var write = ContainerTestHelper.getWriteChunkRequest(pipeline, ContainerTestHelper.getTestBlockID(other), 32);
      assertEquals(ContainerProtos.Result.SUCCESS, ratis.sendCommand(write).getResult());
      assertTrue(cluster.getStorageContainerManager().getPipelineManager().getPipeline(pipeline.getId()).isOpen());
      // The leader lacks the container, so it must submit the close for the followers to apply.
      waitForRepair(cm, id);
      assertTrue(cluster.getStorageContainerManager().getPipelineManager().getPipeline(pipeline.getId()).isOpen());
    } finally {
      clientManager.releaseClient(ratis, false);
    }
  }

  @Order(3)
  @Test
  void volumeFailureClosesAndRepairsContainer() throws Exception {
    // Earlier cases leave replica repair tasks running; use a fresh cluster for the failed-volume case.
    tearDown();
    cluster = null;
    client = null;
    clientManager = null;
    setUp();
    OmKeyLocationInfo location = writeKey("disk-failure");
    Pipeline pipeline = location.getPipeline();
    long id = location.getContainerID();
    var dn = cluster.getHddsDatanode(pipeline.getFirstNode());
    var ozone = dn.getDatanodeStateMachine().getContainer();
    GenericTestUtils.waitFor(() -> ozone.getContainerSet().getContainer(id) != null, 100, 30000);
    var volume = ozone.getContainerSet().getContainer(id).getContainerData().getVolume();
    ozone.getVolumeSet().failVolume(volume.getStorageDir().getPath());
    ozone.handleVolumeFailures();
    assertTrue(ozone.getContainerSet().getMissingContainerSet().contains(id));
    var scm = cluster.getStorageContainerManager();
    var rm = scm.getReplicationManager();
    var sourceDetails = pipeline.getNodes().stream()
        .filter(peer -> !peer.equals(dn.getDatanodeDetails())).findFirst().orElseThrow();
    var source = cluster.getHddsDatanode(sourceDetails);
    long failures = source.getDatanodeStateMachine().getSupervisor().getReplicationFailureCount();
    rm.sendLowPriorityReplicateContainerCommand(scm.getContainerManager().getContainer(ContainerID.valueOf(id)),
        0, sourceDetails, dn.getDatanodeDetails(), System.currentTimeMillis() + 20000);
    GenericTestUtils.waitFor(() -> source.getDatanodeStateMachine().getSupervisor()
        .getReplicationFailureCount() > failures, 100, 15000);
    assertTrue(rm.getPendingReplicationOps(ContainerID.valueOf(id)).stream()
        .anyMatch(op -> op.getTarget().equals(dn.getDatanodeDetails())));

    XceiverClientSpi ratis = clientManager.acquireClient(pipeline);
    try {
      var request = ContainerTestHelper.getWriteChunkRequest(pipeline, ContainerTestHelper.getTestBlockID(id), 32);
      try {
        ratis.sendCommand(request);
      } catch (IOException expected) {
        // The missing replica may be the leader.
      }
      GenericTestUtils.waitFor(() -> rm.getPendingReplicationOps(ContainerID.valueOf(id)).stream()
          .noneMatch(op -> op.getTarget().equals(dn.getDatanodeDetails())), 100, 40000);
      waitForRepair(cluster.getStorageContainerManager().getContainerManager(), id);
      try (var in = client.getObjectStore().getVolume("testdeleted").getBucket("testdeleted")
          .readKey("disk-failure")) {
        org.junit.jupiter.api.Assertions.assertArrayEquals("original".getBytes(UTF_8), in.readAllBytes());
      }
    } finally {
      clientManager.releaseClient(ratis, false);
    }
  }

  @Order(4)
  @Unhealthy("Known issue: cache eviction can close the pipeline when the leader has lost the container")
  @Test
  void missingLeaderCacheEvictionWithLaggingFollower() throws Exception {
    tearDown();
    cluster = null;
    client = null;
    clientManager = null;
    setUp();
    OmKeyLocationInfo location = writeKey("cache-missing");
    Pipeline pipeline = location.getPipeline();
    long id = location.getContainerID();
    HddsDatanodeService leader = null;
    DatanodeDetails follower = null;
    for (DatanodeDetails peer : pipeline.getNodes()) {
      HddsDatanodeService dn = cluster.getHddsDatanode(peer);
      XceiverServerRatis server = (XceiverServerRatis) dn.getDatanodeStateMachine().getContainer().getWriteChannel();
      if (server.getServerDivision(pipeline.getId().getGroupId()).getInfo().isLeader()) {
        leader = dn;
      } else {
        follower = peer;
      }
    }
    org.junit.jupiter.api.Assertions.assertNotNull(leader);
    org.junit.jupiter.api.Assertions.assertNotNull(follower);
    ContainerStateMachine sm = (ContainerStateMachine) OzoneTestHelper.getStateMachine(leader, pipeline);
    cluster.shutdownHddsDatanode(follower);
    leader.getDatanodeStateMachine().getContainer().getContainerSet().removeMissingContainer(id);
    XceiverClientSpi ratis = clientManager.acquireClient(pipeline);
    try {
      var request = ContainerTestHelper.getWriteChunkRequest(pipeline, ContainerTestHelper.getTestBlockID(id), 32);
      assertEquals(ContainerProtos.Result.CONTAINER_MISSING, sendCommandResult(ratis, request));
      long before = sm.getMetrics().getNumReadStateMachineFails();
      sm.evictStateMachineCache();
      cluster.restartHddsDatanode(follower, false);
      GenericTestUtils.waitFor(() -> sm.getMetrics().getNumReadStateMachineFails() > before, 200, 25000);
      GenericTestUtils.waitFor(() -> {
        try {
          return !cluster.getStorageContainerManager().getPipelineManager().getPipeline(pipeline.getId()).isOpen();
        } catch (IOException e) {
          return false;
        }
      }, 200, 25000);
      assertFalse(sm.isStateMachineHealthy());
      org.slf4j.LoggerFactory.getLogger(getClass()).info("CACHE-EXPERIMENT reads={} failures={} healthy={} pipeline={}",
          sm.getMetrics().getNumReadStateMachineOps(), sm.getMetrics().getNumReadStateMachineFails(),
          sm.isStateMachineHealthy(),
          cluster.getStorageContainerManager().getPipelineManager().getPipeline(pipeline.getId()).getPipelineState());
    } finally {
      clientManager.releaseClient(ratis, false);
    }
  }

  @Order(5)
  @Test
  void missingStreamReplicaNotifiesScm() throws Exception {
    tearDown();
    cluster = null;
    client = null;
    clientManager = null;
    setUp();
    // Larger than the minimum packet size, so the stream sends data before close.
    byte[] data = new byte[2 * 1024 * 1024];
    var stream = OzoneTestHelper.createStreamKey("missing-stream", ReplicationType.RATIS, data.length,
        client.getObjectStore(), "testdeleted", "testdeleted");
    var output = (org.apache.hadoop.ozone.client.io.KeyDataStreamOutput) stream.getByteBufStreamOutput();
    var entry = output.getStreamEntries().get(0);
    long id = entry.getBlockID().getContainerID();
    Pipeline pipeline = entry.getPipeline();
    XceiverClientSpi ratis = clientManager.acquireClient(pipeline);
    try {
      assertEquals(ContainerProtos.Result.SUCCESS,
          ratis.sendCommand(ContainerTestHelper.getCreateContainerRequest(id, pipeline)).getResult());
    } finally {
      clientManager.releaseClient(ratis, false);
    }
    var node = cluster.getHddsDatanode(pipeline.getFirstNode());
    org.apache.log4j.Logger scmActionLogger =
        org.apache.log4j.LogManager.getLogger(ContainerActionsHandler.class);
    org.apache.log4j.Level previousLevel = scmActionLogger.getLevel();
    scmActionLogger.setLevel(org.apache.log4j.Level.DEBUG);
    try (GenericTestUtils.LogCapturer scmActions =
        GenericTestUtils.LogCapturer.captureLogs(ContainerActionsHandler.class)) {
      var containers = node.getDatanodeStateMachine().getContainer().getContainerSet();
      GenericTestUtils.waitFor(() -> containers.getContainer(id) != null, 100, 30000);
      var cm = cluster.getStorageContainerManager().getContainerManager();
      assertEquals(HddsProtos.LifeCycleState.OPEN, cm.getContainer(ContainerID.valueOf(id)).getState());
      try (stream) {
        stream.write(java.nio.ByteBuffer.wrap(data));
        // Lose the container after the stream is initialized, so the PutBlock on close goes through Ratis.
        String chunks = containers.getContainer(id).getContainerData().getChunksPath();
        GenericTestUtils.waitFor(() -> {
          String[] files = new java.io.File(chunks).list();
          return files != null && files.length > 0;
        }, 100, 30000);
        containers.removeMissingContainer(id);
        assertTrue(containers.getMissingContainerSet().contains(id));
      } catch (IOException expected) {
        // A stream can report failure while its container is being closed.
      }
      String expectedAction = "Closing container " + ContainerID.valueOf(id) + " in datanode "
          + node.getDatanodeDetails() + " because the container is CONTAINER_UNHEALTHY.";
      GenericTestUtils.waitFor(() -> scmActions.getOutput().contains(expectedAction), 200, 30000);
      GenericTestUtils.waitFor(() -> {
        try {
          return cm.getContainer(ContainerID.valueOf(id)).getState() != HddsProtos.LifeCycleState.OPEN;
        } catch (IOException e) {
          throw new IllegalStateException(e);
        }
      }, 200, 30000);
      // The streaming failure must not close the pipeline: another container on it stays writable.
      assertTrue(cluster.getStorageContainerManager().getPipelineManager().getPipeline(pipeline.getId()).isOpen());
      long other = cm.getMatchingContainer(1024, "stream-other", pipeline).getContainerID();
      assertNotEquals(id, other);
      XceiverClientSpi xceiverClient = clientManager.acquireClient(pipeline);
      try {
        var write = ContainerTestHelper.getWriteChunkRequest(pipeline, ContainerTestHelper.getTestBlockID(other), 32);
        assertEquals(ContainerProtos.Result.SUCCESS, xceiverClient.sendCommand(write).getResult());
        assertEquals(ContainerProtos.Result.SUCCESS,
            xceiverClient.sendCommand(ContainerTestHelper.getPutBlockRequest(write)).getResult());
      } finally {
        clientManager.releaseClient(xceiverClient, false);
      }
      for (DatanodeDetails peer : pipeline.getNodes()) {
        var sm = (ContainerStateMachine) OzoneTestHelper.getStateMachine(cluster.getHddsDatanode(peer), pipeline);
        assertTrue(sm.isStateMachineHealthy());
      }
      assertTrue(cluster.getStorageContainerManager().getPipelineManager().getPipeline(pipeline.getId()).isOpen());
    } finally {
      scmActionLogger.setLevel(previousLevel);
    }
  }

  private ContainerProtos.Result sendCommandResult(
      XceiverClientSpi xceiverClient, ContainerProtos.ContainerCommandRequestProto request) throws IOException {
    try {
      return xceiverClient.sendCommand(request).getResult();
    } catch (IOException ex) {
      Throwable cause = ex;
      while (!(cause instanceof StorageContainerException) && cause.getCause() != null) {
        cause = cause.getCause();
      }
      if (cause instanceof StorageContainerException) {
        return ((StorageContainerException) cause).getResult();
      }
      throw ex;
    }
  }

  private OmKeyLocationInfo writeKey(String name) throws IOException {
    try (OzoneOutputStream key = client.getObjectStore().getVolume("testdeleted").getBucket("testdeleted")
        .createKey(name, 1024, ReplicationConfig.fromTypeAndFactor(ReplicationType.RATIS,
            ReplicationFactor.THREE), new HashMap<>())) {
      key.write("original".getBytes(UTF_8));
      key.flush();
      return ((KeyOutputStream) key.getOutputStream()).getLocationInfoList().get(0);
    }
  }

  /**
   * Removes a container replica from a datanode, as if its data were lost, without the DELETED state change that
   * would report the deletion to SCM and let SCM close the container before the test writes to it.
   */
  private void loseContainer(HddsDatanodeService dn, long id) throws Exception {
    var containers = dn.getDatanodeStateMachine().getContainer().getContainerSet();
    GenericTestUtils.waitFor(() -> containers.getContainer(id) != null, 100, 30000);
    var data = (KeyValueContainerData) containers.getContainer(id).getContainerData();
    containers.removeMissingContainer(id);
    KeyValueContainerUtil.removeContainer(data, cluster.getConf());
  }

  private void waitForRepair(ContainerManager cm, long id) throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        return cm.getContainer(ContainerID.valueOf(id)).getState() == HddsProtos.LifeCycleState.CLOSED
            && cm.getContainerReplicas(ContainerID.valueOf(id)).stream()
            .filter(r -> r.getState() == ContainerReplicaProto.State.CLOSED)
            .filter(r -> cluster.getHddsDatanodes().stream()
                .filter(node -> node.getDatanodeDetails().equals(r.getDatanodeDetails()))
                .map(node -> node.getDatanodeStateMachine().getContainer().getContainerSet().getContainer(id))
                .anyMatch(c -> c != null && c.getContainerState() == ContainerProtos.ContainerDataProto.State.CLOSED))
            .count() == 3;
      } catch (IOException ex) {
        throw new IllegalStateException(ex);
      }
    }, 500, 120000);
  }
}
