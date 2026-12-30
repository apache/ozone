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

package org.apache.hadoop.ozone.container.common.transport.server.ratis;

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DATANODE_ID_DIR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdds.HDDSVersion;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.PipelineCreateInfoProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.PipelineAction;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.container.common.ContainerTestUtils;
import org.apache.hadoop.ozone.container.common.impl.ContainerSet;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.metadata.WitnessedContainerMetadataStore;
import org.apache.hadoop.ozone.container.metadata.WitnessedContainerMetadataStoreImpl;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.hadoop.ozone.container.upgrade.DatanodeVersionManager;
import org.apache.hadoop.ozone.container.upgrade.VersionedDatanodeFeatures;
import org.apache.ratis.protocol.RaftGroupId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Test that {@link XceiverServerRatis#addGroup} passes the {@link ReplicationType} to {@link ContainerStateMachine},
 * and that {@link XceiverServerRatis#removeGroup(RaftGroupId, org.apache.ratis.grpc.GrpcTlsConfig)}
 * removes the group from the peers only for {@link ReplicationType#RATIS},
 * and that the {@link ReplicationType} is restored from the persisted {@link ReplicationType} on restart,
 * and that the {@link ReplicationType#CHAINED} pipelines are closed after restart.
 */
public class TestXceiverServerRatisReplicationType {
  @TempDir
  private File dir;
  @TempDir
  private File peerDir;
  @TempDir
  private File restartDir;
  @TempDir
  private File dbDir;
  @TempDir
  private File serverDbDir;
  @TempDir
  private File peerDbDir;
  private DatanodeDetails dn;
  private XceiverServerRatis server;
  private XceiverServerRatis peerServer;
  private final List<WitnessedContainerMetadataStore> stores = new ArrayList<>();

  @BeforeEach
  void setup() throws Exception {
    dn = MockPipeline.createPipeline(1).getFirstNode();
    server = newServer(dn, dir, serverDbDir);
  }

  private XceiverServerRatis newServer(DatanodeDetails datanode, File storageDir, File storeDir) throws Exception {
    final OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATANODE_STORAGE_DIR, storageDir.getAbsolutePath());
    conf.setBoolean(OzoneConfigKeys.HDDS_CONTAINER_RATIS_IPC_RANDOM_PORT, true);
    // CHAINED groups require the PipelineCreateInfoTable of a witnessed container DB
    conf.set(OZONE_SCM_DATANODE_ID_DIR, storeDir.getAbsolutePath());
    final WitnessedContainerMetadataStore store = WitnessedContainerMetadataStoreImpl.get(conf);
    stores.add(store);
    final ContainerController controller = new ContainerController(
        ContainerSet.newRwContainerSet(store, 1000), Collections.emptyMap());
    // start() updates the ports of the datanode to the actual ports
    return newServer(datanode, conf, controller, null);
  }

  @AfterEach
  void teardown() throws Exception {
    if (server != null) {
      server.stop();
    }
    if (peerServer != null) {
      peerServer.stop();
    }
    for (WitnessedContainerMetadataStore store : stores) {
      store.stop();
    }
  }

  @Test
  void testRatis() throws Exception {
    final PipelineID pipelineID = PipelineID.randomId();
    server.addGroup(pipelineID, ReplicationType.RATIS, Collections.singletonList(dn), Collections.singletonList(0));
    assertReplicationType(ReplicationType.RATIS, pipelineID);
  }

  @Test
  void testChained() throws Exception {
    final PipelineID pipelineID = PipelineID.randomId();
    server.addGroup(pipelineID, ReplicationType.CHAINED, Collections.singletonList(dn), Collections.singletonList(0));
    assertReplicationType(ReplicationType.CHAINED, pipelineID);
  }

  @Test
  void testChainedBeforeFinalization() throws Exception {
    // finalized to every version except STREAM_PUTBLOCK_WITHOUT_RAFT
    final DatanodeVersionManager versionManager = mock(DatanodeVersionManager.class);
    when(versionManager.isAllowed(any())).thenReturn(true);
    when(versionManager.isAllowed(HDDSVersion.STREAM_PUTBLOCK_WITHOUT_RAFT)).thenReturn(false);
    VersionedDatanodeFeatures.initialize(versionManager);
    try {
      final PipelineID chained = PipelineID.randomId();
      assertThrows(IOException.class, () -> server.addGroup(chained, ReplicationType.CHAINED,
          Collections.singletonList(dn), Collections.singletonList(0)));
      assertFalse(hasGroup(server, chained.getGroupId()));

      // RATIS is not affected
      final PipelineID ratis = PipelineID.randomId();
      server.addGroup(ratis, ReplicationType.RATIS, Collections.singletonList(dn), Collections.singletonList(0));
      assertReplicationType(ReplicationType.RATIS, ratis);
    } finally {
      VersionedDatanodeFeatures.initialize(null);
    }
  }

  @ParameterizedTest
  @EnumSource(value = ReplicationType.class, names = {"RATIS", "CHAINED"})
  void testRemoveGroup(ReplicationType type) throws Exception {
    final DatanodeDetails peerDn = MockPipeline.createPipeline(1).getFirstNode();
    peerServer = newServer(peerDn, peerDir, peerDbDir);

    final PipelineID pipelineID = PipelineID.randomId();
    final RaftGroupId groupId = pipelineID.getGroupId();
    final List<DatanodeDetails> peers = Arrays.asList(dn, peerDn);
    final List<Integer> priorities = Arrays.asList(0, 0);
    server.addGroup(pipelineID, type, peers, priorities);
    peerServer.addGroup(pipelineID, type, peers, priorities);
    assertTrue(hasGroup(peerServer, groupId));

    server.removeGroup(groupId, null);

    assertFalse(hasGroup(server, groupId));
    // For RATIS, the group is also removed from the peer; for CHAINED, only locally.
    assertEquals(type == ReplicationType.CHAINED, hasGroup(peerServer, groupId));
  }

  private static boolean hasGroup(XceiverServerRatis s, RaftGroupId groupId) {
    for (RaftGroupId id : s.getServer().getGroupIds()) {
      if (id.equals(groupId)) {
        return true;
      }
    }
    return false;
  }

  @ParameterizedTest
  @EnumSource(value = ReplicationType.class, names = {"RATIS", "CHAINED"})
  void testRestart(ReplicationType type) throws Exception {
    final OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATANODE_STORAGE_DIR, restartDir.getAbsolutePath());
    conf.setBoolean(OzoneConfigKeys.HDDS_CONTAINER_RATIS_IPC_RANDOM_PORT, true);
    conf.set(OZONE_SCM_DATANODE_ID_DIR, dbDir.getAbsolutePath());
    final WitnessedContainerMetadataStore store = WitnessedContainerMetadataStoreImpl.get(conf);
    try {
      testRestart(type, conf, store);
    } finally {
      store.stop();
    }
  }

  private void testRestart(ReplicationType type, OzoneConfiguration conf, WitnessedContainerMetadataStore store)
      throws Exception {
    final Table<PipelineID, PipelineCreateInfoProto> table = store.getPipelineCreateInfoTable();
    final ContainerController controller = new ContainerController(
        ContainerSet.newRwContainerSet(store, 1000), Collections.emptyMap());
    final DatanodeDetails datanode = MockPipeline.createPipeline(1).getFirstNode();
    // no container is needed: the type is persisted when the group is added
    final PipelineID pipelineID = PipelineID.randomId();

    final XceiverServerRatis first = newServer(datanode, conf, controller, null);
    try {
      first.addGroup(pipelineID, type, Collections.singletonList(datanode), Collections.singletonList(0));
      // only CHAINED is persisted
      assertEquals(type == ReplicationType.CHAINED ? type : null, getReplicationType(table, pipelineID));

      // adding an existing group fails but keeps the persisted type
      assertThrows(IOException.class, () -> first.addGroup(pipelineID, type,
          Collections.singletonList(datanode), Collections.singletonList(0)));
      assertEquals(type == ReplicationType.CHAINED ? type : null, getReplicationType(table, pipelineID));
    } finally {
      first.stop();
    }

    // a stale entry of a group that does not exist, e.g. the datanode crashed while adding the group
    final PipelineID stale = PipelineID.randomId();
    table.put(stale, PipelineCreateInfoProto.newBuilder().setReplicationType(ReplicationType.CHAINED).build());

    // restart: the group is reloaded from the Ratis storage
    final StateContext context = mock(StateContext.class, RETURNS_DEEP_STUBS);
    final XceiverServerRatis s = newServer(datanode, conf, controller, context);
    try {
      assertReplicationType(type, pipelineID, s);
      // only CHAINED pipelines are closed
      verify(context, type == ReplicationType.CHAINED ? times(1) : never())
          .addPipelineActionIfAbsent(argThat(a -> isClose(a, pipelineID)));
      // the stale entry is deleted
      assertNull(table.get(stale));

      // removing the group deletes the persisted type
      s.removeGroup(pipelineID.getGroupId(), null);
      assertFalse(hasGroup(s, pipelineID.getGroupId()));
      assertNull(table.get(pipelineID));
    } finally {
      s.stop();
    }
  }

  private static ReplicationType getReplicationType(Table<PipelineID, PipelineCreateInfoProto> table,
      PipelineID pipelineID) throws IOException {
    final PipelineCreateInfoProto info = table.get(pipelineID);
    return info == null ? null : info.getReplicationType();
  }

  private static boolean isClose(PipelineAction action, PipelineID pipelineID) {
    return action.getAction() == PipelineAction.Action.CLOSE
        && PipelineID.getFromProtobuf(action.getClosePipeline().getPipelineID()).equals(pipelineID);
  }

  private static XceiverServerRatis newServer(DatanodeDetails datanode, OzoneConfiguration conf,
      ContainerController controller, StateContext context) throws Exception {
    final XceiverServerRatis s = XceiverServerRatis.newXceiverServerRatis(null, datanode, conf,
        ContainerTestUtils.getNoopContainerDispatcher(), controller, null, context);
    s.start();
    return s;
  }

  private void assertReplicationType(ReplicationType expected, PipelineID pipelineID) throws Exception {
    assertReplicationType(expected, pipelineID, server);
  }

  private static void assertReplicationType(ReplicationType expected, PipelineID pipelineID, XceiverServerRatis s)
      throws Exception {
    final RaftGroupId groupId = RaftGroupId.valueOf(pipelineID.getId());
    final ContainerStateMachine stateMachine = assertInstanceOf(ContainerStateMachine.class,
        s.getServerDivision(groupId).getStateMachine());
    assertEquals(expected, stateMachine.getReplicationType());
    assertEquals(expected, s.getReplicationType(pipelineID.getGroupId()));
  }
}
