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

package org.apache.hadoop.ozone.recon.scm;

import static org.apache.hadoop.hdds.protocol.MockDatanodeDetails.randomDatanodeDetails;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState.DECOMMISSIONING;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState.ENTERING_MAINTENANCE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState.IN_MAINTENANCE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState.IN_SERVICE;
import static org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMRegisteredResponseProto.ErrorCode.errorNodeNotPermitted;
import static org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMRegisteredResponseProto.ErrorCode.success;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_NAMES;
import static org.apache.hadoop.hdds.scm.upgrade.ScmUpgradeTestUtils.mockVersionManager;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_METADATA_DIRS;
import static org.apache.hadoop.ozone.container.upgrade.UpgradeUtils.defaultVersionProto;
import static org.apache.hadoop.ozone.container.upgrade.UpgradeUtils.toVersionProto;
import static org.apache.ratis.util.Preconditions.assertTrue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.ComponentVersion;
import org.apache.hadoop.hdds.HDDSVersion;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DatanodeVersionProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMRegisteredResponseProto.ErrorCode;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.node.states.NodeNotFoundException;
import org.apache.hadoop.hdds.scm.pipeline.PipelineManager;
import org.apache.hadoop.hdds.scm.server.OzoneStorageContainerManager;
import org.apache.hadoop.hdds.scm.server.upgrade.ScmVersionManager;
import org.apache.hadoop.hdds.server.events.EventPublisher;
import org.apache.hadoop.hdds.server.events.EventQueue;
import org.apache.hadoop.hdds.upgrade.HDDSLayoutFeature;
import org.apache.hadoop.hdds.utils.db.DBStore;
import org.apache.hadoop.hdds.utils.db.DBStoreBuilder;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.protocol.commands.RegisteredCommand;
import org.apache.hadoop.ozone.protocol.commands.ReregisterCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.apache.hadoop.ozone.protocol.commands.SetNodeOperationalStateCommand;
import org.apache.hadoop.ozone.recon.ReconContext;
import org.apache.hadoop.ozone.recon.ReconUtils;
import org.apache.hadoop.ozone.recon.spi.StorageContainerServiceProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests for Recon Node Manager.
 */
public class TestReconNodeManager {

  @TempDir
  private Path temporaryFolder;

  private OzoneConfiguration conf;
  private DBStore store;
  private ScmVersionManager versionManager;
  private ReconContext reconContext;

  @BeforeEach
  public void setUp() throws Exception {
    conf = new OzoneConfiguration();
    conf.set(OZONE_METADATA_DIRS, temporaryFolder.toAbsolutePath().toString());
    conf.set(OZONE_SCM_NAMES, "localhost");
    ReconUtils reconUtils = new ReconUtils();
    ReconStorageConfig reconStorageConfig = new ReconStorageConfig(conf, reconUtils);
    versionManager = new ScmVersionManager(reconStorageConfig,
        mock(OzoneStorageContainerManager.class), HashMap::new);
    store = DBStoreBuilder.createDBStore(conf, ReconSCMDBDefinition.get());
    reconContext = new ReconContext(conf, reconUtils);
  }

  @AfterEach
  public void tearDown() throws Exception {
    store.close();
  }

  @Test
  public void testReconNodeManagerInitWithInvalidNetworkTopology() throws IOException {
    ReconUtils reconUtils = new ReconUtils();
    ReconStorageConfig scmStorageConfig =
        new ReconStorageConfig(conf, reconUtils);
    EventQueue eventQueue = new EventQueue();
    NetworkTopology clusterMap = new NetworkTopologyImpl(conf);
    final Table<DatanodeID, DatanodeDetails> nodeTable = ReconSCMDBDefinition.NODES.getTable(store);
    ReconNodeManager reconNodeManager = new ReconNodeManager(conf,
        scmStorageConfig, eventQueue, clusterMap, nodeTable, versionManager, reconContext);
    assertThat(reconNodeManager.getAllNodes()).isEmpty();

    DatanodeDetails datanodeDetails = randomDatanodeDetails();
    // Updating the node's topology depth to make it invalid.
    datanodeDetails.setNetworkLocation("/default-rack/xyz/");

    // Register a random datanode.
    RegisteredCommand register = reconNodeManager.register(datanodeDetails, null, null);
    assertNotNull(register);
    assertEquals(StorageContainerDatanodeProtocolProtos.SCMRegisteredResponseProto.ErrorCode.errorNodeNotPermitted,
        register.getError());
    assertEquals(reconContext.getClusterId(), register.getClusterID());
    assertFalse(reconContext.isHealthy().get());
    assertTrue(reconContext.getErrors().get(0).equals(ReconContext.ErrorCode.INVALID_NETWORK_TOPOLOGY));

    assertEquals(0, reconNodeManager.getAllNodes().size());
    assertNull(reconNodeManager.getNode(datanodeDetails.getID()));
  }

  @Test
  public void testReconNodeDB() throws IOException, NodeNotFoundException {
    ReconStorageConfig scmStorageConfig =
        new ReconStorageConfig(conf, new ReconUtils());
    EventQueue eventQueue = new EventQueue();
    NetworkTopology clusterMap = new NetworkTopologyImpl(conf);
    final Table<DatanodeID, DatanodeDetails> nodeTable = ReconSCMDBDefinition.NODES.getTable(store);
    ReconNodeManager reconNodeManager = new ReconNodeManager(conf,
        scmStorageConfig, eventQueue, clusterMap, nodeTable, versionManager, reconContext);
    ReconNewNodeHandler reconNewNodeHandler =
        new ReconNewNodeHandler(reconNodeManager);
    assertThat(reconNodeManager.getAllNodes()).isEmpty();

    DatanodeDetails datanodeDetails = randomDatanodeDetails();
    final DatanodeID datanodeID = datanodeDetails.getID();

    // Register a random datanode.
    reconNodeManager.register(datanodeDetails, null, null);
    reconNewNodeHandler.onMessage(reconNodeManager.getNode(datanodeID),
        null);

    assertEquals(1, reconNodeManager.getAllNodes().size());
    assertNotNull(reconNodeManager.getNode(datanodeID));

    // If any commands are added to the eventQueue without using the onMessage
    // interface, then they should be filtered out and not returned to the DN
    // when it heartbeats.
    // This command should never be returned by Recon
    reconNodeManager.addDatanodeCommand(datanodeDetails.getID(),
        new SetNodeOperationalStateCommand(1234,
        DECOMMISSIONING, 0));

    // This one should be returned
    reconNodeManager.addDatanodeCommand(datanodeDetails.getID(),
        new ReregisterCommand());

    // OperationalState sanity check
    final DatanodeDetails dnDetails = reconNodeManager.getNode(datanodeID);
    assertEquals(HddsProtos.NodeOperationalState.IN_SERVICE,
        dnDetails.getPersistedOpState());
    assertEquals(dnDetails.getPersistedOpState(),
        reconNodeManager.getNodeStatus(dnDetails)
            .getOperationalState());
    assertEquals(dnDetails.getPersistedOpStateExpiryEpochSec(),
        reconNodeManager.getNodeStatus(dnDetails)
            .getOpStateExpiryEpochSeconds());

    // Upon processing the heartbeat, the illegal command should be filtered out
    List<SCMCommand<?>> returnedCmds =
        reconNodeManager.processHeartbeat(datanodeDetails);
    assertEquals(1, returnedCmds.size());
    assertEquals(SCMCommandProto.Type.reregisterCommand,
        returnedCmds.get(0).getType());

    // Now feed a DECOMMISSIONED heartbeat of the same DN
    datanodeDetails.setPersistedOpState(
        HddsProtos.NodeOperationalState.DECOMMISSIONED);
    datanodeDetails.setPersistedOpStateExpiryEpochSec(12345L);
    reconNodeManager.processHeartbeat(datanodeDetails);
    // Check both persistedOpState and NodeStatus#operationalState
    assertEquals(HddsProtos.NodeOperationalState.DECOMMISSIONED,
        dnDetails.getPersistedOpState());
    assertEquals(dnDetails.getPersistedOpState(),
        reconNodeManager.getNodeStatus(dnDetails)
            .getOperationalState());
    assertEquals(12345L, dnDetails.getPersistedOpStateExpiryEpochSec());
    assertEquals(dnDetails.getPersistedOpStateExpiryEpochSec(),
        reconNodeManager.getNodeStatus(dnDetails)
            .getOpStateExpiryEpochSeconds());

    // Close the DB, and recreate the instance of Recon Node Manager.
    eventQueue.close();
    reconNodeManager.close();
    reconNodeManager = new ReconNodeManager(conf, scmStorageConfig, eventQueue,
        clusterMap, nodeTable, versionManager, reconContext);

    // Verify that the node information was persisted and loaded back.
    assertEquals(1, reconNodeManager.getAllNodes().size());
    assertNotNull(reconNodeManager.getNode(datanodeDetails.getID()));
  }

  @Test
  public void testUpdateNodeOperationalStateFromScm() throws Exception {
    ReconStorageConfig scmStorageConfig =
        new ReconStorageConfig(conf, new ReconUtils());
    EventQueue eventQueue = new EventQueue();
    NetworkTopology clusterMap = new NetworkTopologyImpl(conf);
    final Table<DatanodeID, DatanodeDetails> nodeTable = ReconSCMDBDefinition.NODES.getTable(store);
    ReconNodeManager reconNodeManager = new ReconNodeManager(conf,
        scmStorageConfig, eventQueue, clusterMap, nodeTable, versionManager, reconContext);


    DatanodeDetails datanodeDetails = randomDatanodeDetails();
    HddsProtos.Node node = mock(HddsProtos.Node.class);

    assertThrows(NodeNotFoundException.class,
        () -> reconNodeManager
            .updateNodeOperationalStateFromScm(node, datanodeDetails));

    reconNodeManager.register(datanodeDetails, null, null);
    assertEquals(IN_SERVICE, reconNodeManager
        .getNode(datanodeDetails.getID()).getPersistedOpState());

    when(node.getNodeOperationalStates(eq(0)))
        .thenReturn(DECOMMISSIONING);
    reconNodeManager.updateNodeOperationalStateFromScm(node, datanodeDetails);
    assertEquals(DECOMMISSIONING, reconNodeManager
        .getNode(datanodeDetails.getID()).getPersistedOpState());
    List<DatanodeInfo> nodes =
        reconNodeManager.getNodes(DECOMMISSIONING, null);
    assertEquals(1, nodes.size());
    assertEquals(datanodeDetails.getID(), nodes.get(0).getID());
  }

  /**
   * The dead node handler takes the operational state from SCM before it decides on the replicas. Recon learns
   * it from heartbeats only, so it can still have ENTERING_MAINTENANCE for a node that SCM had IN_MAINTENANCE
   * when the node stopped. A null state from SCM means the SCM call fails: Recon's own state is used and the sync
   * tasks are skipped.
   */
  @ParameterizedTest
  @MethodSource("deadNodeOperationalStatesFromScm")
  public void testDeadNodeHandlerUsesOperationalStateFromScm(
      HddsProtos.NodeOperationalState scmOpState, boolean replicaRemoved) throws Exception {
    ReconStorageConfig scmStorageConfig = new ReconStorageConfig(conf, new ReconUtils());
    final Table<DatanodeID, DatanodeDetails> nodeTable = ReconSCMDBDefinition.NODES.getTable(store);
    try (ReconNodeManager reconNodeManager = new ReconNodeManager(conf, scmStorageConfig, new EventQueue(),
        new NetworkTopologyImpl(conf), nodeTable, versionManager, reconContext)) {
      DatanodeDetails datanodeDetails = randomDatanodeDetails();
      reconNodeManager.register(datanodeDetails, null, null);
      final ContainerID containerID = ContainerID.valueOf(1);
      reconNodeManager.addContainer(datanodeDetails, containerID);
      final ContainerReplica replica = ContainerReplica.newBuilder()
          .setContainerID(containerID)
          .setContainerState(ContainerReplicaProto.State.CLOSED)
          .setDatanodeDetails(datanodeDetails)
          .build();
      ContainerManager containerManager = mock(ContainerManager.class);
      when(containerManager.getContainer(containerID)).thenReturn(new ContainerInfo.Builder()
          .setContainerID(1)
          .setState(HddsProtos.LifeCycleState.CLOSED)
          .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE))
          .build());
      when(containerManager.getContainerReplicas(containerID)).thenReturn(Collections.singleton(replica));
      StorageContainerServiceProvider scmClient = mock(StorageContainerServiceProvider.class);
      if (scmOpState == null) {
        when(scmClient.getNodes()).thenThrow(new IOException("SCM is not reachable"));
      } else {
        when(scmClient.getNodes()).thenReturn(Collections.singletonList(HddsProtos.Node.newBuilder()
            .setNodeID(datanodeDetails.getProtoBufMessage())
            .addNodeOperationalStates(scmOpState)
            .addNodeStates(HddsProtos.NodeState.DEAD)
            .build()));
      }
      // The node stopped before its heartbeat could tell Recon that it is IN_MAINTENANCE.
      reconNodeManager.getNode(datanodeDetails.getID())
          .setNodeStatus(NodeStatus.valueOf(ENTERING_MAINTENANCE, HddsProtos.NodeState.DEAD));

      PipelineSyncTask pipelineSyncTask = mock(PipelineSyncTask.class);
      ReconDeadNodeHandler deadNodeHandler = new ReconDeadNodeHandler(reconNodeManager, mock(PipelineManager.class),
          containerManager, scmClient, mock(ReconScmTask.class), pipelineSyncTask);
      deadNodeHandler.onMessage(datanodeDetails, mock(EventPublisher.class));

      verify(containerManager, times(replicaRemoved ? 1 : 0)).removeContainerReplica(containerID, replica);
      // Without an answer from SCM the pipeline sync is skipped, it would only wait for SCM again.
      verify(pipelineSyncTask, times(scmOpState == null ? 0 : 1)).initializeAndRunTask();
    }
  }

  private static Stream<Arguments> deadNodeOperationalStatesFromScm() {
    return Stream.of(
        Arguments.of(IN_MAINTENANCE, false),
        Arguments.of(IN_SERVICE, true),
        Arguments.of(null, true));
  }

  private static Stream<Arguments> reconDatanodeVersionCombinations() {
    // Recon accepts old-software DNs even when finalized (unlike SCM), since Recon finalizes on startup.
    return Stream.of(
        /* RECON PRE-FINALIZED */

        // Old DN accepted
        Arguments.of(HDDSLayoutFeature.INITIAL_VERSION,
            toVersionProto(HDDSLayoutFeature.INITIAL_VERSION, HDDSLayoutFeature.INITIAL_VERSION),
            success),
        // Pre-finalized DN accepted
        Arguments.of(HDDSLayoutFeature.INITIAL_VERSION,
            toVersionProto(HDDSLayoutFeature.INITIAL_VERSION, HDDSVersion.SOFTWARE_VERSION),
            success),
        // Finalized DN rejected (apparent > Recon apparent)
        Arguments.of(HDDSLayoutFeature.INITIAL_VERSION,
            defaultVersionProto(),
            errorNodeNotPermitted),
        // Newer SW DN rejected
        Arguments.of(HDDSLayoutFeature.INITIAL_VERSION,
            DatanodeVersionProto.newBuilder()
                .setApparentVersion(HDDSLayoutFeature.INITIAL_VERSION.serialize())
                .setSoftwareVersion(HDDSVersion.SOFTWARE_VERSION.serialize() + 1).build(),
            errorNodeNotPermitted),

        /* RECON FINALIZED */

        // Old DN accepted (Recon does not reject old-SW DNs after finalization, unlike SCM)
        Arguments.of(HDDSVersion.SOFTWARE_VERSION,
            toVersionProto(HDDSLayoutFeature.INITIAL_VERSION, HDDSLayoutFeature.INITIAL_VERSION),
            success),
        // Pre-finalized DN accepted
        Arguments.of(HDDSVersion.SOFTWARE_VERSION,
            toVersionProto(HDDSLayoutFeature.INITIAL_VERSION, HDDSVersion.SOFTWARE_VERSION),
            success),
        // Finalized DN accepted
        Arguments.of(HDDSVersion.SOFTWARE_VERSION,
            defaultVersionProto(),
            success),
        // Newer SW DN rejected
        Arguments.of(HDDSVersion.SOFTWARE_VERSION,
            DatanodeVersionProto.newBuilder()
                .setApparentVersion(HDDSVersion.SOFTWARE_VERSION.serialize())
                .setSoftwareVersion(HDDSVersion.SOFTWARE_VERSION.serialize() + 1).build(),
            errorNodeNotPermitted)
    );
  }

  @ParameterizedTest
  @MethodSource("reconDatanodeVersionCombinations")
  public void testDatanodeFencingOnRegister(ComponentVersion reconApparent,
      DatanodeVersionProto dnVersionProto, ErrorCode expectedResult) throws IOException {
    ReconStorageConfig scmStorageConfig = new ReconStorageConfig(conf, new ReconUtils());
    EventQueue eventQueue = new EventQueue();
    NetworkTopology clusterMap = new NetworkTopologyImpl(conf);
    final Table<DatanodeID, DatanodeDetails> nodeTable = ReconSCMDBDefinition.NODES.getTable(store);
    ScmVersionManager reconVersionManager = mockVersionManager(reconApparent);
    try (ReconNodeManager reconNodeManager = new ReconNodeManager(conf,
        scmStorageConfig, eventQueue, clusterMap, nodeTable, reconVersionManager, reconContext)) {
      DatanodeDetails datanodeDetails = randomDatanodeDetails();
      RegisteredCommand cmd = reconNodeManager.register(datanodeDetails, null, null, dnVersionProto);
      assertEquals(expectedResult, cmd.getError());
    }
  }

  @Test
  public void testDatanodeUpdate() throws IOException {
    ReconStorageConfig scmStorageConfig =
        new ReconStorageConfig(conf, new ReconUtils());
    EventQueue eventQueue = new EventQueue();
    NetworkTopology clusterMap = new NetworkTopologyImpl(conf);
    final Table<DatanodeID, DatanodeDetails> nodeTable = ReconSCMDBDefinition.NODES.getTable(store);
    ReconNodeManager reconNodeManager = new ReconNodeManager(conf,
        scmStorageConfig, eventQueue, clusterMap, nodeTable, versionManager, reconContext);
    ReconNewNodeHandler reconNewNodeHandler =
        new ReconNewNodeHandler(reconNodeManager);
    assertThat(reconNodeManager.getAllNodes()).isEmpty();

    DatanodeDetails datanodeDetails = randomDatanodeDetails();
    datanodeDetails.setHostName("hostname1");
    final DatanodeID datanodeID = datanodeDetails.getID();

    // Register "hostname1" datanode.
    reconNodeManager.register(datanodeDetails, null, null);
    reconNewNodeHandler.onMessage(reconNodeManager.getNode(datanodeID),
        null);

    assertEquals(1, reconNodeManager.getAllNodes().size());
    assertNotNull(reconNodeManager.getNode(datanodeID));
    assertEquals("hostname1",
        reconNodeManager.getNode(datanodeID).getHostName());

    datanodeDetails.setHostName("hostname2");
    // Upon processing the heartbeat, the illegal command should be filtered out
    List<SCMCommand<?>> returnedCmds =
        reconNodeManager.processHeartbeat(datanodeDetails);
    assertEquals(1, returnedCmds.size());
    assertEquals(SCMCommandProto.Type.reregisterCommand,
        returnedCmds.get(0).getType());

  }
}
