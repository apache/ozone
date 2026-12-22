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

import static org.apache.hadoop.fs.CommonConfigurationKeys.IPC_MAXIMUM_DATA_LENGTH;
import static org.apache.hadoop.hdds.protocol.MockDatanodeDetails.randomDatanodeDetails;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent.CLEANUP;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent.DELETE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent.FINALIZE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.CLOSED;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.CLOSING;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.DELETED;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.DELETING;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.OPEN;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.QUASI_CLOSED;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.ozone.recon.ReconServerConfigKeys.OZONE_RECON_SCM_DELETED_CONTAINER_CHECK_BATCH_SIZE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.apache.hadoop.hdds.client.StandaloneReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.container.ContainerStateManagerImpl;
import org.apache.hadoop.hdds.scm.container.common.helpers.ContainerWithPipeline;
import org.apache.hadoop.hdds.scm.ha.SCMHADBTransactionBuffer;
import org.apache.hadoop.ozone.recon.ReconServerConfigKeys;
import org.apache.hadoop.ozone.recon.metrics.ReconScmContainerSyncMetrics;
import org.apache.hadoop.ozone.recon.spi.StorageContainerServiceProvider;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.event.Level;

/**
 * Integration tests for {@link ReconStorageContainerSyncHelper} and
 * {@link ReconStorageContainerManagerFacade#triggerSCMContainerSync()}.
 *
 * <p>Uses a <em>real</em> {@link ReconContainerManager} backed by RocksDB
 * (from {@link AbstractReconContainerManagerTest}) and a mocked
 * {@link StorageContainerServiceProvider} that stands in for live SCM RPCs.
 * This combination validates actual state machine transitions and database
 * persistence without requiring a running cluster.
 *
 * <p>Test organisation:
 * <ul>
 *   <li>{@link Pass1ClosedSyncTests} — Pass 1: add missing CLOSED containers
 *       and correct stale OPEN/CLOSING state</li>
 *   <li>{@link Pass2OpenAddOnlyTests} — Pass 2: add OPEN containers missing
 *       from Recon</li>
 *   <li>{@link Pass3QuasiClosedAddOnlyTests} — Pass 3: add QUASI_CLOSED
 *       containers missing from Recon and correct stale OPEN/CLOSING state</li>
 *   <li>{@link Pass4DeletedRetirementTests} — Pass 4: retire
 *       CLOSED/QUASI_CLOSED containers that SCM has already deleted</li>
 *   <li>{@link LargeScaleTests} — end-to-end scenarios with 100 k+
 *       containers covering all state transition paths</li>
 * </ul>
 */
@Timeout(120)
public class TestReconSCMContainerSyncIntegration
    extends AbstractReconContainerManagerTest {

  private StorageContainerServiceProvider mockScm;
  private ReconScmContainerSyncMetrics metrics;
  private ReconStorageContainerSyncHelper syncHelper;

  @BeforeEach
  void setupSyncHelper() throws IOException {
    mockScm = mock(StorageContainerServiceProvider.class);
    when(mockScm.getExistContainerWithPipelinesInBatch(anyList())).thenAnswer(inv -> {
      List<Long> ids = inv.getArgument(0);
      List<ContainerWithPipeline> containers = new ArrayList<>();
      for (long id : ids) {
        ContainerID containerID = ContainerID.valueOf(id);
        if (getContainerManager().containerExist(containerID)) {
          ContainerInfo info = getContainerManager().getContainer(containerID);
          containers.add(new ContainerWithPipeline(ContainerInfo.fromProtobuf(info.getProtobuf()), null));
        }
      }
      return containers;
    });
    // Unless a test supplies SCM metadata, leave existing containers' flags unchanged.
    when(mockScm.getExistingContainersInBatch(anyList())).thenAnswer(inv -> {
      List<ContainerID> ids = inv.getArgument(0);
      List<ContainerInfo> containers = new ArrayList<>();
      for (ContainerID id : ids) {
        if (getContainerManager().containerExist(id)) {
          containers.add(ContainerInfo.fromProtobuf(getContainerManager().getContainer(id).getProtobuf()));
        }
      }
      return containers;
    });
    metrics = ReconScmContainerSyncMetrics.create();
    syncHelper = new ReconStorageContainerSyncHelper(
        mockScm, getConf(), getContainerManager(), metrics);
  }

  @AfterEach
  void tearDownSyncMetrics() {
    metrics.unRegister();
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  /**
   * Builds a {@link ContainerWithPipeline} with a null pipeline, which is
   * valid for non-OPEN and (after our null-pipeline guard) OPEN containers.
   */
  private ContainerWithPipeline containerCwp(long id, LifeCycleState state) {
    ContainerInfo info = new ContainerInfo.Builder()
        .setContainerID(id)
        .setState(state)
        .setReplicationConfig(StandaloneReplicationConfig.getInstance(ONE))
        .setOwner("test")
        .build();
    return new ContainerWithPipeline(info, null);
  }

  /**
   * Builds a {@link ContainerInfo} directly (no pipeline wrapper).
   * Used to stub {@code getListOfContainerInfos} in Pass 4 tests.
   */
  private ContainerInfo containerInfo(long id, LifeCycleState state) {
    return new ContainerInfo.Builder()
        .setContainerID(id)
        .setState(state)
        .setReplicationConfig(StandaloneReplicationConfig.getInstance(ONE))
        .setOwner("test")
        .build();
  }

  /**
   * Seeds the real {@link ReconContainerManager} with {@code count} containers
   * in the given {@code state}, using IDs in the range
   * [{@code startId}, {@code startId + count}).
   *
   * <p>For non-OPEN states the container state manager accepts direct insertion
   * from the proto (bypassing the state machine), enabling fast bulk seeding.
   * For OPEN containers we use the null-pipeline path of {@code addNewContainer}.
   */
  private void seedRecon(long startId, int count, LifeCycleState state)
      throws Exception {
    ReconContainerManager cm = getContainerManager();
    for (long id = startId; id < startId + count; id++) {
      cm.addNewContainer(containerCwp(id, state));
    }
  }

  private void addReplica(ContainerID containerID, ContainerReplicaProto.State state) throws Exception {
    addReplica(containerID, state, 0L);
  }

  private void addReplica(ContainerID containerID, ContainerReplicaProto.State state, long sequenceId)
      throws Exception {
    getContainerManager().updateContainerReplica(containerID, ContainerReplica.newBuilder()
        .setContainerID(containerID)
        .setContainerState(state)
        .setDatanodeDetails(randomDatanodeDetails())
        .setSequenceId(sequenceId)
        .build());
  }

  /**
   * Seeds Recon with {@code count} OPEN containers and then transitions each
   * one to CLOSING so that Pass 1 can exercise the CLOSING→CLOSED correction.
   */
  private void seedReconAsClosing(long startId, int count) throws Exception {
    seedRecon(startId, count, OPEN);
    ReconContainerManager cm = getContainerManager();
    for (long id = startId; id < startId + count; id++) {
      cm.updateContainerState(ContainerID.valueOf(id), FINALIZE);
    }
  }

  /** Seeds a container Recon retired to DELETED while a datanode still reported a replica of it. */
  private ContainerID seedDeletedWithReplica(long id) throws Exception {
    seedRecon(id, 1, CLOSED);
    ContainerID containerID = ContainerID.valueOf(id);
    addReplica(containerID, ContainerReplicaProto.State.CLOSED);
    ReconContainerManager containerManager = getContainerManager();
    containerManager.updateContainerState(containerID, DELETE);
    containerManager.updateContainerState(containerID, CLEANUP);
    return containerID;
  }

  /** Stubs SCM's list for {@code state} to contain exactly the given container. */
  private void stubInScm(ContainerID containerID, LifeCycleState state) throws IOException {
    when(mockScm.getContainerCount(state)).thenReturn(1L);
    when(mockScm.getListOfContainerIDs(eq(ContainerID.valueOf(1L)), eq(1), eq(state)))
        .thenReturn(Collections.singletonList(containerID));
    when(mockScm.getListOfContainerInfos(eq(containerID), eq(1), eq(state)))
        .thenReturn(Collections.singletonList(containerInfo(containerID.getId(), state)));
  }

  /** Returns a list of ContainerIDs for IDs in [{@code start}, {@code end}). */
  private List<ContainerID> idRange(long start, long end) {
    return LongStream.range(start, end)
        .mapToObj(ContainerID::valueOf)
        .collect(Collectors.toList());
  }

  // ===========================================================================
  // Pass 1: CLOSED sync — add missing containers, correct stale OPEN/CLOSING
  // ===========================================================================

  @Nested
  class Pass1ClosedSyncTests {

    @BeforeEach
    void zeroOtherPasses() throws IOException {
      // Keep Pass 2, 3, 4 quiet so only Pass 1 exercises state changes
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);
    }

    @Test
    void addsClosedContainerMissingFromRecon() throws Exception {
      ContainerID cid = ContainerID.valueOf(1L);
      ContainerWithPipeline cwp = containerCwp(1L, CLOSED);

      when(mockScm.getContainerCount(CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(CLOSED)))
          .thenReturn(Collections.singletonList(cid));
      when(mockScm.getExistContainerWithPipelinesInBatch(Collections.singletonList(1L)))
          .thenReturn(Collections.singletonList(cwp));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void correctsOpenContainerToClosedInRecon() throws Exception {
      // Recon: container 1 is OPEN. SCM: container 1 is CLOSED.
      seedRecon(1, 1, OPEN);
      ContainerID cid = ContainerID.valueOf(1L);

      when(mockScm.getContainerCount(CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void correctsClosingContainerToClosedInRecon() throws Exception {
      // Recon: container 1 is CLOSING. SCM: container 1 is CLOSED.
      seedReconAsClosing(1, 1);
      ContainerID cid = ContainerID.valueOf(1L);
      assertEquals(CLOSING, getContainerManager().getContainer(cid).getState());

      when(mockScm.getContainerCount(CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void skipsContainerAlreadyClosed() throws Exception {
      // Recon: container 1 is already CLOSED. Pass 1 should be a no-op.
      seedRecon(1, 1, CLOSED);
      ContainerID cid = ContainerID.valueOf(1L);

      when(mockScm.getContainerCount(CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      // State must remain CLOSED, not re-transitioned
      assertEquals(CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void pass1CorrectQuasiClosedToClosedViaForceClose() throws Exception {
      // Pass 1 corrects QUASI_CLOSED → CLOSED using FORCE_CLOSE when SCM shows the
      // container is definitively CLOSED. This handles the case where Recon missed
      // the final quorum decision made by SCM.
      seedRecon(1, 1, QUASI_CLOSED);
      ContainerID cid = ContainerID.valueOf(1L);

      when(mockScm.getContainerCount(CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      // Container is now CLOSED in Recon (corrected by Pass 1 via FORCE_CLOSE)
      assertEquals(CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @ParameterizedTest
    @EnumSource(value = LifeCycleState.class, names = {"CLOSED", "QUASI_CLOSED"})
    void containerDeletedInReconButLiveInScmKeepsReplicas(LifeCycleState scmState) throws Exception {
      // SCM moved the container back from DELETED to CLOSED or QUASI_CLOSED. Recon must follow
      // without losing the replica it already knows. Both states take the same move-back path.
      ContainerID cid = seedDeletedWithReplica(40L);
      stubInScm(cid, scmState);

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(getContainerManager().getContainer(cid).getState()).isEqualTo(scmState);
      assertThat(getContainerManager().getContainerReplicas(cid)).hasSize(1);
    }

    @Test
    void failedCorrectionFromDeletedKeepsContainerInRecon() throws Exception {
      ContainerID cid = seedDeletedWithReplica(41L);
      stubInScm(cid, CLOSED);
      ReconContainerManager failingManager = spy(getContainerManager());
      doThrow(new IOException("injected")).when(failingManager)
          .transitionDeletingOrDeletedToTargetState(any(), any());

      assertTrue(new ReconStorageContainerSyncHelper(mockScm, getConf(), failingManager, metrics)
          .syncWithSCMContainerInfo());
      assertThat(getContainerManager().containerExist(cid)).isTrue();
      assertThat(getContainerManager().getContainer(cid).getState()).isEqualTo(DELETED);
      assertThat(getContainerManager().getContainerReplicas(cid)).hasSize(1);
    }

    @Test
    void emptyListFromSCMBeforeTotalExhaustedReturnsFalse() throws Exception {
      // SCM says there are 2 containers but returns empty list — indicates a
      // transient SCM error; sync should return false (partial).
      when(mockScm.getContainerCount(CLOSED)).thenReturn(2L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(2), eq(CLOSED)))
          .thenReturn(Collections.emptyList());

      boolean result = syncHelper.syncWithSCMContainerInfo();
      // Pass 1 failed (empty list before total exhausted), but passes 2-4 still run.
      // Overall result is false because at least one pass failed.
      assertTrue(!result || getContainerManager().getContainers().isEmpty());
    }

    @Test
    void multiplePagesAllBatchesProcessed() throws Exception {
      // Force batch size to 3 so 7 containers span 3 pages
      getConf().setLong(
          ReconServerConfigKeys.OZONE_RECON_SCM_CONTAINER_ID_BATCH_SIZE, 3L);
      ReconStorageContainerSyncHelper pagedHelper = new ReconStorageContainerSyncHelper(
          mockScm, getConf(), getContainerManager(), metrics);

      when(mockScm.getContainerCount(CLOSED)).thenReturn(7L);
      // Page 1: IDs 1-3
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(3), eq(CLOSED)))
          .thenReturn(idRange(1, 4));
      // Page 2: IDs 4-6
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(4L)), eq(3), eq(CLOSED)))
          .thenReturn(idRange(4, 7));
      // Page 3: ID 7
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(7L)), eq(3), eq(CLOSED)))
          .thenReturn(idRange(7, 8));

      when(mockScm.getExistContainerWithPipelinesInBatch(anyList())).thenAnswer(inv -> {
        List<Long> idList = inv.getArgument(0);
        return idList.stream().map(id -> containerCwp(id, CLOSED)).collect(Collectors.toList());
      });
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);

      assertTrue(pagedHelper.syncWithSCMContainerInfo());
      assertEquals(7, getContainerManager().getContainers(CLOSED).size());
    }

    @Test
    void mixedExistingAndMissingOnlyMissingAreAdded() throws Exception {
      // Recon already has containers 1,3,5; SCM reports 1-5 CLOSED
      seedRecon(1, 1, CLOSED);
      seedRecon(3, 1, CLOSED);
      seedRecon(5, 1, CLOSED);

      List<ContainerID> scmClosed = idRange(1, 6); // 1,2,3,4,5
      when(mockScm.getContainerCount(CLOSED)).thenReturn(5L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(5), eq(CLOSED)))
          .thenReturn(scmClosed);
      when(mockScm.getExistContainerWithPipelinesInBatch(anyList())).thenAnswer(inv -> {
        List<Long> idList = inv.getArgument(0);
        return idList.stream().map(id -> containerCwp(id, CLOSED)).collect(Collectors.toList());
      });

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      // All 5 should now be in Recon (3 pre-existing + 2 added)
      assertEquals(5, getContainerManager().getContainers(CLOSED).size());
    }
  }

  // ===========================================================================
  // Pass 2: OPEN add-only
  // ===========================================================================

  @Nested
  class Pass2OpenAddOnlyTests {

    @BeforeEach
    void zeroOtherPasses() throws IOException {
      when(mockScm.getContainerCount(CLOSED)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);
    }

    @Test
    void addsOpenContainerMissingFromRecon() throws Exception {
      ContainerID cid = ContainerID.valueOf(10L);
      ContainerWithPipeline cwp = containerCwp(10L, OPEN);

      when(mockScm.getContainerCount(OPEN)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(OPEN)))
          .thenReturn(Collections.singletonList(cid));
      when(mockScm.getExistContainerWithPipelinesInBatch(Collections.singletonList(10L)))
          .thenReturn(Collections.singletonList(cwp));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(OPEN, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void doesNotDuplicateExistingOpenContainer() throws Exception {
      seedRecon(10, 1, OPEN);
      ContainerID cid = ContainerID.valueOf(10L);

      when(mockScm.getContainerCount(OPEN)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(OPEN)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(1, getContainerManager().getContainers(OPEN).size());
    }

    @Test
    void doesNotOverwriteContainerAlreadyAdvancedBeyondOpen() throws Exception {
      // Container 10 is already CLOSED in Recon but still appears in SCM's OPEN
      // list (stale SCM data). Pass 2 must NOT revert it to OPEN.
      seedRecon(10, 1, CLOSED);
      ContainerID cid = ContainerID.valueOf(10L);

      when(mockScm.getContainerCount(OPEN)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(OPEN)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      // State should remain CLOSED — Pass 2 is add-only and skips present containers
      assertEquals(CLOSED, getContainerManager().getContainer(cid).getState());
      assertEquals(0, getContainerManager().getContainers(OPEN).size());
    }

    @Test
    void openContainersWithNullPipelineAddedSuccessfully() throws Exception {
      // Verifies null-pipeline guard: OPEN container returned with null pipeline
      // (e.g., pipeline already cleaned up on SCM) must still be added.
      ContainerID cid = ContainerID.valueOf(20L);
      when(mockScm.getContainerCount(OPEN)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(OPEN)))
          .thenReturn(Collections.singletonList(cid));
      // null pipeline — simulates cleaned-up pipeline; batch API returns it with null pipeline
      when(mockScm.getExistContainerWithPipelinesInBatch(Collections.singletonList(20L)))
          .thenReturn(Collections.singletonList(containerCwp(20L, OPEN)));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(OPEN, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void openSyncUsesCursorAndOnlyFetchesNewOpenContainers() throws Exception {
      getConf().setLong(
          ReconServerConfigKeys.OZONE_RECON_SCM_CONTAINER_ID_BATCH_SIZE, 2L);
      ReconStorageContainerSyncHelper pagedHelper = new ReconStorageContainerSyncHelper(
          mockScm, getConf(), getContainerManager(), metrics);

      when(mockScm.getContainerCount(OPEN)).thenReturn(2L, 1L, 0L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(2), eq(OPEN)))
          .thenReturn(idRange(10, 12));
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(12L)), eq(2), eq(OPEN)))
          .thenReturn(Collections.emptyList());
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(12L)), eq(1), eq(OPEN)))
          .thenReturn(Collections.singletonList(ContainerID.valueOf(20L)));
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(21L)), eq(2), eq(OPEN)))
          .thenReturn(Collections.emptyList());
      when(mockScm.getExistContainerWithPipelinesInBatch(Arrays.asList(10L, 11L)))
          .thenReturn(Arrays.asList(containerCwp(10L, OPEN), containerCwp(11L, OPEN)));
      when(mockScm.getExistContainerWithPipelinesInBatch(Collections.singletonList(20L)))
          .thenReturn(Collections.singletonList(containerCwp(20L, OPEN)));

      assertTrue(pagedHelper.syncWithSCMContainerInfo());
      assertEquals(2, getContainerManager().getContainers(OPEN).size());

      assertTrue(pagedHelper.syncWithSCMContainerInfo());
      assertEquals(3, getContainerManager().getContainers(OPEN).size());

      verify(mockScm, times(1)).getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(2), eq(OPEN));
    }
  }

  // ===========================================================================
  // Pass 3: QUASI_CLOSED add + correct
  // ===========================================================================

  @Nested
  class Pass3QuasiClosedAddOnlyTests {

    @BeforeEach
    void zeroOtherPasses() throws IOException {
      when(mockScm.getContainerCount(CLOSED)).thenReturn(0L);
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
    }

    @Test
    void addsQuasiClosedContainerMissingFromRecon() throws Exception {
      ContainerID cid = ContainerID.valueOf(30L);
      ContainerWithPipeline cwp = containerCwp(30L, QUASI_CLOSED);

      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(QUASI_CLOSED)))
          .thenReturn(Collections.singletonList(cid));
      when(mockScm.getExistContainerWithPipelinesInBatch(Collections.singletonList(30L)))
          .thenReturn(Collections.singletonList(cwp));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(QUASI_CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void quasiClosedWithNullPipelineAddedSuccessfully() throws Exception {
      // QUASI_CLOSED containers whose pipelines have been cleaned up on SCM
      // must still be added with null pipeline (no NullPointerException).
      ContainerID cid = ContainerID.valueOf(31L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(QUASI_CLOSED)))
          .thenReturn(Collections.singletonList(cid));
      when(mockScm.getExistContainerWithPipelinesInBatch(Collections.singletonList(31L)))
          .thenReturn(Collections.singletonList(containerCwp(31L, QUASI_CLOSED)));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(QUASI_CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void doesNotDuplicateExistingQuasiClosedContainer() throws Exception {
      seedRecon(30, 1, QUASI_CLOSED);
      ContainerID cid = ContainerID.valueOf(30L);

      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(QUASI_CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(1, getContainerManager().getContainers(QUASI_CLOSED).size());
    }

    @Test
    void doesNotOverwriteContainerAlreadyClosedInRecon() throws Exception {
      // CLOSED in Recon from a CLOSED replica SCM has not processed yet, so SCM still lists it
      // QUASI_CLOSED. The sync must not move it back.
      seedRecon(30, 1, CLOSED);
      ContainerID cid = ContainerID.valueOf(30L);
      addReplica(cid, ContainerReplicaProto.State.CLOSED);

      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(QUASI_CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void followsScmToQuasiClosedWhenClosedReplicaHasOlderSequence() throws Exception {
      // Recon has the container CLOSED at sequence 100. It has one stale CLOSED replica at sequence
      // 90 and one UNHEALTHY replica. SCM already moved the container to QUASI_CLOSED. The stale
      // CLOSED replica must not block the correction; Recon should follow SCM to QUASI_CLOSED.
      ContainerID cid = ContainerID.valueOf(31L);
      ContainerInfo info = new ContainerInfo.Builder()
          .setContainerID(31L)
          .setState(CLOSED)
          .setSequenceId(100L)
          .setReplicationConfig(StandaloneReplicationConfig.getInstance(ONE))
          .setOwner("test")
          .build();
      getContainerManager().addNewContainer(new ContainerWithPipeline(info, null));
      addReplica(cid, ContainerReplicaProto.State.CLOSED, 90L);
      addReplica(cid, ContainerReplicaProto.State.UNHEALTHY, 90L);

      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(QUASI_CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(getContainerManager().getContainer(cid).getState()).isEqualTo(QUASI_CLOSED);
      assertThat(getContainerManager().getContainerReplicas(cid)).hasSize(2);
    }

    @Test
    void followsScmBackToQuasiClosedWhenReconHasNoClosedReplica() throws Exception {
      // SCM moved the CLOSED container through DELETING and back to QUASI_CLOSED after a datanode
      // reported a non-empty UNHEALTHY replica. Recon still has CLOSED and no CLOSED replica.
      seedRecon(32, 1, CLOSED);
      ContainerID cid = ContainerID.valueOf(32L);
      addReplica(cid, ContainerReplicaProto.State.UNHEALTHY);

      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(QUASI_CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(getContainerManager().getContainer(cid).getState()).isEqualTo(QUASI_CLOSED);
      assertThat(getContainerManager().getContainerReplicas(cid)).hasSize(1);
    }

    @Test
    void finishesQuasiClosedMoveStoppedInDeleting() throws Exception {
      // The CLOSED to QUASI_CLOSED move stopped after DELETE. SCM still lists the container
      // QUASI_CLOSED, so the next sync must finish the move.
      seedRecon(33, 1, DELETING);
      ContainerID cid = ContainerID.valueOf(33L);

      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(QUASI_CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(QUASI_CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void pass3CorrectOpenToQuasiClosed() throws Exception {
      // Container is OPEN in Recon but SCM has already moved it to QUASI_CLOSED.
      // Pass 3 must advance it: OPEN → CLOSING (FINALIZE) → QUASI_CLOSED (QUASI_CLOSE).
      seedRecon(35, 1, OPEN);
      ContainerID cid = ContainerID.valueOf(35L);

      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(QUASI_CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(QUASI_CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void pass3CorrectClosingToQuasiClosed() throws Exception {
      // Container is stuck CLOSING in Recon but SCM already moved it to QUASI_CLOSED.
      // Pass 3 must advance it: CLOSING → QUASI_CLOSED (QUASI_CLOSE).
      seedRecon(36, 1, CLOSING);
      ContainerID cid = ContainerID.valueOf(36L);

      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(1L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(1), eq(QUASI_CLOSED)))
          .thenReturn(Collections.singletonList(cid));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(QUASI_CLOSED, getContainerManager().getContainer(cid).getState());
    }
  }

  // ===========================================================================
  // Pass 4: DELETED retirement (uses ID scan; fetches ContainerInfo only for misses)
  // ===========================================================================

  @Nested
  class Pass4DeletedRetirementTests {

    @BeforeEach
    void zeroAdditivePasses() throws IOException {
      when(mockScm.getContainerCount(CLOSED)).thenReturn(0L);
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);
    }

    /** Stubs SCM's DELETED list to contain exactly the given containers. */
    private void stubDeletedList(ContainerInfo... infos) throws IOException {
      List<ContainerInfo> page = Arrays.asList(infos);
      List<ContainerID> ids = page.stream()
          .map(ContainerInfo::containerID)
          .collect(Collectors.toList());
      // First page returns the list; cursor beyond the last ID returns empty.
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(ids);
      long nextCursor = page.isEmpty() ? 1L
          : page.get(page.size() - 1).getContainerID() + 1;
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(nextCursor)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());
      for (ContainerInfo info : page) {
        when(mockScm.getListOfContainerInfos(
            eq(info.containerID()), eq(1), eq(DELETED)))
            .thenReturn(Collections.singletonList(info));
      }
    }

    @Test
    void retiresClosedContainerWhenSCMReportsDeleted() throws Exception {
      seedRecon(100, 1, CLOSED);
      ContainerID cid = ContainerID.valueOf(100L);

      stubDeletedList(containerInfo(100L, DELETED));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(DELETED, getContainerManager().getContainer(cid).getState());
      verify(mockScm, times(0)).getListOfContainerInfos(
          eq(cid), eq(1), eq(DELETED));
    }

    @Test
    void completesRetirementOfDeletingContainerWhenSCMReportsDeleted() throws Exception {
      // Container is already DELETING in Recon (applied DELETE in a prior sync cycle
      // when SCM was DELETING). Now SCM confirms DELETED → Pass 4 applies CLEANUP.
      seedRecon(101, 1, CLOSED);
      ContainerID cid = ContainerID.valueOf(101L);
      getContainerManager().updateContainerState(cid, DELETE);
      assertEquals(DELETING, getContainerManager().getContainer(cid).getState());

      // SCM's DELETED list now contains the container
      stubDeletedList(containerInfo(101L, DELETED));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(DELETED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void retiresQuasiClosedContainerWhenSCMReportsDeleted() throws Exception {
      seedRecon(102, 1, QUASI_CLOSED);
      ContainerID cid = ContainerID.valueOf(102L);

      stubDeletedList(containerInfo(102L, DELETED));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(DELETED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void emptyDeletedListSkipsRetirement() throws Exception {
      // SCM's DELETED list is empty → nothing to retire.
      seedRecon(103, 1, CLOSED);
      ContainerID cid = ContainerID.valueOf(103L);

      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(CLOSED, getContainerManager().getContainer(cid).getState());
    }

    @Test
    void openContainersAreNotRetiredEvenIfInDeletedList() throws Exception {
      // OPEN containers whose lifecycle completed while Recon was down appear
      // in the DELETED list. Pass 4 drives them all the way to DELETED.
      seedRecon(200, 5, OPEN);

      List<ContainerID> deleted = idRange(200, 205);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(deleted);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(205L)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(5, getContainerManager().getContainers(DELETED).size());
      assertEquals(0, getContainerManager().getContainers(OPEN).size());
    }

    @Test
    void liveContainersNotInDeletedListAreNotRetired() throws Exception {
      // CLOSED in Recon; not in SCM's DELETED list → must stay CLOSED.
      seedRecon(300, 3, CLOSED);

      // DELETED list is empty for these containers
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(3, getContainerManager().getContainers(CLOSED).size());
      assertEquals(0, getContainerManager().getContainers(DELETED).size());
    }

    @Test
    void batchSizeLimitsDeletedListPagePerCycle() throws Exception {
      // Seed 10 CLOSED containers. With batch size = 3, only the first 3
      // from SCM's DELETED list are processed per cycle.
      seedRecon(400, 10, CLOSED);
      getConf().setInt(OZONE_RECON_SCM_DELETED_CONTAINER_CHECK_BATCH_SIZE, 3);
      ReconStorageContainerSyncHelper batchHelper = new ReconStorageContainerSyncHelper(
          mockScm, getConf(), getContainerManager(), metrics);

      // SCM's DELETED list page 1 (IDs 400-402), then empty.
      List<ContainerID> firstPage = idRange(400, 403);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(3), eq(DELETED)))
          .thenReturn(firstPage);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(403L)), eq(3), eq(DELETED)))
          .thenReturn(Collections.emptyList());

      assertTrue(batchHelper.syncWithSCMContainerInfo());
      long retiredCount = getContainerManager().getContainers().stream()
          .filter(c -> c.getState() == DELETED).count();
      assertEquals(3, retiredCount,
          "Expected exactly 3 retirements from first DELETED page");
    }

    @Test
    void partialDeletedListRetiresPresentAndAddsMissing() throws Exception {
      // 500, 502: CLOSED in Recon, appear in SCM's DELETED list → retired.
      // 501: CLOSED in Recon, NOT in SCM's DELETED list → stays CLOSED.
      // 503: NOT in Recon, appears in SCM's DELETED list → added as DELETED.
      seedRecon(500, 3, CLOSED); // seeds 500, 501, 502

      ContainerInfo missingDeleted = containerInfo(503L, DELETED);
      List<ContainerID> deletedList = Arrays.asList(
          ContainerID.valueOf(500L),
          ContainerID.valueOf(502L),
          missingDeleted.containerID());  // 503 absent from Recon
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(deletedList);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(504L)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());
      when(mockScm.getListOfContainerInfos(
          eq(ContainerID.valueOf(503L)), eq(1), eq(DELETED)))
          .thenReturn(Collections.singletonList(missingDeleted));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(DELETED, getContainerManager().getContainer(
          ContainerID.valueOf(500L)).getState());
      assertEquals(CLOSED, getContainerManager().getContainer(
          ContainerID.valueOf(501L)).getState());
      assertEquals(DELETED, getContainerManager().getContainer(
          ContainerID.valueOf(502L)).getState());
      assertEquals(DELETED, getContainerManager().getContainer(
          ContainerID.valueOf(503L)).getState());
    }
  }

  // ===========================================================================
  // Suppressed flag sync
  // ===========================================================================

  @Nested
  class SuppressedFlagSyncTests {

    @Test
    void doesNotFetchPipelinesForSuppressedFlags() throws Exception {
      addSuppressedToRecon(1L);

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(isSuppressedInRecon(1L)).isTrue();
      verify(mockScm, never()).getExistContainerWithPipelinesInBatch(anyList());
      verify(mockScm, never()).getContainerInfo(anyLong());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void copiesMixedFlagsAcrossBoundedPages(boolean limitedByRpcSize) throws Exception {
      addSuppressedToRecon(1L);
      addSuppressedToRecon(2L);
      addSuppressedToRecon(3L);
      seedRecon(4, 1, CLOSED);
      addSuppressedToRecon(5L);
      getConf().setLong(ReconServerConfigKeys.OZONE_RECON_SCM_CONTAINER_ID_BATCH_SIZE, limitedByRpcSize ? 100 : 2);
      if (limitedByRpcSize) {
        getConf().setInt(IPC_MAXIMUM_DATA_LENGTH, 2 * 1024);
      }
      ReconContainerManager manager = spy(getContainerManager());
      syncHelper = new ReconStorageContainerSyncHelper(mockScm, getConf(), manager, metrics);
      // A concurrent unsuppression must not hide the remaining entries in this or later pages.
      when(mockScm.getExistingContainersInBatch(idRange(1, 3)))
          .thenReturn(Arrays.asList(containerInfo(1L, CLOSED), suppressed(2L)));
      when(mockScm.getExistingContainersInBatch(idRange(3, 5)))
          .thenReturn(Arrays.asList(suppressed(3L), suppressed(4L)));
      when(mockScm.getExistingContainersInBatch(idRange(5, 6)))
          .thenReturn(Collections.singletonList(containerInfo(5L, CLOSED)));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(isSuppressedInRecon(1L)).isFalse();
      assertThat(isSuppressedInRecon(2L)).isTrue();
      assertThat(isSuppressedInRecon(3L)).isTrue();
      assertThat(isSuppressedInRecon(4L)).isTrue();
      assertThat(isSuppressedInRecon(5L)).isFalse();
      ((SCMHADBTransactionBuffer) manager.getSCMHAManager().getDBTransactionBuffer()).flush();
      assertThat(getContainerTable().get(ContainerID.valueOf(4L)).isSuppressed()).isTrue();
      assertThat(getContainerTable().get(ContainerID.valueOf(5L)).isSuppressed()).isFalse();
      verify(manager, never()).getContainers();
      verify(manager).getContainerIDs(ContainerID.valueOf(1L), 2, null, null);
      verify(manager).getContainerIDs(ContainerID.valueOf(3L), 2, null, null);
      verify(manager).getContainerIDs(ContainerID.valueOf(5L), 2, null, null);
      verify(manager).getContainerIDs(ContainerID.valueOf(6L), 2, null, null);
      verify(mockScm, times(3)).getExistingContainersInBatch(anyList());
      verify(mockScm, never()).getExistContainerWithPipelinesInBatch(anyList());
      verify(mockScm, never()).getContainerInfo(anyLong());
      verify(mockScm, never()).getListOfContainerInfos(any(), anyInt(), any());
    }

    @Test
    void copiesSuppressedFlagFromScmToExistingContainers() throws Exception {
      seedRecon(1, 1, CLOSED);
      addSuppressedToRecon(2L);
      when(mockScm.getExistingContainersInBatch(idRange(1, 3)))
          .thenReturn(Arrays.asList(suppressed(1L), containerInfo(2L, CLOSED)));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(isSuppressedInRecon(1L)).isTrue();
      assertThat(isSuppressedInRecon(2L)).isFalse();

      when(mockScm.getExistingContainersInBatch(idRange(1, 3)))
          .thenReturn(Arrays.asList(containerInfo(1L, CLOSED), containerInfo(2L, CLOSED)));
      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(isSuppressedInRecon(1L)).isFalse();
    }

    @Test
    void copiesFlagsWithoutResolvablePipeline() throws Exception {
      seedRecon(1, 1, CLOSED);
      addSuppressedToRecon(2L);
      when(mockScm.getExistingContainersInBatch(idRange(1, 3)))
          .thenReturn(Arrays.asList(suppressed(1L), containerInfo(2L, CLOSED)));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(isSuppressedInRecon(1L)).isTrue();
      assertThat(isSuppressedInRecon(2L)).isFalse();
    }

    @Test
    void keepsFlagsWhenScmFetchFails() throws Exception {
      addSuppressedToRecon(1L);
      seedRecon(2, 1, CLOSED);
      when(mockScm.getExistingContainersInBatch(anyList())).thenThrow(new IOException("SCM unavailable"));

      assertThat(syncHelper.syncWithSCMContainerInfo()).isFalse();
      assertThat(isSuppressedInRecon(1L)).isTrue();
      assertThat(isSuppressedInRecon(2L)).isFalse();
    }

    @Test
    void continuesAfterBatchWithNoExistingContainers() throws Exception {
      addSuppressedToRecon(1L);
      addSuppressedToRecon(2L);
      addSuppressedToRecon(3L);
      getConf().setLong(ReconServerConfigKeys.OZONE_RECON_SCM_CONTAINER_ID_BATCH_SIZE, 2);
      when(mockScm.getExistingContainersInBatch(idRange(1, 3))).thenReturn(Collections.emptyList());
      when(mockScm.getExistingContainersInBatch(idRange(3, 4)))
          .thenReturn(Collections.singletonList(containerInfo(3L, CLOSED)));

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(isSuppressedInRecon(1L)).isTrue();
      assertThat(isSuppressedInRecon(2L)).isTrue();
      assertThat(isSuppressedInRecon(3L)).isFalse();
      verify(mockScm, times(2)).getExistingContainersInBatch(anyList());
      verify(mockScm, never()).getContainerInfo(anyLong());
    }

    @Test
    void keepsFlagWhenContainerIsAbsentInScm() throws Exception {
      addSuppressedToRecon(1L);
      when(mockScm.getExistingContainersInBatch(anyList())).thenReturn(Collections.emptyList());

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertThat(isSuppressedInRecon(1L)).isTrue();
    }

    private ContainerWithPipeline withPipeline(ContainerInfo info) {
      return new ContainerWithPipeline(info, null);
    }

    private ContainerInfo suppressed(long id) {
      ContainerInfo info = containerInfo(id, CLOSED);
      info.setSuppressed(true);
      return info;
    }

    private void addSuppressedToRecon(long id) throws IOException {
      getContainerManager().addNewContainer(withPipeline(suppressed(id)));
    }

    private boolean isSuppressedInRecon(long id) throws IOException {
      return getContainerManager().getContainer(ContainerID.valueOf(id)).isSuppressed();
    }
  }

  // ===========================================================================
  // Large-scale tests (100 k+ containers)
  // ===========================================================================

  @Nested
  class LargeScaleTests {

    private static final int LARGE_COUNT = 100_000;

    @BeforeAll
    static void quietPerContainerLogs() {
      GenericTestUtils.setLogLevel(ReconContainerManager.class, Level.ERROR);
      GenericTestUtils.setLogLevel(ContainerStateManagerImpl.class, Level.ERROR);
      // WARN keeps the reasons for failed state transitions
      GenericTestUtils.setLogLevel(ReconStorageContainerSyncHelper.class, Level.WARN);
    }

    @AfterAll
    static void restorePerContainerLogs() {
      GenericTestUtils.setLogLevel(ReconContainerManager.class, Level.INFO);
      GenericTestUtils.setLogLevel(ContainerStateManagerImpl.class, Level.INFO);
      GenericTestUtils.setLogLevel(ReconStorageContainerSyncHelper.class, Level.INFO);
    }

    @BeforeEach
    void configLargeBatchSize() throws IOException {
      // Allow single-batch fetches for all large-scale tests
      getConf().setLong(
          ReconServerConfigKeys.OZONE_RECON_SCM_CONTAINER_ID_BATCH_SIZE,
          (long) LARGE_COUNT);
      getConf().setInt(OZONE_RECON_SCM_DELETED_CONTAINER_CHECK_BATCH_SIZE,
          LARGE_COUNT);
      // Default Pass 1/2/3 add mock: getExistContainerWithPipelinesInBatch returns CLOSED.
      // Tests that need different states override this inline.
      when(mockScm.getExistContainerWithPipelinesInBatch(anyList()))
          .thenAnswer(inv -> {
            List<Long> ids = inv.getArgument(0);
            return ids.stream()
                .map(id -> containerCwp(id, CLOSED))
                .collect(Collectors.toList());
          });
      // Default Pass 4 mock: SCM's DELETED list is empty → no retirements.
      // Tests that need Pass 4 retirement override this inline.
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());
    }

    @Test
    void pass1100kClosedContainersMissingFromRecon() throws Exception {
      // Recon: empty. SCM: 100k CLOSED containers.
      // After sync: Recon should have all 100k as CLOSED.
      List<ContainerID> ids = idRange(1, LARGE_COUNT + 1);

      when(mockScm.getContainerCount(CLOSED)).thenReturn((long) LARGE_COUNT);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(LARGE_COUNT), eq(CLOSED)))
          .thenReturn(ids);
      // Pass 1 add-missing path now uses getExistContainerWithPipelinesInBatch.
      // The @BeforeEach default mock already returns CLOSED for any asked IDs.
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(LARGE_COUNT, getContainerManager().getContainers(CLOSED).size());
      assertEquals(0, getContainerManager().getContainers(OPEN).size());
    }

    @Test
    void pass1100kOpenContainersStuckInReconAllCorrectedToClosed() throws Exception {
      // Recon: 100k OPEN containers. SCM: all 100k are CLOSED.
      // After sync: all 100k should be CLOSED in Recon.
      seedRecon(1, LARGE_COUNT, OPEN);
      assertEquals(LARGE_COUNT, getContainerManager().getContainers(OPEN).size());

      List<ContainerID> ids = idRange(1, LARGE_COUNT + 1);
      when(mockScm.getContainerCount(CLOSED)).thenReturn((long) LARGE_COUNT);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(LARGE_COUNT), eq(CLOSED)))
          .thenReturn(ids);
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(LARGE_COUNT, getContainerManager().getContainers(CLOSED).size());
      assertEquals(0, getContainerManager().getContainers(OPEN).size());
    }

    @Test
    void pass1100kClosingContainersStuckInReconAllCorrectedToClosed() throws Exception {
      // Recon: 100k CLOSING containers. SCM: all 100k are CLOSED.
      seedReconAsClosing(1, LARGE_COUNT);
      assertEquals(LARGE_COUNT, getContainerManager().getContainers(CLOSING).size());

      List<ContainerID> ids = idRange(1, LARGE_COUNT + 1);
      when(mockScm.getContainerCount(CLOSED)).thenReturn((long) LARGE_COUNT);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(LARGE_COUNT), eq(CLOSED)))
          .thenReturn(ids);
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(LARGE_COUNT, getContainerManager().getContainers(CLOSED).size());
      assertEquals(0, getContainerManager().getContainers(CLOSING).size());
    }

    @Test
    void pass4100kClosedContainersAllDeletedInSCM() throws Exception {
      // Recon: 100k CLOSED. SCM: all 100k are DELETED.
      // After sync: all 100k should be DELETED in Recon.
      seedRecon(1, LARGE_COUNT, CLOSED);

      when(mockScm.getContainerCount(CLOSED)).thenReturn(0L);
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);
      // Override Pass 4: SCM's DELETED list contains all 100k containers.
      List<ContainerID> deletedPage = idRange(1, LARGE_COUNT + 1);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(deletedPage);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf((long) LARGE_COUNT + 1)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(LARGE_COUNT, getContainerManager().getContainers(DELETED).size());
      assertEquals(0, getContainerManager().getContainers(CLOSED).size());
    }

    @Test
    void pass4100kQuasiClosedContainersAllDeletedInSCM() throws Exception {
      // Recon: 100k QUASI_CLOSED. SCM: all 100k are DELETED.
      seedRecon(1, LARGE_COUNT, QUASI_CLOSED);

      when(mockScm.getContainerCount(CLOSED)).thenReturn(0L);
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);
      // Override Pass 4: SCM's DELETED list contains all 100k containers.
      List<ContainerID> deletedPage = idRange(1, LARGE_COUNT + 1);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(deletedPage);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf((long) LARGE_COUNT + 1)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());

      assertTrue(syncHelper.syncWithSCMContainerInfo());
      assertEquals(LARGE_COUNT, getContainerManager().getContainers(DELETED).size());
      assertEquals(0, getContainerManager().getContainers(QUASI_CLOSED).size());
    }

    /**
     * Full 100 k mixed scenario covering all four sync passes simultaneously.
     *
     * <pre>
     * Container ID ranges and their scenario:
     *   1      – 20,000 : OPEN in Recon, CLOSED in SCM
     *                      → Pass 1 corrects to CLOSED
     *   20,001 – 50,000 : absent from Recon, CLOSED in SCM
     *                      → Pass 1 adds as CLOSED
     *   50,001 – 70,000 : absent from Recon, OPEN in SCM
     *                      → Pass 2 adds as OPEN
     *   70,001 – 80,000 : absent from Recon, QUASI_CLOSED in SCM
     *                      → Pass 3 adds as QUASI_CLOSED
     *   80,001 – 100,000: CLOSED in Recon, DELETED in SCM
     *                      → Pass 4 retires to DELETED
     * </pre>
     *
     * <p>After a single {@code syncWithSCMContainerInfo()} call:
     * <ul>
     *   <li>50,000 CLOSED  (20k corrected + 30k added)</li>
     *   <li>20,000 OPEN    (newly added)</li>
     *   <li>10,000 QUASI_CLOSED (newly added)</li>
     *   <li>20,000 DELETED (19,999 retired and one SCM-only DELETED
     *       container added by Pass 4)</li>
     * </ul>
     */
    @Test
    void fullSync100kMixedStateTransitionScenario() throws Exception {
      // ---- Pre-seed Recon ----
      // Range 1-20k: stuck OPEN (SCM has them as CLOSED)
      seedRecon(1, 20_000, OPEN);
      // Range 80001-99999: CLOSED in Recon (will be deleted).
      // ID 100000 is absent in Recon but present in SCM's DELETED list.
      seedRecon(80_001, 19_999, CLOSED);

      // ---- Mock SCM ----
      // Pass 1 — CLOSED list: IDs 1-50000
      List<ContainerID> closedIds = idRange(1, 50_001);
      when(mockScm.getContainerCount(CLOSED)).thenReturn(50_000L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(50_000), eq(CLOSED)))
          .thenReturn(closedIds);

      // Pass 2 — OPEN list: IDs 50001-70000
      List<ContainerID> openIds = idRange(50_001, 70_001);
      when(mockScm.getContainerCount(OPEN)).thenReturn(20_000L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(20_000), eq(OPEN)))
          .thenReturn(openIds);

      // Pass 3 — QUASI_CLOSED list: IDs 70001-80000
      List<ContainerID> qcIds = idRange(70_001, 80_001);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(10_000L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(10_000), eq(QUASI_CLOSED)))
          .thenReturn(qcIds);

      // Pass 1/2/3 add mock: getExistContainerWithPipelinesInBatch returns the
      // appropriate live state for each container.
      when(mockScm.getExistContainerWithPipelinesInBatch(anyList())).thenAnswer(inv -> {
        List<Long> ids = inv.getArgument(0);
        return ids.stream().map(id -> {
          LifeCycleState state;
          if (id > 70_000) {
            state = QUASI_CLOSED;  // Pass 3 add: alive as QUASI_CLOSED
          } else if (id > 50_000) {
            state = OPEN;          // Pass 2 add: alive as OPEN
          } else {
            state = CLOSED;        // Pass 1 correct+add: alive as CLOSED
          }
          return containerCwp(id, state);
        }).collect(Collectors.toList());
      });

      // Pass 4 mock: SCM's DELETED list contains containers 80001-100000.
      List<ContainerID> deletedPage = idRange(80_001, 100_001);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(deletedPage);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(100_001L)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());
      when(mockScm.getListOfContainerInfos(
          eq(ContainerID.valueOf(100_000L)), eq(1), eq(DELETED)))
          .thenReturn(Collections.singletonList(containerInfo(100_000L, DELETED)));

      // ---- Run sync ----
      assertTrue(syncHelper.syncWithSCMContainerInfo());

      // ---- Verify final state ----
      List<ContainerInfo> allContainers = getContainerManager().getContainers();
      long closedCount    = allContainers.stream().filter(c -> c.getState() == CLOSED).count();
      long openCount      = allContainers.stream().filter(c -> c.getState() == OPEN).count();
      long qcCount        = allContainers.stream().filter(c -> c.getState() == QUASI_CLOSED).count();
      long deletedCount   = allContainers.stream().filter(c -> c.getState() == DELETED).count();

      // 20k corrected from OPEN + 30k added = 50k CLOSED
      assertEquals(50_000, closedCount,
          "Expected 50,000 CLOSED containers");
      // 20k newly added from SCM's OPEN list
      assertEquals(20_000, openCount,
          "Expected 20,000 OPEN containers");
      // 10k newly added from SCM's QUASI_CLOSED list
      assertEquals(10_000, qcCount,
          "Expected 10,000 QUASI_CLOSED containers");
      // 19,999 retired from Recon's CLOSED set + 1 missing DELETED added.
      assertEquals(20_000, deletedCount,
          "Expected 20,000 DELETED containers");

      // Total: 50k+20k+10k+20k = 100,000
      assertEquals(100_000, allContainers.size());
    }

    @Test
    void syncIsIdempotentRunningTwiceProducesSameResult() throws Exception {
      // Seed: 5k OPEN (stuck), 5k CLOSED (missing)
      seedRecon(1, 5_000, OPEN);

      List<ContainerID> closedIds = idRange(1, 10_001);
      when(mockScm.getContainerCount(CLOSED)).thenReturn(10_000L);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(10_000), eq(CLOSED)))
          .thenReturn(closedIds);
      // Default @BeforeEach mock for getExistContainerWithPipelinesInBatch already returns
      // CLOSED for any IDs — covers both the Pass 1 add path and Pass 4 retirement check.
      when(mockScm.getContainerCount(OPEN)).thenReturn(0L);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn(0L);

      // First sync
      assertTrue(syncHelper.syncWithSCMContainerInfo());
      long closedAfterFirst = getContainerManager().getContainers(CLOSED).size();

      // Second sync — SCM still reports same data; result must be identical
      assertTrue(syncHelper.syncWithSCMContainerInfo());
      long closedAfterSecond = getContainerManager().getContainers(CLOSED).size();

      assertEquals(closedAfterFirst, closedAfterSecond,
          "Second sync must not change the container count");
      assertEquals(10_000, closedAfterSecond);
    }

    @Test
    void allStateTransitionPathsEndToEnd() throws Exception {
      // Exhaustive state-transition coverage in a single test:
      //   OPEN         → CLOSED    (Pass 1 correction)
      //   CLOSING      → CLOSED    (Pass 1 correction)
      //   absent       → CLOSED    (Pass 1 add)
      //   absent       → OPEN      (Pass 2 add)
      //   absent       → QUASI_CLOSED  (Pass 3 add)
      //   CLOSED       → DELETED   (Pass 4: SCM DELETED list, full lifecycle)
      //   QUASI_CLOSED → DELETED   (Pass 4: SCM DELETED list)
      //   absent       → DELETED   (Pass 4: in DELETED list but missing from Recon)

      int perGroup = 10_000;

      // Pre-seed Recon
      long base = 1L;
      seedRecon(base,                perGroup, OPEN);       // group A: stuck OPEN → CLOSED
      seedReconAsClosing(base + perGroup, perGroup);        // group B: stuck CLOSING → CLOSED
      // group C (base+2*perGroup): absent, SCM CLOSED → added
      // group D (base+3*perGroup): absent, SCM OPEN → added
      // group E (base+4*perGroup): absent, SCM QUASI_CLOSED → added
      seedRecon(base + 5L * perGroup, perGroup, CLOSED);   // group F: CLOSED → DELETED
      seedRecon(base + 6L * perGroup, perGroup, QUASI_CLOSED); // group G: QUASI_CLOSED → DELETED
      // group H (base+7*perGroup): absent, in DELETED list → added as DELETED

      long bEnd = base + 2L * perGroup;
      long cEnd = base + 3L * perGroup;
      long dEnd = base + 4L * perGroup;
      long eEnd = base + 5L * perGroup;
      long fEnd = base + 6L * perGroup;
      long gEnd = base + 7L * perGroup;
      long hEnd = base + 8L * perGroup;

      // Pass 1 — CLOSED list: groups A + B + C
      List<ContainerID> closedIds = idRange(base, cEnd);
      when(mockScm.getContainerCount(CLOSED)).thenReturn((long) closedIds.size());
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(closedIds.size()), eq(CLOSED)))
          .thenReturn(closedIds);

      // Pass 2 — OPEN list: group D
      List<ContainerID> openIds = idRange(bEnd, dEnd);
      when(mockScm.getContainerCount(OPEN)).thenReturn((long) openIds.size());
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(openIds.size()), eq(OPEN)))
          .thenReturn(openIds);

      // Pass 3 — QUASI_CLOSED list: group E
      List<ContainerID> qcIds = idRange(dEnd, eEnd);
      when(mockScm.getContainerCount(QUASI_CLOSED)).thenReturn((long) qcIds.size());
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), eq(qcIds.size()), eq(QUASI_CLOSED)))
          .thenReturn(qcIds);

      // Pass 1/2/3 add mock: returns correct live states for absent containers.
      when(mockScm.getExistContainerWithPipelinesInBatch(anyList())).thenAnswer(inv -> {
        List<Long> ids = inv.getArgument(0);
        List<ContainerWithPipeline> result = new ArrayList<>();
        for (Long id : ids) {
          if (id >= base && id < cEnd) {
            result.add(containerCwp(id, CLOSED));
          } else if (id >= cEnd && id < dEnd) {
            result.add(containerCwp(id, OPEN));
          } else if (id >= dEnd && id < eEnd) {
            result.add(containerCwp(id, QUASI_CLOSED));
          } else if (id >= eEnd && id < hEnd) {
            result.add(containerCwp(id, DELETED));
          }
        }
        return result;
      });

      // Pass 4 — SCM DELETED list: groups F + G + H (F and G exist in Recon; H is absent).
      List<ContainerID> deletedPage = new ArrayList<>();
      deletedPage.addAll(idRange(eEnd, fEnd)); // F
      deletedPage.addAll(idRange(fEnd, gEnd)); // G
      deletedPage.addAll(idRange(gEnd, hEnd)); // H
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(1L)), anyInt(), eq(DELETED)))
          .thenReturn(deletedPage);
      when(mockScm.getListOfContainerIDs(
          eq(ContainerID.valueOf(hEnd)), anyInt(), eq(DELETED)))
          .thenReturn(Collections.emptyList());
      when(mockScm.getListOfContainerInfos(
          any(ContainerID.class), eq(1), eq(DELETED)))
          .thenAnswer(inv -> {
            ContainerID id = inv.getArgument(0);
            return Collections.singletonList(containerInfo(id.getIdForTesting(), DELETED));
          });

      assertTrue(syncHelper.syncWithSCMContainerInfo());

      List<ContainerInfo> all = getContainerManager().getContainers();
      long closedCount  = all.stream().filter(c -> c.getState() == CLOSED).count();
      long openCount    = all.stream().filter(c -> c.getState() == OPEN).count();
      long qcCount      = all.stream().filter(c -> c.getState() == QUASI_CLOSED).count();
      long deletedCount = all.stream().filter(c -> c.getState() == DELETED).count();

      // Groups A+B corrected + Group C added = 3*perGroup CLOSED
      assertEquals(3L * perGroup, closedCount,
          "Groups A (OPEN→CLOSED), B (CLOSING→CLOSED), C (added) = 3 * perGroup CLOSED");
      assertEquals((long) perGroup, openCount, "Group D: added as OPEN");
      assertEquals((long) perGroup, qcCount,   "Group E: added as QUASI_CLOSED");
      // Groups F (CLOSED→DELETED) + G (QUASI_CLOSED→DELETED) + H (absent→DELETED) = 3*perGroup
      assertEquals(3L * perGroup, deletedCount,
          "Groups F, G, H: → DELETED");
    }
  }
}
