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

package org.apache.hadoop.hdds.scm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.hdds.ExitManager;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.protocol.proto.SCMRatisProtocol.RequestType;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DeletedBlocksTransaction;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.ha.SCMHAManagerImpl;
import org.apache.hadoop.hdds.scm.ha.SCMRatisRequest;
import org.apache.hadoop.hdds.scm.ha.SCMStateMachine;
import org.apache.hadoop.hdds.scm.metadata.SCMDBDefinition;
import org.apache.hadoop.hdds.scm.metadata.SCMMetadataStore;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.hdds.utils.HAUtils;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.hdds.utils.db.DBCheckpoint;
import org.apache.hadoop.hdds.utils.db.RocksDBCheckpoint;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.MiniOzoneHAClusterImpl;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ozone.test.tag.Flaky;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.LogProtoUtils;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.util.LifeCycle;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.event.Level;

/**
 * Tests the Ratis snapshot feature in SCM.
 */
@Flaky("HDDS-5631")
public class TestSCMInstallSnapshotWithHA {

  private static final String OM_SERVICE_ID = "om-service-test1";
  private static final String SCM_SERVICE_ID = "scm-service-test1";
  private static final int NUM_OF_OMS = 1;
  private static final int NUM_OF_SCMS = 3;

  private MiniOzoneHAClusterImpl cluster = null;
  private OzoneConfiguration conf;

  private static final long SNAPSHOT_THRESHOLD = 5;
  private static final int LOG_PURGE_GAP = 5;

  @BeforeEach
  public void init() throws Exception {
    conf = new OzoneConfiguration();

    conf.setBoolean(ScmConfigKeys.OZONE_SCM_HA_RAFT_LOG_PURGE_ENABLED, true);
    conf.setInt(ScmConfigKeys.OZONE_SCM_HA_RAFT_LOG_PURGE_GAP, LOG_PURGE_GAP);
    conf.setLong(ScmConfigKeys.OZONE_SCM_HA_RATIS_SNAPSHOT_THRESHOLD,
            SNAPSHOT_THRESHOLD);

    cluster = MiniOzoneCluster.newHABuilder(conf)
        .setOMServiceId(OM_SERVICE_ID)
        .setSCMServiceId(SCM_SERVICE_ID)
        .setNumOfOzoneManagers(NUM_OF_OMS)
        .setNumOfStorageContainerManagers(NUM_OF_SCMS)
        .setNumOfActiveSCMs(2)
        .build();
    cluster.waitForClusterToBeReady();
  }

  @AfterEach
  public void shutdown() {
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  @Test
  public void testInstallSnapshot() throws Exception {
    // Get the leader SCM
    StorageContainerManager leaderSCM = getLeader(cluster);
    assertNotNull(leaderSCM);
    // Find the inactive SCM
    String followerId = getInactiveSCM(cluster).getSCMNodeId();

    StorageContainerManager followerSCM = cluster.getSCM(followerId);
    // Do some transactions so that the log index increases
    List<ContainerInfo> containers = writeToIncreaseLogIndex(leaderSCM, 200);

    // Start the inactive SCM. Install Snapshot will happen as part
    // of setConfiguration() call to ratis leader and the follower will catch
    // up
    cluster.startInactiveSCM(followerId);

    // The recently started  should be lagging behind the leader .
    SCMStateMachine followerSM =
        followerSCM.getScmHAManager().getRatisServer().getSCMStateMachine();
    
    // Wait & retry for follower to update transactions to leader
    // snapshot index.
    // Timeout error if follower does not load update within 3s
    GenericTestUtils.waitFor(() -> {
      return followerSM.getLastAppliedTermIndex().getIndex() >= 200;
    }, 100, 3000);
    long followerLastAppliedIndex =
        followerSM.getLastAppliedTermIndex().getIndex();
    assertThat(followerLastAppliedIndex).isGreaterThanOrEqualTo(200);
    assertFalse(followerSM.getLifeCycleState().isPausingOrPaused());

    // Verify that the follower 's DB contains the transactions which were
    // made while it was inactive.
    SCMMetadataStore followerMetaStore = followerSCM.getScmMetadataStore();
    for (ContainerInfo containerInfo : containers) {
      assertNotNull(followerMetaStore.getContainerTable()
          .get(containerInfo.containerID()));
    }
  }

  @Test
  public void testInstallOldCheckpointFailure() throws Exception {
    // Get the leader SCM
    StorageContainerManager leaderSCM = getLeader(cluster);
    // Use the follower that has been active since the cluster started instead of starting the inactive SCM.
    // A freshly started SCM is missing log entries that the leader has already purged, so
    // Ratis makes it download and install a snapshot from the leader in the background. That installation closes and
    // replaces the follower's DB and resets its applied TermIndex while this test is using them, which causes a
    // race condition (see HDDS-5631). The active follower has received every log entry through normal replication, so
    // no such background installation happens, and therefore no specific race with the startup-triggered
    // snapshot installation.
    StorageContainerManager followerSCM = getActiveFollower(cluster, leaderSCM);
    followerSCM.exitSafeMode();
    DBCheckpoint leaderDbCheckpoint = leaderSCM.getScmMetadataStore().getStore()
        .getCheckpoint(false);

    // installCheckpoint compares the follower's applied TermIndex with the TermIndex stored in the checkpoint,
    // so read that exact value instead of the leader's applied TermIndex, which can briefly lag behind it.
    final TermIndex checkpointTermIndex = HAUtils.getTrxnInfoFromCheckpoint(
        conf, leaderDbCheckpoint.getCheckpointLocation(), SCMDBDefinition.get()).getTermIndex();

    SCMStateMachine followerSM =
        followerSCM.getScmHAManager().getRatisServer().getSCMStateMachine();
    // The stale-checkpoint check requires the follower's TermIndex to be later than the checkpoint's.
    // Create new entries on the leader, then wait for Ratis to replicate and apply them on the follower.
    writeToIncreaseLogIndex(leaderSCM, checkpointTermIndex.getIndex());
    GenericTestUtils.waitFor(
        () -> followerSM.getLastAppliedTermIndex().compareTo(checkpointTermIndex) > 0, 100, 10000);

    GenericTestUtils.setLogLevel(SCMHAManagerImpl.class, Level.INFO);
    LogCapturer logCapture = LogCapturer.captureLogs(SCMHAManagerImpl.class);

    // Install the old checkpoint on the follower . This should fail as the
    // follower is already ahead of that transactionLogIndex and the
    // state should be reloaded.
    TermIndex followerTermIndex = followerSM.getLastAppliedTermIndex();
    SCMHAManagerImpl scmhaManager =
        (SCMHAManagerImpl) (followerSCM.getScmHAManager());

    TermIndex newTermIndex = null;
    try {
      newTermIndex = scmhaManager.installCheckpoint(leaderDbCheckpoint);
    } catch (IOException ioe) {
      // throw IOException as expected
    }

    String errorMsg = "Reloading old state of SCM";
    assertThat(logCapture.getOutput()).contains(errorMsg);
    assertNull(newTermIndex, " installed checkpoint even though checkpoint " +
        "logIndex is less than it's lastAppliedIndex");
    // Ratis may still apply newer replicated entries on the follower, so only check that the rejected installation did
    // not move its applied TermIndex backward.
    assertThat(followerSM.getLastAppliedTermIndex()).isGreaterThanOrEqualTo(followerTermIndex);
    assertFalse(followerSM.getLifeCycleState().isPausingOrPaused());
  }

  @Test
  public void testInstallCorruptedCheckpointFailure() throws Exception {
    StorageContainerManager leaderSCM = getLeader(cluster);
    // Find the inactive SCM
    String followerId = getInactiveSCM(cluster).getSCMNodeId();
    StorageContainerManager followerSCM = cluster.getSCM(followerId);
    // Do some transactions so that the log index increases
    writeToIncreaseLogIndex(leaderSCM, 100);
    File oldDBLocation =
        followerSCM.getScmMetadataStore().getStore().getDbLocation();

    SCMStateMachine followerSM =
        followerSCM.getScmHAManager().getRatisServer().getSCMStateMachine();
    TermIndex termIndex = followerSM.getLastAppliedTermIndex();
    DBCheckpoint leaderDbCheckpoint = leaderSCM.getScmMetadataStore().getStore()
        .getCheckpoint(false);
    Path leaderCheckpointLocation = leaderDbCheckpoint.getCheckpointLocation();
    final TransactionInfo leaderCheckpointTrxnInfo = HAUtils.getTrxnInfoFromCheckpoint(
        conf, leaderCheckpointLocation, SCMDBDefinition.get());

    assertNotNull(leaderCheckpointLocation);
    // Take a backup of the current DB
    String dbBackupName =
        "SCM_CHECKPOINT_BACKUP" + termIndex.getIndex() + "_" + System
            .currentTimeMillis();
    File dbDir = oldDBLocation.getParentFile();
    File checkpointBackup = new File(dbDir, dbBackupName);

    // Take a backup of the leader checkpoint
    FileUtils.copyDirectory(leaderCheckpointLocation.toFile(),
        checkpointBackup, false);
    // Corrupt the leader checkpoint and install that on the follower. The
    // operation should fail and  should shutdown.
    boolean delete = true;
    File[] files = leaderCheckpointLocation.toFile().listFiles();
    assertNotNull(files);
    for (File file : files) {
      if (file.getName().contains(".sst")) {
        if (delete) {
          FileUtils.deleteQuietly(file);
          delete = false;
        } else {
          delete = true;
        }
      }
    }

    SCMHAManagerImpl scmhaManager =
        (SCMHAManagerImpl) (followerSCM.getScmHAManager());
    GenericTestUtils.setLogLevel(SCMHAManagerImpl.class, Level.ERROR);
    LogCapturer logCapture = LogCapturer.captureLogs(SCMHAManagerImpl.class);
    scmhaManager.setExitManagerForTesting(new DummyExitManager());

    followerSM.pause();
    scmhaManager.installCheckpoint(leaderCheckpointLocation,
        leaderCheckpointTrxnInfo);

    assertThat(logCapture.getOutput())
        .contains("Failed to reload SCM state and instantiate services.");
    final LifeCycle.State s = followerSM.getLifeCycleState();
    assertTrue(s == LifeCycle.State.NEW || s.isPausingOrPaused(), "Unexpected lifeCycle state: " + s);

    // Verify correct reloading
    followerSM.setInstallingSnapshotData(
        new RocksDBCheckpoint(checkpointBackup.toPath()), null);
    followerSM.reinitialize();
    assertEquals(followerSM.getLastAppliedTermIndex(),
        leaderCheckpointTrxnInfo.getTermIndex());
  }

  @Test
  public void testInstallCheckpointAfterDeleteTransactionRemoval() throws Exception {
    final StorageContainerManager leaderSCM = getLeader(cluster);
    assertNotNull(leaderSCM);
    // Keep this SCM inactive so neither Ratis auto-snapshots nor the transaction buffer monitor can flush the removal.
    final StorageContainerManager followerSCM = getInactiveSCM(cluster);
    final SCMStateMachine followerSM = followerSCM.getScmHAManager().getRatisServer().getSCMStateMachine();
    final long removalIndex = followerSM.getLastAppliedTermIndex().getIndex() + 1;
    writeToIncreaseLogIndex(leaderSCM, removalIndex);
    leaderSCM.getScmHAManager().asSCMHADBTransactionBuffer().flush();
    final DBCheckpoint leaderDbCheckpoint = leaderSCM.getScmMetadataStore().getStore().getCheckpoint(true);
    final TermIndex checkpointTermIndex = HAUtils.getTrxnInfoFromCheckpoint(
        conf, leaderDbCheckpoint.getCheckpointLocation(), SCMDBDefinition.get()).getTermIndex();

    final long txId = 1L;
    final Table<Long, DeletedBlocksTransaction> deletedTable =
        followerSCM.getScmMetadataStore().getDeletedBlocksTXTable();
    deletedTable.put(txId, DeletedBlocksTransaction.newBuilder().setTxID(txId).setContainerID(1).addLocalID(1).build());

    // Apply the removal directly through the follower's state machine, without starting Ratis.
    final SCMRatisRequest removal = SCMRatisRequest.of(RequestType.BLOCK, "removeTransactionsFromDB",
        new Class<?>[] {ArrayList.class}, new ArrayList<>(Collections.singletonList(txId)));
    final StateMachineLogEntryProto entry = StateMachineLogEntryProto.newBuilder()
        .setLogData(removal.encode().getContent())
        .build();
    followerSM.applyTransaction(TransactionContext.newBuilder()
        .setStateMachine(followerSM)
        .setServerRole(RaftPeerRole.FOLLOWER)
        .setLogEntry(LogProtoUtils.toLogEntryProto(entry, checkpointTermIndex.getTerm(), removalIndex))
        .build()).get();

    final SCMHAManagerImpl scmhaManager = (SCMHAManagerImpl) followerSCM.getScmHAManager();
    scmhaManager.setExitManagerForTesting(new DummyExitManager());
    final LogCapturer logCapture = LogCapturer.captureLogs(SCMHAManagerImpl.class);
    followerSM.pause();
    followerSM.setInstallingSnapshotData(leaderDbCheckpoint, null);

    // The row is still on disk, but the deleted-block iterator already hides it.
    assertNotNull(deletedTable.get(txId), "the removal must not be flushed before installation");
    assertEquals(0, followerSCM.getScmBlockManager().getDeletedBlockLog().getNumOfValidTransactions(),
        "the pending removal must hide the transaction");

    followerSM.reinitialize();
    assertThat(logCapture.getOutput()).doesNotContain("Failed to reload SCM state");
    assertEquals(checkpointTermIndex, followerSM.getLastAppliedTermIndex());
    assertThat(followerSCM.getScmMetadataStore().getDeletedBlocksTXTable().isEmpty()).isTrue();
  }

  private List<ContainerInfo> writeToIncreaseLogIndex(
      StorageContainerManager scm, long targetLogIndex)
      throws IOException, InterruptedException, TimeoutException {
    List<ContainerInfo> containers = new ArrayList<>();
    SCMStateMachine stateMachine =
        scm.getScmHAManager().getRatisServer().getSCMStateMachine();
    long logIndex = scm.getScmHAManager().getRatisServer().getSCMStateMachine()
        .getLastAppliedTermIndex().getIndex();
    while (logIndex <= targetLogIndex) {
      containers.add(scm.getContainerManager()
          .allocateContainer(
              RatisReplicationConfig.getInstance(ReplicationFactor.THREE),
              TestSCMInstallSnapshotWithHA.class.getName()));
      Thread.sleep(100);
      logIndex = stateMachine.getLastAppliedTermIndex().getIndex();
    }
    return containers;
  }

  private static class DummyExitManager extends ExitManager {
    @Override
    public void exitSystem(int status, String message, Throwable throwable,
        Logger log) {
      log.error("System Exit: " + message, throwable);
    }
  }

  static StorageContainerManager getLeader(MiniOzoneHAClusterImpl impl) {
    for (StorageContainerManager scm : impl.getStorageContainerManagers()) {
      if (scm.checkLeader()) {
        return scm;
      }
    }
    return null;
  }

  private static StorageContainerManager getInactiveSCM(
      MiniOzoneHAClusterImpl cluster) {
    Iterator<StorageContainerManager> inactiveScms = cluster.getInactiveSCM();
    return inactiveScms.hasNext() ? inactiveScms.next() : null;
  }

  private static StorageContainerManager getActiveFollower(
      MiniOzoneHAClusterImpl cluster, StorageContainerManager leader) {
    return cluster.getStorageContainerManagers().stream()
        .filter(scm -> scm != leader && cluster.isSCMActive(scm.getSCMNodeId()))
        .findFirst().get();
  }
}

