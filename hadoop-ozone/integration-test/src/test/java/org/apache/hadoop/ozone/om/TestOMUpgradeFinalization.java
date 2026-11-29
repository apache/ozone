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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.ozone.OzoneConsts.APPARENT_VERSION_KEY;
import static org.apache.hadoop.ozone.OzoneConsts.FINALIZATION_IN_PROGRESS_KEY;
import static org.apache.hadoop.ozone.om.TestOzoneManagerHAWithStoppedNodes.createKey;
import static org.apache.hadoop.ozone.om.upgrade.OMLayoutFeature.INITIAL_VERSION;
import static org.apache.ozone.test.GenericTestUtils.waitFor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.DataTestUtil;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.MiniOzoneHAClusterImpl;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.conf.OMClientConfig;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OpenKeySession;
import org.apache.hadoop.ozone.om.helpers.ServiceInfo;
import org.apache.hadoop.ozone.om.protocol.OzoneManagerProtocol;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerDoubleBuffer;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer;
import org.apache.hadoop.ozone.upgrade.RatisBasedVersionManager;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tests for OM upgrade finalization.
 */
class TestOMUpgradeFinalization {

  private static final Logger LOG = LoggerFactory.getLogger(TestOMUpgradeFinalization.class);

  // Force Ratis to take a snapshot and purge logs after only a few
  // transactions, so a lagging OM has to install a snapshot on startup.
  private static final long SNAPSHOT_THRESHOLD = 5;
  private static final int LOG_PURGE_GAP = 5;

  @Test
  void testOverwriteReplayAcrossFinalization() throws Exception {
    testOverwriteReplay(false, null);
  }

  @Test
  void testOverwriteReplayAfterSnapshotWithNewOM(@TempDir Path tempDir) throws Exception {
    testOverwriteReplay(true, tempDir);
  }

  private void testOverwriteReplay(boolean newProcess, Path tempDir) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt(OMStorage.TESTING_INIT_APPARENT_VERSION_KEY,
        OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO.serialize());
    conf.set(OMConfigKeys.OZONE_OM_UPGRADE_FINALIZATION_CHECK_INTERVAL, "10ms");
    conf.setLong(OMConfigKeys.OZONE_OM_RATIS_SNAPSHOT_AUTO_TRIGGER_THRESHOLD_KEY, 100000);
    MiniOzoneHAClusterImpl.Builder builder = MiniOzoneCluster.newHABuilder(conf);
    builder.setOMServiceId(UUID.randomUUID().toString()).setNumOfOzoneManagers(3)
        .setNumOfActiveOMs(3).setNumDatanodes(1);
    try (MiniOzoneHAClusterImpl cluster = builder.build()) {
      cluster.waitForClusterToBeReady();
      OzoneManager leader = cluster.getOMLeader();
      OzoneManager follower = cluster.getOzoneManagersList().stream().filter(om -> om != leader).findFirst().get();
      try (OzoneClient client = cluster.newClient()) {
        ObjectStore store = client.getObjectStore();
        String volumeName = "vol-" + UUID.randomUUID();
        String bucketName = "bucket";
        store.createVolume(volumeName);
        store.getVolume(volumeName).createBucket(bucketName,
            BucketArgs.newBuilder().setBucketLayout(BucketLayout.OBJECT_STORE).build());
        OmKeyArgs key = new OmKeyArgs.Builder().setVolumeName(volumeName).setBucketName(bucketName)
            .setKeyName("key").setDataSize(0).setAcls(Collections.emptyList())
            .setReplicationConfig(RatisReplicationConfig.getInstance(ONE)).build();
        key.setLocationInfoList(Collections.emptyList());
        OzoneManagerProtocol omClient = store.getClientProxy().getOzoneManagerClient();
        OpenKeySession initial = omClient.openKey(key);
        long originalTime = initial.getKeyInfo().getCreationTime();
        omClient.commitKey(key, initial.getId());
        String dbKey = follower.getMetadataManager().getOzoneKey(volumeName, bucketName, "key");
        waitFor(() -> hasKey(follower.getMetadataManager().getKeyTable(BucketLayout.OBJECT_STORE), dbKey, true),
            100, 30000);
        waitFor(() -> System.currentTimeMillis() > originalTime, 10, 5000);
        long snapshotIndex;
        if (newProcess) {
          follower.awaitDoubleBufferFlush();
          snapshotIndex = follower.getOmRatisServer().getOmStateMachine().takeSnapshot();
          assertTrue(snapshotIndex > 0);
        } else {
          snapshotIndex = -1;
        }
        OzoneManagerDoubleBuffer buffer = follower.getOmRatisServer().getOmStateMachine().getOzoneManagerDoubleBuffer();
        buffer.pause();
        try {
          OpenKeySession overwrite = omClient.openKey(key);
          String dbOpenKey = follower.getMetadataManager().getOpenKey(volumeName, bucketName, "key", overwrite.getId());
          waitFor(() -> hasKey(follower.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE),
              dbOpenKey, false), 100, 30000);
          assertEquals(originalTime, follower.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE)
              .get(dbOpenKey).getCreationTime());
          if (newProcess) {
            assertTrue(follower.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE)
                .get(dbOpenKey).getUpdateID() > snapshotIndex);
          }
          assertNull(follower.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE).getSkipCache(dbOpenKey));

          omClient.finalizeUpgrade();
          OMUpgradeTestUtils.waitForFinalization(omClient);
          waitFor(() -> follower.getVersionManager().isAllowed(OzoneManagerVersion.OVERWRITE_OPEN_KEY_TIME),
              100, 30000);
          assertNull(follower.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE).getSkipCache(dbOpenKey));
          cluster.shutdownOzoneManager(follower);
          if (newProcess) {
            follower.join();
            Path configFile = tempDir.resolve("om-config.xml");
            try (OutputStream out = Files.newOutputStream(configFile)) {
              follower.getConfiguration().writeXml(out);
            }
            Path outputFile = tempDir.resolve("om-process.log");
            Process process = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-cp",
                System.getProperty("java.class.path"), ReplayOMProcess.class.getName(), configFile.toString(),
                dbOpenKey, Long.toString(snapshotIndex), Long.toString(originalTime))
                .redirectErrorStream(true).redirectOutput(outputFile.toFile()).start();
            try {
              assertTrue(process.waitFor(90, TimeUnit.SECONDS), "OM process timed out");
              assertEquals(0, process.exitValue(), () -> {
                try {
                  return Files.readString(outputFile);
                } catch (IOException e) {
                  return e.toString();
                }
              });
            } finally {
              process.destroyForcibly();
            }
          } else {
            cluster.restartOzoneManager(follower, true);
            waitFor(() -> hasKey(follower.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE),
                dbOpenKey, false), 100, 30000);
            assertEquals(originalTime, follower.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE)
                .get(dbOpenKey).getCreationTime());
          }
          assertEquals(originalTime, leader.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE)
              .get(dbOpenKey).getCreationTime());
        } finally {
          buffer.unpause();
        }
      }
    }
  }

  public static final class ReplayOMProcess {
    public static void main(String[] args) throws Exception {
      OzoneConfiguration conf = new OzoneConfiguration();
      conf.addResource(new org.apache.hadoop.fs.Path(args[0]));
      String dbOpenKey = args[1];
      long snapshotIndex = Long.parseLong(args[2]);
      long originalTime = Long.parseLong(args[3]);
      OzoneManager restarted = OzoneManager.createOm(conf);
      try {
        assertEquals(snapshotIndex, restarted.getTransactionInfo().getTransactionIndex());
        assertNull(restarted.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE).getSkipCache(dbOpenKey));
        restarted.start();
        waitFor(restarted::isRunning, 100, 30000);
        waitFor(() -> hasKey(restarted.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE),
            dbOpenKey, false), 100, 30000);
        assertEquals(originalTime, restarted.getMetadataManager().getOpenKeyTable(BucketLayout.OBJECT_STORE)
            .get(dbOpenKey).getCreationTime());
      } finally {
        restarted.stop();
        restarted.join();
      }
    }
  }

  private static boolean hasKey(Table<String, OmKeyInfo> table, String key, boolean skipCache) {
    try {
      return (skipCache ? table.getSkipCache(key) : table.get(key)) != null;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Test
  void testOverwriteOpenKeyTimeAcrossFinalization() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt(OMStorage.TESTING_INIT_APPARENT_VERSION_KEY,
        OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO.serialize());
    conf.set(OMConfigKeys.OZONE_OM_UPGRADE_FINALIZATION_CHECK_INTERVAL, "10ms");

    try (MiniOzoneCluster cluster = MiniOzoneCluster.newBuilder(conf).setNumDatanodes(1).build()) {
      cluster.waitForClusterToBeReady();
      OzoneManager om = cluster.getOzoneManager();
      try (OzoneClient client = cluster.newClient()) {
        ObjectStore store = client.getObjectStore();
        String volumeName = "vol-" + UUID.randomUUID();
        store.createVolume(volumeName);
        OzoneVolume volume = store.getVolume(volumeName);
        OzoneManagerProtocol omClient = store.getClientProxy().getOzoneManagerClient();
        List<OmKeyArgs> keys = new ArrayList<>();
        List<OpenKeySession> openedBeforeFinalization = new ArrayList<>();
        List<Long> originalTimes = new ArrayList<>();

        assertFalse(om.getVersionManager().isAllowed(OzoneManagerVersion.OVERWRITE_OPEN_KEY_TIME));
        for (BucketLayout layout : new BucketLayout[]{BucketLayout.OBJECT_STORE, BucketLayout.FILE_SYSTEM_OPTIMIZED}) {
          String bucketName = "bucket-" + layout.name().toLowerCase().replace('_', '-');
          volume.createBucket(bucketName, BucketArgs.newBuilder().setBucketLayout(layout).build());
          OmKeyArgs key = new OmKeyArgs.Builder().setVolumeName(volumeName).setBucketName(bucketName)
              .setKeyName("key").setDataSize(0).setAcls(Collections.emptyList())
              .setReplicationConfig(RatisReplicationConfig.getInstance(ONE)).build();
          key.setLocationInfoList(Collections.emptyList());
          OpenKeySession initial = omClient.openKey(key);
          long originalTime = initial.getKeyInfo().getCreationTime();
          omClient.commitKey(key, initial.getId());
          OpenKeySession overwrite = omClient.openKey(key);
          assertEquals(originalTime, overwrite.getKeyInfo().getCreationTime());
          keys.add(key);
          originalTimes.add(originalTime);
          openedBeforeFinalization.add(overwrite);
        }

        omClient.finalizeUpgrade();
        OMUpgradeTestUtils.waitForFinalization(omClient);
        assertTrue(om.getVersionManager().isAllowed(OzoneManagerVersion.OVERWRITE_OPEN_KEY_TIME));
        for (int i = 0; i < keys.size(); i++) {
          OmKeyArgs key = keys.get(i);
          omClient.commitKey(key, openedBeforeFinalization.get(i).getId());
          assertEquals(originalTimes.get(i).longValue(), om.lookupKey(key).getCreationTime());
          OpenKeySession overwrite = omClient.openKey(key);
          assertTrue(overwrite.getKeyInfo().getCreationTime() > originalTimes.get(i));
          omClient.commitKey(key, overwrite.getId());
          assertEquals(originalTimes.get(i).longValue(), om.lookupKey(key).getCreationTime());
        }
      }
    }
  }

  /**
   * A lagging OM that has to install a Ratis snapshot should finalize
   * from that snapshot.
   * When finalization runs on the active OMs while one OM is down, the down OM
   * cannot replay the finalization from the (purged) logs, so it must pick up
   * the finalized version from the checkpoint it downloads from the leader.
   */
  @Test
  void testFinalizationFromSnapshot() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OMConfigKeys.OZONE_OM_UPGRADE_FINALIZATION_CHECK_INTERVAL, "10ms");
    // Force frequent snapshots and log purge so the inactive OM must install a
    // snapshot from the leader (rather than replay logs) when it starts.
    conf.setInt(OMConfigKeys.OZONE_OM_RATIS_LOG_PURGE_GAP, LOG_PURGE_GAP);
    conf.setStorageSize(OMConfigKeys.OZONE_OM_RATIS_SEGMENT_SIZE_KEY, 16, StorageUnit.KB);
    conf.setStorageSize(OMConfigKeys.OZONE_OM_RATIS_SEGMENT_PREALLOCATED_SIZE_KEY, 16, StorageUnit.KB);
    conf.setLong(OMConfigKeys.OZONE_OM_RATIS_SNAPSHOT_AUTO_TRIGGER_THRESHOLD_KEY, SNAPSHOT_THRESHOLD);

    // Use a short client RPC timeout so the first request fails over quickly to
    // a responsive OM instead of blocking on the 15-minute default if it lands on the inactive one.
    OMClientConfig clientConfig = conf.getObject(OMClientConfig.class);
    clientConfig.setRpcTimeOut(TimeUnit.SECONDS.toMillis(5));
    conf.setFromObject(clientConfig);

    LogCapturer versionManagerLogCapture = LogCapturer.captureLogs(RatisBasedVersionManager.class);
    LogCapturer omLogCapture = LogCapturer.captureLogs(OzoneManager.class);

    try (MiniOzoneHAClusterImpl cluster = newCluster(conf)) {
      LOG.info("Waiting for cluster to be ready");
      cluster.waitForClusterToBeReady();
      OzoneManager followerOM = cluster.getInactiveOM().next();
      LOG.info("Cluster ready with inactive OM: {}", followerOM);

      try (OzoneClient client = cluster.newClient()) {
        LOG.info("Client created");
        ObjectStore objectStore = client.getObjectStore();
        LOG.info("Object store created");

        // The active OMs start un-finalized: the apparent version is the initial
        // version and no version has been written to the DB yet.
        for (OzoneManager om : cluster.getOzoneManagersList()) {
          if (cluster.isOMActive(om.getOMNodeId())) {
            assertEquals(INITIAL_VERSION, om.getVersionManager().getApparentVersion());
            assertNull(om.getMetadataManager().getMetaTable().get(APPARENT_VERSION_KEY));
          }
        }

        // Finalize the running (active) OMs.
        LOG.info("Finalizing OMs");
        OzoneManagerProtocol omClient = objectStore.getClientProxy().getOzoneManagerClient();
        omClient.forceFinalizeUpgrade();
        OMUpgradeTestUtils.waitForFinalization(omClient);
        LOG.info("Finalized active OMs");

        // Write enough keys to advance the log index well past the purge gap so
        // the leader's logs covering finalization are purged. This forces the
        // follower to install a snapshot instead of replaying the logs.
        OzoneManager leaderOM = cluster.getOMLeader();
        assertNotNull(leaderOM);
        OzoneManagerRatisServer leaderRatisServer = leaderOM.getOmRatisServer();
        OzoneBucket bucket = DataTestUtil.createVolumeAndBucket(cluster.newClient());
        long targetLogIndex = leaderRatisServer.getLastAppliedTermIndex().getIndex() + 100;
        LOG.info("Writing keys to advance log index");
        writeKeysToIncreaseLogIndex(leaderRatisServer, targetLogIndex, bucket);

        // Start the inactive OM. It downloads the leader's checkpoint (which
        // already contains the finalized apparent version) and finalizes from it.
        LOG.info("Starting inactive OM");
        cluster.startInactiveOM(followerOM.getOMNodeId());

        // Wait for the follower to finish installing the snapshot and catch up
        // to the leader before reading its DB and shutting down, so shutdown
        // does not race with the tail of the snapshot install.
        LOG.info("Inactive OM started, waiting to catch up with leader");
        leaderOM = cluster.getOMLeader();
        assertNotNull(leaderOM);
        long leaderIndex = leaderOM.getOmRatisServer().getLastAppliedTermIndex().getIndex();
        waitFor(() -> {
          boolean running = followerOM.isRunning();
          // Make sure the snapshot install finishes completely so it does not block cluster shutdown on test cleanup.
          boolean snapshotFinished = omLogCapture.getOutput().contains("Install Checkpoint is finished");
          long followerIndex = followerOM.getOmRatisServer().getLastAppliedTermIndex().getIndex();
          LOG.info("Waiting for follower to catch up with leader. Running? {} Snapshot finished? {}" +
                  " Follower index = {} leader index = {}",
              running, snapshotFinished, followerIndex, leaderIndex);
          return running && snapshotFinished && followerIndex >= leaderIndex;
        }, 1000, 60000);
        LOG.info("Inactive OM has caught up with leader, checking finalization state");
        omLogCapture.stopCapturing();

        // The follower finalizes to the software version, picked up from the installed snapshot.
        assertEquals(OzoneManagerVersion.SOFTWARE_VERSION, followerOM.getVersionManager().getApparentVersion());

        String dbVersion = followerOM.getMetadataManager().getMetaTable().get(APPARENT_VERSION_KEY);
        assertNotNull(dbVersion);
        assertEquals(OzoneManagerVersion.SOFTWARE_VERSION.serialize(), Integer.parseInt(dbVersion));

        // Confirm finalization happened via snapshot install, not log replay.
        assertThat(versionManagerLogCapture.getOutput()).contains(
            "Version file has lower apparent version (INITIAL_VERSION (0)) than DB");
        versionManagerLogCapture.stopCapturing();
      }
    }
  }

  /**
   * OM's reported finalization status should move UNFINALIZED -> IN_PROGRESS (once the in-progress
   * marker is present) -> FINALIZED.
   */
  @Test
  void testOmFinalizationStatusTransitions() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OMConfigKeys.OZONE_OM_UPGRADE_FINALIZATION_CHECK_INTERVAL, "10ms");
    conf.setInt(OMStorage.TESTING_INIT_APPARENT_VERSION_KEY, INITIAL_VERSION.serialize());

    try (MiniOzoneCluster cluster = MiniOzoneCluster.newBuilder(conf)
        .setNumDatanodes(1)
        .build()) {
      cluster.waitForClusterToBeReady();
      OzoneManager om = cluster.getOzoneManager();

      try (OzoneClient client = cluster.newClient()) {
        OzoneManagerProtocol omClient = client.getObjectStore().getClientProxy().getOzoneManagerClient();

        // Before finalization: no in-progress marker, OM reports UNFINALIZED.
        assertNull(om.getMetadataManager().getMetaTable().get(FINALIZATION_IN_PROGRESS_KEY));
        assertEquals(HddsProtos.FinalizationStatus.UNFINALIZED,
            omClient.queryUpgradeStatus().getOmFinalizationStatus());

        // With the in-progress marker present but the OM not yet finalized, OM reports IN_PROGRESS.
        om.getMetadataManager().getMetaTable().put(FINALIZATION_IN_PROGRESS_KEY, "ignored");
        assertEquals(HddsProtos.FinalizationStatus.IN_PROGRESS,
            omClient.queryUpgradeStatus().getOmFinalizationStatus());
        om.getMetadataManager().getMetaTable().delete(FINALIZATION_IN_PROGRESS_KEY);

        // After finalization completes, OM reports FINALIZED.
        omClient.finalizeUpgrade();
        OMUpgradeTestUtils.waitForFinalization(omClient);
        assertEquals(HddsProtos.FinalizationStatus.FINALIZED,
            omClient.queryUpgradeStatus().getOmFinalizationStatus());
      }
    }
  }

  /**
   * The OM version advertised in its {@link ServiceInfo} should track
   * {@code getVersionForClient()} across finalization: the last pre-ZDU client
   * version before ZDU is finalized, and the software version after.
   *
   * On an HA cluster every OM should report the same client-facing version, both
   * for itself and for its peers, in every OM's {@code getServiceList()}.
   */
  @Test
  void testServiceInfoOmVersionTracksClientVersion() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OMConfigKeys.OZONE_OM_UPGRADE_FINALIZATION_CHECK_INTERVAL, "10ms");
    conf.setInt(OMStorage.TESTING_INIT_APPARENT_VERSION_KEY, INITIAL_VERSION.serialize());

    MiniOzoneHAClusterImpl.Builder builder = MiniOzoneCluster.newHABuilder(conf);
    builder.setOMServiceId(UUID.randomUUID().toString())
        .setNumOfOzoneManagers(3)
        .setNumOfActiveOMs(3)
        .withoutDatanodes();
    try (MiniOzoneHAClusterImpl cluster = builder.build()) {
      cluster.waitForClusterToBeReady();

      try (OzoneClient client = cluster.newClient()) {
        OzoneManagerProtocol omClient = client.getObjectStore().getClientProxy().getOzoneManagerClient();

        // Every OM is pre-finalized for ZDU. The version returned to clients should reflect the last software
        // version before ZDU to remain compatible with the old version framework.
        assertAllOmServiceInfoVersions(cluster, OzoneManagerVersion.CONDITIONAL_DELETE);

        omClient.finalizeUpgrade();
        OMUpgradeTestUtils.waitForFinalization(omClient);
        for (OzoneManager om : cluster.getOzoneManagersList()) {
          waitFor(() -> !om.getVersionManager().needsFinalization(), 100, 30000);
        }

        // After finalization: every OM advertises the software version for all three OMs.
        assertAllOmServiceInfoVersions(cluster, OzoneManagerVersion.SOFTWARE_VERSION);
      }
    }
  }

  /**
   * Assert that, from every OM's {@code getServiceList()}, all three OM entries report {@code expected}.
   */
  private static void assertAllOmServiceInfoVersions(MiniOzoneHAClusterImpl cluster, OzoneManagerVersion expected)
      throws IOException {
    for (OzoneManager om : cluster.getOzoneManagersList()) {
      assertEquals(expected, om.getVersionManager().getVersionForClient());

      List<OzoneManagerVersion> omVersions = om.getServiceList().stream()
          .filter(info -> info.getNodeType() == HddsProtos.NodeType.OM)
          .map(info -> OzoneManagerVersion.deserialize(info.getProtobuf().getOMVersion()))
          .collect(Collectors.toList());
      assertEquals(3, omVersions.size());
      for (OzoneManagerVersion version : omVersions) {
        assertEquals(expected, version);
      }
    }
  }

  private static MiniOzoneHAClusterImpl newCluster(OzoneConfiguration conf)
      throws IOException {
    conf.setInt(OMStorage.TESTING_INIT_APPARENT_VERSION_KEY, INITIAL_VERSION.serialize());
    MiniOzoneHAClusterImpl.Builder builder = MiniOzoneCluster.newHABuilder(conf);
    builder.setOMServiceId(UUID.randomUUID().toString())
        .setNumOfOzoneManagers(3)
        .setNumOfActiveOMs(2)
        .setNumDatanodes(1);
    return builder.build();
  }

  private static void writeKeysToIncreaseLogIndex(OzoneManagerRatisServer omRatisServer,
                                                  long targetLogIndex, OzoneBucket bucket) throws IOException {
    long logIndex = omRatisServer.getLastAppliedTermIndex().getIndex();
    while (logIndex < targetLogIndex) {
      createKey(bucket);
      logIndex = omRatisServer.getLastAppliedTermIndex().getIndex();
    }
  }
}
