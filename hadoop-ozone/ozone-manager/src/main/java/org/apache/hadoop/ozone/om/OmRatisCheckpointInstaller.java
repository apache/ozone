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

import static org.apache.hadoop.ozone.OzoneConsts.DB_TRANSIENT_MARKER;
import static org.apache.hadoop.ozone.OzoneConsts.OM_DB_NAME;
import static org.apache.hadoop.ozone.OzoneConsts.OZONE_RATIS_SNAPSHOT_DIR;
import static org.apache.hadoop.ozone.om.OzoneManager.LOG;
import static org.apache.hadoop.util.Time.monotonicNow;

import com.google.common.annotations.VisibleForTesting;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.hdds.utils.FaultInjector;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.OMSystemAction;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.FileUtils;

/** Installs a downloaded OM checkpoint and restores the previous DB if replacement fails. */
final class OmRatisCheckpointInstaller {
  private static final String AUDIT_PARAM_LEADER_ID = "leaderId";
  private static final String AUDIT_PARAM_TERM = "term";
  private static final String AUDIT_PARAM_LAST_APPLIED_INDEX = "lastAppliedIndex";

  private final OzoneManager om;
  private final FaultInjector checkpointBackupInjector;

  OmRatisCheckpointInstaller(OzoneManager om) {
    this(om, null);
  }

  @VisibleForTesting
  OmRatisCheckpointInstaller(OzoneManager om, FaultInjector checkpointBackupInjector) {
    this.om = om;
    this.checkpointBackupInjector = checkpointBackupInjector;
  }

  TermIndex installCheckpoint(String leaderId, Path checkpointLocation) throws Exception {
    TransactionInfo checkpoint = OzoneManagerRatisUtils.getTrxnInfoFromCheckpoint(
        om.getConfiguration(), checkpointLocation.resolve(OM_DB_NAME));
    LOG.info("Installing checkpoint with OMTransactionInfo {}", checkpoint);
    return installCheckpoint(leaderId, checkpointLocation, checkpoint);
  }

  TermIndex installCheckpoint(String leaderId, Path checkpointLocation, TransactionInfo checkpoint) throws IOException {
    long startTime = monotonicNow();
    File oldDBLocation = om.getMetadataManager().getStore().getDbLocation();
    Path omDbPath = checkpointLocation.resolve(OM_DB_NAME);
    pauseServices(checkpoint);

    // Pausing flushes pending transactions, so read the applied position only after it completes.
    TermIndex position = om.getOmRatisServer().getLastAppliedTermIndex();
    boolean metadataStopped = false;
    File dbBackup = null;
    IOException installFailure = null;
    if (OzoneManagerRatisUtils.verifyTransactionInfo(checkpoint, position.getIndex(), leaderId, omDbPath)) {
      metadataStopped = stopRpcAndMetadataManager();
      try {
        long time = monotonicNow();
        dbBackup = replaceOMDBWithCheckpoint(position.getIndex(), oldDBLocation, checkpointLocation);
        position = checkpoint.getTermIndex();
        LOG.info("Replaced DB with checkpoint from OM: {}, term: {}, index: {}, time: {} ms",
            leaderId, position.getTerm(), position.getIndex(), monotonicNow() - time);
      } catch (Exception e) {
        LOG.error("Failed to install Snapshot from {} as OM failed to replace DB with downloaded checkpoint. " +
            "Reloading old OM state.", leaderId, e);
        installFailure = new IOException("Failed to install checkpoint " + checkpoint + ": Cannot replace DB.", e);
      }
    } else {
      LOG.warn("Cannot proceed with InstallSnapshot as OM is at TermIndex {} and checkpoint has lower TermIndex {}. " +
          "Reloading old state of OM.", position, checkpoint.getTermIndex());
    }

    // Ratis skips reload for an older checkpoint or a failed replacement. At equal indices it gets the local term.
    boolean oldDbKept = position.getIndex() != checkpoint.getTransactionIndex();
    resumeServices(position, metadataStopped, oldDbKept);
    auditInstallation(leaderId, position);
    deleteBackup(dbBackup);
    if (installFailure != null) {
      throw installFailure;
    }
    if (oldDbKept) {
      return null;
    }
    LOG.info("Install Checkpoint is finished with Term: {} and Index: {}. Spend {} ms.",
        position.getTerm(), position.getIndex(), monotonicNow() - startTime);
    return position;
  }

  private void pauseServices(TransactionInfo checkpoint) throws IOException {
    try {
      om.stopBackgroundServices();
      om.getOmSnapshotManager().invalidateCache();
      om.getOmRatisServer().getOmStateMachine().pause();
    } catch (Exception e) {
      om.startBackgroundServices();
      throw new IOException("Failed to install checkpoint " + checkpoint + ": Cannot stop/pause services.", e);
    }
  }

  private boolean stopRpcAndMetadataManager() throws IOException {
    long time = monotonicNow();
    om.stopRpcServer();
    LOG.info("RPC server is stopped. Spend {} ms.", monotonicNow() - time);
    try {
      time = monotonicNow();
      om.getMetadataManager().stop();
      LOG.info("metadataManager is stopped. Spend {} ms.", monotonicNow() - time);
      return true;
    } catch (Exception e) {
      String errorMsg = "Failed to stop metadataManager. Cannot proceed with installing the new checkpoint.";
      LOG.error(errorMsg);
      om.exitOnCheckpointFailure(errorMsg, e);
      return false;
    }
  }

  private void resumeServices(TermIndex position, boolean metadataStopped, boolean oldDbKept) throws IOException {
    if (metadataStopped) {
      // Close snapDiff's RocksDB instance only if the metadata manager was closed.
      om.getOmSnapshotManager().close();
    }
    long time = monotonicNow();
    long term = position.getTerm();
    long index = position.getIndex();
    try {
      if (metadataStopped) {
        om.reloadOMState();
        // Ratis reads this position through getLatestSnapshot() when voting. After rollback it must match the
        // restored DB, just as it must match the new checkpoint after a successful install.
        om.setTransactionInfo(TransactionInfo.valueOf(position));
      } else {
        om.startBackgroundServices();
      }
      om.getOmRatisServer().getOmStateMachine().unpause(index, term, oldDbKept);
    } catch (Exception e) {
      om.exitOnCheckpointFailure("Failed to reload OM state and instantiate services.", e);
      return;
    }

    if (!metadataStopped) {
      LOG.info("OM DB is not stopped. Started services with Term: {} and Index: {}", term, index);
      return;
    }
    LOG.info("Reloaded OM state with Term: {} and Index: {}. Spend {} ms", term, index, monotonicNow() - time);
    try {
      time = monotonicNow();
      om.restartRpcServer();
      LOG.info("RPC server is re-started. Spend {} ms.", monotonicNow() - time);
    } catch (Exception e) {
      om.exitOnCheckpointFailure("Failed to start RPC Server.", e);
    }
  }

  private void auditInstallation(String leaderId, TermIndex position) {
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(AUDIT_PARAM_LEADER_ID, leaderId);
    auditMap.put(AUDIT_PARAM_TERM, String.valueOf(position.getTerm()));
    auditMap.put(AUDIT_PARAM_LAST_APPLIED_INDEX, String.valueOf(position.getIndex()));
    om.getSystemAuditLogger().logWriteSuccess(
        om.buildAuditMessageForSuccess(OMSystemAction.DB_CHECKPOINT_INSTALL, auditMap));
  }

  private static void deleteBackup(File dbBackup) {
    if (dbBackup != null) {
      try {
        FileUtils.deleteFully(dbBackup);
      } catch (Exception e) {
        LOG.error("Failed to delete the backup of the original DB {}", dbBackup, e);
      }
    }
  }

  /**
   * Replaces the OM DB with checkpoint data from leader.
   * Only backs up and replaces directories/files that are present in checkpointLocation.
   *
   * @param lastAppliedIndex last applied transaction index
   * @param oldDB current DB directory
   * @param checkpointLocation checkpoint data directory from leader
   * @return backup directory containing original state (only changed items)
   * @throws IOException if operations fail
   */
  private File replaceOMDBWithCheckpoint(long lastAppliedIndex, File oldDB, Path checkpointLocation)
      throws IOException {
    String dbBackupName = OzoneConsts.OM_DB_BACKUP_PREFIX + lastAppliedIndex + "_" + System.currentTimeMillis();
    File dbDir = oldDB.getParentFile();
    File dbBackupDir = new File(dbDir, dbBackupName);

    if (!dbBackupDir.mkdirs()) {
      throw new IOException("Failed to create backup directory: " + dbBackupDir);
    }

    Set<String> backedUpItems = new HashSet<>();

    if (Files.exists(checkpointLocation) && Files.isDirectory(checkpointLocation)) {
      try (Stream<Path> checkpointContents = Files.list(checkpointLocation)) {
        for (Path checkpointItem : checkpointContents.collect(Collectors.toList())) {
          Path fileName = checkpointItem.getFileName();
          if (fileName == null) {
            LOG.warn("Skipping path with no file name: {}", checkpointItem);
            continue;
          }
          String itemName = fileName.toString();
          if (isExcluded(itemName)) {
            continue;
          }

          Path existingItem = dbDir.toPath().resolve(itemName);
          if (Files.exists(existingItem)) {
            Path backupTarget = dbBackupDir.toPath().resolve(itemName);
            if (checkpointBackupInjector != null) {
              checkpointBackupInjector.pause();
            }
            Files.move(existingItem, backupTarget);
            backedUpItems.add(itemName);
          }
        }
      } catch (IOException e) {
        // Failing part way through leaves dbDir missing every item already moved into
        // dbBackupDir. Put them back before propagating: the caller reloads the DB on
        // this path, and RocksDB would otherwise re-create the missing om.db empty.
        LOG.error("Failed to back up existing DB contents from {} to {}. Restoring from backup.",
            dbDir, dbBackupDir, e);
        restoreFromBackup(dbDir, dbBackupDir, backedUpItems);
        throw e;
      }
    }

    moveCheckpointFiles(checkpointLocation, dbDir, dbBackupDir, backedUpItems);
    return dbBackupDir;
  }

  private boolean isExcluded(String itemName) {
    return itemName.startsWith(OzoneConsts.OM_DB_BACKUP_PREFIX) || itemName.equals(DB_TRANSIENT_MARKER)
        || itemName.equals(OZONE_RATIS_SNAPSHOT_DIR) || itemName.equals(new File(om.getRatisLogDirectory()).getName());
  }

  /**
   * Moves contents from checkpointLocation to dbDir, replacing existing files/dirs.
   * Only moves items that are present in checkpointLocation.
   * Uses a single parent backup for rollback on failure.
   *
   * @param checkpointLocation source directory containing checkpoint data
   * @param dbDir target directory (parent of oldDB)
   * @param dbBackupDir backup directory containing the original state
   * @param backedUpItems set of item names that were backed up (for selective restore)
   * @throws IOException if file operations fail
   */
  private void moveCheckpointFiles(Path checkpointLocation, File dbDir, File dbBackupDir, Set<String> backedUpItems)
      throws IOException {
    Path markerFile = new File(dbDir, DB_TRANSIENT_MARKER).toPath();
    try {
      Files.createFile(markerFile);
      if (!Files.exists(checkpointLocation) || !Files.isDirectory(checkpointLocation)) {
        throw new IOException("Checkpoint data directory does not exist: " + checkpointLocation);
      }
      try (Stream<Path> checkpointContents = Files.list(checkpointLocation)) {
        for (Path sourcePath : checkpointContents.collect(Collectors.toList())) {
          Path fileName = sourcePath.getFileName();
          if (fileName == null) {
            LOG.warn("Skipping path with no file name: {}", sourcePath);
            continue;
          }
          String itemName = fileName.toString();
          if (isExcluded(itemName)) {
            continue;
          }
          Path targetPath = dbDir.toPath().resolve(itemName);
          if (Files.exists(targetPath)) {
            throw new IOException("Cannnot move checkpoint data into target." +
                "Checkpoint data already exists: " + targetPath);
          }
          Files.move(sourcePath, targetPath);
        }
      }
      Files.deleteIfExists(markerFile);
    } catch (IOException e) {
      LOG.error("Failed to move checkpoint data from {} to {}. Restoring from backup.", checkpointLocation, dbDir, e);
      restoreFromBackup(dbDir, dbBackupDir, backedUpItems);
      throw e;
    }
  }

  /**
   * Rolls dbDir back to the state captured in dbBackupDir, restoring only the items
   * recorded in backedUpItems and clearing the transient marker. Exits the OM if the
   * restore itself fails, since dbDir is then neither the old state nor the checkpoint.
   *
   * @param dbDir target directory to restore into
   * @param dbBackupDir backup directory holding the original state
   * @param backedUpItems names of the items that were backed up
   * @throws IOException if the exit manager declines to terminate the process
   */
  private void restoreFromBackup(File dbDir, File dbBackupDir, Set<String> backedUpItems) throws IOException {
    Path markerFile = new File(dbDir, DB_TRANSIENT_MARKER).toPath();
    try {
      for (String itemName : backedUpItems) {
        Path targetPath = dbDir.toPath().resolve(itemName);
        if (Files.exists(targetPath)) {
          if (Files.isDirectory(targetPath)) {
            FileUtil.fullyDelete(targetPath.toFile());
          } else {
            Files.delete(targetPath);
          }
        }
      }
      if (dbBackupDir.exists() && dbBackupDir.isDirectory()) {
        File[] backupContents = dbBackupDir.listFiles();
        if (backupContents != null) {
          for (File backupItem : backupContents) {
            String itemName = backupItem.getName();
            if (backedUpItems.contains(itemName)) {
              Path targetPath = dbDir.toPath().resolve(itemName);
              Files.move(backupItem.toPath(), targetPath);
            }
          }
        }
      }
      Files.deleteIfExists(markerFile);
    } catch (IOException ex) {
      String errorMsg = "Failed to restore from backup. OM is in an inconsistent state.";
      om.exitOnCheckpointFailure(errorMsg, ex);
    }
  }
}
