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

package org.apache.hadoop.ozone.om.snapshot.defrag;

import static java.nio.file.Files.createDirectories;
import static org.apache.commons.io.file.PathUtils.deleteDirectory;
import static org.apache.hadoop.hdds.StringUtils.getLexicographicallyHigherString;
import static org.apache.hadoop.hdds.utils.db.RDBCheckpointManager.RDB_CHECKPOINT_DIR_PREFIX;
import static org.apache.hadoop.ozone.om.OMConfigKeys.SNAPSHOT_DEFRAG_LIMIT_PER_TASK;
import static org.apache.hadoop.ozone.om.OMConfigKeys.SNAPSHOT_DEFRAG_LIMIT_PER_TASK_DEFAULT;
import static org.apache.hadoop.ozone.om.OmSnapshotManager.COLUMN_FAMILIES_TO_TRACK_IN_SNAPSHOT;
import static org.apache.hadoop.ozone.om.lock.DAGLeveledResource.BOOTSTRAP_LOCK;
import static org.apache.hadoop.ozone.om.lock.DAGLeveledResource.SNAPSHOT_DB_CONTENT_LOCK;
import static org.apache.ozone.rocksdiff.RocksDBCheckpointDiffer.SST_FILE_EXTENSION;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.BackgroundService;
import org.apache.hadoop.hdds.utils.BackgroundTask;
import org.apache.hadoop.hdds.utils.BackgroundTaskQueue;
import org.apache.hadoop.hdds.utils.BackgroundTaskResult;
import org.apache.hadoop.hdds.utils.BackgroundTaskResult.EmptyTaskResult;
import org.apache.hadoop.hdds.utils.db.CodecBuffer;
import org.apache.hadoop.hdds.utils.db.CodecBufferCodec;
import org.apache.hadoop.hdds.utils.db.CodecException;
import org.apache.hadoop.hdds.utils.db.DBCheckpoint;
import org.apache.hadoop.hdds.utils.db.DBStore;
import org.apache.hadoop.hdds.utils.db.ManagedRawSSTFileReader;
import org.apache.hadoop.hdds.utils.db.RDBSstFileWriter;
import org.apache.hadoop.hdds.utils.db.RDBStore;
import org.apache.hadoop.hdds.utils.db.RocksDBCheckpoint;
import org.apache.hadoop.hdds.utils.db.RocksDBConfiguration;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdds.utils.db.SstFileSetReader;
import org.apache.hadoop.hdds.utils.db.StringCodec;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.TableIterator;
import org.apache.hadoop.hdds.utils.db.TablePrefixInfo;
import org.apache.hadoop.hdds.utils.db.managed.ManagedCompactRangeOptions;
import org.apache.hadoop.ozone.lock.BootstrapStateHandler;
import org.apache.hadoop.ozone.om.OMPerformanceMetrics;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.OmSnapshot;
import org.apache.hadoop.ozone.om.OmSnapshotInternalMetrics;
import org.apache.hadoop.ozone.om.OmSnapshotLocalData;
import org.apache.hadoop.ozone.om.OmSnapshotManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.SnapshotChainManager;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.lock.IOzoneManagerLock;
import org.apache.hadoop.ozone.om.lock.OMLockDetails;
import org.apache.hadoop.ozone.om.snapshot.MultiSnapshotLocks;
import org.apache.hadoop.ozone.om.snapshot.OmSnapshotLocalDataManager;
import org.apache.hadoop.ozone.om.snapshot.OmSnapshotLocalDataManager.WritableOmSnapshotLocalDataProvider;
import org.apache.hadoop.ozone.om.snapshot.SnapshotUtils;
import org.apache.hadoop.ozone.om.snapshot.diff.delta.CompositeDeltaDiffComputer;
import org.apache.hadoop.ozone.om.snapshot.diff.delta.DeltaFileComputer.DeltaFile;
import org.apache.hadoop.ozone.om.snapshot.util.TableMergeIterator;
import org.apache.hadoop.ozone.om.upgrade.OMLayoutFeature;
import org.apache.hadoop.ozone.util.ClosableIterator;
import org.apache.hadoop.util.Time;
import org.apache.logging.log4j.util.Strings;
import org.apache.ratis.util.UncheckedAutoCloseable;
import org.apache.ratis.util.function.UncheckedAutoCloseableSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Background service for defragmenting snapshots in the active snapshot chain.
 * When snapshots are taken, they capture the entire OM RocksDB state but may contain
 * fragmented data. This service defragments snapshots by creating new compacted
 * RocksDB instances with only the necessary data for tracked column families.
 * <p>
 * The service processes snapshots in the active chain sequentially, starting with
 * the first non-defragmented snapshot. For the first snapshot in the chain, it
 * performs a full defragmentation by copying all keys. For subsequent snapshots,
 * it uses incremental defragmentation based on diffs from the previous defragmented
 * snapshot.
 */
public class SnapshotDefragService extends BackgroundService
    implements BootstrapStateHandler {

  private static final Logger LOG =
      LoggerFactory.getLogger(SnapshotDefragService.class);

  // Use only a single thread for snapshot defragmentation to avoid conflicts
  private static final int DEFRAG_CORE_POOL_SIZE = 1;

  private final OzoneManager ozoneManager;
  private final AtomicLong runCount = new AtomicLong(0);

  // Number of snapshots to be processed in a single iteration
  private final long snapshotLimitPerTask;

  private final AtomicLong snapshotsDefraggedCount;
  private final AtomicBoolean running;

  private final MultiSnapshotLocks snapshotContentLocks;
  private final OzoneConfiguration conf;

  private final BootstrapStateHandler.Lock lock;
  private final String tmpDefragDir;
  private final OmSnapshotManager omSnapshotManager;
  private final OmSnapshotLocalDataManager snapshotLocalDataManager;
  private final List<UUID> lockIds;
  private final CompositeDeltaDiffComputer deltaDiffComputer;
  private final Path differTmpDir;
  private final OmSnapshotInternalMetrics snapshotMetrics;
  private final OMPerformanceMetrics perfMetrics;

  public SnapshotDefragService(long interval, TimeUnit unit, long serviceTimeout,
      OzoneManager ozoneManager, OzoneConfiguration configuration) throws IOException {
    super("SnapshotDefragService", interval, unit, DEFRAG_CORE_POOL_SIZE,
        serviceTimeout, ozoneManager.getThreadNamePrefix());
    this.ozoneManager = ozoneManager;
    this.omSnapshotManager = ozoneManager.getOmSnapshotManager();
    this.snapshotLocalDataManager = omSnapshotManager.getSnapshotLocalDataManager();
    this.snapshotLimitPerTask = configuration
        .getLong(SNAPSHOT_DEFRAG_LIMIT_PER_TASK,
            SNAPSHOT_DEFRAG_LIMIT_PER_TASK_DEFAULT);
    this.conf = configuration;
    snapshotsDefraggedCount = new AtomicLong(0);
    running = new AtomicBoolean(false);
    IOzoneManagerLock omLock = ozoneManager.getMetadataManager().getLock();
    this.snapshotContentLocks = new MultiSnapshotLocks(omLock, SNAPSHOT_DB_CONTENT_LOCK, true, 1);
    this.lock = new BootstrapStateHandler.Lock((readLock) ->
        omLock.acquireLock(BOOTSTRAP_LOCK, getServiceName(), readLock));
    Path tmpDefragDirPath = ozoneManager.getMetadataManager().getSnapshotParentDir().toAbsolutePath()
        .resolve("tmp_defrag");
    // Delete and recreate tmp dir if it exists
    if (tmpDefragDirPath.toFile().exists()) {
      deleteDirectory(tmpDefragDirPath);
    }
    this.tmpDefragDir = tmpDefragDirPath.toString();
    this.differTmpDir = tmpDefragDirPath.resolve("differSstFiles");
    createDirectories(differTmpDir);
    this.deltaDiffComputer = new CompositeDeltaDiffComputer(omSnapshotManager,
        ozoneManager.getMetadataManager(), differTmpDir, (status) -> {
      LOG.debug("Snapshot defragmentation diff status: {}", status);
    }, false, !isRocksToolsNativeLibAvailable());
    this.lockIds = new ArrayList<>(1);
    this.snapshotMetrics = ozoneManager.getOmSnapshotIntMetrics();
    this.perfMetrics = ozoneManager.getPerfMetrics();
  }

  @Override
  public void start() {
    running.set(true);
    super.start();
  }

  @VisibleForTesting
  public void pause() {
    running.set(false);
  }

  @VisibleForTesting
  public void resume() {
    running.set(true);
  }

  boolean isRunning() {
    return running.get();
  }

  /**
   * Checks if rocks-tools native library is available.
   */
  private boolean isRocksToolsNativeLibAvailable() {
    try {
      return ManagedRawSSTFileReader.tryLoadLibrary();
    } catch (Exception e) {
      LOG.warn("Failed to check native code availability", e);
      return false;
    }
  }

  /**
   * Determines whether the specified snapshot requires defragmentation and returns
   * a pair indicating the need for defragmentation and the corresponding version of the snapshot.
   *
   * @param snapshotInfo Information about the snapshot to be checked for defragmentation.
   * @return A {@link DefragCheckResult} containing:
   *         - needsDefrag, which indicates whether the snapshot requires defragmentation
   *         (true if needed, false otherwise).
   *         - version, which represents the version of the snapshot being evaluated.
   * @throws IOException If an I/O error occurs while accessing the local snapshot data or metadata.
   */
  @VisibleForTesting
  DefragCheckResult needsDefragmentation(SnapshotInfo snapshotInfo) throws IOException {
    // Update snapshot local metadata to point to the correct previous snapshotId if it was different and check if
    // snapshot needs defrag.
    try (WritableOmSnapshotLocalDataProvider writableOmSnapshotLocalDataProvider =
             snapshotLocalDataManager.getWritableOmSnapshotLocalData(snapshotInfo)) {
      // Read snapshot local metadata from YAML
      // Check if snapshot needs compaction (defragmentation)
      writableOmSnapshotLocalDataProvider.commit();
      boolean needsDefrag = writableOmSnapshotLocalDataProvider.needsDefrag();
      OmSnapshotLocalData localData = writableOmSnapshotLocalDataProvider.getSnapshotLocalData();
      if (!needsDefrag) {
        Optional<OmSnapshotLocalData> previousLocalData =
            writableOmSnapshotLocalDataProvider.getPreviousSnapshotLocalData();
        LOG.debug("Skipping defragmentation since snapshot has already been defragmented: id : {}(version: {}=>{}) " +
                "previousId: {}(version: {})", snapshotInfo.getSnapshotId(), localData.getVersion(),
            localData.getVersionSstFileInfos().get(localData.getVersion()).getPreviousSnapshotVersion(),
            snapshotInfo.getPathPreviousSnapshotId(),
            previousLocalData.map(OmSnapshotLocalData::getVersion).orElse(null));
      } else {
        LOG.debug("Snapshot {} needsDefragmentation field value: true", snapshotInfo.getSnapshotId());
      }
      return new DefragCheckResult(needsDefrag, localData.getVersion());
    }
  }

  private TableBounds getTableBounds(Table<String, ?> table) throws RocksDatabaseException, CodecException {
    String tableLowestValue = null, tableHighestValue = null;
    try (TableIterator<String, String> keyIterator = table.keyIterator()) {
      if (keyIterator.hasNext()) {
        // Setting the lowest value to the first key in the table.
        tableLowestValue = keyIterator.next();
      }
      keyIterator.seekToLast();
      if (keyIterator.hasNext()) {
        // Setting the highest value to the last key in the table.
        tableHighestValue = keyIterator.next();
      }
    }
    return new TableBounds(tableLowestValue, tableHighestValue);
  }

  /**
   * Performs a full defragmentation process for specified tables in the metadata manager.
   * This method processes all the entries in the tables for the provided prefix information,
   * deletes specified key ranges, and compacts the tables to remove tombstones.
   *
   * @param checkpointDBStore the metadata manager responsible for managing tables during the checkpoint process
   * @param prefixInfo the prefix information used to identify bucket prefix and determine key ranges in the tables
   * @param incrementalTables the set of tables for which incremental defragmentation is performed.
   * @throws IOException if an I/O error occurs during table operations or compaction
   */
  @VisibleForTesting
  void performFullDefragmentation(DBStore checkpointDBStore, TablePrefixInfo prefixInfo,
      Set<String> incrementalTables) throws IOException {
    long tablesCompacted = 0;
    for (String table : incrementalTables) {
      Table<String, CodecBuffer> checkpointTable = checkpointDBStore.getTable(table, StringCodec.get(),
          CodecBufferCodec.get(true));
      String tableBucketPrefix = prefixInfo.getTablePrefix(table);
      String prefixUpperBound = getLexicographicallyHigherString(tableBucketPrefix);

      TableBounds tableBounds = getTableBounds(checkpointTable);
      String tableLowestValue = tableBounds.lowest();
      String tableHighestValue = tableBounds.highest();

      // If lowest value is not null and if the bucket prefix corresponding to the table is greater than lower then
      // delete the range between lowest value and bucket prefix.
      if (tableLowestValue != null && tableLowestValue.compareTo(tableBucketPrefix) < 0) {
        checkpointTable.deleteRange(tableLowestValue, tableBucketPrefix);
      }
      // If highest value is not null and if the next higher lexicographical string of bucket prefix corresponding to
      // the table is less than equal to the highest value then delete the range between bucket prefix
      // and also the highest value.
      if (tableHighestValue != null && tableHighestValue.compareTo(prefixUpperBound) >= 0) {
        checkpointTable.deleteRange(prefixUpperBound, tableHighestValue);
        checkpointTable.delete(tableHighestValue);
      }
      // Compact the table completely with kForce to get rid of tombstones.
      try (ManagedCompactRangeOptions compactRangeOptions = new ManagedCompactRangeOptions()) {
        compactRangeOptions.setBottommostLevelCompaction(ManagedCompactRangeOptions.BottommostLevelCompaction.kForce);
        // Need to allow the range tombstones to change levels and get propogated to bottommost level.
        compactRangeOptions.setChangeLevel(true);
        checkpointDBStore.compactTable(table, compactRangeOptions);
      }
      tablesCompacted++;
    }
    snapshotMetrics.incNumSnapshotFullDefragTablesCompacted(tablesCompacted);
  }

  /**
   * Spills table difference into an SST file based on the provided delta file paths,
   * current snapshot table, previous snapshot table, and an optional table key prefix.
   *
   * The method reads the delta files and compares the records against the snapshot tables.
   * Any differences, including tombstones (deleted entries), are written to a new SST file.
   *
   * @param deltaFilePaths the list of paths to the delta files to process
   * @param snapshotTable the current snapshot table for comparison
   * @param previousSnapshotTable the previous snapshot table for comparison
   * @param tableKeyPrefix the prefix for filtering certain keys, or null if all keys are to be included
   * @return a {@link SpillResult} of the path of the created SST file containing the differences and a boolean
   *         indicating whether any delta entries were written (true if there are differences, false otherwise)
   * @throws IOException if an I/O error occurs during processing
   */
  private SpillResult spillTableDiffIntoSstFile(List<Path> deltaFilePaths,
      Table<String, CodecBuffer> snapshotTable, Table<String, CodecBuffer> previousSnapshotTable,
      String tableKeyPrefix) throws IOException {
    String sstFileReaderUpperBound = null;
    if (Strings.isNotEmpty(tableKeyPrefix)) {
      sstFileReaderUpperBound = getLexicographicallyHigherString(tableKeyPrefix);
    }
    SstFileSetReader sstFileSetReader = new SstFileSetReader(deltaFilePaths);
    Path fileToBeIngested = differTmpDir.resolve(snapshotTable.getName() + "-" + UUID.randomUUID()
        + SST_FILE_EXTENSION);
    int deltaEntriesCount = 0;
    try (ClosableIterator<String> keysToCheck =
             sstFileSetReader.getKeyStreamWithTombstone(tableKeyPrefix, sstFileReaderUpperBound);
         TableMergeIterator<String, CodecBuffer> tableMergeIterator = new TableMergeIterator<>(keysToCheck,
             tableKeyPrefix, snapshotTable, previousSnapshotTable);
         RDBSstFileWriter rdbSstFileWriter = new RDBSstFileWriter(fileToBeIngested.toFile(),
             conf.getObject(RocksDBConfiguration.class).getCompression())) {
      while (tableMergeIterator.hasNext()) {
        Table.KeyValue<String, List<CodecBuffer>> kvs = tableMergeIterator.next();
        // Check if the values are equal or if they are not equal then the value should be written to the
        // delta sstFile.
        CodecBuffer snapValue = kvs.getValue().get(0);
        CodecBuffer prevValue = kvs.getValue().get(1);
        boolean valuesEqual = false;
        if (snapValue == null && prevValue == null) {
          valuesEqual = true;
        } else if (snapValue != null && prevValue != null) {
          valuesEqual = snapValue.readableBytes() == prevValue.readableBytes() && snapValue.startsWith(prevValue);
        }
        if (!valuesEqual) {
          try (CodecBuffer key = StringCodec.get().toDirectCodecBuffer(kvs.getKey())) {
            // If the value is null then add a tombstone to the delta sstFile.
            if (snapValue == null) {
              rdbSstFileWriter.delete(key);
            } else {
              rdbSstFileWriter.put(key, snapValue);
            }
          }
          deltaEntriesCount++;
        }
      }
    }
    // If there are no delta entries then delete the delta file. No need to ingest the file as a diff.
    return new SpillResult(fileToBeIngested, deltaEntriesCount != 0);
  }

  /**
   * Performs an incremental defragmentation process, which involves determining
   * and processing delta files between snapshots for metadata updates. The method
   * computes the changes, manages file ingestion to the checkpoint metadata manager,
   * and ensures that all delta files are deleted after processing.
   *
   * @param previousSnapshotInfo information about the previous snapshot.
   * @param snapshotInfo information about the current snapshot for which
   *                     incremental defragmentation is performed.
   * @param checkpointStore the dbStore instance where data
   *                        updates are ingested after being processed.
   * @param bucketPrefixInfo table prefix information associated with buckets,
   *                         used to determine bounds for processing keys.
   * @param incrementalTables the set of tables for which incremental defragmentation is performed.
   * @throws IOException if an I/O error occurs during processing.
   */
  @VisibleForTesting
  void performIncrementalDefragmentation(SnapshotInfo previousSnapshotInfo, SnapshotInfo snapshotInfo,
      DBStore checkpointStore, TablePrefixInfo bucketPrefixInfo, Set<String> incrementalTables)
      throws IOException {
    // Map of delta files grouped on the basis of the tableName.
    Collection<DeltaFile> allTableDeltaFiles = this.deltaDiffComputer.getDeltaFiles(
        previousSnapshotInfo, snapshotInfo, incrementalTables);
    snapshotMetrics.incNumSnapshotIncDefragDeltaFilesProcessed(allTableDeltaFiles.size());

    Map<String, List<Path>> tableGroupedDeltaFiles = allTableDeltaFiles.stream()
        .collect(Collectors.groupingBy(deltaFile -> deltaFile.sstFileInfo().getColumnFamily(),
            Collectors.mapping(DeltaFile::path, Collectors.toList())));

    String volumeName = snapshotInfo.getVolumeName();
    String bucketName = snapshotInfo.getBucketName();

    Set<Path> filesToBeDeleted = new HashSet<>();
    // All files computed as delta must be deleted irrespective of whether ingestion succeeded or not.
    allTableDeltaFiles.forEach(deltaFile -> filesToBeDeleted.add(deltaFile.path()));
    try (UncheckedAutoCloseableSupplier<OmSnapshot> snapshot =
             omSnapshotManager.getActiveSnapshot(volumeName, bucketName, snapshotInfo.getName());
         UncheckedAutoCloseableSupplier<OmSnapshot> previousSnapshot =
             omSnapshotManager.getActiveSnapshot(volumeName, bucketName, previousSnapshotInfo.getName())) {
      for (Map.Entry<String, List<Path>> entry : tableGroupedDeltaFiles.entrySet()) {
        String table = entry.getKey();
        List<Path> deltaFiles = entry.getValue();
        // Delta candidates are live RocksDB SSTs selected at file granularity,
        // not valid external SSTs containing an exact bucket-level delta. Always
        // rebuild the logical delta, even when there is only one candidate file.
        Table<String, CodecBuffer> snapshotTable = snapshot.get().getMetadataManager().getStore()
            .getTable(table, StringCodec.get(), CodecBufferCodec.get(true));
        Table<String, CodecBuffer> previousSnapshotTable = previousSnapshot.get().getMetadataManager().getStore()
            .getTable(table, StringCodec.get(), CodecBufferCodec.get(true));
        String tableBucketPrefix = bucketPrefixInfo.getTablePrefix(table);
        SpillResult spillResult = spillTableDiffIntoSstFile(deltaFiles, snapshotTable,
            previousSnapshotTable, tableBucketPrefix);
        Path fileToBeIngested = spillResult.hasEntries() ? spillResult.file() : null;
        filesToBeDeleted.add(spillResult.file());
        if (fileToBeIngested != null) {
          if (!fileToBeIngested.toFile().exists()) {
            throw new IOException("Delta file does not exist: " + fileToBeIngested);
          }
          Table checkpointTable = checkpointStore.getTable(table);
          checkpointTable.loadFromFile(fileToBeIngested.toFile());
        }
      }
    } finally {
      for (Path path : filesToBeDeleted) {
        if (path.toFile().exists()) {
          if (!path.toFile().delete()) {
            LOG.warn("Failed to delete file: {}", path);
          }
        }
      }
    }
  }

  /**
   * Ingests non-incremental tables from a snapshot into a checkpoint database store.
   * This involves exporting table data from the snapshot to intermediate SST files
   * and ingesting them into the corresponding tables in the checkpoint database store.
   * Tables that are part of incremental defragmentation are excluded from this process.
   *
   * @param checkpointDBStore the database store where non-incremental tables are ingested.
   * @param snapshotInfo the metadata information of the snapshot being processed.
   * @param bucketPrefixInfo prefix information used for determining table prefixes.
   * @param incrementalTables the set of tables identified for incremental defragmentation.
   * @throws IOException if an I/O error occurs during table ingestion or file operations.
   */
  @VisibleForTesting
  void ingestNonIncrementalTables(DBStore checkpointDBStore, SnapshotInfo snapshotInfo,
      TablePrefixInfo bucketPrefixInfo, Set<String> incrementalTables) throws IOException {
    String volumeName = snapshotInfo.getVolumeName();
    String bucketName = snapshotInfo.getBucketName();
    String snapshotName = snapshotInfo.getName();
    Set<Path> filesToBeDeleted = new HashSet<>();
    try (UncheckedAutoCloseableSupplier<OmSnapshot> snapshot = omSnapshotManager.getActiveSnapshot(volumeName,
        bucketName, snapshotName)) {
      DBStore snapshotDBStore = snapshot.get().getMetadataManager().getStore();
      for (Table snapshotTable : snapshotDBStore.listTables()) {
        String snapshotTableName = snapshotTable.getName();
        if (!incrementalTables.contains(snapshotTable.getName())) {
          Path tmpSstFile = differTmpDir.resolve(snapshotTable.getName() + "-" + UUID.randomUUID()
              + SST_FILE_EXTENSION);
          filesToBeDeleted.add(tmpSstFile);
          String prefix = bucketPrefixInfo.getTablePrefix(snapshotTableName);
          try (CodecBuffer prefixBytes = Strings.isBlank(prefix) ? null :
              StringCodec.get().toDirectCodecBuffer(prefix)) {
            Table<CodecBuffer, CodecBuffer> snapshotTableBytes = snapshotDBStore.getTable(snapshotTableName,
                CodecBufferCodec.get(true), CodecBufferCodec.get(true));
            snapshotTableBytes.dumpToFileWithPrefix(tmpSstFile.toFile(), prefixBytes);
          }
          Table<CodecBuffer, CodecBuffer> checkpointTable = checkpointDBStore.getTable(snapshotTableName,
              CodecBufferCodec.get(true), CodecBufferCodec.get(true));
          checkpointTable.loadFromFile(tmpSstFile.toFile());
        }
      }
    } finally {
      for (Path path : filesToBeDeleted) {
        if (path.toFile().exists()) {
          if (!path.toFile().delete()) {
            LOG.warn("Failed to delete file for ingesting non incremental table: {}", path);
          }
        }
      }
    }
  }

  /**
   * Atomically switches the current snapshot database to a new version derived
   * from the provided checkpoint directory. This involves moving the checkpoint
   * path to a versioned directory, updating the snapshot metadata, and committing
   * the changes to persist the snapshot version update.
   *
   * @param snapshotId The UUID identifying the snapshot to update.
   * @param checkpointPath The path to the checkpoint directory that serves as the basis
   *                       for the updated snapshot version.
   * @return The previous version number of the snapshot prior to the update.
   * @throws IOException If an I/O error occurs during file operations, checkpoint processing,
   *                     or snapshot metadata updates.
   */
  @VisibleForTesting
  int atomicSwitchSnapshotDB(UUID snapshotId, Path checkpointPath) throws IOException {
    try (WritableOmSnapshotLocalDataProvider snapshotLocalDataProvider =
             snapshotLocalDataManager.getWritableOmSnapshotLocalData(snapshotId)) {
      OmSnapshotLocalData localData = snapshotLocalDataProvider.getSnapshotLocalData();
      Path nextVersionPath = OmSnapshotManager.getSnapshotPath(ozoneManager.getMetadataManager(), snapshotId,
          localData.getVersion() + 1);
      // Remove the directory if it exists.
      if (nextVersionPath.toFile().exists()) {
        deleteDirectory(nextVersionPath);
      }
      // Move the checkpoint directory to the next version directory.
      LOG.info("Moving checkpoint directory {} to {}", checkpointPath, nextVersionPath);
      Files.move(checkpointPath, nextVersionPath);
      RocksDBCheckpoint dbCheckpoint = new RocksDBCheckpoint(nextVersionPath);
      // Add a new version to the local data file.
      try (OmMetadataManagerImpl newVersionCheckpointMetadataManager =
               createDefragCheckpointMetadataManager(dbCheckpoint, true)) {
        RDBStore newVersionCheckpointStore = (RDBStore) newVersionCheckpointMetadataManager.getStore();
        snapshotLocalDataProvider.addSnapshotVersion(newVersionCheckpointStore);
        snapshotLocalDataProvider.commit();
      }
      return localData.getVersion() - 1;
    }
  }

  private final class SnapshotDefragTask implements BackgroundTask {

    @Override
    public BackgroundTaskResult call() throws Exception {
      // Check OM leader and readiness
      if (shouldRun()) {
        triggerSnapshotDefragOnce();
      }

      return EmptyTaskResult.newResult();
    }
  }

  @VisibleForTesting
  OmMetadataManagerImpl createDefragCheckpointMetadataManager(
      DBCheckpoint checkpoint, boolean readOnly) throws IOException {
    // Defrag checkpoint DBs are transient and drop/recreate column families.
    // Generic RocksDB metrics are not useful for them and can race with CF handle
    // lifetime changes while the checkpoint is being rewritten.
    return OmMetadataManagerImpl.createCheckpointMetadataManager(
        conf, checkpoint, readOnly, false);
  }

  /**
   * Creates a new checkpoint by modifying the metadata manager from a snapshot.
   * This involves generating a temporary checkpoint and truncating specified
   * column families from the checkpoint before returning the updated metadata manager.
   *
   * @param snapshotInfo Information about the snapshot for which the checkpoint
   *                     is being created.
   * @param incrementalColumnFamilies A set of table names representing incremental
   *                                   column families to be retained in the checkpoint.
   * @return A new instance of OmMetadataManagerImpl initialized with the modified
   *         checkpoint.
   * @throws IOException If an I/O error occurs during snapshot processing,
   *                     checkpoint creation, or table operations.
   */
  @VisibleForTesting
  OmMetadataManagerImpl createCheckpoint(SnapshotInfo snapshotInfo,
      Set<String> incrementalColumnFamilies) throws IOException {
    try (UncheckedAutoCloseableSupplier<OmSnapshot> snapshot = omSnapshotManager.getActiveSnapshot(
        snapshotInfo.getVolumeName(), snapshotInfo.getBucketName(), snapshotInfo.getName())) {
      DBStore snapshotStore = snapshot.get().getMetadataManager().getStore();
      DBCheckpoint checkpoint = snapshotStore.getCheckpoint(tmpDefragDir, true);
      if (checkpoint == null) {
        deletePartialCheckpointDirs(snapshotStore.getDbLocation().getName());
        throw new IOException("Failed to create checkpoint under " + tmpDefragDir + " for snapshot: "
            + snapshotInfo.getTableKey() + " (ID: " + snapshotInfo.getSnapshotId() + ")");
      }
      Path checkpointLocation = checkpoint.getCheckpointLocation();
      boolean checkpointSuccessful = false;
      try {
        try (OmMetadataManagerImpl metadataManagerBeforeTruncate =
                 createDefragCheckpointMetadataManager(checkpoint, false)) {
          DBStore dbStore = metadataManagerBeforeTruncate.getStore();
          for (String table : metadataManagerBeforeTruncate.listTableNames()) {
            if (!incrementalColumnFamilies.contains(table)) {
              dbStore.dropTable(table);
            }
          }
        } catch (Exception e) {
          throw new IOException("Failed to prepare defrag checkpoint for snapshot: " + snapshotInfo.getSnapshotId(), e);
        }
        // This will recreate the column families in the checkpoint.
        OmMetadataManagerImpl result = createDefragCheckpointMetadataManager(checkpoint, false);
        checkpointSuccessful = true;
        return result;
      } finally {
        if (!checkpointSuccessful && Files.exists(checkpointLocation)) {
          try {
            deleteDirectory(checkpointLocation);
          } catch (IOException cleanupException) {
            LOG.error("Failed to clean up checkpoint directory {} for snapshot: {} (ID: {}). " +
                "Disk space may not be freed. Manual cleanup may be required.",
                checkpointLocation, snapshotInfo.getTableKey(), snapshotInfo.getSnapshotId(),
                cleanupException);
          }
        }
      }
    }
  }

  /**
   * Deletes checkpoint directories left behind under {@link #tmpDefragDir} for the given source
   * RocksDB name after {@link DBStore#getCheckpoint} failed to produce a checkpoint. The checkpoint
   * directory name is only known to {@link org.apache.hadoop.hdds.utils.db.RDBCheckpointManager},
   * so any leftover is located by its {@code <dbName>_} + {@code RDB_CHECKPOINT_DIR_PREFIX}
   * naming convention rather than by an exact path.
   */
  private void deletePartialCheckpointDirs(String dbName) {
    String prefix = dbName + "_" + RDB_CHECKPOINT_DIR_PREFIX;
    try (Stream<Path> entries = Files.list(Paths.get(tmpDefragDir))) {
      Iterator<Path> it = entries.iterator();
      while (it.hasNext()) {
        Path entry = it.next();
        Path fileName = entry.getFileName();
        if (fileName != null && fileName.toString().startsWith(prefix)) {
          try {
            deleteDirectory(entry);
          } catch (IOException e) {
            LOG.error("Failed to delete partial checkpoint directory {} under {}. " +
                    "Disk space may not be freed. Manual cleanup may be required.",
                entry, tmpDefragDir, e);
          }
        }
      }
    } catch (IOException e) {
      LOG.error("Failed to list entries under {} to delete partial checkpoint directories. " +
          "Disk space may not be freed. Manual cleanup may be required.", tmpDefragDir, e);
    }
  }

  /**
   * Logs disk space usage and SST file count for the given directory.
   *
   * @param label a descriptive label for the log message (e.g., "Before defrag", "After defrag")
   * @param snapshotInfo the snapshot being defragmented
   * @param dir the directory to inspect
   */
  private void logDirStats(String label, SnapshotInfo snapshotInfo, Path dir) {
    try (Stream<Path> files = Files.list(dir)) {
      long totalSize = 0;
      long sstFileCount = 0;
      long totalFileCount = 0;
      java.util.Iterator<Path> it = files.iterator();
      while (it.hasNext()) {
        Path file = it.next();
        if (Files.isRegularFile(file)) {
          long fileSize = Files.size(file);
          totalSize += fileSize;
          totalFileCount++;
          if (file.toString().endsWith(SST_FILE_EXTENSION)) {
            sstFileCount++;
          }
        }
      }
      LOG.trace("{} snapshot {} (ID: {}): dir={}, totalFiles={}, sstFiles={}, diskUsage={} bytes",
          label, snapshotInfo.getTableKey(), snapshotInfo.getSnapshotId(),
          dir, totalFileCount, sstFileCount, totalSize);
    } catch (IOException e) {
      LOG.trace("Failed to collect directory stats for {}: {}", dir, e.getMessage());
    }
  }

  private void acquireContentLock(UUID snapshotID) throws IOException {
    lockIds.clear();
    lockIds.add(snapshotID);
    OMLockDetails lockDetails = snapshotContentLocks.acquireLock(lockIds);
    if (!lockDetails.isLockAcquired()) {
      throw new IOException("Failed to acquire lock on snapshot: " + snapshotID);
    }
    LOG.debug("Acquired MultiSnapshotLocks on snapshot: {}", snapshotID);
  }

  @VisibleForTesting
  boolean checkAndDefragSnapshot(SnapshotChainManager chainManager, UUID snapshotId) throws IOException {
    SnapshotInfo snapshotInfo = SnapshotUtils.getSnapshotInfo(ozoneManager, chainManager, snapshotId);

    if (snapshotInfo.getSnapshotStatus() != SnapshotInfo.SnapshotStatus.SNAPSHOT_ACTIVE) {
      LOG.debug("Skipping defragmentation for non-active snapshot: {} (ID: {})",
          snapshotInfo.getName(), snapshotInfo.getSnapshotId());
      snapshotMetrics.incNumSnapshotDefragSnapshotSkipped();
      return false;
    }
    DefragCheckResult defragCheckResult = needsDefragmentation(snapshotInfo);
    if (!defragCheckResult.needsDefrag()) {
      snapshotMetrics.incNumSnapshotDefragSnapshotSkipped();
      int currentVersion = defragCheckResult.version();
      if (currentVersion > 0) {
        try {
          omSnapshotManager.deleteSnapshotCheckpointDirectories(snapshotId, currentVersion - 1);
        } catch (IOException | IllegalArgumentException e) {
          LOG.error("Failed to delete old checkpoint directories for snapshot: {} (ID: {})",
              snapshotInfo.getTableKey(), snapshotInfo.getSnapshotId(), e);
        }
      }
      return false;
    }
    LOG.info("Defragmenting snapshot: {} (ID: {})", snapshotInfo.getTableKey(), snapshotInfo.getSnapshotId());
    long start = Time.monotonicNow();
    // Use the nearest active path-previous snapshot. pathPreviousSnapshotId can still reference a deleted
    // snapshot until purge rewrites the chain.
    SnapshotInfo activePathPreviousSnapshot =
        SnapshotUtils.getActivePathPreviousSnapshot(ozoneManager, chainManager, snapshotInfo);
    if (activePathPreviousSnapshot != null
        && !activePathPreviousSnapshot.getSnapshotId().equals(snapshotInfo.getPathPreviousSnapshotId())) {
      LOG.info("Defragmenting {} using active path-previous {} (pathPreviousSnapshotId still points at a deleted "
              + "snapshot until purge)",
          snapshotInfo.getTableKey(), activePathPreviousSnapshot.getTableKey());
    }
    SnapshotInfo checkpointSnapshotInfo =
        activePathPreviousSnapshot == null ? snapshotInfo : activePathPreviousSnapshot;

    OmMetadataManagerImpl checkpointMetadataManager = createCheckpoint(checkpointSnapshotInfo,
        COLUMN_FAMILIES_TO_TRACK_IN_SNAPSHOT);
    Path checkpointLocation = checkpointMetadataManager.getStore().getDbLocation().toPath();
    boolean defragSuccessful = false;
    try {
      DBStore checkpointDBStore = checkpointMetadataManager.getStore();
      if (LOG.isTraceEnabled()) {
        Path snapshotDbDir = OmSnapshotManager.getSnapshotPath(
            ozoneManager.getMetadataManager(), snapshotId, defragCheckResult.version());
        logDirStats("Before defrag", snapshotInfo, snapshotDbDir);
      }
      TablePrefixInfo prefixInfo = ozoneManager.getMetadataManager().getTableBucketPrefix(snapshotInfo.getVolumeName(),
          snapshotInfo.getBucketName());
      // If there is no active path-previous snapshot, perform full defragmentation.
      boolean isFullDefrag = activePathPreviousSnapshot == null;
      long defragStart = Time.monotonicNow();
      if (isFullDefrag) {
        LOG.info("Performing full defragmentation for snapshot: {} (ID: {})", snapshotInfo.getTableKey(),
            snapshotInfo.getSnapshotId());
        try {
          performFullDefragmentation(checkpointDBStore, prefixInfo, COLUMN_FAMILIES_TO_TRACK_IN_SNAPSHOT);
          perfMetrics.setSnapshotDefragServiceFullLatencyMs(Time.monotonicNow() - defragStart);
        } catch (IOException e) {
          snapshotMetrics.incNumSnapshotFullDefragFails();
          throw e;
        }
      } else {
        LOG.info("Performing incremental defragmentation for snapshot: {} (ID: {})", snapshotInfo.getTableKey(),
            snapshotInfo.getSnapshotId());
        try {
          performIncrementalDefragmentation(checkpointSnapshotInfo, snapshotInfo, checkpointDBStore, prefixInfo,
              COLUMN_FAMILIES_TO_TRACK_IN_SNAPSHOT);
          perfMetrics.setSnapshotDefragServiceIncLatencyMs(Time.monotonicNow() - defragStart);
        } catch (IOException e) {
          snapshotMetrics.incNumSnapshotIncDefragFails();
          throw e;
        }
      }
      int previousVersion;
      // Acquire Content lock on the snapshot to ensure the contents of the table doesn't get changed.
      acquireContentLock(snapshotId);
      try {
        // Ingestion of incremental tables KeyTable/FileTable/DirectoryTable done now we need to just reingest the
        // remaining tables from the original snapshot.
        ingestNonIncrementalTables(checkpointDBStore, snapshotInfo, prefixInfo, COLUMN_FAMILIES_TO_TRACK_IN_SNAPSHOT);
        if (LOG.isTraceEnabled()) {
          logDirStats("After defrag", snapshotInfo, checkpointLocation);
        }
        checkpointMetadataManager.close();
        checkpointMetadataManager = null;
        // Switch the snapshot DB location to the new version.
        previousVersion  = atomicSwitchSnapshotDB(snapshotId, checkpointLocation);
        try {
          omSnapshotManager.deleteSnapshotCheckpointDirectories(snapshotId, previousVersion);
        } catch (IOException deleteException) {
          LOG.error("Failed to delete old checkpoint directories for snapshot: {} (ID: {})",
              snapshotInfo.getTableKey(), snapshotInfo.getSnapshotId(), deleteException);
        }
        defragSuccessful = true;
      } finally {
        snapshotContentLocks.releaseLock();
      }
      LOG.info("Completed defragmentation for snapshot: {} (ID: {}) in {} ms", snapshotInfo.getTableKey(),
          snapshotInfo.getSnapshotId(), Time.monotonicNow() - start);
      snapshotMetrics.incNumSnapshotDefrag();
      if (isFullDefrag) {
        snapshotMetrics.incNumSnapshotFullDefrag();
      } else {
        snapshotMetrics.incNumSnapshotIncDefrag();
      }
    } finally {
      if (checkpointMetadataManager != null) {
        try {
          checkpointMetadataManager.close();
        } catch (IOException closeException) {
          LOG.error("Failed to close checkpoint metadata manager for snapshot: {} (ID: {})",
              snapshotInfo.getTableKey(), snapshotInfo.getSnapshotId(), closeException);
        }
      }
      if (!defragSuccessful && checkpointLocation.toFile().exists()) {
        try {
          deleteDirectory(checkpointLocation);
          LOG.info("Cleaned up failed checkpoint directory for snapshot: {} (ID: {})",
              snapshotInfo.getTableKey(), snapshotInfo.getSnapshotId());
        } catch (IOException cleanupException) {
          LOG.error("Failed to delete checkpoint directory {} for snapshot: {} (ID: {}). " +
              "Disk space may not be freed. Manual cleanup may be required.",
              checkpointLocation, snapshotInfo.getTableKey(), snapshotInfo.getSnapshotId(), cleanupException);
        }
      }
    }
    return true;
  }

  public synchronized boolean triggerSnapshotDefragOnce() throws IOException {

    final long count = runCount.incrementAndGet();
    if (LOG.isDebugEnabled()) {
      LOG.debug("Initiating Snapshot Defragmentation Task: run # {}", count);
    }

    // Check if rocks-tools native lib is available
    if (!isRocksToolsNativeLibAvailable()) {
      LOG.warn("Rocks-tools native library is not available. " +
          "Stopping SnapshotDefragService.");
      return false;
    }

    Optional<OmSnapshotManager> snapshotManager = Optional.ofNullable(ozoneManager)
        .map(OzoneManager::getOmSnapshotManager);
    if (!snapshotManager.isPresent()) {
      LOG.debug("OmSnapshotManager not available, skipping defragmentation task");
      return false;
    }

    // Get the SnapshotChainManager to iterate through the global snapshot chain
    final SnapshotChainManager snapshotChainManager =
        ((OmMetadataManagerImpl) ozoneManager.getMetadataManager()).getSnapshotChainManager();

    // Use iterator(false) to iterate forward through the snapshot chain
    Iterator<UUID> snapshotIterator = snapshotChainManager.iterator(false);

    long snapshotLimit = snapshotLimitPerTask;
    while (snapshotLimit > 0 && running.get() && snapshotIterator.hasNext()) {
      // Get SnapshotInfo for the current snapshot in the chain.
      UUID snapshotId = snapshotIterator.next();
      try (UncheckedAutoCloseable lock = getBootstrapStateLock().acquireReadLock()) {
        if (checkAndDefragSnapshot(snapshotChainManager, snapshotId)) {
          snapshotLimit--;
          snapshotsDefraggedCount.getAndIncrement();
        }
      } catch (IOException e) {
        snapshotMetrics.incNumSnapshotDefragFails();
        LOG.error("Exception while defragmenting snapshot: {}", snapshotId, e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        LOG.error("Snapshot defragmentation task interrupted", e);
        return false;
      }
    }
    return true;
  }

  @Override
  public BackgroundTaskQueue getTasks() {
    BackgroundTaskQueue queue = new BackgroundTaskQueue();
    // TODO: Can be parallelized for different buckets
    queue.add(new SnapshotDefragTask());
    return queue;
  }

  /**
   * Returns true if the service run conditions are satisfied, false otherwise.
   */
  private boolean shouldRun() {
    if (ozoneManager == null) {
      // OzoneManager can be null for testing
      return true;
    }
    if (ozoneManager.getOmRatisServer() == null) {
      LOG.warn("OzoneManagerRatisServer is not initialized yet");
      return false;
    }
    // The service only runs if current OM node is ready
    return running.get() && ozoneManager.isRunning() &&
        ozoneManager.getVersionManager().isAllowed(OMLayoutFeature.SNAPSHOT_DEFRAG);
  }

  public AtomicLong getSnapshotsDefraggedCount() {
    return snapshotsDefraggedCount;
  }

  @Override
  public BootstrapStateHandler.Lock getBootstrapStateLock() {
    return lock;
  }

  @Override
  public void shutdown() {
    running.set(false);
    super.shutdown();
    try {
      deltaDiffComputer.close();
    } catch (IOException e) {
      LOG.error("Error while closing delta diff computer.", e);
    }
    Path tmpDirPath =  Paths.get(tmpDefragDir);
    if (tmpDirPath.toFile().exists()) {
      try {
        deleteDirectory(tmpDirPath);
      } catch (IOException e) {
        LOG.error("Failed to delete temporary directory: {}", tmpDirPath, e);
      }
    }
  }

  /**
   * Whether a snapshot needs defragmentation paired with the snapshot version evaluated,
   * used as the result of {@link #needsDefragmentation(SnapshotInfo)}.
   */
  record DefragCheckResult(boolean needsDefrag, int version) {
  }

  /**
   * The lowest key paired with the highest key of a table (null when the table is empty),
   * used to decide which key ranges to delete from a checkpoint table.
   */
  private record TableBounds(String lowest, String highest) {
  }

  /**
   * The delta SST file written for a table paired with whether it holds any delta entries,
   * used to decide if the file is ingested into the checkpoint or only deleted.
   */
  private record SpillResult(Path file, boolean hasEntries) {
  }
}
