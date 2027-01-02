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

package org.apache.hadoop.ozone.om.snapshot;

import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.leftPad;
import static org.apache.hadoop.hdds.StringUtils.getLexicographicallyHigherString;
import static org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType.CREATE;
import static org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType.DELETE;
import static org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType.MODIFY;
import static org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType.RENAME;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_OM_SNAPSHOT_LOAD_NATIVE_LIB;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_OM_SNAPSHOT_LOAD_NATIVE_LIB_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConsts.OM_KEY_PREFIX;
import static org.apache.hadoop.ozone.OzoneConsts.OZONE_URI_DELIMITER;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_DISABLE_NATIVE_LIBS;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_DISABLE_NATIVE_LIBS_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_MAX_ALLOWED_KEYS_CHANGED_PER_DIFF_JOB;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_MAX_ALLOWED_KEYS_CHANGED_PER_DIFF_JOB_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_MAX_IN_MEMORY_ENTRIES_PER_JOB;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_MAX_IN_MEMORY_ENTRIES_PER_JOB_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_OPTIMIZED_ENABLED;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_OPTIMIZED_ENABLED_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_THREAD_POOL_SIZE;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_THREAD_POOL_SIZE_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF_DEFAULT;
import static org.apache.hadoop.ozone.om.OmSnapshotManager.DELIMITER;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.DIRECTORY_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.FILE_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.KEY_TABLE;
import static org.apache.hadoop.ozone.om.lock.DAGLeveledResource.SNAPSHOT_DB_LOCK;
import static org.apache.hadoop.ozone.om.snapshot.SnapshotUtils.checkSnapshotActive;
import static org.apache.hadoop.ozone.om.snapshot.SnapshotUtils.dropColumnFamilyHandle;
import static org.apache.hadoop.ozone.om.snapshot.SnapshotUtils.getSnapshotInfo;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_ALREADY_CANCELLED_JOB;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_ALREADY_DONE_JOB;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_ALREADY_FAILED_JOB;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_FAILED;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_JOB_NOT_EXIST;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_NON_CANCELLABLE;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_SUCCEEDED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffReportOzone.getDiffReportEntry;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.CANCELLED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.DONE;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.FAILED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.IN_PROGRESS;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.NOT_FOUND;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.QUEUED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.REJECTED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.SubStatus.DIFF_REPORT_GEN;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.SubStatus.OBJECT_ID_MAP_GEN_FSO_DIR;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.SubStatus.OBJECT_ID_MAP_GEN_FSO_FILE;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.SubStatus.OBJECT_ID_MAP_GEN_OBS;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.SubStatus.PATH_RESOLUTION_FSO;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import jakarta.annotation.Nonnull;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.DoubleConsumer;
import java.util.stream.Collectors;
import javax.management.ObjectName;
import org.apache.commons.io.file.PathUtils;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.StringUtils;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.NativeLibraryNotLoadedException;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.hdds.utils.db.CodecRegistry;
import org.apache.hadoop.hdds.utils.db.ManagedRawSSTFileReader;
import org.apache.hadoop.hdds.utils.db.RDBStore;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdds.utils.db.SstFileSetReader;
import org.apache.hadoop.hdds.utils.db.StringCodec;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.TablePrefixInfo;
import org.apache.hadoop.hdds.utils.db.managed.ManagedColumnFamilyOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedRocksDB;
import org.apache.hadoop.hdds.utils.db.managed.ManagedWriteBatch;
import org.apache.hadoop.hdds.utils.db.managed.ManagedWriteOptions;
import org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffReportEntry;
import org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType;
import org.apache.hadoop.metrics2.util.MBeans;
import org.apache.hadoop.ozone.OFSPath;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmSnapshot;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotDiffJob;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.helpers.WithObjectID;
import org.apache.hadoop.ozone.om.helpers.WithParentObjectId;
import org.apache.hadoop.ozone.om.snapshot.OmSnapshotLocalDataManager.ReadableOmSnapshotLocalDataProvider;
import org.apache.hadoop.ozone.om.snapshot.db.SnapshotDiffDBDefinition;
import org.apache.hadoop.ozone.om.snapshot.diff.DagDiffSequentialReader;
import org.apache.hadoop.ozone.om.snapshot.diff.FullDiffSequentialReader;
import org.apache.hadoop.ozone.om.snapshot.diff.MergeJoinSnapDiffWriter;
import org.apache.hadoop.ozone.om.snapshot.diff.ReportWriteResult;
import org.apache.hadoop.ozone.om.snapshot.diff.SnapDiffJobStats;
import org.apache.hadoop.ozone.om.snapshot.diff.SnapDiffJobStats.Stat;
import org.apache.hadoop.ozone.om.snapshot.diff.SnapDiffJobStore;
import org.apache.hadoop.ozone.om.snapshot.diff.delta.CompositeDeltaDiffComputer;
import org.apache.hadoop.ozone.om.snapshot.diff.delta.DeltaFileComputer;
import org.apache.hadoop.ozone.om.snapshot.diff.delta.DeltaFileComputer.DeltaFile;
import org.apache.hadoop.ozone.om.snapshot.util.TableMergeIterator;
import org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse;
import org.apache.hadoop.ozone.snapshot.ListSnapshotDiffJobResponse;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffReportOzone;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.SubStatus;
import org.apache.hadoop.ozone.snapshot.SubmitSnapshotDiffResponse;
import org.apache.hadoop.ozone.util.ClosableIterator;
import org.apache.hadoop.util.Time;
import org.apache.logging.log4j.util.Strings;
import org.apache.ozone.rocksdiff.RocksDBCheckpointDiffer;
import org.apache.ratis.util.function.UncheckedAutoCloseableSupplier;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RocksDBException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Class to generate snapshot diff.
 */
@InterfaceAudience.Private
public class SnapshotDiffManager implements AutoCloseable, SnapshotDiffManagerMXBean {
  private static final String DEPENDENCY_REPORT_REASON_PREFIX = "Report is dependency ";
  private static final Logger LOG =
      LoggerFactory.getLogger(SnapshotDiffManager.class);
  private static final Map<DiffType, String> DIFF_TYPE_STRING_MAP =
      new EnumMap<>(ImmutableMap.of(DELETE, "1", MODIFY, "2", RENAME, "3", CREATE, "4"));

  private final ManagedRocksDB db;
  private final OzoneManager ozoneManager;
  private final OMMetadataManager activeOmMetadataManager;
  private final CodecRegistry codecRegistry;
  private final ManagedColumnFamilyOptions familyOptions;
  private final ColumnFamilyHandle snapDiffReportCfh;
  private final ColumnFamilyHandle snapDiffPurgedJobCfh;
  // TODO: [SNAPSHOT] Use different wait time based of job status.
  private final long defaultWaitTime;
  private final long maxAllowedKeyChangesForASnapDiff;

  /**
   * Global table to keep the diff report. Each key is prefixed by the jobID
   * to improve look up and clean up.
   * Note that byte array is used to reduce the unnecessary serialization and
   * deserialization during intermediate steps.
   */
  private final PersistentMap<byte[], byte[]> snapDiffReportTable;

  /**
   * Contains all the snap diff jobs which are either queued, in_progress or
   * done. This table is used to make sure that there is only single job for
   * similar type of request at any point of time.
   */
  private final PersistentMap<String, SnapshotDiffJob> snapDiffJobTable;
  private final ExecutorService snapDiffExecutor;
  private ObjectName snapshotDiffManagerBeanName;

  /**
   * Directory to keep hardlinks of SST files for a snapDiff job temporarily.
   * It is to make sure that SST files don't get deleted for the in_progress
   * job/s as part of compaction DAG and SST file pruning
   * {@link RocksDBCheckpointDiffer#pruneOlderSnapshotsWithCompactionHistory}.
   */
  private final String sstBackupDirForSnapDiffJobs;

  private final boolean snapshotForceFullDiff;

  private final boolean diffDisableNativeLibs;

  private final boolean optimizedSnapshotDiffEnabled;

  private final int maxInMemoryEntriesPerJob;

  private final boolean isNativeLibsLoaded;

  private final BiFunction<SnapshotInfo, SnapshotInfo, String>
      generateSnapDiffJobKey =
          (SnapshotInfo fromSnapshotInfo, SnapshotInfo toSnapshotInfo) ->
              fromSnapshotInfo.getSnapshotId() + DELIMITER +
                  toSnapshotInfo.getSnapshotId();

  @SuppressWarnings("parameternumber")
  public SnapshotDiffManager(ManagedRocksDB db,
                             OzoneManager ozoneManager,
                             ColumnFamilyHandle snapDiffJobCfh,
                             ColumnFamilyHandle snapDiffReportCfh,
                             ColumnFamilyHandle snapDiffPurgedJobCfh,
                             ManagedColumnFamilyOptions familyOptions,
                             CodecRegistry codecRegistry) {
    this.db = db;
    this.ozoneManager = ozoneManager;
    this.activeOmMetadataManager = ozoneManager.getMetadataManager();
    this.familyOptions = familyOptions;
    this.codecRegistry = codecRegistry;
    this.snapDiffReportCfh = snapDiffReportCfh;
    this.snapDiffPurgedJobCfh = snapDiffPurgedJobCfh;
    this.defaultWaitTime = ozoneManager.getConfiguration().getTimeDuration(
        OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME,
        OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME_DEFAULT,
        TimeUnit.MILLISECONDS
    );

    this.snapshotForceFullDiff = ozoneManager.getConfiguration().getBoolean(
        OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF,
        OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF_DEFAULT);

    this.diffDisableNativeLibs = ozoneManager.getConfiguration().getBoolean(
        OZONE_OM_SNAPSHOT_DIFF_DISABLE_NATIVE_LIBS,
        OZONE_OM_SNAPSHOT_DIFF_DISABLE_NATIVE_LIBS_DEFAULT);

    this.optimizedSnapshotDiffEnabled = ozoneManager.getConfiguration().getBoolean(
        OZONE_OM_SNAPSHOT_DIFF_OPTIMIZED_ENABLED,
        OZONE_OM_SNAPSHOT_DIFF_OPTIMIZED_ENABLED_DEFAULT);

    this.maxInMemoryEntriesPerJob = ozoneManager.getConfiguration().getInt(
        OZONE_OM_SNAPSHOT_DIFF_MAX_IN_MEMORY_ENTRIES_PER_JOB,
        OZONE_OM_SNAPSHOT_DIFF_MAX_IN_MEMORY_ENTRIES_PER_JOB_DEFAULT);

    this.maxAllowedKeyChangesForASnapDiff = ozoneManager.getConfiguration()
        .getLong(
            OZONE_OM_SNAPSHOT_DIFF_MAX_ALLOWED_KEYS_CHANGED_PER_DIFF_JOB,
            OZONE_OM_SNAPSHOT_DIFF_MAX_ALLOWED_KEYS_CHANGED_PER_DIFF_JOB_DEFAULT
        );

    int threadPoolSize = ozoneManager.getConfiguration().getInt(
        OZONE_OM_SNAPSHOT_DIFF_THREAD_POOL_SIZE,
        OZONE_OM_SNAPSHOT_DIFF_THREAD_POOL_SIZE_DEFAULT
    );

    this.snapDiffJobTable = new RocksDbPersistentMap<>(db,
        snapDiffJobCfh,
        codecRegistry,
        String.class,
        SnapshotDiffJob.class);

    this.snapDiffReportTable = new RocksDbPersistentMap<>(db,
        snapDiffReportCfh,
        codecRegistry,
        byte[].class,
        byte[].class);

    this.snapDiffExecutor = new ThreadPoolExecutor(threadPoolSize,
        threadPoolSize,
        0,
        TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(threadPoolSize),
        new ThreadFactoryBuilder()
            .setNameFormat(ozoneManager.getThreadNamePrefix() +
                "snapshot-diff-job-thread-id-%d")
            .build()
    );

    RDBStore rdbStore = (RDBStore) ozoneManager.getMetadataManager().getStore();
    Objects.requireNonNull(rdbStore, "DBStore can't be null.");
    Path path = Paths.get(rdbStore.getSnapshotMetadataDir(), "snapDiff");
    createEmptySnapDiffDir(path);
    this.sstBackupDirForSnapDiffJobs = path.toString();

    this.isNativeLibsLoaded = initNativeLibraryForEfficientDiff(ozoneManager.getConfiguration());

    // Ideally, loadJobsOnStartUp should run only on OM node, since SnapDiff
    // is not HA currently and running this on all the nodes would be
    // inefficient. Especially, when OM node restarts and loses its leadership.
    // However, it is hard to determine if node is leader node because consensus
    // happens inside Ratis. We can add something like Awaitility.wait() here
    // but that is not foolproof either.
    // Hence, we decided that it is OK to let this run on all the OM nodes for
    // now knowing that it would be inefficient.
    // When SnapshotDiffManager loads for very first time, loadJobsOnStartUp
    // will be no-ops for all the nodes. In subsequent restarts or upgrades,
    // it would run on the current leader and most like on previous leader only.
    // When we build snapDiff HA aware, we will revisit this.
    // Details: https://github.com/apache/ozone/pull/4438#discussion_r1149788226
    this.loadJobsOnStartUp();
    this.registerMXBean();
  }

  @VisibleForTesting
  public PersistentMap<String, SnapshotDiffJob> getSnapDiffJobTable() {
    return snapDiffJobTable;
  }

  private boolean initNativeLibraryForEfficientDiff(final OzoneConfiguration conf) {
    if (conf.getBoolean(OZONE_OM_SNAPSHOT_LOAD_NATIVE_LIB, OZONE_OM_SNAPSHOT_LOAD_NATIVE_LIB_DEFAULT)) {
      try {
        return ManagedRawSSTFileReader.loadLibrary();
      } catch (NativeLibraryNotLoadedException e) {
        LOG.warn("Native Library for raw sst file reading loading failed." +
            " Fallback to performing a full diff instead. {}", e.getMessage());
        return false;
      }
    }
    return false;
  }

  /**
   * Creates an empty dir. If directory exists, it deletes that and then
   * creates new one otherwise just create a new dir.
   * Throws IllegalStateException if, couldn't delete the existing
   * directory or fails to create it.
   * <p>
   * We delete existing dir is to remove all hardlinks and free up the space
   * if there were any created by previous snapDiff job and were not removed
   * because of any failure.
   */
  private void createEmptySnapDiffDir(Path path) {
    try {
      if (Files.exists(path)) {
        PathUtils.deleteDirectory(path);
      }
      Files.createDirectories(path);
    } catch (IOException e) {
      throw new IllegalStateException("Couldn't delete existing or create new" +
          " directory for:" + path, e);
    }

    // Create readme file.
    Path readmePath = Paths.get(path.toString(), "_README.txt");
    File readmeFile = new File(readmePath.toString());
    if (!readmeFile.exists()) {
      try (BufferedWriter bw = Files.newBufferedWriter(
          readmePath, StandardOpenOption.CREATE)) {
        bw.write("This directory is used to store SST files needed to" +
            " generate snap diff report for a particular job.\n" +
            " DO NOT add, change or delete any files in this directory" +
            " unless you know what you are doing.\n");
      } catch (IOException ignored) {
      }
    }
  }

  public static String getReportKeyForIndex(String jobId, String index) {
    return jobId + DELIMITER + index;
  }

  static String getIndexFromReportKey(String reportKey) {
    return reportKey.substring(reportKey.lastIndexOf(DELIMITER) + 1);
  }

  /**
   * Gets the report key for a particular index of snapshot diff job.
   * The order in which snap-diff should be applied
   *   1. Delete diffs
   *   2. Rename diffs
   *   3. Create diffs
   *   4. Modified diffs
   *
   * Consider the following scenario
   *
   * 1. File "A" is created.
   *   2. File "B" is created.
   *   3. File "C" is created.
   *   Snapshot "1" is taken.
   *
   * Case 1:
   *   1. File "A" is deleted.
   *   2. File "B" is renamed to "A".
   *   Snapshot "2" is taken.
   *
   *   Snapshot diff should be applied in the following order:
   *     1. Delete "A"
   *     2. Rename "B" to "A"
   *
   * Case 2:
   *   1. File "B" is renamed to "C".
   *   2. File "B" is created.
   *   Snapshot "2" is taken.
   *
   *   Snapshot diff should be applied in the following order:
   *     1. Rename "B" to "C"
   *     2. Create "B"
   */
  public static String getReportKeyForIndex(String jobId, DiffType diffType, long index) {
    return getReportKeyForIndex(jobId, DIFF_TYPE_STRING_MAP.get(diffType) + leftPad(String.valueOf(index), 20, '0'));
  }

  public CancelSnapshotDiffResponse cancelSnapshotDiff(
      final String volumeName,
      final String bucketName,
      final String fromSnapshotName,
      final String toSnapshotName
  ) throws IOException {
    SnapshotInfo fsInfo =
        getSnapshotInfo(ozoneManager, volumeName, bucketName, fromSnapshotName);
    SnapshotInfo tsInfo =
        getSnapshotInfo(ozoneManager, volumeName, bucketName, toSnapshotName);

    String diffJobKey = generateSnapDiffJobKey.apply(fsInfo, tsInfo);
    SnapshotDiffJob diffJob = snapDiffJobTable.get(diffJobKey);

    if (diffJob == null) {
      return new CancelSnapshotDiffResponse(CANCEL_JOB_NOT_EXIST.getMessage());
    }

    String reason;
    switch (diffJob.getStatus()) {
    case  IN_PROGRESS:
      try {
        updateJobStatus(diffJobKey, IN_PROGRESS, CANCELLED);
        getSnapDiffMetrics().incNumJobsCancelled();
        reason = CANCEL_SUCCEEDED.getMessage();
      } catch (IllegalStateException exception) {
        LOG.warn("Failed to update the job status.", exception);
        reason = CANCEL_FAILED.getMessage();
      }
      break;
    case DONE:
      reason = CANCEL_ALREADY_DONE_JOB.getMessage();
      break;
    case CANCELLED:
      reason = CANCEL_ALREADY_CANCELLED_JOB.getMessage();
      break;
    case FAILED:
      reason = CANCEL_ALREADY_FAILED_JOB.getMessage();
      break;
    default:
      reason = CANCEL_NON_CANCELLABLE.getMessage() +
          "Current status: " + diffJob.getStatus();
      break;
    }
    return new CancelSnapshotDiffResponse(reason);
  }

  /**
   * Submits a snap diff task to the executor. Once the task stopped writing, the report of its job is queued for
   * cleanup unless the job is still in progress or done.
   *
   * @throws RejectedExecutionException if the executor cannot accept the task.
   */
  private void executeJob(String jobKey, String jobId, Runnable job) {
    snapDiffExecutor.execute(() -> {
      try {
        job.run();
      } finally {
        SnapshotDiffJob diffJob = snapDiffJobTable.get(jobKey);
        if (!(diffJob != null && diffJob.getJobId().equals(jobId) &&
            (diffJob.getStatus() == IN_PROGRESS || diffJob.getStatus() == DONE))) {
          enqueueSnapshotDiffReportCleanup(jobId, 0L);
        }
      }
    });
  }

  public ListSnapshotDiffJobResponse getSnapshotDiffJobList(
      String volumeName,
      String bucketName,
      String jobStatus,
      boolean listAllStatus,
      String prevDiffJob,
      int maxEntries) throws IOException {
    List<SnapshotDiffJob> jobs = new ArrayList<>();
    String lastSnapshotDiffJob = null;

    try (ClosableIterator<Map.Entry<String, SnapshotDiffJob>> iterator =
             snapDiffJobTable.iterator(Optional.ofNullable(prevDiffJob), Optional.empty())) {
      Map.Entry<String, SnapshotDiffJob> entry = null;
      while (iterator.hasNext() && jobs.size() < maxEntries) {
        entry = iterator.next();
        SnapshotDiffJob snapshotDiffJob = entry.getValue();
        if (Objects.equals(prevDiffJob, entry.getKey())) {
          continue;
        }

        if (Objects.equals(snapshotDiffJob.getVolume(), volumeName) &&
            Objects.equals(snapshotDiffJob.getBucket(), bucketName)) {
          if (listAllStatus) {
            jobs.add(snapshotDiffJob);
          } else if (Objects.equals(snapshotDiffJob.getStatus(), getJobStatus(jobStatus))) {
            jobs.add(snapshotDiffJob);
          }
        }
      }

      // If maxEntries are populated and list still has more entries,
      // set the continuation token for the next page request otherwise null.
      if (iterator.hasNext()) {
        assert entry != null;
        lastSnapshotDiffJob = entry.getKey();
      }
    }

    return new ListSnapshotDiffJobResponse(jobs, lastSnapshotDiffJob);
  }

  private JobStatus getJobStatus(String jobStatus)
      throws IOException {
    try {
      return JobStatus.valueOf(jobStatus.toUpperCase());
    } catch (IllegalArgumentException ex) {
      LOG.info(ex.toString());
      throw new IOException("Invalid job status: " + jobStatus);
    }
  }

  @SuppressWarnings("parameternumber")
  @Deprecated
  public SnapshotDiffResponse getSnapshotDiffReport(
      final String volumeName,
      final String bucketName,
      final String fromSnapshotName,
      final String toSnapshotName,
      final String index,
      final int pageSize,
      final boolean forceFullDiff,
      final boolean disableNativeDiff
  ) throws IOException {

    SnapshotInfo fsInfo = getSnapshotInfo(ozoneManager,
        volumeName, bucketName, fromSnapshotName);
    SnapshotInfo tsInfo = getSnapshotInfo(ozoneManager,
        volumeName, bucketName, toSnapshotName);

    String snapDiffJobKey = generateSnapDiffJobKey.apply(fsInfo, tsInfo);

    SnapshotDiffJob snapDiffJob = getSnapDiffReportStatus(snapDiffJobKey,
        volumeName, bucketName, fromSnapshotName, toSnapshotName,
        forceFullDiff, disableNativeDiff, false);

    OFSPath snapshotRoot = getSnapshotRootPath(volumeName, bucketName);

    switch (snapDiffJob.getStatus()) {
    case QUEUED:
      return submitSnapDiffJob(snapDiffJobKey, volumeName, bucketName,
          fromSnapshotName, toSnapshotName, index, pageSize, forceFullDiff,
          disableNativeDiff);
    case IN_PROGRESS:
      SnapshotDiffResponse response = new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName, bucketName,
              fromSnapshotName, toSnapshotName,
              new ArrayList<>(), null), IN_PROGRESS, defaultWaitTime);
      response.setSubStatus(snapDiffJob.getSubStatus());
      response.setProgressPercent(snapDiffJob.getKeysProcessedPct());
      return response;
    case FAILED:
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName,
              bucketName, fromSnapshotName, toSnapshotName, new ArrayList<>(),
              null),
          FAILED,
          // waitTime is equal to clean up internal. After that job will be
          // removed and client can retry.
          ozoneManager.getOmSnapshotManager().getDiffCleanupServiceInterval(),
          snapDiffJob.getReason());
    case DONE:
      SnapshotDiffReportOzone report = createPageResponse(snapDiffJob, volumeName, bucketName,
          fromSnapshotName, toSnapshotName, index, pageSize);
      return new SnapshotDiffResponse(report, DONE, 0L);
    case REJECTED:
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName,
              bucketName, fromSnapshotName, toSnapshotName, new ArrayList<>(),
              null),
          REJECTED, defaultWaitTime);
    case CANCELLED:
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName,
              bucketName, fromSnapshotName, toSnapshotName, new ArrayList<>(),
              null),
          CANCELLED, 0L);
    default:
      throw new IllegalStateException("Unknown snapshot job status: " +
          snapDiffJob.getStatus());
    }
  }

  public SnapshotDiffResponse getSnapshotDiffReport(
      final String volumeName,
      final String bucketName,
      final String fromSnapshotName,
      final String toSnapshotName,
      final String index,
      final int pageSize
  ) throws IOException {

    SnapshotInfo fsInfo = getSnapshotInfo(ozoneManager,
        volumeName, bucketName, fromSnapshotName);
    SnapshotInfo tsInfo = getSnapshotInfo(ozoneManager,
        volumeName, bucketName, toSnapshotName);

    String snapDiffJobKey = generateSnapDiffJobKey.apply(fsInfo, tsInfo);
    SnapshotDiffJob snapDiffJob = snapDiffJobTable.get(snapDiffJobKey);
    OFSPath snapshotRoot = getSnapshotRootPath(volumeName, bucketName);

    if (snapDiffJob == null) {
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName, bucketName,
              fromSnapshotName, toSnapshotName,
              new ArrayList<>(), null), NOT_FOUND, defaultWaitTime);
    }

    switch (snapDiffJob.getStatus()) {
    case QUEUED:
    case REJECTED:
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName,
              bucketName, fromSnapshotName, toSnapshotName, new ArrayList<>(),
              null),
          snapDiffJob.getStatus(), defaultWaitTime);
    case IN_PROGRESS:
      SnapshotDiffResponse response = new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName, bucketName,
              fromSnapshotName, toSnapshotName,
              new ArrayList<>(), null), IN_PROGRESS, defaultWaitTime);
      response.setSubStatus(snapDiffJob.getSubStatus());
      response.setProgressPercent(snapDiffJob.getKeysProcessedPct());
      return response;
    case FAILED:
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName,
              bucketName, fromSnapshotName, toSnapshotName, new ArrayList<>(),
              null), FAILED,
          // waitTime is equal to clean up internal. After that job will be
          // removed and client can retry.
          ozoneManager.getOmSnapshotManager().getDiffCleanupServiceInterval(),
          snapDiffJob.getReason());
    case DONE:
      SnapshotDiffReportOzone report = createPageResponse(snapDiffJob, volumeName, bucketName,
          fromSnapshotName, toSnapshotName, index, pageSize);
      return new SnapshotDiffResponse(report, DONE, 0L, snapDiffJob.getReason());
    case CANCELLED:
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName,
              bucketName, fromSnapshotName, toSnapshotName, new ArrayList<>(),
              null),
          CANCELLED, 0L);
    default:
      throw new IllegalStateException("Unknown snapshot job status: " +
          snapDiffJob.getStatus());
    }
  }

  public synchronized SubmitSnapshotDiffResponse submitSnapshotDiff(
      final String volumeName,
      final String bucketName,
      final String fromSnapshotName,
      final String toSnapshotName,
      final boolean forceFullDiff,
      final boolean disableNativeDiff,
      final boolean orderedReport
  ) throws IOException {
    SnapshotInfo fsInfo = getSnapshotInfo(ozoneManager,
        volumeName, bucketName, fromSnapshotName);
    SnapshotInfo tsInfo = getSnapshotInfo(ozoneManager,
        volumeName, bucketName, toSnapshotName);

    String snapDiffJobKey = generateSnapDiffJobKey.apply(fsInfo, tsInfo);

    if (orderedReport && !optimizedSnapshotDiffEnabled) {
      LOG.info("Ignoring ordered report request for volume: {}, bucket: {} because optimized "
          + "snapshot diff is disabled.", volumeName, bucketName);
    }
    final boolean effectiveOrderedReport = optimizedSnapshotDiffEnabled && orderedReport;

    SnapshotDiffJob snapDiffJob = getSnapDiffReportStatus(snapDiffJobKey,
        volumeName, bucketName, fromSnapshotName, toSnapshotName,
        forceFullDiff, disableNativeDiff, effectiveOrderedReport);

    JobStatus prevStatus = snapDiffJob.getStatus();
    String prevReason = snapDiffJob.getReason();
    if (isEmpty(prevReason) || prevReason.startsWith(DEPENDENCY_REPORT_REASON_PREFIX)) {
      prevReason = null;
    }
    String jobId = snapDiffJob.getJobId();
    boolean createNewJob = false;
    boolean submitJob = false;
    boolean isFso = getBucketLayout(volumeName, bucketName, activeOmMetadataManager).isFileSystemOptimized();
    String responseMsg = "";

    if (prevStatus == FAILED || prevStatus == REJECTED || prevStatus == CANCELLED) {
      createNewJob = true;
      submitJob = true;
    } else if ((prevStatus == QUEUED || prevStatus == DONE) &&
        isFso && effectiveOrderedReport && !snapDiffJob.isOrderedReport()) {
      createNewJob = true;
      submitJob = true;
      responseMsg = "Previous snapshot diff attempt found with an unordered report. Status: " + prevStatus
          + ".\nSubmitting a new job with ordered report. Please retry after " + defaultWaitTime +
          " ms using --get-report option to get the report.\n";
    } else if (prevStatus == QUEUED) {
      submitJob = true;
    }

    if (createNewJob) {
      jobId = createSnapDiffJob(snapDiffJobKey, volumeName, bucketName, fromSnapshotName,
          toSnapshotName, forceFullDiff, disableNativeDiff, effectiveOrderedReport, QUEUED,
          snapDiffJob);
    }
    final String submitJobId = jobId;

    if (submitJob) {
      LOG.info("Submitting snapshot diff generation request for" +
              " volume: {}, bucket: {}, fromSnapshot: {} and toSnapshot: {}",
          volumeName, bucketName, fromSnapshotName, toSnapshotName);
      try {
        updateJobStatus(snapDiffJobKey, QUEUED, IN_PROGRESS);
        executeJob(snapDiffJobKey, submitJobId, () -> generateSnapshotDiffReport(snapDiffJobKey, submitJobId,
            volumeName, bucketName, fromSnapshotName, toSnapshotName,
            forceFullDiff, disableNativeDiff, effectiveOrderedReport));
      } catch (RejectedExecutionException exception) {
        updateJobStatus(snapDiffJobKey, IN_PROGRESS, REJECTED);
        getSnapDiffMetrics().incNumJobsRejected();
        LOG.warn("Exceeded the snapDiff parallel requests processing " +
            "limit. Rejecting the snapDiff job: {}.", snapDiffJobKey);
        responseMsg = "Snapshot diff job was rejected because parallel processing of " +
            "snap diff jobs exceeded the limit. Please try again in " + defaultWaitTime + " ms.";
      } catch (Exception exception) {
        updateJobStatusToFailed(snapDiffJobKey, exception.getMessage());
        LOG.error("Snapshot diff job: {} failed.", snapDiffJobKey, exception);
        responseMsg = "Snapshot diff job submission failed. Reason: " + exception.getMessage();
      }
    }
    if (!isEmpty(responseMsg)) {
      return new SubmitSnapshotDiffResponse(responseMsg);
    }
    return new SubmitSnapshotDiffResponse(defaultWaitTime, prevStatus, prevReason);
  }

  @Nonnull
  public OFSPath getSnapshotRootPath(String volume, String bucket) {
    org.apache.hadoop.fs.Path bucketPath = new org.apache.hadoop.fs.Path(
        OZONE_URI_DELIMITER + volume + OZONE_URI_DELIMITER + bucket);
    return new OFSPath(bucketPath, ozoneManager.getConfiguration());
  }

  @VisibleForTesting
  SnapshotDiffReportOzone createPageResponse(
      final SnapshotDiffJob snapDiffJob,
      final String volumeName,
      final String bucketName,
      final String fromSnapshotName,
      final String toSnapshotName,
      final String index,
      final int pageSize
  ) throws IOException {
    if (!isBlank(index) && !index.startsWith("0")) {
      if (DIFF_TYPE_STRING_MAP.values().stream().noneMatch(index::startsWith)) {
        throw new IOException("Token " + index + " has invalid prefix. Valid prefixes: "
            + DIFF_TYPE_STRING_MAP.values().stream().map(String::valueOf).collect(Collectors.joining(",")));
      }
    }

    int idx;
    if (isBlank(index)) {
      idx = 0;
    } else {
      String idxString = index.startsWith("0") ? index : index.substring(1);
      try {
        idx = Integer.parseInt(idxString);
      } catch (NumberFormatException e) {
        throw new IOException("Token " + index + " has invalid numeric part: " + idxString +
            ". It should be a valid integer.", e);
      }
    }
    if (idx < 0 ||
        (snapDiffJob.getTotalDiffEntries() > 0 && idx >= snapDiffJob.getTotalDiffEntries()) ||
        pageSize <= 0) {
      throw new IOException(String.format(
          "Index (given: %d) should be a number >= 0 and < totalDiffEntries: " +
              "%d. Page size (given: %d) should be a positive number > 0.",
          idx, snapDiffJob.getTotalDiffEntries(), pageSize));
    }

    OFSPath path = getSnapshotRootPath(volumeName, bucketName);

    DiffReportPage pageResponse = createPageResponse(snapDiffJob, index, pageSize);
    List<DiffReportEntry> diffReportList = pageResponse.entries();
    String tokenString = pageResponse.nextToken();

    return new SnapshotDiffReportOzone(path.toString(), volumeName, bucketName,
        fromSnapshotName, toSnapshotName, diffReportList, tokenString);
  }

  DiffReportPage createPageResponse(
      final SnapshotDiffJob snapDiffJob,
      final String index,
      final int pageSize
  ) throws IOException {
    List<DiffReportEntry> diffReportList = new ArrayList<>();

    byte[] lowerIndex = codecRegistry.asRawData(getReportKeyForIndex(
        snapDiffJob.getJobId(), index));
    String highestPossiblePrefix =
        StringUtils.getLexicographicallyHigherString(DIFF_TYPE_STRING_MAP.values().stream()
            .max(String::compareTo).get());
    byte[] upperIndex = codecRegistry.asRawData(getReportKeyForIndex(snapDiffJob.getJobId(), highestPossiblePrefix));
    try (ClosableIterator<Map.Entry<byte[], byte[]>> iterator =
             snapDiffReportTable.iterator(Optional.of(lowerIndex), Optional.of(upperIndex))) {
      int itemsFetched = 0;
      String pageLastKey = "";
      while (iterator.hasNext() && itemsFetched < pageSize) {
        Map.Entry<byte[], byte[]> entry = iterator.next();
        pageLastKey = StringCodec.get().fromPersistedFormat(entry.getKey());
        byte[] bytes = entry.getValue();
        diffReportList.add(codecRegistry.asObject(bytes, DiffReportEntry.class));
        itemsFetched += 1;
      }
      // Next token
      String nextTokenString = iterator.hasNext() ?
          getIndexFromReportKey(StringCodec.get().fromPersistedFormat(iterator.next().getKey())) : null;

      checkReportsIntegrity(snapDiffJob, pageLastKey, nextTokenString == null);
      return new DiffReportPage(diffReportList, nextTokenString);
    }


  }

  /**
   * Check that total number of entries after creating the last page matches
   * that the total number of entries set after the diff report generation.
   * If check fails, it marks the job failed so that it is GC-ed by clean up
   * service and throws the exception to client.
   */
  @VisibleForTesting
  void checkReportsIntegrity(final SnapshotDiffJob diffJob,
                             final String largestPageIndex,
                             boolean lastPage) throws IOException {
    // For last page check last entry returned if the largest entry key equals the largest key stored in the job entry.
    if (lastPage && (diffJob.getLargestEntryKey() == null || !diffJob.getLargestEntryKey().equals(largestPageIndex))) {
      LOG.error("Expected last entry: {} but found " +
              "Largest Page entry: {}", diffJob.getLargestEntryKey(), largestPageIndex);
      updateJobStatus(diffJob.getJobId(), DONE, FAILED);
      throw new IOException("Report integrity check failed. Retry after: " +
          ozoneManager.getOmSnapshotManager().getDiffCleanupServiceInterval());
    }
  }

  @SuppressWarnings("parameternumber")
  @Deprecated
  private synchronized SnapshotDiffResponse submitSnapDiffJob(
      final String jobKey,
      final String volume,
      final String bucket,
      final String fromSnapshot,
      final String toSnapshot,
      final String index,
      final int pageSize,
      final boolean forceFullDiff,
      final boolean disableNativeDiff
  ) throws IOException {

    SnapshotDiffJob snapDiffJob = snapDiffJobTable.get(jobKey);

    OFSPath snapshotRoot = getSnapshotRootPath(volume, bucket);

    // This is only possible if another thread tried to submit the request,
    // and it got rejected. In this scenario, return the Rejected job status
    // with wait time.
    if (snapDiffJob == null) {
      LOG.info("Snap diff job has been removed for volume: {}, " +
          "bucket: {}, fromSnapshot: {} and toSnapshot: {}.",
          volume, bucket, fromSnapshot, toSnapshot);
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(),
              volume, bucket, fromSnapshot, toSnapshot, new ArrayList<>(),
              null), REJECTED, defaultWaitTime);
    }

    // Check again that request is still in queued status. If it is not queued,
    // return the response accordingly for early return.
    if (snapDiffJob.getStatus() != QUEUED) {
      // Same request is submitted by another thread and already completed.
      if (snapDiffJob.getStatus() == DONE) {
        SnapshotDiffReportOzone report = createPageResponse(snapDiffJob, volume,
            bucket, fromSnapshot, toSnapshot, index, pageSize);
        return new SnapshotDiffResponse(report, DONE, 0L);
      } else {
        // Otherwise, return the same status as in DB with wait time.
        return new SnapshotDiffResponse(
            new SnapshotDiffReportOzone(snapshotRoot.toString(), volume, bucket,
                fromSnapshot, toSnapshot, new ArrayList<>(), null),
            snapDiffJob.getStatus(), defaultWaitTime);
      }
    }

    return submitSnapDiffJob(jobKey, snapDiffJob.getJobId(), volume, bucket,
        fromSnapshot, toSnapshot, forceFullDiff, disableNativeDiff, false);
  }

  @SuppressWarnings("parameternumber")
  private synchronized SnapshotDiffResponse submitSnapDiffJob(
      final String jobKey,
      final String jobId,
      final String volumeName,
      final String bucketName,
      final String fromSnapshotName,
      final String toSnapshotName,
      final boolean forceFullDiff,
      final boolean disableNativeDiff,
      boolean orderedReport) {

    LOG.info("Submitting snap diff report generation request for" +
            " volume: {}, bucket: {}, fromSnapshot: {} and toSnapshot: {}",
        volumeName, bucketName, fromSnapshotName, toSnapshotName);

    OFSPath snapshotRoot = getSnapshotRootPath(volumeName, bucketName);

    // Submit the request to the executor if job is still in queued status.
    // If executor cannot take any more job, remove the job form DB and return
    // the Rejected Job status with wait time.
    try {
      updateJobStatus(jobKey, QUEUED, IN_PROGRESS);
      executeJob(jobKey, jobId, () -> generateSnapshotDiffReport(jobKey, jobId,
          volumeName, bucketName, fromSnapshotName, toSnapshotName,
          forceFullDiff, disableNativeDiff, orderedReport));
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName,
              bucketName, fromSnapshotName, toSnapshotName, new ArrayList<>(),
              null),
          IN_PROGRESS, defaultWaitTime);
    } catch (RejectedExecutionException exception) {
      // Remove the entry from job table so that client can retry.
      // If entry is not removed, client has to wait till cleanup service
      // removes the entry even tho there are resources to execute the request
      // before the cleanup kicks in.
      snapDiffJobTable.remove(jobKey);
      getSnapDiffMetrics().incNumJobsRejected();
      LOG.info("Exceeded the snapDiff parallel requests progressing " +
          "limit. Removed the jobKey: {}. Please retry after {}.",
          jobKey, defaultWaitTime);
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName,
              bucketName, fromSnapshotName, toSnapshotName, new ArrayList<>(),
              null),
          REJECTED, defaultWaitTime);
    } catch (Exception exception) {
      // Remove the entry from job table as well.
      snapDiffJobTable.remove(jobKey);
      LOG.error("Failure in job submission to the executor. Removed the" +
              " jobKey: {}.", jobKey, exception);
      return new SnapshotDiffResponse(
          new SnapshotDiffReportOzone(snapshotRoot.toString(), volumeName,
              bucketName, fromSnapshotName, toSnapshotName, new ArrayList<>(),
              null),
          FAILED, defaultWaitTime);
    }
  }

  @SuppressWarnings("parameternumber")
  private synchronized SnapshotDiffJob getSnapDiffReportStatus(
      String jobKey,
      String volumeName,
      String bucketName,
      String fromSnapshotName,
      String toSnapshotName,
      boolean forceFullDiff,
      boolean disableNativeDiff,
      boolean orderedReport) {
    SnapshotDiffJob snapDiffJob = snapDiffJobTable.get(jobKey);

    if (snapDiffJob == null) {
      createSnapDiffJob(jobKey, volumeName, bucketName, fromSnapshotName, toSnapshotName,
          forceFullDiff, disableNativeDiff, orderedReport, QUEUED, null);
      snapDiffJob = snapDiffJobTable.get(jobKey);
    }

    return snapDiffJob;
  }

  @SuppressWarnings("parameternumber")
  private synchronized String createSnapDiffJob(String jobKey,
                                                String volumeName,
                                                String bucketName,
                                                String fromSnapshotName,
                                                String toSnapshotName,
                                                boolean forceFullDiff,
                                                boolean disableNativeDiff,
                                                boolean orderedReport,
                                                JobStatus jobStatus,
                                                SnapshotDiffJob previousJob) {
    if (previousJob != null) {
      enqueueSnapshotDiffReportCleanup(previousJob.getJobId(), previousJob.getTotalDiffEntries());
    }
    String jobId = UUID.randomUUID().toString();
    SnapshotDiffJob snapDiffJob = new SnapshotDiffJob(System.currentTimeMillis(), jobId,
        jobStatus, volumeName, bucketName, fromSnapshotName, toSnapshotName, forceFullDiff,
        disableNativeDiff, 0L, null, 0.0, null);
    snapDiffJob.setOrderedReport(orderedReport);
    snapDiffJobTable.put(jobKey, snapDiffJob);
    return jobId;
  }

  private void enqueueSnapshotDiffReportCleanup(String jobId, long totalDiffEntries) {
    if (isEmpty(jobId)) {
      return;
    }
    try {
      db.get().put(snapDiffPurgedJobCfh,
          codecRegistry.asRawData(jobId),
          codecRegistry.asRawData(totalDiffEntries));
    } catch (IOException | RocksDBException exception) {
      LOG.warn("Failed to enqueue snapshot diff report cleanup for jobId: {}.",
          jobId, exception);
    }
  }

  @VisibleForTesting
  boolean areDiffJobAndSnapshotsActive(
      final String volumeName, final String bucketName,
      final String fromSnapshotName, final String toSnapshotName, final String jobId)
      throws IOException {
    SnapshotInfo fromSnapInfo = getSnapshotInfo(ozoneManager, volumeName,
        bucketName, fromSnapshotName);
    SnapshotInfo toSnapInfo = getSnapshotInfo(ozoneManager, volumeName,
        bucketName, toSnapshotName);

    String jobKey = generateSnapDiffJobKey.apply(fromSnapInfo, toSnapInfo);
    SnapshotDiffJob diffJob = snapDiffJobTable.get(jobKey);
    // The job key is reused by a resubmitted job, so a task of a superseded job must not take over the new job.
    if (diffJob == null || !diffJob.getJobId().equals(jobId) || diffJob.getStatus() == CANCELLED) {
      return false;
    }
    checkSnapshotActive(fromSnapInfo, false);
    checkSnapshotActive(toSnapInfo, false);

    return true;
  }

  @SuppressWarnings({"parameternumber", "checkstyle:MethodLength"})
  @VisibleForTesting
  void generateSnapshotDiffReport(final String jobKey,
                                  final String jobId,
                                  final String volumeName,
                                  final String bucketName,
                                  final String fromSnapshotName,
                                  final String toSnapshotName,
                                  final boolean forceFullDiff,
                                  final boolean disableNativeDiff,
                                  boolean orderedReport) {
    LOG.info("Started snap diff report generation for volume: '{}', " +
            "bucket: '{}', fromSnapshot: '{}', toSnapshot: '{}'",
        volumeName, bucketName, fromSnapshotName, toSnapshotName);
    ozoneManager.getMetrics().incNumSnapshotDiffJobs();
    long jobStart = Time.monotonicNow();

    // Creates temporary unique dir for the snapDiff job to keep SST files
    // hardlinks. JobId is used as dir name for uniqueness.
    // It is required to prevent that SST files get deleted for in_progress
    // job by RocksDBCheckpointDiffer#pruneOlderSnapshotsWithCompactionHistory.
    Path diffJobPath = Paths.get(sstBackupDirForSnapDiffJobs).resolve(jobId);

    UncheckedAutoCloseableSupplier<OmSnapshot> rcFromSnapshot = null;
    UncheckedAutoCloseableSupplier<OmSnapshot> rcToSnapshot = null;

    boolean useFullDiff = snapshotForceFullDiff || forceFullDiff;
    boolean performNonNativeDiff = diffDisableNativeLibs || disableNativeDiff || !isNativeLibsLoaded;

    MultiSnapshotLocks snapshotLocks =
        new MultiSnapshotLocks(activeOmMetadataManager.getLock(), SNAPSHOT_DB_LOCK, false, 2);
    Consumer<SubStatus> activityReporter = (jobStatus) -> recordActivity(jobKey, jobStatus);
    try (CompositeDeltaDiffComputer deltaDiffComputer = new CompositeDeltaDiffComputer(
        ozoneManager.getOmSnapshotManager(), activeOmMetadataManager, diffJobPath,
        activityReporter, useFullDiff, performNonNativeDiff)) {
      SnapshotInfo fsInfo = getSnapshotInfo(ozoneManager,
          volumeName, bucketName, fromSnapshotName);
      SnapshotInfo tsInfo = getSnapshotInfo(ozoneManager,
          volumeName, bucketName, toSnapshotName);

      if (!areDiffJobAndSnapshotsActive(volumeName, bucketName,
          fromSnapshotName, toSnapshotName, jobId)) {
        return;
      }
      // Acquire both stripes in order before opening either snapshot to avoid inversion with checkpoint locking.
      if (!snapshotLocks.acquireLock(Arrays.asList(fsInfo.getSnapshotId(), tsInfo.getSnapshotId())).isLockAcquired()) {
        throw new IOException("Unable to acquire snapshot DB read locks for snapshot diff");
      }
      rcFromSnapshot =
          ozoneManager.getOmSnapshotManager()
              .getActiveSnapshot(volumeName, bucketName, fromSnapshotName, fsInfo.getSnapshotId());
      rcToSnapshot =
          ozoneManager.getOmSnapshotManager()
              .getActiveSnapshot(volumeName, bucketName, toSnapshotName, tsInfo.getSnapshotId());

      OMMetadataManager fromMeta = rcFromSnapshot.get().getMetadataManager();
      OMMetadataManager toMeta = rcToSnapshot.get().getMetadataManager();
      boolean isFso = getBucketLayout(volumeName, bucketName, fromMeta).isFileSystemOptimized();
      TablePrefixInfo tablePrefixes = toMeta.getTableBucketPrefix(volumeName, bucketName);

      if (!areDiffJobAndSnapshotsActive(volumeName, bucketName,
          fromSnapshotName, toSnapshotName, jobId)) {
        return;
      }

      if (!optimizedSnapshotDiffEnabled || (performNonNativeDiff && !useFullDiff)) {
        LOG.info("Either optimized diff: {} or native diff: {} is disabled. Falling back to legacy diff",
            optimizedSnapshotDiffEnabled, !performNonNativeDiff);
        generateLegacySnapshotDiffReport(jobKey, jobId, volumeName, bucketName, fromSnapshotName,
            toSnapshotName, performNonNativeDiff, deltaDiffComputer, fromMeta, toMeta, fsInfo, tsInfo);
        return;
      }

      try (SnapDiffJobStore store = SnapDiffJobStore.open(db, codecRegistry, familyOptions, jobId,
          isFso, snapDiffReportCfh, null, maxInMemoryEntriesPerJob,
          () -> areDiffJobAndSnapshotsActive(volumeName, bucketName, fromSnapshotName, toSnapshotName, jobId))) {
        SnapDiffJobStats stats = store.getStats();
        Callable<Void>[] methodCalls = new Callable[]{
            () -> {
              String tableName;
              if (isFso) {
                recordActivity(jobKey, OBJECT_ID_MAP_GEN_FSO_FILE);
                tableName = FILE_TABLE;
              } else {
                recordActivity(jobKey, OBJECT_ID_MAP_GEN_OBS);
                tableName = KEY_TABLE;
              }
              long scanStart = Time.monotonicNow();
              scanTablesForDiff(deltaDiffComputer, useFullDiff, fsInfo, tsInfo, tableName, jobKey,
                  jobId, fromMeta, toMeta, tablePrefixes, store);
              long scanElapsed = Time.monotonicNow() - scanStart;
              stats.add(Stat.SCAN_FILE_MS, scanElapsed);
              LOG.info("Optimized snapshot diff scan files stage elapsed: {}ms, jobId: {}", scanElapsed, jobId);
              return null;
            },
            () -> {
              if (isFso) {
                recordActivity(jobKey, OBJECT_ID_MAP_GEN_FSO_DIR);
                long scanStart = Time.monotonicNow();
                scanTablesForDiff(deltaDiffComputer, useFullDiff, fsInfo, tsInfo, DIRECTORY_TABLE, jobKey,
                    jobId, fromMeta, toMeta, tablePrefixes, store);
                long scanElapsed = Time.monotonicNow() - scanStart;
                stats.add(Stat.SCAN_DIRECTORY_MS, scanElapsed);
                LOG.info("Optimized snapshot diff scan directories stage elapsed: {}ms, jobId: {}",
                    scanElapsed, jobId);
              }
              return null;
            },
            () -> {
              recordActivity(jobKey, DIFF_REPORT_GEN);
              updateProgress(jobKey, 0.0);
              long reportGenStart = Time.monotonicNow();
              DoubleConsumer reportProgress = pct -> updateProgress(jobKey, pct);
              ReportWriteResult reportMeta = MergeJoinSnapDiffWriter.writeReport(this, store,
                  fromMeta.getBucketId(volumeName, bucketName), isFso, orderedReport, reportProgress);
              if (reportMeta.entryCount() >= 0 && areDiffJobAndSnapshotsActive(volumeName,
                  bucketName, fromSnapshotName, toSnapshotName, jobId)) {
                stats.add(Stat.DIFF_ENTRIES, reportMeta.entryCount());
                LOG.info("Generated optimized snapshot diff report, entry count: {}, elapsed: {}ms, jobId: {}",
                    reportMeta.entryCount(), Time.monotonicNow() - reportGenStart, jobId);
                updateJobStatusToDone(jobKey, jobId, reportMeta.entryCount(), reportMeta.largestReportKey(),
                    store.isReportDependencyOrdered());
              }
              return null;
            }
        };
        try {
          for (Callable<Void> methodCall : methodCalls) {
            if (!areDiffJobAndSnapshotsActive(volumeName, bucketName,
                fromSnapshotName, toSnapshotName, jobId)) {
              return;
            }
            methodCall.call();
          }
        } finally {
          stats.add(Stat.JOB_TIME_MS, Time.monotonicNow() - jobStart);
          getSnapDiffMetrics().addJobStats(stats);
        }
      }
    } catch (CancellationException exception) {
      LOG.info("Stopped snapshot diff report generation of jobId: {}. {}", jobId, exception.getMessage());
    } catch (IOException | RocksDBException exception) {
      LOG.error("Caught checked exception during diff report generation for " +
              "volume: {} bucket: {}, fromSnapshot: {} and toSnapshot: {}",
          volumeName, bucketName, fromSnapshotName, toSnapshotName, exception);
      updateJobStatusToFailed(jobKey, jobId, exception.getMessage());
      // TODO: [SNAPSHOT] Fail gracefully. Also check if it is even needed to
      //  throw this exception.
      throw new RuntimeException(exception);
    } catch (Exception exception) {
      LOG.error("Caught unchecked exception during diff report generation " +
              "for volume: {} bucket: {}, fromSnapshot: {} and toSnapshot: {}",
          volumeName, bucketName, fromSnapshotName, toSnapshotName, exception);
      updateJobStatusToFailed(jobKey, jobId, exception.getMessage());
      // TODO: [SNAPSHOT] Fail gracefully. Also check if it is even needed to
      //  throw this exception.
      throw new RuntimeException(exception);
    } finally {
      try {
        // Decrement ref counts
        IOUtils.close(LOG, rcFromSnapshot, rcToSnapshot);
      } finally {
        if (snapshotLocks.isLockAcquired()) {
          snapshotLocks.releaseLock();
        }
      }
    }
  }

  /**
   * Legacy snapshot diff pipeline (object-id maps, FSO path resolution, {@link #generateDiffReport}).
   * Kept isolated so it can be removed once optimized diff is the only path.
   */
  @SuppressWarnings({"checkstyle:ParameterNumber", "checkstyle:MethodLength"})
  private void generateLegacySnapshotDiffReport(final String jobKey,
      final String jobId,
      final String volumeName,
      final String bucketName,
      final String fromSnapshotName,
      final String toSnapshotName,
      final boolean performNonNativeDiff,
      DeltaFileComputer deltaFileComputer,
      OMMetadataManager fromMeta,
      OMMetadataManager toMeta,
      SnapshotInfo fsInfo,
      SnapshotInfo tsInfo) throws Exception {
    ColumnFamilyHandle fromSnapshotColumnFamily = null;
    ColumnFamilyHandle toSnapshotColumnFamily = null;
    ColumnFamilyHandle objectIDsColumnFamily = null;

    try {
      // JobId is prepended to column families name to make them unique
      // for request.
      fromSnapshotColumnFamily =
          createColumnFamily(jobId + SnapshotDiffDBDefinition.SNAP_DIFF_FROM_SNAP_OBJECT_TABLE_NAME);
      toSnapshotColumnFamily =
          createColumnFamily(jobId + SnapshotDiffDBDefinition.SNAP_DIFF_TO_SNAP_OBJECT_TABLE_NAME);
      objectIDsColumnFamily =
          createColumnFamily(jobId + SnapshotDiffDBDefinition.SNAP_DIFF_UNIQUE_IDS_TABLE_NAME);

      // ObjectId to keyName map to keep key info for fromSnapshot.
      // objectIdToKeyNameMap is used to identify what keys were touched
      // in which snapshot and to know the difference if operation was
      // creation, deletion, modify or rename.
      // Stores only keyName instead of OmKeyInfo to reduce the memory
      // footprint.
      // Note: Store objectId and keyName as byte array to reduce unnecessary
      // serialization and deserialization.
      final PersistentMap<byte[], byte[]> objectIdToKeyNameMapForFromSnapshot =
          new RocksDbPersistentMap<>(db, fromSnapshotColumnFamily,
              codecRegistry, byte[].class, byte[].class);
      // ObjectId to keyName map to keep key info for toSnapshot.
      final PersistentMap<byte[], byte[]> objectIdToKeyNameMapForToSnapshot =
          new RocksDbPersistentMap<>(db, toSnapshotColumnFamily, codecRegistry,
              byte[].class, byte[].class);
      // Set of unique objectId between fromSnapshot and toSnapshot.
      final PersistentMap<byte[], Boolean> objectIdToIsDirMap =
          new RocksDbPersistentMap<>(db, objectIDsColumnFamily, codecRegistry,
              byte[].class, Boolean.class);

      final BucketLayout bucketLayout = getBucketLayout(volumeName, bucketName, fromMeta);
      TablePrefixInfo tablePrefixes = toMeta.getTableBucketPrefix(volumeName, bucketName);

      if (!areDiffJobAndSnapshotsActive(volumeName, bucketName,
          fromSnapshotName, toSnapshotName, jobId)) {
        return;
      }
      Table<String, OmKeyInfo> fsKeyTable = fromMeta.getKeyTable(bucketLayout);
      Table<String, OmKeyInfo> tsKeyTable = toMeta.getKeyTable(bucketLayout);
      Table<String, OmDirectoryInfo> fsDirTable;
      Table<String, OmDirectoryInfo> tsDirTable;

      final Optional<Set<Long>> oldParentIds;
      final Optional<Set<Long>> newParentIds;
      if (bucketLayout.isFileSystemOptimized()) {
        oldParentIds = Optional.of(new HashSet<>());
        newParentIds = Optional.of(new HashSet<>());
        fsDirTable = fromMeta.getDirectoryTable();
        tsDirTable = toMeta.getDirectoryTable();
      } else {
        oldParentIds = Optional.empty();
        newParentIds = Optional.empty();
        fsDirTable = null;
        tsDirTable = null;
      }

      final Optional<Map<Long, Path>> oldParentIdPathMap;
      final Optional<Map<Long, Path>> newParentIdPathMap;
      if (bucketLayout.isFileSystemOptimized()) {
        oldParentIdPathMap = Optional.of(Maps.newHashMap());
        newParentIdPathMap = Optional.of(Maps.newHashMap());
      } else {
        oldParentIdPathMap = Optional.empty();
        newParentIdPathMap = Optional.empty();
      }
      // These are the most time and resource consuming method calls.
      // Split the calls into steps and store them in an array, to avoid
      // repetition while constantly checking if the job is cancelled.
      Callable<Void>[] methodCalls = new Callable[]{
          () -> {
            getDeltaFilesAndDiffKeysToObjectIdToKeyMap(fsKeyTable, tsKeyTable,
                fsInfo, tsInfo, performNonNativeDiff, tablePrefixes,
                objectIdToKeyNameMapForFromSnapshot,
                objectIdToKeyNameMapForToSnapshot, objectIdToIsDirMap,
                oldParentIds, newParentIds, deltaFileComputer, jobKey, jobId);
            return null;
          },
          () -> {
            if (bucketLayout.isFileSystemOptimized()) {
              getDeltaFilesAndDiffKeysToObjectIdToKeyMap(fsDirTable, tsDirTable,
                  fsInfo, tsInfo, performNonNativeDiff, tablePrefixes,
                  objectIdToKeyNameMapForFromSnapshot,
                  objectIdToKeyNameMapForToSnapshot, objectIdToIsDirMap,
                  oldParentIds, newParentIds, deltaFileComputer, jobKey, jobId);
            }
            return null;
          },
          () -> {
            if (bucketLayout.isFileSystemOptimized()) {
              recordActivity(jobKey, PATH_RESOLUTION_FSO);
              long pathResolutionStart = Time.monotonicNow();
              long bucketId = toMeta.getBucketId(volumeName, bucketName);
              String tablePrefix = tablePrefixes.getTablePrefix(fromMeta
                  .getDirectoryTable().getName());
              oldParentIdPathMap.get().putAll(new FSODirectoryPathResolver(
                  tablePrefix, bucketId,
                  fromMeta.getDirectoryTable())
                  .getAbsolutePathForObjectIDs(oldParentIds, true));
              newParentIdPathMap.get().putAll(new FSODirectoryPathResolver(
                  tablePrefix, bucketId,
                  toMeta.getDirectoryTable())
                  .getAbsolutePathForObjectIDs(newParentIds, true));
              if (LOG.isDebugEnabled()) {
                LOG.debug("Completed FSO path resolution for snapshot diff, resolved {} out of {} parent IDs, " +
                        "elapsed: {}ms, jobId: {}",
                    oldParentIdPathMap.get().size() + newParentIdPathMap.get().size(),
                    oldParentIds.get().size() + newParentIds.get().size(),
                    Time.monotonicNow() - pathResolutionStart, jobId);
              }
            }
            return null;
          },
          () -> {
            recordActivity(jobKey, DIFF_REPORT_GEN);
            long reportGenStart = Time.monotonicNow();
            ReportWriteResult reportEntries = generateDiffReport(jobId,
                fsKeyTable,
                tsKeyTable,
                fsDirTable,
                tsDirTable,
                objectIdToIsDirMap,
                objectIdToKeyNameMapForFromSnapshot,
                objectIdToKeyNameMapForToSnapshot,
                volumeName, bucketName,
                fromSnapshotName, toSnapshotName,
                bucketLayout.isFileSystemOptimized(), oldParentIdPathMap,
                newParentIdPathMap, tablePrefixes);
            // If job is cancelled, totalDiffEntries will be equal to -1.
            if (reportEntries.entryCount() >= 0 &&
                areDiffJobAndSnapshotsActive(volumeName, bucketName,
                    fromSnapshotName, toSnapshotName, jobId)) {
              if (LOG.isDebugEnabled()) {
                LOG.debug("Generated snapshot diff report, entry count: {}, elapsed: {}ms, jobId: {}",
                    reportEntries.entryCount(), Time.monotonicNow() - reportGenStart, jobId);
              }
              updateJobStatusToDone(jobKey, jobId, reportEntries.entryCount(), reportEntries.largestReportKey(), null);
            }
            return null;
          }
      };

      // Check if the job is cancelled, before every method call.
      for (Callable<Void> methodCall : methodCalls) {
        if (!areDiffJobAndSnapshotsActive(volumeName, bucketName,
            fromSnapshotName, toSnapshotName, jobId)) {
          return;
        }
        methodCall.call();
      }
    } finally {
      // Clean up: drop the intermediate column family and close them.
      dropAndCloseColumnFamilyHandle(fromSnapshotColumnFamily);
      dropAndCloseColumnFamilyHandle(toSnapshotColumnFamily);
      dropAndCloseColumnFamilyHandle(objectIDsColumnFamily);
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private void scanTablesForDiff(CompositeDeltaDiffComputer deltaDiffComputer, boolean useFullDiff,
      SnapshotInfo fsInfo, SnapshotInfo tsInfo, String tableName, String jobKey, String jobId,
      OMMetadataManager fromMeta, OMMetadataManager toMeta, TablePrefixInfo tablePrefixes, SnapDiffJobStore store)
      throws Exception {
    SnapDiffJobStats stats = store.getStats();
    long deltaFilesStart = Time.monotonicNow();
    List<Path> deltaFiles = getDeltaFiles(tableName, deltaDiffComputer, fsInfo, tsInfo, jobId)
        .stream().map(DeltaFile::path).collect(Collectors.toList());
    stats.add(Stat.DELTA_FILES_MS, Time.monotonicNow() - deltaFilesStart);
    stats.add(Stat.DELTA_SST_FILES, deltaFiles.size());
    for (Path deltaFile : deltaFiles) {
      stats.add(Stat.DELTA_SST_BYTES, getFileSize(deltaFile));
    }
    boolean fullDiff = useFullDiff || deltaDiffComputer.isFullDiff();
    stats.add(fullDiff ? Stat.FULL_DIFFS : Stat.DAG_DIFFS, 1L);
    if (fullDiff && !useFullDiff) {
      stats.add(Stat.FULL_DIFF_FALLBACKS, 1L);
    }
    // The directory stage also builds the path edges of the file entries, so it runs whenever there are any.
    if (deltaFiles.isEmpty() && !(DIRECTORY_TABLE.equals(tableName) && store.hasListEntries())) {
      updateProgress(jobKey, 1.0);
      LOG.info("Skipped scan tables stage for table '{}' because there are no delta files, jobId: {}",
          tableName, jobId);
      return;
    }
    SstFileSetReader sstFileReader = new SstFileSetReader(deltaFiles);
    validateEstimatedKeyChangesAreInLimits(sstFileReader);
    long estimatedDeltaKeys = sstFileReader.getEstimatedTotalKeys();
    updateProgress(jobKey, 0.0);
    DoubleConsumer stageProgress = pct -> updateProgress(jobKey, pct);

    deltaDiffComputer.resetFullDiffFallback();
    // Raw RDBTable (DBStore#getTable): delta keys and values are byte[]; TypedTable would decode keys/values.
    Table<byte[], byte[]> fromTable;
    Table<byte[], byte[]> toTable;
    try {
      fromTable = fromMeta.getStore().getTable(tableName);
      toTable = toMeta.getStore().getTable(tableName);
    } catch (RocksDatabaseException e) {
      throw new IOException(e);
    }
    byte[] tablePrefix = isEmpty(tablePrefixes.getTablePrefix(tableName)) ? null
        : StringUtils.string2Bytes(tablePrefixes.getTablePrefix(tableName));
    long estimatedToTableKeys = Math.max(1L, toTable.getEstimatedKeyCount());
    long estimatedFromTableKeys = Math.max(1L, fromTable.getEstimatedKeyCount());

    if (!areDiffJobAndSnapshotsActive(fsInfo.getVolumeName(), fsInfo.getBucketName(),
        fsInfo.getName(), tsInfo.getName(), jobId)) {
      return;
    }
    if (fullDiff) {
      FullDiffSequentialReader reader =
          new FullDiffSequentialReader(store, resolveFullDiffUpdateIdGate(fsInfo, tsInfo));
      if (fromTable.getName().equals(DIRECTORY_TABLE)) {
        reader.scanDirectoryTables(fromTable, toTable, tablePrefix, stageProgress,
            estimatedToTableKeys, estimatedFromTableKeys);
      } else {
        reader.scanFileTables(fromTable, toTable, tablePrefix, stageProgress,
            estimatedToTableKeys, estimatedFromTableKeys);
      }
      return;
    }

    DagDiffSequentialReader reader = new DagDiffSequentialReader(store, resolveFromSnapshotDbTxSequenceNumber(fsInfo));
    if (fromTable.getName().equals(DIRECTORY_TABLE)) {
      reader.scanDirectoryTables(tablePrefix, deltaFiles, fromTable, toTable, stageProgress,
          estimatedDeltaKeys, estimatedFromTableKeys, estimatedToTableKeys);
    } else {
      reader.scanFileTables(tablePrefix, deltaFiles, fromTable, toTable, stageProgress, estimatedDeltaKeys);
    }
  }

  /** Returns the size of a delta file for the job stats; a file that cannot be sized must not fail the job. */
  private static long getFileSize(Path path) {
    try {
      return Files.size(path);
    } catch (IOException e) {
      LOG.debug("Failed to get the size of delta file {}.", path, e);
      return 0L;
    }
  }

  private Long resolveFullDiffUpdateIdGate(SnapshotInfo fromSnapshot, SnapshotInfo toSnapshot) throws IOException {
    // Not lastTransactionInfo: purges and moves into the snapshot advance it past later changes.
    Long fromIndex = getCreateTransactionIndex(fromSnapshot);
    Long toIndex = getCreateTransactionIndex(toSnapshot);
    // A from snapshot newer than the to snapshot (reverse diff) has every to row at or below its index.
    return fromIndex != null && toIndex != null && fromIndex < toIndex ? fromIndex : null;
  }

  private static Long getCreateTransactionIndex(SnapshotInfo snapshot) throws IOException {
    if (snapshot.getCreateTransactionInfo() == null || snapshot.getCreateTransactionInfo().isEmpty()) {
      return null;
    }
    return TransactionInfo.fromByteString(snapshot.getCreateTransactionInfo()).getTransactionIndex();
  }

  private long resolveFromSnapshotDbTxSequenceNumber(SnapshotInfo fromSnapshot) throws IOException {
    try (ReadableOmSnapshotLocalDataProvider provider = ozoneManager.getOmSnapshotManager()
        .getSnapshotLocalDataManager().getOmSnapshotLocalData(fromSnapshot.getSnapshotId())) {
      return provider.getSnapshotLocalData().getDbTxSequenceNumber();
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private void getDeltaFilesAndDiffKeysToObjectIdToKeyMap(
      final Table<String, ? extends WithParentObjectId> fsTable,
      final Table<String, ? extends WithParentObjectId> tsTable,
      final SnapshotInfo fsInfo, final SnapshotInfo tsInfo,
      boolean skipNativeDiff, final TablePrefixInfo tablePrefixes,
      final PersistentMap<byte[], byte[]> oldObjIdToKeyMap,
      final PersistentMap<byte[], byte[]> newObjIdToKeyMap,
      final PersistentMap<byte[], Boolean> objectIdToIsDirMap,
      final Optional<Set<Long>> oldParentIds, final Optional<Set<Long>> newParentIds,
      final DeltaFileComputer deltaFileComputer, final String jobKey,
      final String jobId) throws IOException, RocksDBException {
    Collection<DeltaFile> deltaFiles = getDeltaFiles(fsTable.getName(), deltaFileComputer,
        fsInfo, tsInfo, jobId);
    recordActivity(jobKey,
        fsTable.getName().equals(FILE_TABLE) ? OBJECT_ID_MAP_GEN_FSO_FILE
            : fsTable.getName().equals(DIRECTORY_TABLE) ? OBJECT_ID_MAP_GEN_FSO_DIR
            : OBJECT_ID_MAP_GEN_OBS);
    addToObjectIdMap(fsTable, tsTable, deltaFiles.stream().map(DeltaFile::path).collect(Collectors.toList()),
        !skipNativeDiff, oldObjIdToKeyMap, newObjIdToKeyMap, objectIdToIsDirMap, oldParentIds,
        newParentIds, tablePrefixes, jobKey, jobId);
  }

  private Collection<DeltaFile> getDeltaFiles(
      final String fsTableName,
      final DeltaFileComputer deltaFileComputer,
      final SnapshotInfo fsInfo, final SnapshotInfo tsInfo,
      final String jobId
  ) throws IOException {
    long deltaFilesStart = Time.monotonicNow();
    Set<String> tablesToLookUp = Collections.singleton(fsTableName);
    Collection<DeltaFile> deltaFiles = deltaFileComputer.getDeltaFiles(fsInfo, tsInfo,
        tablesToLookUp);
    LOG.info("Computed Delta SST File Set for table '{}', file count: {}, elapsed: {}ms, jobId: {}",
        fsTableName, deltaFiles.size(), Time.monotonicNow() - deltaFilesStart, jobId);
    return deltaFiles;
  }

  @VisibleForTesting
  @SuppressWarnings("checkstyle:ParameterNumber")
  void addToObjectIdMap(Table<String, ? extends WithParentObjectId> fsTable,
      Table<String, ? extends WithParentObjectId> tsTable,
      Collection<Path> deltaFiles, boolean nativeRocksToolsLoaded,
      PersistentMap<byte[], byte[]> oldObjIdToKeyMap,
      PersistentMap<byte[], byte[]> newObjIdToKeyMap,
      PersistentMap<byte[], Boolean> objectIdToIsDirMap,
      Optional<Set<Long>> oldParentIds,
      Optional<Set<Long>> newParentIds,
      TablePrefixInfo tablePrefixes, String jobKey,
      String jobId) throws IOException, RocksDBException {
    if (deltaFiles.isEmpty()) {
      updateProgress(jobKey, 1.0);
      if (LOG.isDebugEnabled()) {
        LOG.debug("Skipped object ID map generation for table '{}' because there are no delta files, jobId: {}",
            fsTable.getName(), jobId);
      }
      return;
    }
    updateProgress(jobKey, 0.0);
    long objectIdMapStart = Time.monotonicNow();
    AtomicLong keysProcessed = new AtomicLong(0);
    String tablePrefix = tablePrefixes.getTablePrefix(fsTable.getName());
    boolean isDirectoryTable = fsTable.getName().equals(DIRECTORY_TABLE);
    SstFileSetReader sstFileReader = new SstFileSetReader(deltaFiles);
    validateEstimatedKeyChangesAreInLimits(sstFileReader);
    long totalEstimatedKeysToProcess = sstFileReader.getEstimatedTotalKeys();
    String sstFileReaderLowerBound = tablePrefix;
    String sstFileReaderUpperBound = null;
    double stepIncreasePct = 0.1;
    double checkpoint = stepIncreasePct;
    if (Strings.isNotEmpty(tablePrefix)) {
      sstFileReaderUpperBound = getLexicographicallyHigherString(tablePrefix);
    }
    try (ClosableIterator<String> keysToCheck = nativeRocksToolsLoaded ?
        sstFileReader.getKeyStreamWithTombstone(sstFileReaderLowerBound, sstFileReaderUpperBound)
        : sstFileReader.getKeyStream(sstFileReaderLowerBound, sstFileReaderUpperBound);
         TableMergeIterator<String, WithParentObjectId> tableMergeIterator = new TableMergeIterator<>(keysToCheck,
             tablePrefix, (Table<String, WithParentObjectId>) fsTable, (Table<String, WithParentObjectId>) tsTable)) {
      while (tableMergeIterator.hasNext()) {
        Table.KeyValue<String, List<WithParentObjectId>> kvs = tableMergeIterator.next();
        String key = kvs.getKey();
        if (totalEstimatedKeysToProcess > 0) {
          double progressPct = (double) keysProcessed.get() / totalEstimatedKeysToProcess;
          if (progressPct >= checkpoint) {
            updateProgress(jobKey, progressPct);
            checkpoint += stepIncreasePct;
          }
        }

        try {
          final WithParentObjectId fromObjectId = kvs.getValue().get(0);
          final WithParentObjectId toObjectId = kvs.getValue().get(1);
          if (areKeysEqual(fromObjectId, toObjectId)) {
            keysProcessed.getAndIncrement();
            continue;
          }
          if (fromObjectId != null) {
            byte[] rawObjId = codecRegistry.asRawData(fromObjectId.getObjectID());
            // Removing volume bucket info by removing the table bucket Prefix
            // from the key.
            // For FSO buckets will be left with the parent id/keyname.
            // For OBS buckets will be left with the complete path
            byte[] rawValue = codecRegistry.asRawData(
                key.substring(tablePrefix.length()));
            oldObjIdToKeyMap.put(rawObjId, rawValue);
            objectIdToIsDirMap.put(rawObjId, isDirectoryTable);
            oldParentIds.ifPresent(set -> set.add(
                fromObjectId.getParentObjectID()));
          }
          if (toObjectId != null) {
            byte[] rawObjId = codecRegistry.asRawData(toObjectId.getObjectID());
            byte[] rawValue = codecRegistry.asRawData(key.substring(tablePrefix.length()));
            newObjIdToKeyMap.put(rawObjId, rawValue);
            objectIdToIsDirMap.put(rawObjId, isDirectoryTable);
            newParentIds.ifPresent(set -> set.add(toObjectId
                .getParentObjectID()));
          }
          keysProcessed.getAndIncrement();
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
    }
    updateProgress(jobKey, 1.0);
    if (LOG.isDebugEnabled()) {
      LOG.debug("Generated object ID map for table '{}', keys scanned: {}, elapsed: {}ms, jobId: {}",
          fsTable.getName(), keysProcessed.get(), Time.monotonicNow() - objectIdMapStart, jobId);
    }
  }

  private void validateEstimatedKeyChangesAreInLimits(
      SstFileSetReader sstFileReader
  ) throws IOException {
    if (sstFileReader.getEstimatedTotalKeys() >
        maxAllowedKeyChangesForASnapDiff) {
      // TODO: [SNAPSHOT] HDDS-8202: Change it to custom snapshot exception.
      throw new IOException(
          String.format("Expected diff contains more than max allowed key " +
                  "changes for a snapDiff job. EstimatedTotalKeys: %s, " +
                  "AllowMaxTotalKeys: %s.",
              sstFileReader.getEstimatedTotalKeys(),
              maxAllowedKeyChangesForASnapDiff));
    }
  }

  private String resolveBucketRelativePath(boolean isFSOBucket,
      final Optional<Map<Long, Path>> parentIdMap, byte[] keyVal,
      boolean skipUnresolvedObjIds)
      throws IOException {
    String key = codecRegistry.asObject(keyVal, String.class);
    if (isFSOBucket) {
      String[] splitKey = key.split(OM_KEY_PREFIX, 2);
      Long parentId = Long.valueOf(splitKey[0]);
      if (parentIdMap.map(m -> !m.containsKey(parentId)).orElse(true)) {
        if (skipUnresolvedObjIds) {
          return null;
        } else {
          throw new IllegalStateException(String.format(
              "Cannot resolve path for key: %s with parent Id: %d", key,
              parentId));
        }

      }
      return parentIdMap.map(m -> m.get(parentId).resolve(splitKey[1]))
          .get().toString().substring(1);
    }
    return OzoneConsts.ROOT_PATH.resolve(key).toString()
        .substring(1);
  }

  /**
   * Returns whether any ancestor of the given parent is a deleted directory.
   * The walk stops at renamed directories because their descendant deletes are
   * not subsumed by a deleted ancestor above them. Returns true when the parent
   * chain cannot be resolved in the live from-snapshot directory graph, so the
   * delete entry can be skipped from the final report.
   *
   * @param deletedDirectoryIds membership test for deleted directory object ids
   * @param renamedDirectoryIds membership test for renamed directory object ids
   *     (from snapshot objectIds, not destination paths)
   * @param ancestorMemo LRU cache of ancestor object ids to deleted-ancestor results
   */
  @VisibleForTesting
  public boolean[] hasDeletedAncestors(List<Long> parentObjectIds,
      DirectoryIdCheck deletedDirectoryIds, DirectoryIdCheck renamedDirectoryIds,
      ParentIdBatchLookup parentLookup, long bucketObjectId,
      Map<Long, Boolean> ancestorMemo) throws IOException {
    Objects.requireNonNull(parentObjectIds, "parentObjectIds must not be null");
    Objects.requireNonNull(deletedDirectoryIds, "deletedDirectoryIds must not be null");
    Objects.requireNonNull(parentLookup, "parentLookup must not be null");
    Objects.requireNonNull(renamedDirectoryIds, "renamedDirectoryIds must not be null");
    Objects.requireNonNull(ancestorMemo, "ancestorMemo must not be null");

    int batchSize = parentObjectIds.size();
    boolean[] hasDeletedAncestor = new boolean[batchSize];
    long[] currentAncestors = new long[batchSize];
    boolean[] resolved = new boolean[batchSize];
    List<List<Long>> ancestorPaths = new ArrayList<>(batchSize);
    for (int i = 0; i < batchSize; i++) {
      ancestorPaths.add(new ArrayList<>());
      currentAncestors[i] = parentObjectIds.get(i);
    }

    while (true) {
      Map<Long, List<Integer>> frontier = new HashMap<>();
      boolean hasUnresolved = false;
      for (int i = 0; i < batchSize; i++) {
        if (resolved[i]) {
          continue;
        }
        hasUnresolved = true;
        long current = currentAncestors[i];
        if (current == bucketObjectId) {
          resolved[i] = true;
          continue;
        }
        Boolean cached = ancestorMemo.get(current);
        if (cached != null) {
          resolved[i] = true;
          hasDeletedAncestor[i] = cached;
          continue;
        }
        if (renamedDirectoryIds.contains(current)) {
          resolved[i] = true;
          ancestorMemo.put(current, false);
          continue;
        }
        if (deletedDirectoryIds.contains(current)) {
          resolved[i] = true;
          ancestorMemo.put(current, true);
          hasDeletedAncestor[i] = true;
          continue;
        }
        frontier.computeIfAbsent(current, ignored -> new ArrayList<>()).add(i);
      }

      if (!hasUnresolved || frontier.isEmpty()) {
        break;
      }

      List<Long> lookupObjectIds = new ArrayList<>(frontier.keySet());
      List<Long> nextParents = parentLookup.getParentIds(lookupObjectIds);
      Objects.requireNonNull(nextParents, "nextParents must not be null");
      if (nextParents.size() != lookupObjectIds.size()) {
        throw new IOException("Batch parent lookup returned " + nextParents.size()
            + " values for " + lookupObjectIds.size() + " objectIds");
      }
      for (int i = 0; i < lookupObjectIds.size(); i++) {
        long current = lookupObjectIds.get(i);
        Long nextParent = nextParents.get(i);
        List<Integer> positions = frontier.get(current);
        if (nextParent == null) {
          ancestorMemo.put(current, true);
          for (int position : positions) {
            resolved[position] = true;
            hasDeletedAncestor[position] = true;
          }
          continue;
        }
        for (int position : positions) {
          ancestorPaths.get(position).add(current);
          currentAncestors[position] = nextParent;
        }
      }
    }

    for (int i = 0; i < batchSize; i++) {
      for (Long ancestor : ancestorPaths.get(i)) {
        ancestorMemo.put(ancestor, hasDeletedAncestor[i]);
      }
    }
    return hasDeletedAncestor;
  }

  /**
   * Checks membership of a directory object id in a snap diff set.
   */
  @FunctionalInterface
  public interface DirectoryIdCheck {
    boolean contains(long objectId) throws IOException;
  }

  /**
   * Batch-resolves parent object ids for ancestor walks.
   */
  @FunctionalInterface
  public interface ParentIdBatchLookup {
    List<Long> getParentIds(List<Long> objectIds) throws IOException;
  }

  @SuppressWarnings({"checkstyle:ParameterNumber", "checkstyle:MethodLength"})
  ReportWriteResult generateDiffReport(
      final String jobId,
      final Table<String, OmKeyInfo> fsTable,
      final Table<String, OmKeyInfo> tsTable,
      final Table<String, OmDirectoryInfo> fsDirTable,
      final Table<String, OmDirectoryInfo> tsDirTable,
      final PersistentMap<byte[], Boolean> objectIdToIsDirMap,
      final PersistentMap<byte[], byte[]> oldObjIdToKeyMap,
      final PersistentMap<byte[], byte[]> newObjIdToKeyMap,
      final String volumeName,
      final String bucketName,
      final String fromSnapshotName,
      final String toSnapshotName,
      final boolean isFSOBucket,
      final Optional<Map<Long, Path>> oldParentIdPathMap,
      final Optional<Map<Long, Path>> newParentIdPathMap,
      final TablePrefixInfo tablePrefix) {
    LOG.info("Starting diff report generation for jobId: {}.", jobId);

    // JobId is prepended to column family name to make it unique for request.
    try {
      try (ClosableIterator<Map.Entry<byte[], Boolean>>
               iterator = objectIdToIsDirMap.iterator()) {
        // This counter is used, so that we can check every 100 elements
        // if the job is cancelled and snapshots are still active.
        int counter = 0;
        long index = 0;
        String largestJobKey = "";
        while (iterator.hasNext()) {
          if (counter % 100 == 0 &&
              !areDiffJobAndSnapshotsActive(volumeName, bucketName,
                  fromSnapshotName, toSnapshotName, jobId)) {
            return new ReportWriteResult(-1L, null);
          }

          Map.Entry<byte[], Boolean> nextEntry = iterator.next();
          byte[] id = nextEntry.getKey();
          boolean isDirectoryObject = nextEntry.getValue();

          /*
           * This key can be
           * -> Created after the old snapshot was taken, which means it will be
           *    missing in oldKeyTable and present in newKeyTable.
           * -> Deleted after the old snapshot was taken, which means it will be
           *    present in oldKeyTable and missing in newKeyTable.
           * -> Modified after the old snapshot was taken, which means it will
           *    be present in oldKeyTable and present in newKeyTable with same
           *    Object ID but with different metadata.
           * -> Renamed after the old snapshot was taken, which means it will be
           *    present in oldKeyTable and present in newKeyTable but with
           *    different name and same Object ID.
           */
          byte[] oldKeyName = oldObjIdToKeyMap.get(id);
          byte[] newKeyName = newObjIdToKeyMap.get(id);
          String jobKey = "";
          if (oldKeyName == null && newKeyName == null) {
            // This cannot happen.
            throw new IllegalStateException(
                "Old and new key name both are null");
          } else if (oldKeyName == null) { // Key Created.
            String key = resolveBucketRelativePath(isFSOBucket,
                newParentIdPathMap, newKeyName, true);
            if (key != null) {
              DiffReportEntry entry = getDiffReportEntry(CREATE, key);
              jobKey = addToReport(jobId, index++, entry);
            }
          } else if (newKeyName == null) { // Key Deleted.
            String key = resolveBucketRelativePath(isFSOBucket,
                oldParentIdPathMap, oldKeyName, true);
            if (key != null) {
              DiffReportEntry entry = getDiffReportEntry(DELETE, key);
              jobKey = addToReport(jobId, index++, entry);
            }
          } else if (isDirectoryObject &&
              Arrays.equals(oldKeyName, newKeyName)) {
            String key = resolveBucketRelativePath(isFSOBucket,
                newParentIdPathMap, newKeyName, true);
            if (key != null) {
              DiffReportEntry entry = getDiffReportEntry(MODIFY, key);
              jobKey = addToReport(jobId, index++, entry);
            }
          } else {
            String keyPrefix = tablePrefix.getTablePrefix((isDirectoryObject ? fsDirTable : fsTable).getName());
            String oldKey = resolveBucketRelativePath(isFSOBucket,
                oldParentIdPathMap, oldKeyName, true);
            String newKey = resolveBucketRelativePath(isFSOBucket,
                newParentIdPathMap, newKeyName, true);
            if (oldKey == null && newKey == null) {
              // When both are unresolved then it means both keys are deleted. So no change for these objects.
              continue;
            } else if (oldKey == null) {
              // This should never happen where oldKey path is unresolved and new snapshot is resolved.
              throw new IllegalStateException(String.format("Old and new key resolved paths both are not null when " +
                      "oldKey is null for oldKey : %s newKey: %s", codecRegistry.asObject(oldKeyName, String.class),
                  codecRegistry.asObject(newKeyName, String.class)));
            } else if (newKey == null) {
              jobKey = addToReport(jobId, index++, getDiffReportEntry(DELETE, oldKey));
            } else {
              // Check if block location is same or not. If it is not same,
              // key must have been overridden as well.
              boolean isObjectModified = isObjectModified(
                  keyPrefix + codecRegistry.asObject(oldKeyName, String.class),
                  keyPrefix + codecRegistry.asObject(newKeyName, String.class),
                  isDirectoryObject ? fsDirTable : fsTable,
                  isDirectoryObject ? tsDirTable : tsTable);
              if (!isObjectModified || !Arrays.equals(oldKeyName, newKeyName)) {
                jobKey = addToReport(jobId, index++, getDiffReportEntry(RENAME, oldKey, newKey));
              }
              if (isObjectModified) {
                // Here, oldKey name is returned as modified. Modified key name
                // is based on base snapshot (from snapshot).
                String modifiedJobKey = addToReport(jobId, index++, getDiffReportEntry(MODIFY, oldKey));
                if (modifiedJobKey.compareTo(jobKey) > 0) {
                  jobKey = modifiedJobKey;
                }
              }
            }
          }
          if (jobKey.compareTo(largestJobKey) > 0) {
            largestJobKey = jobKey;
          }
          counter++;
        }
        return new ReportWriteResult(index, largestJobKey);
      }
    } catch (IOException e) {
      // TODO: [SNAPSHOT] Fail gracefully.
      throw new RuntimeException(e);
    }
  }

  /**
   * Checks if the key has been modified b/w snapshots.
   * @param fromKey Key info in source snapshot.
   * @param toKey Key info in target snapshot.
   * @return true if key is modified otherwise false.
   */
  private boolean isKeyModified(OmKeyInfo fromKey, OmKeyInfo toKey) {
    return !fromKey.isKeyInfoSame(toKey,
        false, false, false, false, true)
        || !SnapshotUtils.isBlockLocationInfoSame(fromKey, toKey);
  }

  private boolean isObjectModified(String fromObjectName, String toObjectName,
      final Table<String, ? extends WithObjectID> fromSnapshotTable,
      final Table<String, ? extends WithObjectID> toSnapshotTable)
      throws IOException {
    Objects.requireNonNull(fromObjectName, "fromObjectName is null.");
    Objects.requireNonNull(toObjectName, "toObjectName is null.");

    final WithObjectID fromObject = fromSnapshotTable.get(fromObjectName);
    final WithObjectID toObject = toSnapshotTable.get(toObjectName);
    if ((fromObject instanceof OmKeyInfo) && (toObject instanceof OmKeyInfo)) {
      return isKeyModified((OmKeyInfo) fromObject, (OmKeyInfo) toObject);
    } else if ((fromObject instanceof OmDirectoryInfo)
        && (toObject instanceof OmDirectoryInfo)) {
      return !areAclsSame((OmDirectoryInfo) fromObject,
          (OmDirectoryInfo) toObject);
    } else {
      throw new IllegalStateException("fromObject or toObject is not of " +
          "the expected type. fromObject type : " +
          fromObject.getClass().getName() + "toObject type: " +
          toObject.getClass().getName());
    }
  }

  private boolean areAclsSame(OmDirectoryInfo fromObject,
                              OmDirectoryInfo toObject) {
    return fromObject.getAcls().equals(toObject.getAcls());
  }

  private ColumnFamilyHandle createColumnFamily(String columnFamilyName)
      throws RocksDBException {
    return db.get().createColumnFamily(
        new ColumnFamilyDescriptor(
            StringUtils.string2Bytes(columnFamilyName),
            familyOptions));
  }

  private String addToReport(String jobId, long index, DiffReportEntry diffReportEntry)
      throws IOException {
    String jobReportKey = getReportKeyForIndex(jobId, diffReportEntry.getType(), index);
    snapDiffReportTable.put(codecRegistry.asRawData(jobReportKey), codecRegistry.asRawData(diffReportEntry));
    return jobReportKey;
  }

  private void dropAndCloseColumnFamilyHandle(
      final ColumnFamilyHandle columnFamilyHandle) {

    if (columnFamilyHandle == null) {
      return;
    }

    dropColumnFamilyHandle(db, columnFamilyHandle);
    columnFamilyHandle.close();
  }

  private synchronized void updateJobStatus(String jobKey,
                                            JobStatus oldStatus,
                                            JobStatus newStatus) {
    SnapshotDiffJob snapshotDiffJob = snapDiffJobTable.get(jobKey);
    if (snapshotDiffJob.getStatus() != oldStatus) {
      throw new IllegalStateException("Invalid job status for jobID: " +
          snapshotDiffJob.getJobId() + ". Job's current status is '" +
          snapshotDiffJob.getStatus() + "', while '" + oldStatus +
          "' is expected.");
    }
    snapshotDiffJob.setStatus(newStatus);
    snapDiffJobTable.put(jobKey, snapshotDiffJob);
  }

  synchronized void recordActivity(String jobKey,
      SubStatus subStatus) {
    SnapshotDiffJob snapshotDiffJob = snapDiffJobTable.get(jobKey);
    snapshotDiffJob.setSubStatus(subStatus);
    snapDiffJobTable.put(jobKey, snapshotDiffJob);
    if (LOG.isDebugEnabled()) {
      LOG.debug("Snapshot Diff for jobKey = {} transitions to {} state", jobKey, subStatus);
    }
  }

  synchronized void updateProgress(String jobKey,
      double pct) {
    SnapshotDiffJob snapshotDiffJob = snapDiffJobTable.get(jobKey);
    snapshotDiffJob.setKeysProcessedPct(pct * 100);
    snapDiffJobTable.put(jobKey, snapshotDiffJob);
    if (LOG.isDebugEnabled()) {
      LOG.debug("Completed processing {}% of keys for snapshot diff job {}",
          snapshotDiffJob.getKeysProcessedPct(), jobKey);
    }
  }

  private synchronized void updateJobStatusToFailed(String jobKey,
                                                    String reason) {
    updateJobStatusToFailed(jobKey, null, reason);
  }

  @VisibleForTesting
  synchronized void updateJobStatusToFailed(String jobKey,
                                              String jobId,
                                              String reason) {
    SnapshotDiffJob snapshotDiffJob = snapDiffJobTable.get(jobKey);
    if (snapshotDiffJob == null) {
      LOG.warn("Not marking snapshot diff job {} as FAILED: job no longer exists.", jobKey);
      return;
    }
    if (jobId != null && !snapshotDiffJob.getJobId().equals(jobId)) {
      LOG.warn("Not marking snapshot diff job {} as FAILED: task jobId {} was superseded by jobId {}.",
          jobKey, jobId, snapshotDiffJob.getJobId());
      return;
    }
    if (snapshotDiffJob.getStatus() != IN_PROGRESS) {
      LOG.warn("Not marking snapshot diff job {} (jobId {}) as FAILED: current status is {}.",
          jobKey, snapshotDiffJob.getJobId(), snapshotDiffJob.getStatus());
      return;
    }
    snapshotDiffJob.setStatus(FAILED);
    if (org.apache.commons.lang3.StringUtils.isNotEmpty(reason)) {
      snapshotDiffJob.setReason(reason);
    } else {
      // TODO: [Snapshot] Revisit this when we have proper exception handling.
      snapshotDiffJob.setReason("Job failed due to unknown reason.");
    }
    ozoneManager.getMetrics().incNumSnapshotDiffJobFails();
    snapDiffJobTable.put(jobKey, snapshotDiffJob);
  }

  synchronized void updateJobStatusToDone(String jobKey,
                                          String jobId,
                                          long totalDiffEntries,
                                          String largestJobKey,
                                          Boolean orderedReportOutcome) {
    SnapshotDiffJob snapshotDiffJob = snapDiffJobTable.get(jobKey);
    // A cancelled job's task keeps running, and a resubmit reuses the jobKey with a new jobId.
    if (!snapshotDiffJob.getJobId().equals(jobId)) {
      LOG.warn("Not marking snapshot diff job {} as DONE: task jobId {} was superseded by jobId {}.",
          jobKey, jobId, snapshotDiffJob.getJobId());
      return;
    }
    if (snapshotDiffJob.getStatus() != IN_PROGRESS) {
      throw new IllegalStateException("Invalid job status for jobID: " +
          snapshotDiffJob.getJobId() + ". Job's current status is '" +
          snapshotDiffJob.getStatus() + "', while '" + IN_PROGRESS +
          "' is expected.");
    }

    snapshotDiffJob.setStatus(DONE);
    snapshotDiffJob.setTotalDiffEntries(totalDiffEntries);
    snapshotDiffJob.setLargestEntryKey(largestJobKey);
    if (orderedReportOutcome != null) {
      snapshotDiffJob.setReason(DEPENDENCY_REPORT_REASON_PREFIX
          + (orderedReportOutcome ? "ordered" : "unordered") + ".");
    }
    snapDiffJobTable.put(jobKey, snapshotDiffJob);
    getSnapDiffMetrics().incNumJobsDone();
  }

  private SnapshotDiffMetrics getSnapDiffMetrics() {
    return ozoneManager.getMetrics().getSnapshotDiffMetrics();
  }

  @VisibleForTesting
  protected BucketLayout getBucketLayout(final String volume,
                                         final String bucket,
                                         final OMMetadataManager mManager)
      throws IOException {
    final String bucketTableKey = mManager.getBucketKey(volume, bucket);
    return mManager.getBucketTable().get(bucketTableKey).getBucketLayout();
  }

  private boolean areKeysEqual(WithObjectID oldKey, WithObjectID newKey) {
    if (oldKey == null && newKey == null) {
      return true;
    }
    if (oldKey != null) {
      return oldKey.equals(newKey);
    }
    return false;
  }

  /**
   * check if the given key is in the bucket specified by tablePrefix map.
   */
  boolean isKeyInBucket(String key, TablePrefixInfo tablePrefixInfo,
                        String tableName) {
    return key.startsWith(tablePrefixInfo.getTablePrefix(tableName));
  }

  /**
   * Loads the jobs which are in_progress and submits them to executor to start
   * processing.
   * This is needed to load previously running (in_progress) jobs to the
   * executor on service start up when OM restarts. If not done, these jobs
   * will never be completed if OM crashes when jobs were running.
   * Don't need to load queued jobs because responses for queued jobs were never
   * returned to client. In short, we don't return queued job status to client.
   * When client re-submits previously queued job, workflow will pick it and
   * execute it.
   */
  /**
   * Deletes all persisted report rows for {@code jobId}. Resume after OM restart
   * regenerates the report from scratch; without this, partial rows from an earlier
   * run (including under a previous diff-type key prefix) would remain visible.
   */
  private void deleteReportEntriesForJob(String jobId) throws IOException {
    try (ManagedWriteBatch writeBatch = new ManagedWriteBatch();
         ManagedWriteOptions writeOptions = new ManagedWriteOptions()) {
      byte[] beginKey = codecRegistry.asRawData(jobId + DELIMITER + 0);
      byte[] endKey = codecRegistry.asRawData(getLexicographicallyHigherString(jobId + DELIMITER));
      writeBatch.deleteRange(snapDiffReportCfh, beginKey, endKey);
      db.get().write(writeOptions, writeBatch);
    } catch (RocksDBException e) {
      throw new IOException(e);
    }
  }

  @VisibleForTesting
  void loadJobsOnStartUp() {

    try (ClosableIterator<Map.Entry<String, SnapshotDiffJob>> iterator =
             snapDiffJobTable.iterator()) {
      while (iterator.hasNext()) {
        Map.Entry<String, SnapshotDiffJob> next = iterator.next();
        String jobKey = next.getKey();
        SnapshotDiffJob snapshotDiffJob = next.getValue();
        if (snapshotDiffJob.getStatus() == IN_PROGRESS) {
          try {
            deleteReportEntriesForJob(snapshotDiffJob.getJobId());
          } catch (IOException e) {
            LOG.error("Failed to clear partial snap diff report for job {} on OM restart",
                snapshotDiffJob.getJobId(), e);
            updateJobStatusToFailed(jobKey, e.getMessage());
            continue;
          }
          // This is done just to be in parity of the workflow.
          // If job status is not updated to QUEUED, workflow will fail when
          // job gets submitted to executor and its status is IN_PROGRESS.
          // Because according to workflow job can change its state from
          // QUEUED to IN_PROGRESS but not IN_PROGRESS to IN_PROGRESS.
          updateJobStatus(jobKey, IN_PROGRESS, QUEUED);

          submitSnapDiffJob(jobKey,
              snapshotDiffJob.getJobId(),
              snapshotDiffJob.getVolume(),
              snapshotDiffJob.getBucket(),
              snapshotDiffJob.getFromSnapshot(),
              snapshotDiffJob.getToSnapshot(),
              snapshotDiffJob.isForceFullDiff(),
              snapshotDiffJob.isNativeDiffDisabled(),
              snapshotDiffJob.isOrderedReport());
        }
      }
    }
  }

  @Override
  public List<SnapshotDiffJob> getSnapshotDiffJobs() {
    List<SnapshotDiffJob> jobs = new ArrayList<>();
    try (ClosableIterator<Map.Entry<String, SnapshotDiffJob>> iterator =
             snapDiffJobTable.iterator()) {
      while (iterator.hasNext()) {
        jobs.add(iterator.next().getValue());
      }
    }
    return jobs;
  }

  private void registerMXBean() {
    this.snapshotDiffManagerBeanName = HddsUtils.registerWithJmxProperties(
        "OzoneManager", "SnapshotDiffManager",
        Collections.emptyMap(), this);
  }

  private void unregisterMXBean() {
    if (this.snapshotDiffManagerBeanName != null) {
      MBeans.unregister(this.snapshotDiffManagerBeanName);
      this.snapshotDiffManagerBeanName = null;
    }
  }

  @Override
  public void close() {
    unregisterMXBean();
    if (snapDiffExecutor != null) {
      closeExecutorService(snapDiffExecutor, "SnapDiffExecutor");
    }
  }

  private void closeExecutorService(ExecutorService executorService,
                                    String serviceName) {
    if (executorService != null) {
      LOG.info("Shutting down executorService: '{}'", serviceName);
      executorService.shutdownNow();
      try {
        if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
          executorService.shutdownNow();
        }
      } catch (InterruptedException e) {
        // Re-interrupt the thread while catching InterruptedException
        Thread.currentThread().interrupt();
        executorService.shutdownNow();
      }
    }
  }

  /**
   * A page of snapshot diff report entries paired with the token of the next page,
   * used as the result of reading one page of a snapshot diff report.
   */
  record DiffReportPage(List<DiffReportEntry> entries, String nextToken) {
  }
}
