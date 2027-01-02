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

import static org.apache.hadoop.hdds.utils.db.DBStoreBuilder.DEFAULT_COLUMN_FAMILY_NAME;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_OM_SNAPSHOT_LOAD_NATIVE_LIB;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_OM_SNAPSHOT_LOAD_NATIVE_LIB_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConsts.OM_KEY_PREFIX;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_MAX_ALLOWED_KEYS_CHANGED_PER_DIFF_JOB;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_MAX_ALLOWED_KEYS_CHANGED_PER_DIFF_JOB_DEFAULT;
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
import static org.apache.hadoop.ozone.om.helpers.BucketLayout.FILE_SYSTEM_OPTIMIZED;
import static org.apache.hadoop.ozone.om.helpers.BucketLayout.LEGACY;
import static org.apache.hadoop.ozone.om.helpers.BucketLayout.OBJECT_STORE;
import static org.apache.hadoop.ozone.om.helpers.SnapshotInfo.getTableKey;
import static org.apache.hadoop.ozone.om.lock.DAGLeveledResource.SNAPSHOT_DB_LOCK;
import static org.apache.hadoop.ozone.om.snapshot.db.SnapshotDiffDBDefinition.SNAP_DIFF_JOB_TABLE_NAME;
import static org.apache.hadoop.ozone.om.snapshot.db.SnapshotDiffDBDefinition.SNAP_DIFF_PURGED_JOB_TABLE_NAME;
import static org.apache.hadoop.ozone.om.snapshot.db.SnapshotDiffDBDefinition.SNAP_DIFF_REPORT_TABLE_NAME;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_ALREADY_CANCELLED_JOB;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_ALREADY_DONE_JOB;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_ALREADY_FAILED_JOB;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_JOB_NOT_EXIST;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_NON_CANCELLABLE;
import static org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage.CANCEL_SUCCEEDED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffReportOzone.getDiffReportEntryCodec;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.CANCELLED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.DONE;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.FAILED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.IN_PROGRESS;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.NOT_FOUND;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.QUEUED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.REJECTED;
import static org.apache.ratis.util.JavaUtils.attempt;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.CacheLoader;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import jakarta.annotation.Nonnull;
import java.io.File;
import java.io.IOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.hadoop.hdds.StringUtils;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.db.CodecRegistry;
import org.apache.hadoop.hdds.utils.db.RDBStore;
import org.apache.hadoop.hdds.utils.db.RocksDatabase;
import org.apache.hadoop.hdds.utils.db.SstFileSetReader;
import org.apache.hadoop.hdds.utils.db.StringInMemoryTestTable;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.TablePrefixInfo;
import org.apache.hadoop.hdds.utils.db.managed.ManagedColumnFamilyOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedDBOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedRocksDB;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.protocol.SnapshotDiffReport;
import org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffReportEntry;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OMMetrics;
import org.apache.hadoop.ozone.om.OmSnapshot;
import org.apache.hadoop.ozone.om.OmSnapshotManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotDiffJob;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.helpers.WithParentObjectId;
import org.apache.hadoop.ozone.om.lock.OmReadOnlyLock;
import org.apache.hadoop.ozone.om.lock.OzoneManagerLock;
import org.apache.hadoop.ozone.om.snapshot.SnapshotTestUtils.StubbedPersistentMap;
import org.apache.hadoop.ozone.om.snapshot.diff.MergeJoinSnapDiffWriter;
import org.apache.hadoop.ozone.om.snapshot.diff.ReportWriteResult;
import org.apache.hadoop.ozone.om.snapshot.diff.SnapDiffJobStore;
import org.apache.hadoop.ozone.om.snapshot.diff.delta.CompositeDeltaDiffComputer;
import org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse;
import org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse.CancelMessage;
import org.apache.hadoop.ozone.snapshot.ListSnapshotDiffJobResponse;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffReportOzone;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus;
import org.apache.hadoop.ozone.snapshot.SubmitSnapshotDiffResponse;
import org.apache.hadoop.ozone.util.ClosableIterator;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.ExitUtil;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ozone.test.HddsWhiteboxTestUtils;
import org.apache.ratis.util.ExitUtils;
import org.apache.ratis.util.TimeDuration;
import org.apache.ratis.util.function.UncheckedAutoCloseableSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RocksDBException;

/**
 * Tests for SnapshotDiffManager.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class TestSnapshotDiffManager {
  private static final String VOLUME_NAME = "volume";
  private static final String BUCKET_NAME = "bucket";
  private ManagedRocksDB db;
  private ManagedDBOptions dbOptions;
  private ManagedColumnFamilyOptions columnFamilyOptions;
  private List<ColumnFamilyHandle> columnFamilyHandles;
  private ColumnFamilyHandle snapDiffJobTable;
  private ColumnFamilyHandle snapDiffReportTable;
  private ColumnFamilyHandle snapDiffPurgedJobTable;
  private SnapshotDiffManager snapshotDiffManager;
  private final List<JobStatus> jobStatuses = Arrays.asList(QUEUED, IN_PROGRESS,
      DONE, REJECTED, FAILED);

  private SnapshotInfo snapshotInfo;
  private final List<String> snapshotNames = new ArrayList<>();
  private final List<SnapshotInfo> snapshotInfoList = new ArrayList<>();
  private final List<SnapshotDiffJob> snapDiffJobs = new ArrayList<>();
  @TempDir
  private File dbDir;
  @Mock
  private OMMetadataManager omMetadataManager;
  @Mock
  private OzoneManager ozoneManager;
  @Mock
  private OzoneConfiguration configuration;
  @Mock
  private Table<String, SnapshotInfo> snapshotInfoTable;
  @Mock
  private Table<String, OmBucketInfo> bucketInfoTable;
  @Mock
  private Table<String, OmKeyInfo> keyInfoTable;
  @Mock
  private OmBucketInfo omBucketInfo;
  @Mock
  private RDBStore dbStore;

  private static CodecRegistry codecRegistry;

  private final BiFunction<SnapshotInfo, SnapshotInfo, String>
      generateSnapDiffJobKey =
          (SnapshotInfo fromSnapshotInfo, SnapshotInfo toSnapshotInfo) ->
              fromSnapshotInfo.getSnapshotId() + DELIMITER +
                  toSnapshotInfo.getSnapshotId();

  @BeforeAll
  public static void initCodecRegistry() {
    codecRegistry = CodecRegistry.newBuilder()
        .addCodec(DiffReportEntry.class, getDiffReportEntryCodec())
        .addCodec(SnapshotDiffJob.class, SnapshotDiffJob.codec())
        .addCodec(OmKeyInfo.class, OmKeyInfo.getKeyTableCodec())
        .addCodec(OmDirectoryInfo.class, OmDirectoryInfo.getCodec())
        .build();
  }

  @BeforeEach
  public void init() throws RocksDBException, IOException, ExecutionException {
    ExitUtils.disableSystemExit();
    ExitUtil.disableSystemExit();

    OzoneConfiguration conf = new OzoneConfiguration();
    OMMetrics omMetrics = OMMetrics.create(conf);

    dbOptions = new ManagedDBOptions();
    dbOptions.setCreateIfMissing(true);
    columnFamilyOptions = new ManagedColumnFamilyOptions();

    List<ColumnFamilyDescriptor> columnFamilyDescriptors =
        Collections.singletonList(new ColumnFamilyDescriptor(
            StringUtils.string2Bytes(DEFAULT_COLUMN_FAMILY_NAME),
            columnFamilyOptions));

    columnFamilyHandles = new ArrayList<>();

    db = ManagedRocksDB.open(dbOptions, dbDir.getAbsolutePath(),
        columnFamilyDescriptors, columnFamilyHandles);

    snapDiffJobTable = db.get().createColumnFamily(
        new ColumnFamilyDescriptor(
            StringUtils.string2Bytes(SNAP_DIFF_JOB_TABLE_NAME),
            columnFamilyOptions));
    snapDiffReportTable = db.get().createColumnFamily(
        new ColumnFamilyDescriptor(
            StringUtils.string2Bytes(SNAP_DIFF_REPORT_TABLE_NAME),
            columnFamilyOptions));
    snapDiffPurgedJobTable = db.get().createColumnFamily(
        new ColumnFamilyDescriptor(
            StringUtils.string2Bytes(SNAP_DIFF_PURGED_JOB_TABLE_NAME),
            columnFamilyOptions));

    columnFamilyHandles.add(snapDiffJobTable);
    columnFamilyHandles.add(snapDiffReportTable);
    columnFamilyHandles.add(snapDiffPurgedJobTable);

    String snapshotNamePrefix = "snap-";
    String snapshotPath = "snapshotPath";
    UUID baseSnapshotId = UUID.randomUUID();
    String baseSnapshotName = snapshotNamePrefix + baseSnapshotId;
    snapshotInfo = new SnapshotInfo.Builder()
        .setSnapshotId(baseSnapshotId)
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setName(baseSnapshotName)
        .setSnapshotPath(snapshotPath)
        .build();

    for (JobStatus jobStatus : jobStatuses) {
      UUID targetSnapshotId = UUID.randomUUID();
      String targetSnapshotName = snapshotNamePrefix +
          targetSnapshotId;
      SnapshotInfo targetSnapshot = new SnapshotInfo.Builder()
          .setSnapshotId(targetSnapshotId)
          .setVolumeName(VOLUME_NAME)
          .setBucketName(BUCKET_NAME)
          .setName(targetSnapshotName)
          .setSnapshotPath(snapshotPath)
          .build();

      SnapshotDiffJob diffJob = new SnapshotDiffJob(System.currentTimeMillis(),
          UUID.randomUUID().toString(), jobStatus, VOLUME_NAME, BUCKET_NAME,
          baseSnapshotName, targetSnapshotName, false, false, 0,
          null, 0.0, "");

      snapshotNames.add(targetSnapshotName);
      snapshotInfoList.add(targetSnapshot);
      snapDiffJobs.add(diffJob);
    }

    String bucketTableKey =
        OM_KEY_PREFIX + VOLUME_NAME + OM_KEY_PREFIX + BUCKET_NAME;

    when(configuration
        .getTimeDuration(OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME,
            OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME_DEFAULT,
            TimeUnit.MILLISECONDS))
        .thenReturn(OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME_DEFAULT);
    when(configuration.
        getBoolean(OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF,
            OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF_DEFAULT))
        .thenReturn(OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF_DEFAULT);
    when(configuration
        .getLong(OZONE_OM_SNAPSHOT_DIFF_MAX_ALLOWED_KEYS_CHANGED_PER_DIFF_JOB,
            OZONE_OM_SNAPSHOT_DIFF_MAX_ALLOWED_KEYS_CHANGED_PER_DIFF_JOB_DEFAULT
        ))
        .thenReturn(
            OZONE_OM_SNAPSHOT_DIFF_MAX_ALLOWED_KEYS_CHANGED_PER_DIFF_JOB_DEFAULT
        );
    when(configuration
        .getInt(OZONE_OM_SNAPSHOT_DIFF_THREAD_POOL_SIZE,
            OZONE_OM_SNAPSHOT_DIFF_THREAD_POOL_SIZE_DEFAULT))
        .thenReturn(OZONE_OM_SNAPSHOT_DIFF_THREAD_POOL_SIZE_DEFAULT);
    when(configuration.getBoolean(OZONE_OM_SNAPSHOT_LOAD_NATIVE_LIB,
        OZONE_OM_SNAPSHOT_LOAD_NATIVE_LIB_DEFAULT))
        .thenReturn(OZONE_OM_SNAPSHOT_LOAD_NATIVE_LIB_DEFAULT);
    when(configuration.getBoolean(OZONE_OM_SNAPSHOT_DIFF_OPTIMIZED_ENABLED,
        OZONE_OM_SNAPSHOT_DIFF_OPTIMIZED_ENABLED_DEFAULT))
        .thenReturn(OZONE_OM_SNAPSHOT_DIFF_OPTIMIZED_ENABLED_DEFAULT);

    for (int i = 0; i < jobStatuses.size(); i++) {
      when(snapshotInfoTable.get(getTableKey(VOLUME_NAME, BUCKET_NAME,
          snapshotNames.get(i)))).thenReturn(snapshotInfoList.get(i));
    }

    when(snapshotInfoTable.get(getTableKey(VOLUME_NAME, BUCKET_NAME,
        baseSnapshotName))).thenReturn(snapshotInfo);
    RocksDatabase rocksDatabase = mock(RocksDatabase.class);

    when(rocksDatabase.getManagedRocksDb()).thenReturn(db);
    when(dbStore.getDbLocation()).thenReturn(dbDir);
    when(dbStore.getSnapshotMetadataDir()).thenReturn(dbDir.getAbsolutePath());
    when(dbStore.getDb()).thenReturn(rocksDatabase);
    when(omBucketInfo.getBucketLayout()).thenReturn(LEGACY);
    when(bucketInfoTable.get(bucketTableKey)).thenReturn(omBucketInfo);
    when(omMetadataManager.getStore()).thenReturn(dbStore);
    when(omMetadataManager.getLock()).thenReturn(new OmReadOnlyLock());
    when(omMetadataManager.getSnapshotInfoTable())
        .thenReturn(snapshotInfoTable);
    when(omMetadataManager.getBucketTable()).thenReturn(bucketInfoTable);
    when(omMetadataManager.getBucketKey(VOLUME_NAME, BUCKET_NAME))
        .thenReturn(bucketTableKey);
    when(omMetadataManager.getKeyTable(LEGACY)).thenReturn(keyInfoTable);
    when(ozoneManager.getMetrics()).thenReturn(omMetrics);
    when(ozoneManager.getConfiguration()).thenReturn(configuration);
    when(ozoneManager.getMetadataManager()).thenReturn(omMetadataManager);

    OmSnapshotManager omSnapshotManager = mock(OmSnapshotManager.class);
    when(ozoneManager.getOmSnapshotManager()).thenReturn(omSnapshotManager);
    SnapshotCache snapshotCache = new SnapshotCache(mockCacheLoader(), 10, omMetrics, 0, true,
        new OmReadOnlyLock());

    HddsWhiteboxTestUtils.setInternalState(omSnapshotManager, "ozoneManager", ozoneManager);
    HddsWhiteboxTestUtils.setInternalState(omSnapshotManager, "snapshotCache", snapshotCache);
    Mockito.doCallRealMethod().when(omSnapshotManager)
        .getActiveSnapshot(anyString(), anyString(), anyString(), any(UUID.class));
    when(ozoneManager.getOmSnapshotManager()).thenReturn(omSnapshotManager);
    snapshotDiffManager = new SnapshotDiffManager(db, ozoneManager,
        snapDiffJobTable, snapDiffReportTable, snapDiffPurgedJobTable,
        columnFamilyOptions, codecRegistry);
    when(omSnapshotManager.getDiffCleanupServiceInterval()).thenReturn(0L);
  }

  private static Stream<Arguments> snapshotDiffLockScenarios() {
    // 0 returns before opening; 1/2 fail on that open; 3 allows both opens to succeed.
    return Stream.of(
        Arguments.of(0, false, false), Arguments.of(1, false, false),
        Arguments.of(2, false, false), Arguments.of(3, false, false),
        Arguments.of(3, true, false), Arguments.of(0, false, true),
        Arguments.of(1, false, true), Arguments.of(2, false, true),
        Arguments.of(3, false, true), Arguments.of(3, true, true));
  }

  @ParameterizedTest
  @MethodSource("snapshotDiffLockScenarios")
  public void testSnapshotDiffLocks(int failOnOpen, boolean sameSnapshot, boolean optimized) throws Exception {
    testSnapshotDiffLocks(failOnOpen, sameSnapshot, optimized, false);
  }

  @Test
  public void testSnapshotDiffLocksAfterCloseFailure() throws Exception {
    testSnapshotDiffLocks(3, false, false, true);
  }

  private void testSnapshotDiffLocks(int failOnOpen, boolean sameSnapshot, boolean optimized,
      boolean failOnClose) throws Exception {
    SnapshotInfo from = snapshotInfo;
    SnapshotInfo to = sameSnapshot ? from : snapshotInfoList.get(0);
    OzoneManagerLock lock = new OzoneManagerLock(new OzoneConfiguration());
    when(omMetadataManager.getLock()).thenReturn(lock);
    try (SnapshotCache cache = new SnapshotCache(mockCacheLoader(), 10, ozoneManager.getMetrics(), 0, true, lock)) {
      SnapshotDiffManager manager = spy(newSnapshotDiffManagerWithOptimizedEnabled(optimized));
      String jobId = UUID.randomUUID().toString();
      doReturn(failOnOpen != 0, false).when(manager).areDiffJobAndSnapshotsActive(
          VOLUME_NAME, BUCKET_NAME, from.getName(), to.getName(), jobId);
      AtomicInteger opens = new AtomicInteger();
      OmSnapshotManager omSnapshotManager = ozoneManager.getOmSnapshotManager();
      doAnswer(invocation -> {
        // Both stripes must be held before even the first snapshot is opened.
        assertTrue(lock.getReadHoldCount(SNAPSHOT_DB_LOCK, from.getSnapshotId().toString()) > 0);
        assertTrue(lock.getReadHoldCount(SNAPSHOT_DB_LOCK, to.getSnapshotId().toString()) > 0);
        if (opens.incrementAndGet() == failOnOpen) {
          throw new IOException("Snapshot load failed");
        }
        String name = invocation.getArgument(2);
        UncheckedAutoCloseableSupplier<OmSnapshot> handle =
            cache.get(name.equals(from.getName()) ? from.getSnapshotId() : to.getSnapshotId());
        if (failOnClose && opens.get() == 1) {
          UncheckedAutoCloseableSupplier<OmSnapshot> failingHandle = spy(handle);
          doAnswer(closeInvocation -> {
            handle.close();
            throw new IllegalStateException("Snapshot close failed");
          }).when(failingHandle).close();
          return failingHandle;
        }
        return handle;
      }).when(omSnapshotManager).getActiveSnapshot(anyString(), anyString(), anyString(), any(UUID.class));
      String jobKey = generateSnapDiffJobKey.apply(from, to);
      manager.getSnapDiffJobTable().put(jobKey, new SnapshotDiffJob(System.currentTimeMillis(), jobId,
          IN_PROGRESS, VOLUME_NAME, BUCKET_NAME, from.getName(), to.getName(), false, false, 0, null, 0.0, ""));
      if (failOnOpen == 1 || failOnOpen == 2) {
        RuntimeException failure = assertThrows(RuntimeException.class, () -> manager.generateSnapshotDiffReport(
            jobKey, jobId, VOLUME_NAME, BUCKET_NAME, from.getName(), to.getName(), true, false, false));
        assertEquals("Snapshot load failed", failure.getCause().getMessage());
        assertEquals(FAILED, manager.getSnapDiffJobTable().get(jobKey).getStatus());
      } else {
        manager.generateSnapshotDiffReport(jobKey, jobId, VOLUME_NAME, BUCKET_NAME,
            from.getName(), to.getName(), true, false, false);
      }
      assertEquals(failOnOpen == 0 ? 0 : Math.min(failOnOpen, 2), opens.get());
      assertEquals(0, lock.getReadHoldCount(SNAPSHOT_DB_LOCK, from.getSnapshotId().toString()));
      assertEquals(0, lock.getReadHoldCount(SNAPSHOT_DB_LOCK, to.getSnapshotId().toString()));
      assertEquals(0, cache.totalRefCount(from.getSnapshotId()));
      assertEquals(0, cache.totalRefCount(to.getSnapshotId()));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  public void testSnapshotDiffLocksAfterSnapshotNameReuse(int replaceOnOpen) throws Exception {
    SnapshotInfo from = snapshotInfo;
    SnapshotInfo to = snapshotInfoList.get(0);
    OzoneManagerLock lock = new OzoneManagerLock(new OzoneConfiguration());
    when(omMetadataManager.getLock()).thenReturn(lock);
    try (SnapshotCache cache = new SnapshotCache(mockCacheLoader(), 10, ozoneManager.getMetrics(), 0, true, lock)) {
      SnapshotDiffManager manager = spy(snapshotDiffManager);
      String jobId = UUID.randomUUID().toString();
      doReturn(true, false).when(manager).areDiffJobAndSnapshotsActive(
          VOLUME_NAME, BUCKET_NAME, from.getName(), to.getName(), jobId);
      Set<UUID> openedIds = new LinkedHashSet<>();
      Set<UUID> replacementIds = new LinkedHashSet<>();
      AtomicInteger opens = new AtomicInteger();
      OmSnapshotManager omSnapshotManager = ozoneManager.getOmSnapshotManager();
      HddsWhiteboxTestUtils.setInternalState(omSnapshotManager, "snapshotCache", cache);
      doAnswer(invocation -> {
        if (opens.incrementAndGet() == replaceOnOpen) {
          assertTrue(lock.getReadHoldCount(SNAPSHOT_DB_LOCK, from.getSnapshotId().toString()) > 0);
          assertTrue(lock.getReadHoldCount(SNAPSHOT_DB_LOCK, to.getSnapshotId().toString()) > 0);
          UUID replacementId = LongStream.range(0, 1024).mapToObj(id -> new UUID(0, id))
              .filter(id -> lock.getReadHoldCount(SNAPSHOT_DB_LOCK, id.toString()) == 0)
              .findFirst().orElseThrow(() -> new AssertionError("No unheld snapshot DB stripe found"));
          // Simulate A being renamed away and C taking A's old name after A and B were prelocked.
          SnapshotInfo original = replaceOnOpen == 1 ? from : to;
          SnapshotInfo replacement = original.toBuilder().setSnapshotId(replacementId).build();
          replacementIds.add(replacementId);
          when(snapshotInfoTable.get(original.getTableKey())).thenReturn(replacement);
        }
        UUID id = invocation.getArgument(3);
        assertTrue(lock.getReadHoldCount(SNAPSHOT_DB_LOCK, id.toString()) > 0);
        Object handle = invocation.callRealMethod();
        openedIds.add(id);
        return handle;
      }).when(omSnapshotManager).getActiveSnapshot(anyString(), anyString(), anyString(), any(UUID.class));
      String jobKey = generateSnapDiffJobKey.apply(from, to);
      manager.getSnapDiffJobTable().put(jobKey, new SnapshotDiffJob(System.currentTimeMillis(), jobId,
          IN_PROGRESS, VOLUME_NAME, BUCKET_NAME, from.getName(), to.getName(), false, false, 0, null, 0.0, ""));

      RuntimeException failure = assertThrows(RuntimeException.class, () -> manager.generateSnapshotDiffReport(
          jobKey, jobId, VOLUME_NAME, BUCKET_NAME, from.getName(), to.getName(), true, false, false));
      assertThat(failure).cause().hasMessageContaining("Snapshot name mapping changed");
      assertEquals(FAILED, manager.getSnapDiffJobTable().get(jobKey).getStatus());
      assertEquals(replaceOnOpen, opens.get());
      assertEquals(replaceOnOpen - 1, openedIds.size());
      Set<UUID> snapshotIds = new LinkedHashSet<>(replacementIds);
      snapshotIds.add(from.getSnapshotId());
      snapshotIds.add(to.getSnapshotId());
      for (UUID id : snapshotIds) {
        assertEquals(0, lock.getReadHoldCount(SNAPSHOT_DB_LOCK, id.toString()));
        assertEquals(0, cache.totalRefCount(id));
      }
    }
  }

  private SnapshotDiffManager newSnapshotDiffManagerWithOptimizedEnabled(boolean enabled)
      throws IOException {
    when(configuration.getBoolean(OZONE_OM_SNAPSHOT_DIFF_OPTIMIZED_ENABLED,
        OZONE_OM_SNAPSHOT_DIFF_OPTIMIZED_ENABLED_DEFAULT)).thenReturn(enabled);
    return new SnapshotDiffManager(db, ozoneManager, snapDiffJobTable, snapDiffReportTable,
        snapDiffPurgedJobTable, columnFamilyOptions, codecRegistry);
  }

  private CacheLoader<UUID, OmSnapshot> mockCacheLoader() {
    return new CacheLoader<UUID, OmSnapshot>() {
      @Nonnull
      @Override
      public OmSnapshot load(@Nonnull UUID key) {
        return getMockedOmSnapshot(key);
      }
    };
  }

  @AfterEach
  public void tearDown() {
    IOUtils.closeQuietly(snapshotDiffManager);
    IOUtils.closeQuietly(columnFamilyHandles);
    IOUtils.closeQuietly(db, dbOptions, columnFamilyOptions);
  }

  private OmSnapshot getMockedOmSnapshot(UUID snapshotId) {
    OmSnapshot omSnapshot = mock(OmSnapshot.class);
    when(omSnapshot.getName()).thenReturn(snapshotId.toString());
    when(omSnapshot.getMetadataManager()).thenReturn(omMetadataManager);
    when(omMetadataManager.getStore()).thenReturn(dbStore);
    when(omSnapshot.getSnapshotID()).thenReturn(snapshotId);
    return omSnapshot;
  }

  private WithParentObjectId getKeyInfo(int objectId, int updateId,
                                        int parentObjectId,
                                        String snapshotTableName) {
    String name = "key" + objectId;
    if (snapshotTableName.equals(DIRECTORY_TABLE)) {
      return OmDirectoryInfo.newBuilder()
          .setObjectID(objectId).setName(name).build();
    }
    return new OmKeyInfo.Builder().setObjectID(objectId)
        .setParentObjectID(parentObjectId)
        .setVolumeName("vol").setBucketName("bucket").setUpdateID(updateId)
        .setReplicationConfig(new ECReplicationConfig(3, 2))
        .setKeyName(name).build();
  }

  private ClosableIterator<String> getNewIterator(Iterator<String> itr) {
    return new ClosableIterator<String>() {
      @Override
      public boolean hasNext() {
        return itr.hasNext();
      }

      @Override
      public String next() {
        return itr.next();
      }

      @Override
      public void close() {

      }
    };
  }

  /**
   * Test mocks the SSTFileReader to return object Ids from 0-50
   * when not reading tombstones & Object Ids 0-100 when reading tombstones.
   * Creating a mock snapshot table where the fromSnapshot Table contains
   * Object Ids in the range 0-25 & 50-100 and toSnapshot Table contains data
   * with object Ids in the range 0-50.
   * Function should return 25-50 in the new Persistent map.
   * In the case of reading tombstones old Snapshot Persistent map should have
   * object Ids in the range 50-100 & should be empty otherwise
   */
  @ParameterizedTest
  @CsvSource({"false," + DIRECTORY_TABLE,
      "true," + DIRECTORY_TABLE,
      "false," + FILE_TABLE,
      "true," + FILE_TABLE,
      "false," + KEY_TABLE,
      "true," + KEY_TABLE})
  public void testObjectIdMapWithTombstoneEntries(boolean nativeLibraryLoaded,
                                                  String snapshotTableName)
      throws IOException, RocksDBException {
    List<String> keysIncludingTombstones = IntStream.range(0, 100)
        .boxed().map(i -> String.valueOf(i % 2) + (i + 100) + "/key" + i).sorted().collect(Collectors.toList());
    // Mocking SST file with keys in SST file excluding tombstones
    List<String> keysExcludingTombstones = IntStream.range(0, 50).boxed()
        .map(i -> String.valueOf(i % 2) + (i + 100) + "/key" + i).sorted().collect(Collectors.toList());

    // Mocking SSTFileReader functions to return the above keys list.
    try (MockedConstruction<SstFileSetReader> mockedSSTFileReader =
             mockConstruction(SstFileSetReader.class,
                 (mock, context) -> {
                   when(mock.getKeyStreamWithTombstone((String) any(), any()))
                       .thenReturn(getNewIterator(keysIncludingTombstones.iterator()));
                   when(mock.getKeyStream(any(), any()))
                       .thenReturn(getNewIterator(keysExcludingTombstones.iterator()));
                 });
    ) {
      Map<String, WithParentObjectId> toSnapshotTableMap =
          IntStream.concat(IntStream.range(0, 25), IntStream.range(50, 100))
              .boxed().collect(Collectors.toMap(i -> String.valueOf(i % 2) + (i + 100) + "/key" + i,
                  i -> getKeyInfo(i, i, i + 100,
                      snapshotTableName)));
      Table<String, WithParentObjectId> toSnapshotTable = new StringInMemoryTestTable<>(toSnapshotTableMap,
          snapshotTableName);

      Map<String, WithParentObjectId> fromSnapshotTableMap =
          IntStream.range(0, 50)
              .boxed().collect(Collectors.toMap(i -> String.valueOf(i % 2) + (i + 100) + "/key" + i,
                  i -> getKeyInfo(i, i, i + 100, snapshotTableName)));

      Table<String, WithParentObjectId> fromSnapshotTable =
          new StringInMemoryTestTable<>(fromSnapshotTableMap, snapshotTableName);

      PersistentMap<byte[], byte[]> oldObjectIdKeyMap =
          new StubbedPersistentMap<>();
      PersistentMap<byte[], byte[]> newObjectIdKeyMap =
          new SnapshotTestUtils.StubbedPersistentMap<>();
      PersistentMap<byte[], Boolean> objectIdsToCheck =
          new SnapshotTestUtils.StubbedPersistentMap<>();

      Set<Long> oldParentIds = Sets.newHashSet();
      Set<Long> newParentIds = Sets.newHashSet();

      SnapshotDiffJob dummyJob = new SnapshotDiffJob(System.currentTimeMillis(),
          "", IN_PROGRESS, VOLUME_NAME, BUCKET_NAME, "from", "to", false, false, 0, null, 0.0, "");
      db.get().put(snapDiffJobTable, codecRegistry.asRawData(""), codecRegistry.asRawData(dummyJob));

      snapshotDiffManager.addToObjectIdMap(toSnapshotTable,
          fromSnapshotTable, Sets.newHashSet(Paths.get("dummy.sst")),
          nativeLibraryLoaded, oldObjectIdKeyMap, newObjectIdKeyMap,
          objectIdsToCheck, Optional.of(oldParentIds),
          Optional.of(newParentIds),
          new TablePrefixInfo(ImmutableMap.of(DIRECTORY_TABLE, "0", KEY_TABLE, "0", FILE_TABLE, "0")), "", "");

      try (ClosableIterator<Map.Entry<byte[], byte[]>> oldObjectIdIter =
               oldObjectIdKeyMap.iterator()) {
        int oldObjectIdCnt = 0;
        while (oldObjectIdIter.hasNext()) {
          Map.Entry<byte[], byte[]> v = oldObjectIdIter.next();
          long objectId = codecRegistry.asObject(v.getKey(), Long.class);
          assertEquals(0, objectId % 2);
          assertThat(objectId).isGreaterThanOrEqualTo(50);
          assertThat(objectId).isLessThan(100);
          oldObjectIdCnt += 1;
        }
        assertEquals(nativeLibraryLoaded ? 25 : 0, oldObjectIdCnt);
      }

      try (ClosableIterator<Map.Entry<byte[], byte[]>> newObjectIdIter = newObjectIdKeyMap.iterator()) {
        int newObjectIdCnt = 0;
        while (newObjectIdIter.hasNext()) {
          Map.Entry<byte[], byte[]> v = newObjectIdIter.next();
          long objectId = codecRegistry.asObject(v.getKey(), Long.class);
          assertEquals(0, objectId % 2);
          assertThat(objectId).isGreaterThanOrEqualTo(26);
          assertThat(objectId).isLessThan(50);
          newObjectIdCnt += 1;
        }
        assertEquals(12, newObjectIdCnt);
      }

      try (ClosableIterator<Entry<byte[], Boolean>>
               objectIdsToCheckIter = objectIdsToCheck.iterator()) {
        int objectIdCnt = 0;
        while (objectIdsToCheckIter.hasNext()) {
          Entry<byte[], Boolean> entry = objectIdsToCheckIter.next();
          byte[] v = entry.getKey();
          long objectId = codecRegistry.asObject(v, Long.class);
          assertEquals(0, objectId % 2);
          assertThat(objectId).isGreaterThanOrEqualTo(26);
          assertThat(objectId).isLessThan(nativeLibraryLoaded ? 100 : 50);
          objectIdCnt += 1;
        }
        assertEquals(nativeLibraryLoaded ? 37 : 12, objectIdCnt);
      }
    }
  }

  @Test
  public void testGenerateDiffReport() throws IOException {
    PersistentMap<byte[], byte[]> oldObjectIdKeyMap =
        new StubbedPersistentMap<>();
    PersistentMap<byte[], byte[]> newObjectIdKeyMap =
        new StubbedPersistentMap<>();
    PersistentMap<byte[], Boolean> objectIdToIsDirMap =
        new SnapshotTestUtils.StubbedPersistentMap<>();
    Map<Long, SnapshotDiffReport.DiffType> diffMap = new HashMap<>();
    AtomicInteger count = new AtomicInteger(0);
    LongStream.range(0, 100).forEach(objectId -> {
      try {
        String key = "key" + objectId;
        byte[] objectIdVal = codecRegistry.asRawData(objectId);
        byte[] keyBytes = codecRegistry.asRawData(key);
        if (objectId >= 0 && objectId <= 25 ||
            objectId >= 50 && objectId <= 100) {
          oldObjectIdKeyMap.put(objectIdVal, keyBytes);
        }
        if (objectId >= 0 && objectId <= 25 &&
            (objectId % 4 == 0 || objectId % 4 == 2) ||
            objectId > 25 && objectId < 50) {
          newObjectIdKeyMap.put(objectIdVal, keyBytes);
        }
        if (objectId >= 0 && objectId <= 25 && objectId % 4 == 1) {
          String renamedKey = "renamed-key" + objectId;
          byte[] renamedKeyBytes = codecRegistry.asRawData(renamedKey);
          newObjectIdKeyMap.put(objectIdVal, renamedKeyBytes);
          diffMap.put(objectId, SnapshotDiffReport.DiffType.RENAME);
          count.getAndIncrement();
        }
        objectIdToIsDirMap.put(objectIdVal, false);
        if (objectId >= 50 && objectId <= 100 ||
            objectId >= 0 && objectId <= 25 && objectId % 4 > 2) {
          diffMap.put(objectId, SnapshotDiffReport.DiffType.DELETE);
          count.getAndIncrement();
        }
        if (objectId >= 0 && objectId <= 25 && objectId % 4 == 0) {
          diffMap.put(objectId, SnapshotDiffReport.DiffType.RENAME);
          count.getAndIncrement();
        }
        if (objectId > 25 && objectId < 50) {
          diffMap.put(objectId, SnapshotDiffReport.DiffType.CREATE);
          count.getAndIncrement();
        }
        if (objectId >= 0 && objectId <= 25 && objectId % 4 == 2) {
          diffMap.put(objectId, SnapshotDiffReport.DiffType.MODIFY);
          count.getAndIncrement();
        }
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });

    String volumeName = "vol";
    String bucketName = "buck";
    String fromSnapName = "fs";
    String toSnapName = "ts";
    try (MockedStatic<SnapshotUtils>
             mockedSnapshotUtils = mockStatic(SnapshotUtils.class)) {
      mockedSnapshotUtils.when(() ->
          SnapshotUtils.isBlockLocationInfoSame(any(OmKeyInfo.class),
              any(OmKeyInfo.class)))
          .thenAnswer(i -> {
            int keyVal = Integer.parseInt(((OmKeyInfo)i.getArgument(0))
                .getKeyName().substring(3));
            return !(keyVal % 4 == 2 && keyVal >= 0 && keyVal <= 25
                && keyVal % 8 == 0);
          });


      Table<String, OmKeyInfo> fromSnapTable = mock(Table.class);
      Table<String, OmKeyInfo> toSnapTable = mock(Table.class);
      when(fromSnapTable.get(anyString())).thenAnswer(i -> {
        OmKeyInfo keyInfo = mock(OmKeyInfo.class);
        when(keyInfo.getKeyName()).thenReturn(i.getArgument(0));
        when(keyInfo.isKeyInfoSame(any(OmKeyInfo.class),
            eq(false), eq(false),
            eq(false), eq(false), eq(true)))
            .thenAnswer(k -> {
              int keyVal = Integer.parseInt(((String)i.getArgument(0))
                  .substring(3));
              return !(keyVal % 4 == 2 && keyVal >= 0 && keyVal <= 25 &&
                  keyVal % 8 != 0);
            });
        return keyInfo;
      });
      when(toSnapTable.get(anyString())).thenAnswer(i -> {
        OmKeyInfo keyInfo = mock(OmKeyInfo.class);
        when(keyInfo.getKeyName()).thenReturn(i.getArgument(0));
        return keyInfo;
      });
      when(fromSnapTable.getName()).thenReturn("table");
      TablePrefixInfo tablePrefixes = new TablePrefixInfo(Collections.emptyMap());
      SnapshotDiffManager spy = spy(snapshotDiffManager);
      doReturn(true).when(spy)
          .areDiffJobAndSnapshotsActive(volumeName, bucketName, fromSnapName,
              toSnapName, "jobId");

      ReportWriteResult totalDiffEntries = spy.generateDiffReport("jobId",
          fromSnapTable, toSnapTable, null, null,
          objectIdToIsDirMap, oldObjectIdKeyMap, newObjectIdKeyMap,
          volumeName, bucketName, fromSnapName, toSnapName, false,
          Optional.empty(), Optional.empty(), tablePrefixes);

      assertEquals(100, totalDiffEntries.entryCount());
      SnapshotDiffJob snapshotDiffJob = new SnapshotDiffJob(0, "jobId",
          JobStatus.DONE, "vol", "buck", "fs", "ts", false,
          true, diffMap.size(), null, 0.0, totalDiffEntries.largestReportKey());
      SnapshotDiffReportOzone snapshotDiffReportOzone =
          snapshotDiffManager.createPageResponse(snapshotDiffJob, "vol",
              "buck", "fs", "ts",
              "", Integer.MAX_VALUE);
      Set<SnapshotDiffReport.DiffType> expectedOrder = new LinkedHashSet<>();
      expectedOrder.add(SnapshotDiffReport.DiffType.DELETE);
      expectedOrder.add(SnapshotDiffReport.DiffType.MODIFY);
      expectedOrder.add(SnapshotDiffReport.DiffType.RENAME);
      expectedOrder.add(SnapshotDiffReport.DiffType.CREATE);

      Set<SnapshotDiffReport.DiffType> actualOrder = new LinkedHashSet<>();
      for (DiffReportEntry entry :
          snapshotDiffReportOzone.getDiffList()) {
        actualOrder.add(entry.getType());
        long objectId = Long.parseLong(
            DFSUtilClient.bytes2String(entry.getSourcePath()).substring(3));
        assertEquals(diffMap.get(objectId), entry.getType());
      }
      assertEquals(expectedOrder, actualOrder);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testSnapshotDiffFailureAfterCancelPreservesCause(boolean checkedException) throws Exception {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    PersistentMap<String, SnapshotDiffJob> jobs = snapshotDiffManager.getSnapDiffJobTable();
    String jobId = UUID.randomUUID().toString();

    jobs.put(ctx.diffJobKey, new SnapshotDiffJob(0L, jobId, IN_PROGRESS,
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 0L, null, 0.0, null));

    Exception originalFailure = checkedException
        ? new IOException("Snapshot load failed") : new IllegalStateException("Snapshot load failed");
    OmSnapshotManager omSnapshotManager = ozoneManager.getOmSnapshotManager();

    doAnswer(invocation -> {
      snapshotDiffManager.cancelSnapshotDiff(ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName);
      throw originalFailure;
    }).when(omSnapshotManager).getActiveSnapshot(
        eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName), any(UUID.class));

    try (LogCapturer logs = LogCapturer.captureLogs(SnapshotDiffManager.class)) {
      RuntimeException failure = assertThrows(RuntimeException.class, () ->
          snapshotDiffManager.generateSnapshotDiffReport(ctx.diffJobKey, jobId, ctx.volumeName, ctx.bucketName,
              ctx.fromSnapshotName, ctx.toSnapshotName, false, false, false));

      assertEquals(CANCELLED, jobs.get(ctx.diffJobKey).getStatus());
      assertThat(failure.getCause()).isSameAs(originalFailure);
      assertThat(logs.getOutput())
          .contains(originalFailure.toString());
    }
  }

  private DiffReportEntry getTestDiffEntry(String jobId,
                                           int idx) throws IOException {
    return new DiffReportEntry(
        SnapshotDiffReport.DiffType.values()[idx %
            SnapshotDiffReport.DiffType.values().length],
        codecRegistry.asRawData(jobId + DELIMITER + idx));
  }

  /**
   * Testing generateDiffReport function by providing PersistentMap containing
   * objectId Map of diff keys to be checked with their corresponding key names.
   */
  @ParameterizedTest
  @CsvSource({"0,10", "1,8", "2,8", "3,8"})
  public void testCreatePageResponse(int startIdx,
                                     int totalNumberOfRecords)
      throws IOException, RocksDBException {
    String testJobId = "jobId";
    String testJobId2 = "jobId2";
    Map<Integer, String> pageMap = new HashMap<>();
    Map<Integer, SnapshotDiffReport.DiffType> typeMap = new HashMap<>();
    List<Integer> indexList = IntStream.range(0, totalNumberOfRecords).boxed().collect(Collectors.toList());

    for (int idx = 0; idx < totalNumberOfRecords; idx++) {
      try {
        DiffReportEntry reportEntry = getTestDiffEntry(testJobId, idx);
        String reportEntryKey = SnapshotDiffManager.getReportKeyForIndex(testJobId, reportEntry.getType(), idx);
        typeMap.put(idx, reportEntry.getType());
        pageMap.put(idx, reportEntryKey.split(DELIMITER)[1]);
        String report2EntryKey = testJobId2 + DELIMITER + idx;
        db.get().put(snapDiffReportTable,
            codecRegistry.asRawData(reportEntryKey),
            codecRegistry.asRawData(reportEntry));
        db.get().put(snapDiffReportTable,
            codecRegistry.asRawData(report2EntryKey),
            codecRegistry.asRawData(getTestDiffEntry(testJobId2, idx)));
      } catch (IOException | RocksDBException e) {
        throw new RuntimeException(e);
      }
    }
    List<SnapshotDiffReport.DiffType> orderedList = Arrays.asList(SnapshotDiffReport.DiffType.DELETE,
        SnapshotDiffReport.DiffType.MODIFY, SnapshotDiffReport.DiffType.RENAME, SnapshotDiffReport.DiffType.CREATE);

    indexList.sort((idx1, idx2) -> {
      if (typeMap.get(idx1) != typeMap.get(idx2)) {
        return orderedList.indexOf(typeMap.get(idx1)) - orderedList.indexOf(typeMap.get(idx2));
      }
      return idx1 - idx2;
    });


    SnapshotDiffJob snapshotDiffJob = new SnapshotDiffJob(0, testJobId,
        JobStatus.DONE, "vol", "buck", "fs", "ts", false,
        true, totalNumberOfRecords, null, 0.0,
        testJobId + DELIMITER + pageMap.get(indexList.get(indexList.size() - 1)));

    SnapshotDiffJob snapshotDiffJob2 = new SnapshotDiffJob(0, testJobId2,
        JobStatus.DONE, "vol", "buck", "fs", "ts", false,
        true, totalNumberOfRecords, null, 0.0, "");

    db.get().put(snapDiffJobTable,
        codecRegistry.asRawData(testJobId),
        codecRegistry.asRawData(snapshotDiffJob));

    db.get().put(snapDiffJobTable,
        codecRegistry.asRawData(testJobId2),
        codecRegistry.asRawData(snapshotDiffJob2));
    for (int pageSize = -1; pageSize <= totalNumberOfRecords; pageSize++) {
      if (pageSize <= 0) {
        int finalPageSize = pageSize;
        assertThrows(IOException.class,
            () -> snapshotDiffManager.createPageResponse(snapshotDiffJob, "vol",
                "buck", "fs", "ts", pageMap.get(startIdx), finalPageSize));
        continue;
      }
      SnapshotDiffReportOzone snapshotDiffReportOzone =
          snapshotDiffManager.createPageResponse(snapshotDiffJob, "vol",
              "buck", "fs", "ts",
              pageMap.get(startIdx), pageSize);
      int expectedTotalNumberOfRecords =
          Math.max(Math.min(pageSize, totalNumberOfRecords - indexList.indexOf(startIdx)), 0);
      assertEquals(snapshotDiffReportOzone.getDiffList().size(), expectedTotalNumberOfRecords);
      int idx = indexList.indexOf(startIdx);
      for (DiffReportEntry entry : snapshotDiffReportOzone.getDiffList()) {
        assertEquals(getTestDiffEntry(testJobId, indexList.get(idx)), entry);
        idx++;
      }

      assertEquals(snapshotDiffReportOzone.getToken() == null ? null :
              Integer.parseInt(snapshotDiffReportOzone.getToken().substring(1)),
          idx == indexList.size() ? null : indexList.get(idx));
    }
  }

  @Test
  public void testCreatePageResponseDependencyOrderedReportKeys() throws Exception {
    String testJobId = "dependencyJob";
    int totalNumberOfRecords = 3;
    List<String> orderedIndexTokens = new ArrayList<>();
    for (int idx = 0; idx < totalNumberOfRecords; idx++) {
      String indexToken = org.apache.commons.lang3.StringUtils.leftPad(String.valueOf(idx), 21, '0');
      orderedIndexTokens.add(indexToken);
      String reportEntryKey = SnapshotDiffManager.getReportKeyForIndex(testJobId, indexToken);
      db.get().put(snapDiffReportTable,
          codecRegistry.asRawData(reportEntryKey),
          codecRegistry.asRawData(getTestDiffEntry(testJobId, idx)));
    }
    String largestIndexToken = orderedIndexTokens.get(totalNumberOfRecords - 1);
    SnapshotDiffJob snapshotDiffJob = new SnapshotDiffJob(0, testJobId,
        JobStatus.DONE, "vol", "buck", "fs", "ts", false,
        true, totalNumberOfRecords, null, 0.0,
        testJobId + DELIMITER + largestIndexToken);

    SnapshotDiffReportOzone firstPage = snapshotDiffManager.createPageResponse(snapshotDiffJob,
        "vol", "buck", "fs", "ts", "", 2);
    assertEquals(2, firstPage.getDiffList().size());
    assertEquals(getTestDiffEntry(testJobId, 0), firstPage.getDiffList().get(0));
    assertEquals(getTestDiffEntry(testJobId, 1), firstPage.getDiffList().get(1));
    assertEquals(orderedIndexTokens.get(2), firstPage.getToken());

    SnapshotDiffReportOzone secondPage = snapshotDiffManager.createPageResponse(snapshotDiffJob,
        "vol", "buck", "fs", "ts", firstPage.getToken(), 2);
    assertEquals(1, secondPage.getDiffList().size());
    assertEquals(getTestDiffEntry(testJobId, 2), secondPage.getDiffList().get(0));
    assertNull(secondPage.getToken());
  }

  /**
   * Once a job is cancelled, it stays in the table until
   * SnapshotDiffCleanupService removes it.
   * Job response until that happens, is CANCELLED.
   */
  @Test
  public void testGetSnapshotDiffReportForCancelledJob() throws IOException {

    String volumeName = "vol-" + RandomStringUtils.secure().nextNumeric(5);
    String bucketName = "bucket-" + RandomStringUtils.secure().nextNumeric(5);

    String fromSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);
    String toSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);

    UUID fromSnapshotUUID = UUID.randomUUID();
    UUID toSnapshotUUID = UUID.randomUUID();

    setupMocksForRunningASnapDiff(volumeName, bucketName);

    setUpSnapshots(volumeName, bucketName, fromSnapshotName,
        toSnapshotName, fromSnapshotUUID, toSnapshotUUID);

    PersistentMap<String, SnapshotDiffJob> snapDiffJobMap =
        snapshotDiffManager.getSnapDiffJobTable();
    String diffJobKey = fromSnapshotUUID + DELIMITER + toSnapshotUUID;

    SnapshotDiffJob diffJob = snapDiffJobMap.get(diffJobKey);
    assertNull(diffJob);


    SnapshotDiffManager spy = spy(snapshotDiffManager);
    doNothing().when(spy).generateSnapshotDiffReport(eq(diffJobKey),
        anyString(), eq(volumeName), eq(bucketName), eq(fromSnapshotName),
        eq(toSnapshotName), eq(false), eq(false), anyBoolean());

    // Submit a new job.
    SnapshotDiffResponse snapshotDiffResponse =
        spy.getSnapshotDiffReport(volumeName, bucketName, fromSnapshotName,
            toSnapshotName, "10", 0, false, false);

    assertEquals(JobStatus.IN_PROGRESS,
        snapshotDiffResponse.getJobStatus());

    // Cancel the job.
    spy.cancelSnapshotDiff(volumeName, bucketName,
        fromSnapshotName, toSnapshotName);

    // Job status should be cancelled until the cleanup
    // service removes the job from the table.
    snapshotDiffResponse = spy.getSnapshotDiffReport(volumeName, bucketName,
        fromSnapshotName, toSnapshotName, "10", 0, false, false);

    assertEquals(JobStatus.CANCELLED,
        snapshotDiffResponse.getJobStatus());

    // Check snapDiffJobTable.
    diffJob = snapDiffJobMap.get(diffJobKey);
    assertNotNull(diffJob);
    assertEquals(JobStatus.CANCELLED,
        diffJob.getStatus());

    // Response should still be cancelled.
    snapshotDiffResponse = spy.getSnapshotDiffReport(volumeName, bucketName,
        fromSnapshotName, toSnapshotName, "100000000000000000000", 0, false, false);

    assertEquals(JobStatus.CANCELLED,
        snapshotDiffResponse.getJobStatus());

    // Check snapDiffJobTable.
    diffJob = snapDiffJobMap.get(diffJobKey);
    assertNotNull(diffJob);
    assertEquals(JobStatus.CANCELLED,
        diffJob.getStatus());
  }

  private static Stream<Arguments> snapDiffCancelFailureScenarios() {
    return Stream.of(
        Arguments.of(JobStatus.IN_PROGRESS, CANCEL_SUCCEEDED),
        Arguments.of(JobStatus.CANCELLED, CANCEL_ALREADY_CANCELLED_JOB),
        Arguments.of(JobStatus.DONE, CANCEL_ALREADY_DONE_JOB),
        Arguments.of(JobStatus.QUEUED, CANCEL_NON_CANCELLABLE),
        Arguments.of(JobStatus.FAILED, CANCEL_ALREADY_FAILED_JOB),
        Arguments.of(JobStatus.REJECTED, CANCEL_NON_CANCELLABLE)
    );
  }

  @ParameterizedTest
  @MethodSource("snapDiffCancelFailureScenarios")
  public void testSnapshotDiffCancelFailure(JobStatus jobStatus,
                                            CancelMessage cancelMessage)
      throws IOException {

    String volumeName = "vol-" + RandomStringUtils.secure().nextNumeric(5);
    String bucketName = "bucket-" + RandomStringUtils.secure().nextNumeric(5);

    String fromSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);
    String toSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);

    UUID fromSnapshotUUID = UUID.randomUUID();
    UUID toSnapshotUUID = UUID.randomUUID();

    setupMocksForRunningASnapDiff(volumeName, bucketName);

    setUpSnapshots(volumeName, bucketName, fromSnapshotName,
        toSnapshotName, fromSnapshotUUID, toSnapshotUUID);

    PersistentMap<String, SnapshotDiffJob> snapDiffJobMap =
        snapshotDiffManager.getSnapDiffJobTable();
    String diffJobKey = fromSnapshotUUID + DELIMITER + toSnapshotUUID;

    String jobId = UUID.randomUUID().toString();
    SnapshotDiffJob snapshotDiffJob = new SnapshotDiffJob(0L,
        jobId, jobStatus, volumeName, bucketName, fromSnapshotName, toSnapshotName,
        true, false, 10, null, 0.0, null);

    snapDiffJobMap.put(diffJobKey, snapshotDiffJob);

    CancelSnapshotDiffResponse cancelSnapshotDiff = snapshotDiffManager
        .cancelSnapshotDiff(volumeName, bucketName,
            fromSnapshotName, toSnapshotName);

    assertTrue(cancelSnapshotDiff.getMessage()
        .startsWith(cancelMessage.getMessage()));
  }

  @Test
  public void testCancelNewSnapshotDiff() throws IOException {
    String volumeName = "vol-" + RandomStringUtils.secure().nextNumeric(5);
    String bucketName = "bucket-" + RandomStringUtils.secure().nextNumeric(5);

    String fromSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);
    String toSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);

    UUID fromSnapshotUUID = UUID.randomUUID();
    UUID toSnapshotUUID = UUID.randomUUID();

    setupMocksForRunningASnapDiff(volumeName, bucketName);

    setUpSnapshots(volumeName, bucketName, fromSnapshotName,
        toSnapshotName, fromSnapshotUUID, toSnapshotUUID);

    CancelSnapshotDiffResponse cancelSnapshotDiff = snapshotDiffManager
        .cancelSnapshotDiff(volumeName, bucketName,
            fromSnapshotName, toSnapshotName);

    // The job doesn't exist on the SnapDiffJob table and
    // trying to cancel it should lead to NEW_JOB cancel result.
    assertEquals(CANCEL_JOB_NOT_EXIST.getMessage(),
        cancelSnapshotDiff.getMessage());
  }

  private static Stream<Arguments> listSnapshotDiffJobsScenarios() {
    return Stream.of(
        Arguments.of("queued", false, false),
        Arguments.of("done", false, false),
        Arguments.of("in_progress", false, true),
        Arguments.of("queued", true, true),
        Arguments.of("done", true, true),
        Arguments.of("in_progress", true, true),
        Arguments.of("invalid", true, true),
        Arguments.of("", true, true)
    );
  }

  @ParameterizedTest
  @MethodSource("listSnapshotDiffJobsScenarios")
  public void testListSnapshotDiffJobs(String jobStatus,
                                       boolean listAllStatus,
                                       boolean containsJob)
      throws IOException {
    String volumeName = "vol-" + RandomStringUtils.secure().nextNumeric(5);
    String bucketName = "bucket-" + RandomStringUtils.secure().nextNumeric(5);
    String fromSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);
    String toSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);

    UUID fromSnapshotUUID = UUID.randomUUID();
    UUID toSnapshotUUID = UUID.randomUUID();

    setUpSnapshots(volumeName, bucketName, fromSnapshotName,
        toSnapshotName, fromSnapshotUUID, toSnapshotUUID);

    PersistentMap<String, SnapshotDiffJob> snapDiffJobMap =
        snapshotDiffManager.getSnapDiffJobTable();
    String diffJobKey = fromSnapshotUUID + DELIMITER + toSnapshotUUID;

    SnapshotDiffJob diffJob = snapDiffJobMap.get(diffJobKey);
    assertNull(diffJob);

    ListSnapshotDiffJobResponse snapshotDiffJobList = snapshotDiffManager
        .getSnapshotDiffJobList(volumeName, bucketName, jobStatus, listAllStatus, null, 1000);
    // There are no jobs in the table, therefore
    // the response list should be empty.
    List<SnapshotDiffJob> jobList = snapshotDiffJobList.getSnapshotDiffJobs();
    assertThat(jobList).isEmpty();
    assertNull(snapshotDiffJobList.getLastSnapshotDiffJob());

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    doNothing().when(spy).generateSnapshotDiffReport(eq(diffJobKey),
        anyString(), eq(volumeName), eq(bucketName), eq(fromSnapshotName),
        eq(toSnapshotName), eq(false), eq(false), anyBoolean());

    // SnapshotDiffReport
    SnapshotDiffResponse snapshotDiffResponse =
        spy.getSnapshotDiffReport(volumeName, bucketName, fromSnapshotName,
            toSnapshotName, "100000000000000000000", 0, false, false);

    assertEquals(SnapshotDiffResponse.JobStatus.IN_PROGRESS,
        snapshotDiffResponse.getJobStatus());

    diffJob = snapDiffJobMap.get(diffJobKey);
    assertNotNull(diffJob);
    assertEquals(SnapshotDiffResponse.JobStatus.IN_PROGRESS,
        diffJob.getStatus());

    snapshotDiffJobList = snapshotDiffManager
        .getSnapshotDiffJobList(volumeName, bucketName, jobStatus, listAllStatus, null, 1000);
    jobList = snapshotDiffJobList.getSnapshotDiffJobs();

    // When listAllStatus is true, jobStatus is ignored.
    // If the job is IN_PROGRESS or listAllStatus is used,
    // there should be a response.
    // Otherwise, response list should be empty.
    if (containsJob) {
      assertThat(jobList).contains(diffJob);
    } else {
      assertThat(jobList).isEmpty();
    }
    assertNull(snapshotDiffJobList.getLastSnapshotDiffJob());
  }

  @Test
  public void testListSnapDiffWithInvalidStatus() throws IOException {
    String volumeName = "vol-" + RandomStringUtils.secure().nextNumeric(5);
    String bucketName = "bucket-" + RandomStringUtils.secure().nextNumeric(5);
    String fromSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);
    String toSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);

    UUID fromSnapshotUUID = UUID.randomUUID();
    UUID toSnapshotUUID = UUID.randomUUID();

    setUpSnapshots(volumeName, bucketName, fromSnapshotName,
        toSnapshotName, fromSnapshotUUID, toSnapshotUUID);

    String diffJobKey = fromSnapshotUUID + DELIMITER + toSnapshotUUID;
    SnapshotDiffManager spy = spy(snapshotDiffManager);

    doNothing().when(spy).generateSnapshotDiffReport(eq(diffJobKey),
        anyString(), eq(volumeName), eq(bucketName), eq(fromSnapshotName),
        eq(toSnapshotName), eq(false), eq(false), anyBoolean());

    spy.getSnapshotDiffReport(volumeName, bucketName, fromSnapshotName,
            toSnapshotName, "10", 0, false, false);

    // Invalid status, without listAllStatus true, results in an exception.
    assertThrows(IOException.class, () -> snapshotDiffManager
        .getSnapshotDiffJobList(volumeName, bucketName, "invalid", false, null, 1000));
  }

  @Test
  public void testGenerateDiffReportWhenThereInEntry() {
    PersistentMap<byte[], Boolean> objectIdToIsDirectoryMap =
        new StubbedPersistentMap<>();
    PersistentMap<byte[], byte[]> oldObjIdToKeyMap =
        new StubbedPersistentMap<>();
    PersistentMap<byte[], byte[]> newObjIdToKeyMap =
        new StubbedPersistentMap<>();
    ReportWriteResult totalDiffEntries = snapshotDiffManager.generateDiffReport("jobId",
        keyInfoTable,
        keyInfoTable,
        null,
        null,
        objectIdToIsDirectoryMap,
        oldObjIdToKeyMap,
        newObjIdToKeyMap,
        "volume",
        "bucket",
        "fromSnapshot",
        "toSnapshot",
        false,
        Optional.empty(),
        Optional.empty(),
        new TablePrefixInfo(Collections.emptyMap()));

    assertEquals(0, totalDiffEntries.entryCount());
  }

  @Test
  public void testGenerateDiffReportFailure() throws IOException {
    String volumeName = "vol-" + RandomStringUtils.secure().nextNumeric(5);
    String bucketName = "bucket-" + RandomStringUtils.secure().nextNumeric(5);
    String fromSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);
    String toSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);

    PersistentMap<byte[], Boolean> objectIdToIsDirectoryMap =
        new SnapshotTestUtils.StubbedPersistentMap<>();
    PersistentMap<byte[], byte[]> oldObjIdToKeyMap =
        new StubbedPersistentMap<>();
    PersistentMap<byte[], byte[]> newObjIdToKeyMap =
        new StubbedPersistentMap<>();
    objectIdToIsDirectoryMap.put(codecRegistry.asRawData("randomKey"),
        false);

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    doReturn(true).when(spy)
        .areDiffJobAndSnapshotsActive(volumeName, bucketName,
            fromSnapshotName, toSnapshotName, "jobId");

    IllegalStateException exception = assertThrows(IllegalStateException.class,
        () -> spy.generateDiffReport("jobId",
            keyInfoTable,
            keyInfoTable,
            null,
            null,
            objectIdToIsDirectoryMap,
            oldObjIdToKeyMap,
            newObjIdToKeyMap,
            volumeName,
            bucketName,
            fromSnapshotName,
            toSnapshotName,
            false,
            Optional.empty(),
            Optional.empty(),
            new TablePrefixInfo(Collections.emptyMap()))
    );
    assertEquals("Old and new key name both are null",
        exception.getMessage());
  }

  /**
   * Tests that IN_PROGRESS jobs are submitted to the executor on the service
   * startup.
   */
  @Test
  public void testLoadJobsOnStartUp() throws Exception {
    for (int i = 0; i < snapshotInfoList.size(); i++) {
      uploadSnapshotDiffJobToDb(snapshotInfo, snapshotInfoList.get(i),
          snapDiffJobs.get(i));
    }

    SnapshotDiffManager spy = spy(snapshotDiffManager);

    doAnswer(invocation -> {
          SnapshotDiffJob diffJob = getSnapshotDiffJobFromDb(snapshotInfo,
              snapshotInfoList.get(1));
          diffJob.setTotalDiffEntries(1L);
          diffJob.setStatus(DONE);
          uploadSnapshotDiffJobToDb(snapshotInfo,
              snapshotInfoList.get(1),
              diffJob);
          return null;
        }
    ).when(spy).generateSnapshotDiffReport(anyString(), anyString(),
        eq(VOLUME_NAME), eq(BUCKET_NAME), eq(snapshotInfo.getName()),
        eq(snapshotInfoList.get(1).getName()), eq(false), eq(false), anyBoolean());

    spy.loadJobsOnStartUp();

    // Wait until the job's status is persisted as DONE. Mockito records the
    // invocation before running the stubbed answer, so waiting on verify(...)
    // alone can return while the answer is still executing and has not yet
    // written DONE to the DB, leaving the read below to observe IN_PROGRESS.
    attempt(() -> {
      if (getSnapshotDiffJobFromDb(snapshotInfo, snapshotInfoList.get(1))
          .getStatus() != DONE) {
        throw new IllegalStateException("Snapshot diff job is not DONE yet.");
      }
      return null;
    }, 10, TimeDuration.ONE_SECOND, null, null);

    SnapshotDiffJob snapDiffJob = getSnapshotDiffJobFromDb(snapshotInfo,
        snapshotInfoList.get(1));

    assertEquals(DONE, snapDiffJob.getStatus());
    assertEquals(1L, snapDiffJob.getTotalDiffEntries());
  }

  @Test
  public void testLoadJobsOnStartUpClearsPartialReportRows() throws Exception {
    SnapshotDiffJob inProgressJob = snapDiffJobs.get(1);
    assertEquals(IN_PROGRESS, inProgressJob.getStatus());
    uploadSnapshotDiffJobToDb(snapshotInfo, snapshotInfoList.get(1), inProgressJob);

    SnapshotDiffJob doneJob = snapDiffJobs.get(2);
    assertEquals(DONE, doneJob.getStatus());
    uploadSnapshotDiffJobToDb(snapshotInfo, snapshotInfoList.get(2), doneJob);

    String jobId = inProgressJob.getJobId();
    String doneJobId = doneJob.getJobId();
    DiffReportEntry legacyEntry = getTestDiffEntry(jobId, 0);
    byte[] legacyEntryBytes = codecRegistry.asRawData(legacyEntry);
    byte[] inProgressLegacyKey = codecRegistry.asRawData(
        jobId + DELIMITER + "3" + org.apache.commons.lang3.StringUtils.leftPad("0", 20, '0'));
    byte[] doneJobLegacyKey = codecRegistry.asRawData(
        doneJobId + DELIMITER + "3" + org.apache.commons.lang3.StringUtils.leftPad("0", 20, '0'));
    byte[] currentLayoutKey = codecRegistry.asRawData(
        SnapshotDiffManager.getReportKeyForIndex(jobId, SnapshotDiffReport.DiffType.CREATE, 0));

    db.get().put(snapDiffReportTable, inProgressLegacyKey, legacyEntryBytes);
    db.get().put(snapDiffReportTable, doneJobLegacyKey, legacyEntryBytes);

    DiffReportEntry createEntry = new DiffReportEntry(SnapshotDiffReport.DiffType.CREATE,
        codecRegistry.asRawData("created-after-resume"));

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    doAnswer(invocation -> {
      db.get().put(snapDiffReportTable, currentLayoutKey, codecRegistry.asRawData(createEntry));
      return null;
    }).when(spy).generateSnapshotDiffReport(anyString(), eq(jobId),
        eq(VOLUME_NAME), eq(BUCKET_NAME), eq(snapshotInfo.getName()),
        eq(snapshotInfoList.get(1).getName()), eq(false), eq(false), anyBoolean());

    spy.loadJobsOnStartUp();

    attempt(() -> {
      if (db.get().get(snapDiffReportTable, currentLayoutKey) == null) {
        throw new IllegalStateException("Resumed job has not written the CREATE report row yet.");
      }
      return null;
    }, 10, TimeDuration.ONE_SECOND, null, null);

    assertNull(db.get().get(snapDiffReportTable, inProgressLegacyKey));
    assertNotNull(db.get().get(snapDiffReportTable, currentLayoutKey));
    assertNotNull(db.get().get(snapDiffReportTable, doneJobLegacyKey));
  }

  private SnapshotDiffJob getSnapshotDiffJobFromDb(SnapshotInfo fromSnapshot,
                                                   SnapshotInfo toSnapshot)
      throws IOException, RocksDBException {
    String jobKey = generateSnapDiffJobKey.apply(fromSnapshot, toSnapshot);

    byte[] bytes = db.get()
        .get(snapDiffJobTable, codecRegistry.asRawData(jobKey));
    return codecRegistry.asObject(bytes, SnapshotDiffJob.class);
  }

  private void uploadSnapshotDiffJobToDb(SnapshotInfo fromSnapshot,
                                         SnapshotInfo toSnapshot,
                                         SnapshotDiffJob diffJob)
      throws IOException, RocksDBException {
    String jobKey = generateSnapDiffJobKey.apply(fromSnapshot, toSnapshot);

    byte[] keyBytes = codecRegistry.asRawData(jobKey);
    byte[] jobBytes = codecRegistry.asRawData(diffJob);
    db.get().put(snapDiffJobTable, keyBytes, jobBytes);
  }

  private static Stream<Arguments> threadPoolFullScenarios() {
    int fullThreadPoolSize = 2 * OZONE_OM_SNAPSHOT_DIFF_THREAD_POOL_SIZE_DEFAULT;
    return Stream.of(
        Arguments.of("When the pool drains between job batches",
            true, 45, 0),
        Arguments.of("When the pool does not drain between job batches",
            false, fullThreadPoolSize, 45 - fullThreadPoolSize)
    );
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("threadPoolFullScenarios")
  public void testThreadPoolIsFull(String description,
                                   boolean drainBetweenBatches,
                                   int expectInProgressJobsCount,
                                   int expectRejectedJobsCount)
      throws Exception {
    List<SnapshotInfo> snapshotInfos = createTestSnapshots(10);
    SnapshotDiffManager spy = spy(snapshotDiffManager);

    CountDownLatch blockWorkers = new CountDownLatch(1);
    AtomicInteger completedJobs = new AtomicInteger(0);
    doAnswer(invocation -> {
      blockWorkers.await();
      completedJobs.incrementAndGet();
      return null;
    }).when(spy).generateSnapshotDiffReport(anyString(), anyString(),
        eq(VOLUME_NAME), eq(BUCKET_NAME), anyString(), anyString(),
        eq(false), eq(false), anyBoolean());

    try {
      List<SnapshotDiffResponse> responses = new ArrayList<>();
      int totalSubmitted = 0;
      int fullThreadPoolSize = 2 * OZONE_OM_SNAPSHOT_DIFF_THREAD_POOL_SIZE_DEFAULT;
      boolean latchOpened = false;

      for (int i = 0; i < snapshotInfos.size(); i++) {
        for (int j = i + 1; j < snapshotInfos.size(); j++) {
          String fromSnapshotName = snapshotInfos.get(i).getName();
          String toSnapshotName = snapshotInfos.get(j).getName();

          if (drainBetweenBatches && !latchOpened &&
              totalSubmitted >= fullThreadPoolSize) {
            blockWorkers.countDown();
            latchOpened = true;
          }

          if (drainBetweenBatches && latchOpened) {
            final int currentlySubmitted = totalSubmitted;
            attempt(() -> {
              if (currentlySubmitted - completedJobs.get() >= fullThreadPoolSize) {
                throw new RuntimeException("Thread pool is still full");
              }
              return null;
            }, 10000, TimeDuration.valueOf(1, TimeUnit.MILLISECONDS), null, null);
          }

          responses.add(submitJob(spy, fromSnapshotName, toSnapshotName));
          totalSubmitted++;
        }
      }

      int inProgressJobsCount = 0;
      int rejectedJobsCount = 0;
      for (SnapshotDiffResponse response : responses) {
        if (response.getJobStatus() == IN_PROGRESS) {
          inProgressJobsCount++;
        } else if (response.getJobStatus() == REJECTED) {
          rejectedJobsCount++;
        } else {
          throw new IllegalStateException("Unexpected job status.");
        }
      }

      assertEquals(expectInProgressJobsCount, inProgressJobsCount);
      assertEquals(expectRejectedJobsCount, rejectedJobsCount);

      int notFoundJobs = 0;
      for (int i = 0; i < snapshotInfos.size(); i++) {
        for (int j = i + 1; j < snapshotInfos.size(); j++) {
          SnapshotDiffJob diffJob =
              getSnapshotDiffJobFromDb(snapshotInfos.get(i),
                  snapshotInfos.get(j));
          if (diffJob == null) {
            notFoundJobs++;
          }
        }
      }

      // assert that rejected jobs were removed from the job table as well.
      assertEquals(expectRejectedJobsCount, notFoundJobs);
    } finally {
      blockWorkers.countDown();
    }
  }

  private List<SnapshotInfo> createTestSnapshots(int count) throws IOException {
    List<SnapshotInfo> snapshotInfos = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      UUID snapshotId = UUID.randomUUID();
      String snapshotName = "snap-" + snapshotId;
      SnapshotInfo snapInfo = new SnapshotInfo.Builder()
          .setSnapshotId(snapshotId)
          .setVolumeName(VOLUME_NAME)
          .setBucketName(BUCKET_NAME)
          .setName(snapshotName)
          .setSnapshotPath("fromSnapshotPath")
          .build();
      snapshotInfos.add(snapInfo);
      when(snapshotInfoTable.get(getTableKey(VOLUME_NAME, BUCKET_NAME, snapshotName)))
          .thenReturn(snapInfo);
    }
    return snapshotInfos;
  }

  private SnapshotDiffResponse submitJob(SnapshotDiffManager diffManager,
                                         String fromSnapshotName,
                                         String toSnapshotName) {
    try {
      return diffManager.getSnapshotDiffReport(VOLUME_NAME, BUCKET_NAME,
          fromSnapshotName, toSnapshotName, "100000000000000000000", 1000, false, false);
    } catch (IOException exception) {
      throw new RuntimeException(exception);
    }
  }

  private static final class SnapDiffTestContext {
    private final String volumeName;
    private final String bucketName;
    private final String fromSnapshotName;
    private final String toSnapshotName;
    private final String diffJobKey;

    private SnapDiffTestContext(
        String volumeName,
        String bucketName,
        String fromSnapshotName,
        String toSnapshotName,
        String diffJobKey
    ) {
      this.volumeName = volumeName;
      this.bucketName = bucketName;
      this.fromSnapshotName = fromSnapshotName;
      this.toSnapshotName = toSnapshotName;
      this.diffJobKey = diffJobKey;
    }
  }

  private SnapDiffTestContext setupRandomSnapDiffTestContext() throws IOException {
    String volumeName = "vol-" + RandomStringUtils.secure().nextNumeric(5);
    String bucketName = "bucket-" + RandomStringUtils.secure().nextNumeric(5);

    String fromSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);
    String toSnapshotName = "snap-" + RandomStringUtils.secure().nextNumeric(5);

    UUID fromSnapshotUUID = UUID.randomUUID();
    UUID toSnapshotUUID = UUID.randomUUID();

    setupMocksForRunningASnapDiff(volumeName, bucketName);
    setUpSnapshots(volumeName, bucketName, fromSnapshotName, toSnapshotName,
        fromSnapshotUUID, toSnapshotUUID);

    String diffJobKey = fromSnapshotUUID + DELIMITER + toSnapshotUUID;
    return new SnapDiffTestContext(volumeName, bucketName, fromSnapshotName,
        toSnapshotName, diffJobKey);
  }

  private void setUpSnapshots(String volumeName, String bucketName,
                              String fromSnapshotName, String toSnapshotName,
                              UUID fromSnapshotUUID, UUID toSnapshotUUID)
      throws IOException {


    SnapshotInfo fromSnapshotInfo =
        getSnapshotInfoInstance(volumeName, bucketName,
            fromSnapshotName, fromSnapshotUUID);
    SnapshotInfo toSnapshotInfo =
        getSnapshotInfoInstance(volumeName, bucketName,
            toSnapshotName, toSnapshotUUID);

    String fromSnapKey = getTableKey(volumeName, bucketName, fromSnapshotName);
    String toSnapKey = getTableKey(volumeName, bucketName, toSnapshotName);

    when(snapshotInfoTable.get(fromSnapKey)).thenReturn(fromSnapshotInfo);
    when(snapshotInfoTable.get(toSnapKey)).thenReturn(toSnapshotInfo);
  }

  private SnapshotInfo getSnapshotInfoInstance(String volumeName,
                                               String bucketName,
                                               String snapshotName,
                                               UUID snapshotUUID) {
    SnapshotInfo info = SnapshotInfo.newInstance(volumeName, bucketName,
        snapshotName, snapshotUUID, System.currentTimeMillis());
    info.setSnapshotStatus(SnapshotInfo.SnapshotStatus.SNAPSHOT_ACTIVE);
    return info;
  }

  private void setupMocksForRunningASnapDiff(
      String volumeName, String bucketName)
      throws IOException {
    Map<BucketLayout, String> keyTableMap = new HashMap<>();
    keyTableMap.put(BucketLayout.FILE_SYSTEM_OPTIMIZED, FILE_TABLE);
    keyTableMap.put(BucketLayout.OBJECT_STORE, KEY_TABLE);
    keyTableMap.put(BucketLayout.LEGACY, KEY_TABLE);

    for (Map.Entry<BucketLayout, String> entry : keyTableMap.entrySet()) {
      when(omMetadataManager.getKeyTable(entry.getKey()))
          .thenReturn(keyInfoTable);
      when(omMetadataManager.getKeyTable(entry.getKey()).getName())
          .thenReturn(entry.getValue());
    }

    UserGroupInformation ugi = UserGroupInformation.getCurrentUser();
    OmBucketInfo bucketInfo = OmBucketInfo.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setBucketLayout(BucketLayout.FILE_SYSTEM_OPTIMIZED)
        .setOwner(ugi.getShortUserName())
        .build();

    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    when(bucketInfoTable.get(bucketKey)).thenReturn(bucketInfo);
  }

  /**
   * Tests that only QUEUED jobs are submitted to the executor and rest are
   * short-circuited based on previous one.
   */
  @Test
  public void testGetSnapshotDiffReportJob() throws Exception {
    for (int i = 0; i < jobStatuses.size(); i++) {
      uploadSnapshotDiffJobToDb(snapshotInfo, snapshotInfoList.get(i),
          snapDiffJobs.get(i));
    }

    SnapshotDiffManager spy = spy(snapshotDiffManager);

    doAnswer(invocation -> {
          SnapshotDiffJob diffJob = getSnapshotDiffJobFromDb(snapshotInfo,
              snapshotInfoList.get(0));
          diffJob.setTotalDiffEntries(1L);
          diffJob.setStatus(DONE);
          uploadSnapshotDiffJobToDb(snapshotInfo,
              snapshotInfoList.get(0),
              diffJob);
          return null;
        }
    ).when(spy).generateSnapshotDiffReport(anyString(), anyString(),
        eq(VOLUME_NAME), eq(BUCKET_NAME), eq(snapshotInfo.getName()),
        eq(snapshotInfoList.get(0).getName()), eq(false), eq(false), anyBoolean());

    for (int i = 0; i < snapshotInfoList.size(); i++) {
      SnapshotDiffResponse snapshotDiffReport =
          spy.getSnapshotDiffReport(VOLUME_NAME, BUCKET_NAME,
              snapshotInfo.getName(), snapshotInfoList.get(i).getName(), "100000000000000000000",
              1000, false, false);
      SnapshotDiffJob diffJob = snapDiffJobs.get(i);
      if (diffJob.getStatus() == QUEUED) {
        assertEquals(IN_PROGRESS, snapshotDiffReport.getJobStatus());
      } else {
        assertEquals(diffJob.getStatus(), snapshotDiffReport.getJobStatus());
      }
    }
  }

  @Test
  public void testGetSnapshotDiffJobs() throws Exception {
    // Initially no jobs
    List<SnapshotDiffJob> jobs = snapshotDiffManager.getSnapshotDiffJobs();
    assertEquals(0, jobs.size());

    // Submit a job
    snapshotDiffManager.getSnapshotDiffReport(VOLUME_NAME, BUCKET_NAME,
        snapshotNames.get(0), snapshotNames.get(1),
        "", 100, false, false);

    jobs = snapshotDiffManager.getSnapshotDiffJobs();
    assertEquals(1, jobs.size());
    assertEquals(snapshotNames.get(0), jobs.get(0).getFromSnapshot());
    assertEquals(snapshotNames.get(1), jobs.get(0).getToSnapshot());
  }

  @Test
  public void testSubmitSnapshotDiffNewJobSubmitsAndReturnsMessage()
      throws Exception {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffManager spy = spy(snapshotDiffManager);
    doNothing().when(spy).generateSnapshotDiffReport(eq(ctx.diffJobKey), anyString(),
        eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName), eq(ctx.toSnapshotName),
        eq(false), eq(false), anyBoolean());

    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName,
        ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, false, false, false);
    assertNotNull(response);

    SnapshotDiffJob job = spy.getSnapDiffJobTable().get(ctx.diffJobKey);
    assertNotNull(job);
    assertEquals(IN_PROGRESS, job.getStatus());

    attempt(() -> verify(spy, atLeast(1)).generateSnapshotDiffReport(eq(ctx.diffJobKey),
            anyString(), eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName),
            eq(ctx.toSnapshotName), eq(false), eq(false), anyBoolean()),
        10, TimeDuration.ONE_SECOND, null, null);
  }

  @Test
  public void testSubmitSnapshotDiffInProgressShortCircuits()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        IN_PROGRESS, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 0L, null, 0.0, null);
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName,
        ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, false, false, false);
    assertNotNull(response);

    verify(spy, never()).generateSnapshotDiffReport(anyString(), anyString(),
        anyString(), anyString(), anyString(), anyString(), anyBoolean(), anyBoolean(),
        anyBoolean());
  }

  @Test
  public void testSubmitSnapshotDiffDoneShortCircuits()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        DONE, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 1L, null, 0.0, null);
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName,
        ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, false, false, false);
    assertNotNull(response);

    verify(spy, never()).generateSnapshotDiffReport(anyString(), anyString(),
        anyString(), anyString(), anyString(), anyString(), anyBoolean(), anyBoolean(),
        anyBoolean());
  }

  @Test
  public void testSubmitDoneResubmitsFsoOrdered()
      throws Exception {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        DONE, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 1L, null, 0.0, null);
    SnapshotDiffManager optimizedManager = newSnapshotDiffManagerWithOptimizedEnabled(true);
    optimizedManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(optimizedManager);
    doReturn(FILE_SYSTEM_OPTIMIZED).when(spy).getBucketLayout(anyString(), anyString(), any());
    doNothing().when(spy).generateSnapshotDiffReport(eq(ctx.diffJobKey), anyString(),
        eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName), eq(ctx.toSnapshotName),
        eq(false), eq(false), eq(true));

    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName, ctx.bucketName,
        ctx.fromSnapshotName, ctx.toSnapshotName, false, false, true);
    assertTrue(response.getResponse().contains("unordered report"));
    assertTrue(response.getResponse().contains("ordered report"));

    SnapshotDiffJob updated = spy.getSnapDiffJobTable().get(ctx.diffJobKey);
    assertNotNull(updated);
    assertTrue(updated.isOrderedReport());
    assertEquals(IN_PROGRESS, updated.getStatus());
    attempt(() -> verify(spy, atLeast(1)).generateSnapshotDiffReport(eq(ctx.diffJobKey),
            anyString(), eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName),
            eq(ctx.toSnapshotName), eq(false), eq(false), eq(true)),
        10, TimeDuration.ONE_SECOND, null, null);
  }

  @Test
  public void testSubmitInProgressDoesNotResubmitFsoOrdered()
      throws IOException {
    String existingJobId = UUID.randomUUID().toString();
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, existingJobId,
        IN_PROGRESS, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 0L, null, 0.0, null);
    SnapshotDiffManager optimizedManager = newSnapshotDiffManagerWithOptimizedEnabled(true);
    optimizedManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(optimizedManager);
    doReturn(FILE_SYSTEM_OPTIMIZED).when(spy).getBucketLayout(anyString(), anyString(), any());

    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName, ctx.bucketName,
        ctx.fromSnapshotName, ctx.toSnapshotName, false, false, true);
    assertThat(response.getResponse())
        .contains("Status: IN_PROGRESS")
        .contains("Please get the report using --get-report option")
        .doesNotContain("unordered report")
        .doesNotContain("ordered report");

    SnapshotDiffJob updated = spy.getSnapDiffJobTable().get(ctx.diffJobKey);
    assertNotNull(updated);
    assertEquals(existingJobId, updated.getJobId());
    assertFalse(updated.isOrderedReport());
    assertEquals(IN_PROGRESS, updated.getStatus());

    verify(spy, never()).generateSnapshotDiffReport(anyString(), anyString(),
        anyString(), anyString(), anyString(), anyString(), anyBoolean(), anyBoolean(),
        anyBoolean());
  }

  @Test
  public void testSubmitQueuedResubmitsFsoOrdered()
      throws Exception {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        QUEUED, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 0L, null, 0.0, null);
    SnapshotDiffManager optimizedManager = newSnapshotDiffManagerWithOptimizedEnabled(true);
    optimizedManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(optimizedManager);
    doReturn(FILE_SYSTEM_OPTIMIZED).when(spy).getBucketLayout(anyString(), anyString(), any());
    doNothing().when(spy).generateSnapshotDiffReport(eq(ctx.diffJobKey), anyString(),
        eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName), eq(ctx.toSnapshotName),
        eq(false), eq(false), eq(true));

    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName, ctx.bucketName,
        ctx.fromSnapshotName, ctx.toSnapshotName, false, false, true);
    assertTrue(response.getResponse().contains("unordered report"));
    assertTrue(response.getResponse().contains("ordered report"));

    SnapshotDiffJob updated = spy.getSnapDiffJobTable().get(ctx.diffJobKey);
    assertNotNull(updated);
    assertTrue(updated.isOrderedReport());
    assertEquals(IN_PROGRESS, updated.getStatus());
    attempt(() -> verify(spy, atLeast(1)).generateSnapshotDiffReport(eq(ctx.diffJobKey),
            anyString(), eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName),
            eq(ctx.toSnapshotName), eq(false), eq(false), eq(true)),
        10, TimeDuration.ONE_SECOND, null, null);
  }

  @Test
  public void testSubmitPollOmitsDependencyReason() throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        DONE, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 1L, null, 0.0, null);
    existing.setReason("Report is dependency ordered.");
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName, ctx.bucketName,
        ctx.fromSnapshotName, ctx.toSnapshotName, false, false, false);

    assertThat(response.getResponse())
        .contains("Status: DONE")
        .contains("Please get the report using --get-report option")
        .doesNotContain("Report is dependency")
        .doesNotContain(", reason:");
  }

  @Test
  public void testSubmitDoneNoResubmitOptimizedOff()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        DONE, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 1L, null, 0.0, null);
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    doReturn(FILE_SYSTEM_OPTIMIZED).when(spy).getBucketLayout(anyString(), anyString(), any());

    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName, ctx.bucketName,
        ctx.fromSnapshotName, ctx.toSnapshotName, false, false, true);
    assertTrue(response.getResponse().contains("Please get the report using --get-report option"));

    verify(spy, never()).generateSnapshotDiffReport(anyString(), anyString(),
        anyString(), anyString(), anyString(), anyString(), anyBoolean(), anyBoolean(),
        anyBoolean());
  }

  @Test
  public void testSubmitDoneNoResubmitObsOrdered()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        DONE, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 1L, null, 0.0, null);
    SnapshotDiffManager optimizedManager = newSnapshotDiffManagerWithOptimizedEnabled(true);
    optimizedManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(optimizedManager);
    doReturn(OBJECT_STORE).when(spy).getBucketLayout(anyString(), anyString(), any());

    spy.submitSnapshotDiff(ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName,
        ctx.toSnapshotName, false, false, true);

    verify(spy, never()).generateSnapshotDiffReport(anyString(), anyString(),
        anyString(), anyString(), anyString(), anyString(), anyBoolean(), anyBoolean(),
        anyBoolean());
    assertEquals(DONE, spy.getSnapDiffJobTable().get(ctx.diffJobKey).getStatus());
  }

  @Test
  public void testSubmitDoneNoResubmitAlreadyOrdered()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        DONE, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 1L, null, 0.0, null);
    existing.setOrderedReport(true);
    existing.setReason("Report is dependency unordered.");
    SnapshotDiffManager optimizedManager = newSnapshotDiffManagerWithOptimizedEnabled(true);
    optimizedManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(optimizedManager);
    doReturn(FILE_SYSTEM_OPTIMIZED).when(spy).getBucketLayout(anyString(), anyString(), any());

    spy.submitSnapshotDiff(ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName,
        ctx.toSnapshotName, false, false, true);

    verify(spy, never()).generateSnapshotDiffReport(anyString(), anyString(),
        anyString(), anyString(), anyString(), anyString(), anyBoolean(), anyBoolean(),
        anyBoolean());
  }

  @Test
  public void testSubmitSnapshotDiffResubmitsWhenPreviouslyFailed()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        FAILED, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 0L, null, 0.0, null);
    existing.setReason("previous failure");
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    doNothing().when(spy).generateSnapshotDiffReport(eq(ctx.diffJobKey), anyString(),
        eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName), eq(ctx.toSnapshotName),
        eq(false), eq(false), anyBoolean());

    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName,
        ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, false, false, false);
    assertNotNull(response);

    SnapshotDiffJob updated = spy.getSnapDiffJobTable().get(ctx.diffJobKey);
    assertNotNull(updated);
    assertEquals(IN_PROGRESS, updated.getStatus());
  }

  @Test
  public void testSubmitSnapshotDiffResubmitsWhenPreviouslyCancelled()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        CANCELLED, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName,
        ctx.toSnapshotName, false, false, 0L, null, 0.0, null);
    existing.setReason("previously cancelled");
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    doNothing().when(spy).generateSnapshotDiffReport(eq(ctx.diffJobKey), anyString(),
        eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName),
        eq(ctx.toSnapshotName), eq(false), eq(false), anyBoolean());

    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName,
        ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, false, false, false);
    assertNotNull(response);

    SnapshotDiffJob updated = spy.getSnapDiffJobTable().get(ctx.diffJobKey);
    assertNotNull(updated);
    assertEquals(IN_PROGRESS, updated.getStatus());
  }

  @Test
  public void testUpdateJobStatusToDone() throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    String liveJobId = UUID.randomUUID().toString();
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey,
        new SnapshotDiffJob(0L, liveJobId, IN_PROGRESS, ctx.volumeName, ctx.bucketName,
            ctx.fromSnapshotName, ctx.toSnapshotName, false, false, 0L, null, 0.0, null));

    // A superseded task's publish is ignored, the live job's own publish goes through.
    snapshotDiffManager.updateJobStatusToDone(ctx.diffJobKey, UUID.randomUUID().toString(), 5L, "staleKey", null);
    assertEquals(IN_PROGRESS, snapshotDiffManager.getSnapDiffJobTable().get(ctx.diffJobKey).getStatus());

    snapshotDiffManager.updateJobStatusToDone(ctx.diffJobKey, liveJobId, 5L, "liveKey", null);
    SnapshotDiffJob legacyDone = snapshotDiffManager.getSnapDiffJobTable().get(ctx.diffJobKey);
    assertEquals(DONE, legacyDone.getStatus());
    assertEquals("liveKey", legacyDone.getLargestEntryKey());
    assertFalse(legacyDone.isOrderedReport());
    assertTrue(org.apache.commons.lang3.StringUtils.isEmpty(legacyDone.getReason()));

    SnapDiffTestContext legacyCtx = setupRandomSnapDiffTestContext();
    String legacyJobId = UUID.randomUUID().toString();
    SnapshotDiffJob legacyJob = new SnapshotDiffJob(0L, legacyJobId, IN_PROGRESS, legacyCtx.volumeName,
        legacyCtx.bucketName, legacyCtx.fromSnapshotName, legacyCtx.toSnapshotName, false, false,
        0L, null, 0.0, null);
    legacyJob.setOrderedReport(true);
    snapshotDiffManager.getSnapDiffJobTable().put(legacyCtx.diffJobKey, legacyJob);
    snapshotDiffManager.updateJobStatusToDone(legacyCtx.diffJobKey, legacyJobId, 3L, "legacyKey", null);
    SnapshotDiffJob legacyPreserved = snapshotDiffManager.getSnapDiffJobTable().get(legacyCtx.diffJobKey);
    assertTrue(legacyPreserved.isOrderedReport());
    assertTrue(org.apache.commons.lang3.StringUtils.isEmpty(legacyPreserved.getReason()));

    SnapDiffTestContext optimizedCtx = setupRandomSnapDiffTestContext();
    String optimizedJobId = UUID.randomUUID().toString();
    snapshotDiffManager.getSnapDiffJobTable().put(optimizedCtx.diffJobKey,
        new SnapshotDiffJob(0L, optimizedJobId, IN_PROGRESS, optimizedCtx.volumeName,
            optimizedCtx.bucketName, optimizedCtx.fromSnapshotName, optimizedCtx.toSnapshotName,
            false, false, 0L, null, 0.0, null));
    snapshotDiffManager.updateJobStatusToDone(optimizedCtx.diffJobKey, optimizedJobId, 4L, "optKey", false);
    SnapshotDiffJob unorderedDone = snapshotDiffManager.getSnapDiffJobTable().get(optimizedCtx.diffJobKey);
    assertFalse(unorderedDone.isOrderedReport());
    assertEquals("Report is dependency unordered.", unorderedDone.getReason());

    SnapDiffTestContext orderedCtx = setupRandomSnapDiffTestContext();
    String orderedJobId = UUID.randomUUID().toString();
    SnapshotDiffJob orderedJob = new SnapshotDiffJob(0L, orderedJobId, IN_PROGRESS, orderedCtx.volumeName,
        orderedCtx.bucketName, orderedCtx.fromSnapshotName, orderedCtx.toSnapshotName, false, false,
        0L, null, 0.0, null);
    orderedJob.setOrderedReport(true);
    snapshotDiffManager.getSnapDiffJobTable().put(orderedCtx.diffJobKey, orderedJob);
    snapshotDiffManager.updateJobStatusToDone(orderedCtx.diffJobKey, orderedJobId, 2L, "ordKey", true);
    SnapshotDiffJob orderedDone = snapshotDiffManager.getSnapDiffJobTable().get(orderedCtx.diffJobKey);
    assertTrue(orderedDone.isOrderedReport());
    assertEquals("Report is dependency ordered.", orderedDone.getReason());

    SnapDiffTestContext fallbackCtx = setupRandomSnapDiffTestContext();
    String fallbackJobId = UUID.randomUUID().toString();
    SnapshotDiffJob fallbackJob = new SnapshotDiffJob(0L, fallbackJobId, IN_PROGRESS, fallbackCtx.volumeName,
        fallbackCtx.bucketName, fallbackCtx.fromSnapshotName, fallbackCtx.toSnapshotName, false, false,
        0L, null, 0.0, null);
    fallbackJob.setOrderedReport(true);
    snapshotDiffManager.getSnapDiffJobTable().put(fallbackCtx.diffJobKey, fallbackJob);
    snapshotDiffManager.updateJobStatusToDone(fallbackCtx.diffJobKey, fallbackJobId, 6L, "fallbackKey", false);
    SnapshotDiffJob fallbackDone = snapshotDiffManager.getSnapDiffJobTable().get(fallbackCtx.diffJobKey);
    assertTrue(fallbackDone.isOrderedReport());
    assertEquals("Report is dependency unordered.", fallbackDone.getReason());
  }

  @Test
  public void testUpdateJobStatusToFailedSkipsMissingJob() throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();

    assertDoesNotThrow(() ->
        snapshotDiffManager.updateJobStatusToFailed(ctx.diffJobKey, UUID.randomUUID().toString(), "job failure"));
  }

  @Test
  public void testUpdateJobStatusToFailedSkipsSupersededJob() throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    String liveJobId = UUID.randomUUID().toString();
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey,
        new SnapshotDiffJob(0L, liveJobId, IN_PROGRESS, ctx.volumeName, ctx.bucketName,
            ctx.fromSnapshotName, ctx.toSnapshotName, false, false, 0L, null, 0.0, null));

    snapshotDiffManager.updateJobStatusToFailed(ctx.diffJobKey, UUID.randomUUID().toString(),
        "stale failure");
    assertEquals(IN_PROGRESS, snapshotDiffManager.getSnapDiffJobTable().get(ctx.diffJobKey).getStatus());

    snapshotDiffManager.updateJobStatusToFailed(ctx.diffJobKey, liveJobId, "live failure");
    SnapshotDiffJob failed = snapshotDiffManager.getSnapDiffJobTable().get(ctx.diffJobKey);
    assertEquals(FAILED, failed.getStatus());
    assertEquals("live failure", failed.getReason());
  }

  @Test
  public void testSubmitSnapshotDiffResubmitsWhenPreviouslyRejected()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        REJECTED, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName,
        ctx.toSnapshotName, false, false, 0L, null, 0.0, null);
    existing.setReason("previously rejected");
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    doNothing().when(spy).generateSnapshotDiffReport(eq(ctx.diffJobKey), anyString(),
        eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName),
        eq(ctx.toSnapshotName), eq(false), eq(false), anyBoolean());

    SubmitSnapshotDiffResponse response = spy.submitSnapshotDiff(ctx.volumeName,
        ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, false, false, false);
    assertNotNull(response);

    SnapshotDiffJob updated = spy.getSnapDiffJobTable().get(ctx.diffJobKey);
    assertNotNull(updated);
    assertEquals(IN_PROGRESS, updated.getStatus());
  }

  /**
   * Once a snapshot diff task stops, the report of its job is queued for cleanup unless the job is still IN_PROGRESS
   * or DONE, which includes the case when the job was superseded by a resubmitted job.
   */
  @ParameterizedTest
  @CsvSource({"IN_PROGRESS, false, false", "DONE, false, false", "CANCELLED, false, true", "FAILED, false, true",
      "IN_PROGRESS, true, true", "DONE, true, true"})
  public void testReportCleanupAfterTaskStops(JobStatus status, boolean superseded, boolean cleanupQueued)
      throws Exception {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffManager spy = spy(snapshotDiffManager);
    AtomicReference<String> jobId = new AtomicReference<>();
    doAnswer(invocation -> {
      jobId.set(invocation.getArgument(1));
      if (status == CANCELLED) {
        spy.cancelSnapshotDiff(ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName);
      } else {
        spy.getSnapDiffJobTable().put(ctx.diffJobKey, new SnapshotDiffJob(0L,
            superseded ? UUID.randomUUID().toString() : jobId.get(), status, ctx.volumeName, ctx.bucketName,
            ctx.fromSnapshotName, ctx.toSnapshotName, false, false, 0L, null, 0.0, null));
      }
      // The report must not be queued while the task may still write to it.
      assertNull(db.get().get(snapDiffPurgedJobTable, codecRegistry.asRawData(jobId.get())));
      return null;
    }).when(spy).generateSnapshotDiffReport(eq(ctx.diffJobKey), anyString(),
        eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName),
        eq(ctx.toSnapshotName), eq(false), eq(false), anyBoolean());

    spy.submitSnapshotDiff(ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName,
        ctx.toSnapshotName, false, false, false);
    // Closing the manager waits for the task to stop.
    spy.close();

    assertEquals(cleanupQueued,
        db.get().get(snapDiffPurgedJobTable, codecRegistry.asRawData(jobId.get())) != null);
  }

  /**
   * A job cancelled after the check at the start of a stage stops at the next write batch flush of that stage
   * instead of running the whole stage.
   */
  @Test
  public void testCancelStopsStageAtNextFlush() throws Exception {
    int writeBatchSize = 10;
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffManager spy = spy(newSnapshotDiffManagerWithOptimizedEnabled(true));
    doReturn(OBJECT_STORE).when(spy).getBucketLayout(eq(ctx.volumeName), eq(ctx.bucketName), any());
    String jobId = UUID.randomUUID().toString();
    spy.getSnapDiffJobTable().put(ctx.diffJobKey, new SnapshotDiffJob(0L, jobId, IN_PROGRESS, ctx.volumeName,
        ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, false, false, 0L, null, 0.0, null));
    AtomicInteger reportEntries = new AtomicInteger();

    try (MockedConstruction<CompositeDeltaDiffComputer> ignored = mockConstruction(CompositeDeltaDiffComputer.class);
         MockedStatic<SnapDiffJobStore> store = mockStatic(SnapDiffJobStore.class, Mockito.CALLS_REAL_METHODS);
         MockedStatic<MergeJoinSnapDiffWriter> writer = mockStatic(MergeJoinSnapDiffWriter.class)) {
      store.when(() -> SnapDiffJobStore.open(any(), any(), any(), eq(jobId), anyBoolean(), any(), isNull(), any(),
          any())).thenAnswer(invocation -> SnapDiffJobStore.open(invocation.getArgument(0),
              invocation.getArgument(1), invocation.getArgument(2), jobId, invocation.getArgument(4),
              invocation.getArgument(5), writeBatchSize, invocation.getArgument(7), invocation.getArgument(8)));
      writer.when(() -> MergeJoinSnapDiffWriter.writeReport(any(), any(), anyLong(), anyBoolean(), anyBoolean(),
          any())).thenAnswer(invocation -> {
            // The scan stages are done and the merge stage has started.
            spy.cancelSnapshotDiff(ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName);
            SnapDiffJobStore jobStore = invocation.getArgument(1);
            jobStore.beginReportWrite();
            for (int i = 0; i < 3 * writeBatchSize; i++) {
              reportEntries.incrementAndGet();
              jobStore.putReportEntry(getTestDiffEntry(jobId, i));
            }
            return new ReportWriteResult(reportEntries.get(), "");
          });

      spy.generateSnapshotDiffReport(ctx.diffJobKey, jobId, ctx.volumeName, ctx.bucketName,
          ctx.fromSnapshotName, ctx.toSnapshotName, true, false, false);
    }

    assertEquals(writeBatchSize, reportEntries.get());
    assertEquals(CANCELLED, spy.getSnapDiffJobTable().get(ctx.diffJobKey).getStatus());
  }

  @Test
  public void testSupersededJobIsNotActive() throws Exception {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    String jobId = UUID.randomUUID().toString();
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, new SnapshotDiffJob(0L, jobId, IN_PROGRESS,
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, false, false, 0L, null, 0.0, null));

    assertTrue(snapshotDiffManager.areDiffJobAndSnapshotsActive(ctx.volumeName, ctx.bucketName,
        ctx.fromSnapshotName, ctx.toSnapshotName, jobId));
    // The job key is reused by a resubmitted job, so the task of the superseded job is not active.
    assertFalse(snapshotDiffManager.areDiffJobAndSnapshotsActive(ctx.volumeName, ctx.bucketName,
        ctx.fromSnapshotName, ctx.toSnapshotName, UUID.randomUUID().toString()));
  }

  @Test
  public void testGetReportNotFoundWhenNoJob()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();

    SnapshotDiffResponse response = snapshotDiffManager.getSnapshotDiffReport(
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, "", 1000);
    assertEquals(NOT_FOUND, response.getJobStatus());
  }

  @Test
  public void testGetReportRejected()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        REJECTED, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 0L, null, 0.0, null);
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffResponse response = snapshotDiffManager.getSnapshotDiffReport(
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, "", 1000);
    assertEquals(REJECTED, response.getJobStatus());
  }

  @Test
  public void testGetReportFailed()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        FAILED, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 0L, null, 0.0, null);
    existing.setReason("some failure");
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffResponse response = snapshotDiffManager.getSnapshotDiffReport(
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, "", 1000);
    assertEquals(FAILED, response.getJobStatus());
    assertEquals("some failure", response.getReason());
  }

  @Test
  public void testGetReportCancelled()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        CANCELLED, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName,
        ctx.toSnapshotName, false, false, 0L, null, 0.0, null);
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffResponse response = snapshotDiffManager.getSnapshotDiffReport(
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, "", 1000);

    assertThat(response.toString())
        .contains("CANCELLED");
  }

  @Test
  public void testGetSnapshotDiffReportWhenDone() throws Exception {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();

    String jobId = UUID.randomUUID().toString();
    int totalNumberOfRecords = 2;
    List<DiffReportEntry> expectedEntries = new ArrayList<>();

    for (int idx = 0; idx < totalNumberOfRecords; idx++) {
      DiffReportEntry entry = new DiffReportEntry(SnapshotDiffReport.DiffType.MODIFY,
          codecRegistry.asRawData(jobId + DELIMITER + idx));
      expectedEntries.add(entry);
    }

    SnapshotDiffManager spy = spy(snapshotDiffManager);
    SnapshotDiffReportOzone dummyReport = new SnapshotDiffReportOzone(
        spy.getSnapshotRootPath(ctx.volumeName, ctx.bucketName).toString(),
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        expectedEntries, null);
    doReturn(dummyReport).when(spy).createPageResponse(any(SnapshotDiffJob.class),
        eq(ctx.volumeName), eq(ctx.bucketName), eq(ctx.fromSnapshotName),
        eq(ctx.toSnapshotName), eq(""), eq(1000));

    SnapshotDiffJob doneJob = new SnapshotDiffJob(0L, jobId, DONE, ctx.volumeName,
        ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, false, false,
        totalNumberOfRecords, null, 0.0, null);
    spy.getSnapDiffJobTable().put(ctx.diffJobKey, doneJob);

    SnapshotDiffResponse response = spy.getSnapshotDiffReport(
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, "", 1000);

    assertEquals(DONE, response.getJobStatus());
    assertNotNull(response.getSnapshotDiffReport());
    assertThat(response.getSnapshotDiffReport()).isSameAs(dummyReport);
    assertThat(response.getSnapshotDiffReport().getDiffList())
        .containsExactlyElementsOf(expectedEntries);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("filterTopLevelDeletedEntryScenarios")
  public void testHasDeletedAncestorsBatch(
      String scenarioDescription,
      List<WithParentObjectId> deletedEntries,
      Set<Long> renamedDirectoryIds,
      Map<Long, Long> objectIdToParentId,
      Set<Long> expectedObjectIds) throws IOException {
    long bucketObjectId = 0L;
    Map<Long, Long> parentMap = objectIdToParentId != null
        ? objectIdToParentId
        : buildDirATreeParentMap(bucketObjectId);

    List<WithParentObjectId> filteredDeletes = filterTopLevelDeletedEntriesBatch(
        deletedEntries, renamedDirectoryIds, parentMap, bucketObjectId);

    assertThat(filteredDeletes)
        .extracting(WithParentObjectId::getObjectID)
        .containsExactlyInAnyOrderElementsOf(expectedObjectIds);
  }

  private static Stream<Arguments> filterTopLevelDeletedEntryScenarios() {
    long bucketObjectId = 0L;
    OmDirectoryInfo dirA = newDeletedDir(100L, bucketObjectId);
    OmDirectoryInfo dirB = newDeletedDir(101L, 100L);
    OmDirectoryInfo dirC = newDeletedDir(102L, 101L);
    OmDirectoryInfo dirD = newDeletedDir(103L, 101L);
    OmKeyInfo fileA = newDeletedFile(104L, 102L);
    OmKeyInfo fileUnderDirB = newDeletedFile(105L, 101L);
    return Stream.of(
        Arguments.of(
            "full candidate set keeps only top-level deleted dirA",
            Arrays.asList(dirA, dirB, dirC, fileA, dirD),
            Collections.emptySet(),
            null,
            Sets.newHashSet(dirA.getObjectID())),
        Arguments.of(
            "partial DAG candidates with dirA dirD and fileA keep only dirA",
            Arrays.asList(dirA, dirD, fileA),
            Collections.emptySet(),
            null,
            Sets.newHashSet(dirA.getObjectID())),
        Arguments.of(
            "deleted dirB with partial candidates keeps only dirB",
            Arrays.asList(dirB, dirD, fileA),
            Collections.emptySet(),
            null,
            Sets.newHashSet(dirB.getObjectID())),
        Arguments.of(
            "sibling deleted dirs dirD and dirC suppress fileA under deleted dirC",
            Arrays.asList(dirD, dirC, fileA),
            Collections.emptySet(),
            null,
            Sets.newHashSet(dirD.getObjectID(), dirC.getObjectID())),
        Arguments.of(
            "unrelated deleted dirD and fileA are both kept",
            Arrays.asList(dirD, fileA),
            Collections.emptySet(),
            null,
            Sets.newHashSet(dirD.getObjectID(), fileA.getObjectID())),
        Arguments.of(
            "renamed dirB retains file delete when dirA is also deleted",
            Arrays.asList(dirA, fileUnderDirB),
            Sets.newHashSet(dirB.getObjectID()),
            null,
            Sets.newHashSet(dirA.getObjectID(), fileUnderDirB.getObjectID())),
        Arguments.of(
            "broken parent chain in live directory graph skips delete from report",
            Collections.singletonList(fileA),
            Collections.emptySet(),
            ImmutableMap.of(102L, 101L),
            Collections.emptySet()),
        Arguments.of(
            "delete with parent absent from live directory graph is skipped",
            Collections.singletonList(newDeletedFile(104L, 999L)),
            Collections.emptySet(),
            null,
            Collections.emptySet()));
  }

  @Test
  public void testHasDeletedAncestorsBatchRejectsNullArguments() {
    long bucketObjectId = 0L;
    OmDirectoryInfo dirA = newDeletedDir(100L, bucketObjectId);
    List<Long> parentObjectIds = Collections.singletonList(dirA.getParentObjectID());

    assertThrows(NullPointerException.class, () -> snapshotDiffManager
        .hasDeletedAncestors(parentObjectIds, null, id -> false,
            ids -> ids.stream().map(id -> dirA.getParentObjectID()).collect(Collectors.toList()),
            bucketObjectId, new HashMap<>()));
    assertThrows(NullPointerException.class, () -> snapshotDiffManager
        .hasDeletedAncestors(parentObjectIds, id -> false, null,
            ids -> ids.stream().map(id -> dirA.getParentObjectID()).collect(Collectors.toList()),
            bucketObjectId, new HashMap<>()));
  }

  private static Map<Long, Long> buildDirATreeParentMap(long bucketObjectId) {
    return ImmutableMap.<Long, Long>builder()
        .put(100L, bucketObjectId)
        .put(101L, 100L)
        .put(102L, 101L)
        .put(103L, 101L)
        .put(104L, 102L)
        .put(105L, 101L)
        .build();
  }

  private List<WithParentObjectId> filterTopLevelDeletedEntriesBatch(
      List<WithParentObjectId> deletedEntries, Set<Long> renamedDirectoryIds,
      Map<Long, Long> objectIdToParentId, long bucketObjectId) throws IOException {
    List<Long> parentObjectIds = deletedEntries.stream()
        .map(WithParentObjectId::getParentObjectID)
        .collect(Collectors.toList());
    Set<Long> deletedDirectoryIds = deletedEntries.stream()
        .filter(OmDirectoryInfo.class::isInstance)
        .map(WithParentObjectId::getObjectID)
        .collect(Collectors.toSet());
    boolean[] hasDeletedAncestor = snapshotDiffManager.hasDeletedAncestors(parentObjectIds,
        deletedDirectoryIds::contains, renamedDirectoryIds::contains,
        objectIds -> objectIds.stream().map(objectIdToParentId::get).collect(Collectors.toList()),
        bucketObjectId, new HashMap<>());
    List<WithParentObjectId> filteredDeletes = new ArrayList<>();
    for (int i = 0; i < deletedEntries.size(); i++) {
      if (!hasDeletedAncestor[i]) {
        filteredDeletes.add(deletedEntries.get(i));
      }
    }
    return filteredDeletes;
  }

  @ParameterizedTest
  @EnumSource(value = SnapshotDiffResponse.SubStatus.class,
      names = {"OBJECT_ID_MAP_GEN_OBS", "OBJECT_ID_MAP_GEN_FSO", "OBJECT_ID_MAP_GEN_FSO_DIR",
          "OBJECT_ID_MAP_GEN_FSO_FILE"})
  public void testGetReportInProgressIncludesProgress(
      SnapshotDiffResponse.SubStatus subStatus) throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        IN_PROGRESS, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 0L, subStatus, 55.5, null);
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffResponse response = snapshotDiffManager.getSnapshotDiffReport(
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, "", 1000);
    assertEquals(IN_PROGRESS, response.getJobStatus());
    assertEquals(subStatus, response.getSubStatus());
    assertThat(response.getProgressPercent()).isEqualTo(55.5);
  }

  @Test
  public void testGetSnapshotDiffReportInProgressWithPathResolutionSubStatus()
      throws IOException {
    SnapDiffTestContext ctx = setupRandomSnapDiffTestContext();
    SnapshotDiffJob existing = new SnapshotDiffJob(0L, UUID.randomUUID().toString(),
        IN_PROGRESS, ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName,
        false, false, 0L, SnapshotDiffResponse.SubStatus.PATH_RESOLUTION_FSO, 0.0, null);
    snapshotDiffManager.getSnapDiffJobTable().put(ctx.diffJobKey, existing);

    SnapshotDiffResponse response = snapshotDiffManager.getSnapshotDiffReport(
        ctx.volumeName, ctx.bucketName, ctx.fromSnapshotName, ctx.toSnapshotName, "", 1000);
    assertEquals(IN_PROGRESS, response.getJobStatus());
    assertEquals(SnapshotDiffResponse.SubStatus.PATH_RESOLUTION_FSO, response.getSubStatus());
  }

  private static OmDirectoryInfo newDeletedDir(long objectId, long parentId) {
    return OmDirectoryInfo.newBuilder()
        .setObjectID(objectId)
        .setParentObjectID(parentId)
        .setName("dir-" + objectId)
        .setOwner("test")
        .setCreationTime(0L)
        .setModificationTime(0L)
        .build();
  }

  private static OmKeyInfo newDeletedFile(long objectId, long parentId) {
    return new OmKeyInfo.Builder()
        .setObjectID(objectId)
        .setParentObjectID(parentId)
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("file-" + objectId)
        .setReplicationConfig(new ECReplicationConfig(3, 2))
        .build();
  }

}
