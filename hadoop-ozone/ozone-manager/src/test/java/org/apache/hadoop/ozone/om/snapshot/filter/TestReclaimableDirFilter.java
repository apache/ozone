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

package org.apache.hadoop.ozone.om.snapshot.filter;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_MANAGER_STRIPED_LOCK_SIZE_PREFIX;
import static org.apache.hadoop.ozone.om.lock.DAGLeveledResource.SNAPSHOT_GC_LOCK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.Striped;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.IntStream;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.om.KeyManager;
import org.apache.hadoop.ozone.om.OmSnapshot;
import org.apache.hadoop.ozone.om.OmSnapshotManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.SnapshotChainManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.lock.DAGLeveledResource;
import org.apache.hadoop.ozone.om.lock.IOzoneManagerLock;
import org.apache.hadoop.ozone.om.lock.OzoneManagerLock;
import org.apache.hadoop.ozone.om.snapshot.MultiSnapshotLocks;
import org.apache.hadoop.ozone.om.snapshot.SnapshotUtils;
import org.apache.hadoop.ozone.om.snapshot.filter.ReclaimableFilter.SnapshotLocks;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.HddsWhiteboxTestUtils;
import org.apache.ratis.util.function.UncheckedAutoCloseableSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.rocksdb.RocksDBException;

/**
 * Test class for ReclaimableDirFilter.
 */
public class TestReclaimableDirFilter extends AbstractReclaimableFilterTest {
  @Override
  protected ReclaimableFilter initializeFilter(OzoneManager om, OmSnapshotManager snapshotManager,
                                               SnapshotChainManager chainManager, SnapshotInfo currentSnapshotInfo,
                                               KeyManager km, IOzoneManagerLock lock,
                                               int numberOfPreviousSnapshotsFromChain) {
    return new ReclaimableDirFilter(om, snapshotManager, chainManager, currentSnapshotInfo, km, lock);
  }

  List<Arguments> testReclaimableFilterArguments() {
    List<Arguments> arguments = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      for (int j = 0; j < 5; j++) {
        arguments.add(Arguments.of(i, j));
      }
    }
    return arguments;
  }

  private void testReclaimableDirFilter(String volume, String bucket, int index,
                                        OmKeyInfo dirInfo, OmDirectoryInfo prevDirInfo,
                                        Boolean expectedValue)
      throws IOException {
    List<SnapshotInfo> snapshotInfos = getLastSnapshotInfos(volume, bucket, 1, index);
    assertEquals(snapshotInfos.size(), 1);
    SnapshotInfo prevSnapshotInfo = snapshotInfos.get(0);
    OmBucketInfo bucketInfo = getOzoneManager().getBucketManager().getBucketInfo(volume, bucket);
    long volumeId = getOzoneManager().getMetadataManager().getVolumeId(volume);
    KeyManager keyManager = getKeyManager();
    if (prevSnapshotInfo != null) {
      UncheckedAutoCloseableSupplier<OmSnapshot> prevSnap = Optional.ofNullable(prevSnapshotInfo)
          .map(info -> {
            try {
              return getOmSnapshotManager().getActiveSnapshot(volume, bucket, info.getName());
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          }).orElse(null);
      mockOmSnapshot(prevSnap);
      when(keyManager.getPreviousSnapshotOzoneDirInfo(eq(volumeId), eq(bucketInfo), eq(dirInfo)))
          .thenReturn((km) -> prevDirInfo);
    }

    when(dirInfo.getVolumeName()).thenReturn(volume);
    when(dirInfo.getBucketName()).thenReturn(bucket);
    assertEquals(expectedValue, getReclaimableFilter().apply(Table.newKeyValue("key", dirInfo)));
  }

  private OmKeyInfo getMockedOmKeyInfo(long objectId) {
    OmKeyInfo keyInfo = mock(OmKeyInfo.class);
    when(keyInfo.getObjectID()).thenReturn(objectId);
    return keyInfo;
  }

  private OmDirectoryInfo getMockedOmDirInfo(long objectId) {
    OmDirectoryInfo keyInfo = mock(OmDirectoryInfo.class);
    when(keyInfo.getObjectID()).thenReturn(objectId);
    return keyInfo;
  }

  private KeyManager mockOmSnapshot(UncheckedAutoCloseableSupplier<OmSnapshot> snapshot) {
    if (snapshot != null) {
      OmSnapshot omSnapshot = snapshot.get();
      KeyManager keyManager = mock(KeyManager.class);
      when(omSnapshot.getKeyManager()).thenReturn(keyManager);
      return keyManager;
    }
    return null;
  }

  @ParameterizedTest
  @MethodSource("testReclaimableFilterArguments")
  public void testNonReclaimableDirectory(int actualNumberOfSnapshots, int index) throws IOException, RocksDBException {
    setup(1, actualNumberOfSnapshots, index, 4, 2);
    String volume = getVolumes().get(3);
    String bucket = getBuckets().get(1);
    index = Math.min(index, actualNumberOfSnapshots);
    OmKeyInfo dirInfo = getMockedOmKeyInfo(1);
    OmDirectoryInfo prevDirectoryInfo = index - 1 >= 0 ? getMockedOmDirInfo(1) : null;
    testReclaimableDirFilter(volume, bucket, index, dirInfo, prevDirectoryInfo, prevDirectoryInfo == null);
  }

  @ParameterizedTest
  @MethodSource("testReclaimableFilterArguments")
  public void testReclaimableDirectoryWithDifferentObjId(int actualNumberOfSnapshots, int index)
      throws IOException, RocksDBException {
    setup(1, actualNumberOfSnapshots, index, 4, 2);
    String volume = getVolumes().get(3);
    String bucket = getBuckets().get(1);
    index = Math.min(index, actualNumberOfSnapshots);
    OmKeyInfo dirInfo = getMockedOmKeyInfo(1);
    OmDirectoryInfo prevDirectoryInfo = index - 1 >= 0 ? getMockedOmDirInfo(2) : null;
    testReclaimableDirFilter(volume, bucket, index, dirInfo, prevDirectoryInfo, true);
  }

  @Test
  void testAosFiltersAcquireGcLocksInStripeOrder() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt(OZONE_MANAGER_STRIPED_LOCK_SIZE_PREFIX + "snapshot_gc_lock", 2);
    OzoneManagerLock lock = spy(new OzoneManagerLock(conf));
    Striped<ReentrantReadWriteLock> stripes = getSnapshotGcStripes(lock);
    UUID older = snapshotIdForStripe(stripes, 0);
    UUID newer = snapshotIdForStripe(stripes, 1);
    setup(1, 2, 2, 1, 1, info -> info.toBuilder()
        .setSnapshotId("snap0".equals(info.getName()) ? older : newer).build(), BucketLayout.FILE_SYSTEM_OPTIMIZED);

    String volume = getVolumes().get(0);
    String bucket = getBuckets().get(0);
    OmKeyInfo dir = getMockedOmKeyInfo(1);
    when(dir.getVolumeName()).thenReturn(volume);
    when(dir.getBucketName()).thenReturn(bucket);
    OmKeyInfo file = mock(OmKeyInfo.class);
    when(file.getVolumeName()).thenReturn(volume);
    when(file.getBucketName()).thenReturn(bucket);
    OmBucketInfo bucketInfo = getOzoneManager().getBucketManager().getBucketInfo(volume, bucket);
    long volumeId = getOzoneManager().getMetadataManager().getVolumeId(volume);
    OmDirectoryInfo previousDir = getMockedOmDirInfo(1);
    mockOmSnapshot(getOmSnapshotManager().getActiveSnapshot(volume, bucket, "snap1"));
    when(getKeyManager().getPreviousSnapshotOzoneDirInfo(volumeId, bucketInfo, dir)).thenReturn(km -> previousDir);
    when(getKeyManager().getPreviousSnapshotOzoneKeyInfo(volumeId, bucketInfo, file)).thenReturn(km -> null);

    ReentrantReadWriteLock first = stripes.getAt(0);
    ReentrantReadWriteLock second = stripes.getAt(1);
    Thread dds = Thread.currentThread();
    CountDownLatch secondHeld = new CountDownLatch(1);
    AtomicBoolean done = new AtomicBoolean();
    // Pause the snapshot deletion writer after it takes the older stripe, until DDS queues for a read lock.
    FutureTask<Void> holdSecond = new FutureTask<>(() -> {
      second.readLock().lock();
      try {
        secondHeld.countDown();
        GenericTestUtils.waitFor(() -> first.hasQueuedThread(dds) || second.hasQueuedThread(dds) || done.get(),
            10, 30000);
        if (!done.get()) {
          assertTrue(first.hasQueuedThread(dds), "DDS must queue for the older stripe first");
          assertEquals(1, second.getReadLockCount(), "DDS must not hold the newer stripe while waiting for the older");
        }
      } finally {
        second.readLock().unlock();
      }
      return null;
    });
    FutureTask<Void> delete = new FutureTask<>(() -> {
      MultiSnapshotLocks writeLocks = new MultiSnapshotLocks(lock, SNAPSHOT_GC_LOCK, true, 2);
      assertTrue(writeLocks.acquireLock(List.of(older, newer)).isLockAcquired());
      writeLocks.releaseLock();
      return null;
    });
    doAnswer(invocation -> {
      Iterable<String[]> requested = invocation.getArgument(1);
      List<String> keys = new ArrayList<>();
      requested.forEach(key -> keys.add(key[0]));
      assertEquals(List.of(older.toString(), newer.toString()), keys);
      assertEquals(0, second.getReadHoldCount(), "DDS must not already hold the newer stripe");
      return invocation.callRealMethod();
    }).when(lock).acquireReadLocks(eq(SNAPSHOT_GC_LOCK), anyList());

    Thread blocker = new Thread(holdSecond, "snapshot-gc-test-reader");
    blocker.setDaemon(true);
    Thread deleting = new Thread(delete, "snapshot-gc-writer");
    deleting.setDaemon(true);
    blocker.start();
    try {
      assertTrue(secondHeld.await(5, TimeUnit.SECONDS));
      deleting.start();
      GenericTestUtils.waitFor(() -> second.hasQueuedThread(deleting) || delete.isDone(), 10, 5000);
      assertTrue(second.hasQueuedThread(deleting));
      assertTrue(first.isWriteLocked());
      try (SnapshotLocks gcLocks = ReclaimableKeyFilter.lockSnapshotChain(getOzoneManager(), getSnapshotChainManager(),
          null, lock, volume, bucket);
           ReclaimableDirFilter dirs = new ReclaimableDirFilter(getOzoneManager(), getOmSnapshotManager(),
               getSnapshotChainManager(), null, getKeyManager(), lock);
           ReclaimableKeyFilter files = new ReclaimableKeyFilter(getOzoneManager(), getOmSnapshotManager(),
               getSnapshotChainManager(), null, getKeyManager(), lock)) {
        assertFalse(dirs.apply(Table.newKeyValue("dir", dir), gcLocks));
        assertTrue(files.apply(Table.newKeyValue("file", file), gcLocks));
        assertEquals(1, first.getReadHoldCount());
        assertEquals(1, second.getReadHoldCount());
      }
      verify(lock).acquireReadLocks(eq(SNAPSHOT_GC_LOCK), anyList());
    } finally {
      done.set(true);
      holdSecond.get(10, TimeUnit.SECONDS);
      if (deleting.getState() != Thread.State.NEW) {
        delete.get(10, TimeUnit.SECONDS);
      }
    }
    assertEquals(0, first.getReadLockCount());
    assertEquals(0, second.getReadLockCount());
  }

  @Test
  void testSharedGcLocksKeepSnapshotDbAccessLazyAndRejectAChangedChain() throws Exception {
    OzoneManagerLock lock = new OzoneManagerLock(new OzoneConfiguration());
    setup(1, 2, 2, 1, 1, info -> {
      if ("snap0".equals(info.getName())) {
        info.setSnapshotStatus(SnapshotInfo.SnapshotStatus.SNAPSHOT_DELETED);
      }
      return info;
    }, BucketLayout.FILE_SYSTEM_OPTIMIZED);
    String volume = getVolumes().get(0);
    String bucket = getBuckets().get(0);
    OmKeyInfo dir = getMockedOmKeyInfo(1);
    when(dir.getVolumeName()).thenReturn(volume);
    when(dir.getBucketName()).thenReturn(bucket);
    OmBucketInfo bucketInfo = getOzoneManager().getBucketManager().getBucketInfo(volume, bucket);
    long volumeId = getOzoneManager().getMetadataManager().getVolumeId(volume);
    mockOmSnapshot(getOmSnapshotManager().getActiveSnapshot(volume, bucket, "snap1"));
    OmDirectoryInfo previousDir = getMockedOmDirInfo(2);
    when(getKeyManager().getPreviousSnapshotOzoneDirInfo(volumeId, bucketInfo, dir)).thenReturn(km -> previousDir);

    try (SnapshotLocks gcLocks = ReclaimableKeyFilter.lockSnapshotChain(getOzoneManager(), getSnapshotChainManager(),
        null, lock, volume, bucket);
         ReclaimableDirFilter dirs = new ReclaimableDirFilter(getOzoneManager(), getOmSnapshotManager(),
             getSnapshotChainManager(), null, getKeyManager(), lock)) {
      // The older snapshot is deleted and cannot be opened, but the directory check only needs the newer one.
      assertTrue(dirs.apply(Table.newKeyValue("dir", dir), gcLocks));

      SnapshotInfo added = SnapshotInfo.newInstance(volume, bucket, "snap2", UUID.randomUUID(), 0);
      getMockedSnapshotUtils().when(() ->
          SnapshotUtils.getLatestSnapshotInfo(volume, bucket, getOzoneManager(), getSnapshotChainManager()))
          .thenReturn(added);
      assertThrows(IOException.class, () -> dirs.apply(Table.newKeyValue("dir", dir), gcLocks));
    }
    for (SnapshotInfo snapshot : getLastSnapshotInfos(volume, bucket, 2, 2)) {
      assertEquals(0, lock.getReadHoldCount(SNAPSHOT_GC_LOCK, snapshot.getSnapshotId().toString()));
    }
  }

  @SuppressWarnings("unchecked")
  private static Striped<ReentrantReadWriteLock> getSnapshotGcStripes(OzoneManagerLock lock) {
    Object resources = HddsWhiteboxTestUtils.getInternalState(lock, "dagLeveledResourceLocks");
    Map<DAGLeveledResource, Striped<ReentrantReadWriteLock>> lockMap =
        (Map<DAGLeveledResource, Striped<ReentrantReadWriteLock>>) HddsWhiteboxTestUtils
            .getInternalState(resources, "lockMap");
    return lockMap.get(SNAPSHOT_GC_LOCK);
  }

  private static UUID snapshotIdForStripe(Striped<ReentrantReadWriteLock> stripes, int index) {
    return IntStream.range(0, 100).mapToObj(i -> new UUID(0, i))
        .filter(id -> stripes.get(id.toString()) == stripes.getAt(index)).findFirst().orElseThrow();
  }
}
