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

package org.apache.hadoop.ozone.om.snapshot.diff;

import static org.apache.hadoop.hdds.utils.db.DBStoreBuilder.DEFAULT_COLUMN_FAMILY_NAME;
import static org.apache.hadoop.hdds.utils.db.managed.ManagedColumnFamilyOptions.closeDeeply;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.DIRECTORY_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.KEY_TABLE;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.StringUtils;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.utils.db.CodecRegistry;
import org.apache.hadoop.hdds.utils.db.InMemoryTestTable;
import org.apache.hadoop.hdds.utils.db.LatestVersionedKWayMergeIterator;
import org.apache.hadoop.hdds.utils.db.LatestVersionedKWayMergeIterator.MergedKeyValue;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.managed.ManagedBlockBasedTableConfig;
import org.apache.hadoop.hdds.utils.db.managed.ManagedBloomFilter;
import org.apache.hadoop.hdds.utils.db.managed.ManagedColumnFamilyOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedDBOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedLRUCache;
import org.apache.hadoop.hdds.utils.db.managed.ManagedRocksDB;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.util.ClosableIterator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RocksDBException;

/**
 * Tests the DAG-diff Stage 1 multi-stage sequential read (HDDS-15393).
 */
class TestDagDiffSequentialReader {

  private static final String VOLUME = "vol";
  private static final String BUCKET = "buck";
  private static final long BUCKET_OBJECT_ID = 1L;

  @TempDir
  private static File tempDir;
  private static ManagedRocksDB db;
  private static ManagedDBOptions dbOptions;
  private static ManagedColumnFamilyOptions columnFamilyOptions;
  private static CodecRegistry codecRegistry;
  private static ColumnFamilyHandle snapDiffReportCfh;
  private static final AtomicInteger JOB_ID = new AtomicInteger(0);

  @BeforeAll
  static void init() throws RocksDBException {
    dbOptions = new ManagedDBOptions();
    dbOptions.setCreateIfMissing(true);
    columnFamilyOptions = new ManagedColumnFamilyOptions();
    codecRegistry = CodecRegistry.newBuilder().build();

    File dbDir = new File(tempDir, "dag-diff-stage1.db");
    List<ColumnFamilyDescriptor> descriptors = Collections.singletonList(
        new ColumnFamilyDescriptor(StringUtils.string2Bytes(DEFAULT_COLUMN_FAMILY_NAME), columnFamilyOptions));
    List<ColumnFamilyHandle> handles = new ArrayList<>();
    db = ManagedRocksDB.open(dbOptions, dbDir.getAbsolutePath(), descriptors, handles);
    snapDiffReportCfh = db.get().createColumnFamily(
        new ColumnFamilyDescriptor(StringUtils.string2Bytes("snap-diff-report"), columnFamilyOptions));
  }

  @AfterAll
  static void teardown() {
    if (db != null) {
      db.close();
    }
    if (columnFamilyOptions != null) {
      columnFamilyOptions.close();
    }
    if (dbOptions != null) {
      dbOptions.close();
    }
  }

  /**
   * {@link SnapDiffJobStore#open} copies caller {@link ManagedColumnFamilyOptions} for temp CFs.
   * Closing the store closes only the copy's native handle, not the shared table-format resources
   * owned by the caller (as {@link org.apache.hadoop.ozone.om.snapshot.SnapshotDiffManager} will).
   */
  @Test
  void callerOwnedTableConfigRemainsOpenAfterJobStoreClose() throws IOException {
    ManagedLRUCache callerBlockCache = new ManagedLRUCache(16 * 1024 * 1024);
    ManagedBloomFilter callerBloomFilter = new ManagedBloomFilter();
    ManagedBlockBasedTableConfig callerTableConfig = new ManagedBlockBasedTableConfig();
    callerTableConfig.setBlockCache(callerBlockCache)
        .setFormatVersion(ManagedBlockBasedTableConfig.FORMAT_VERSION)
        .setFilterPolicy(callerBloomFilter);
    ManagedColumnFamilyOptions callerFamilyOptions = new ManagedColumnFamilyOptions();
    callerFamilyOptions.setTableFormatConfig(callerTableConfig);
    try {

      SnapDiffJobStore store = SnapDiffJobStore.open(db, codecRegistry, callerFamilyOptions,
          "job" + JOB_ID.incrementAndGet(), false, snapDiffReportCfh, null, null);
      ManagedColumnFamilyOptions copiedFamilyOptions = store.getCopiedCfFamilyOptions();

      assertSame(callerTableConfig, copiedFamilyOptions.tableFormatConfig());
      assertTrue(callerFamilyOptions.isOwningHandle(),
          "caller column family options native handle must be open");
      assertTrue(copiedFamilyOptions.isOwningHandle(),
          "copied column family options native handle must be open");
      assertTableFormatResourcesOpen(callerTableConfig, callerBlockCache, callerBloomFilter);

      store.close();

      assertFalse(copiedFamilyOptions.isOwningHandle(),
          "copied column family options native handle must be closed");
      assertTrue(callerFamilyOptions.isOwningHandle(),
          "caller column family options native handle must be open");
      assertTableFormatResourcesOpen(callerTableConfig, callerBlockCache, callerBloomFilter);
    } finally {
      closeDeeply(callerFamilyOptions);
    }
  }

  /**.
   * <ol>
   *   <li>{@code key1}: put in native, pruned lists key; absent in to, present in from → DELETE</li>
   *   <li>{@code key2}: tombstone in native, pruned lists key; present in to, absent in from → CREATE</li>
   *   <li>{@code key3}: put in native, pruned lists key; present in both → MODIFY (pruned overwrites native)</li>
   *   <li>{@code key4}: tombstone in native, pruned lists key; absent in to, present in from → DELETE</li>
   *   <li>{@code key5}: put in native and pruned; both tables; to differs from native value → pruned wins</li>
   * </ol>
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPrunedSSTHydration(boolean isDir) throws Exception {
    byte[] key1 = userKey("key1");
    byte[] key2 = userKey("key2");
    byte[] key3 = userKey("key3");
    byte[] key4 = userKey("key4");
    byte[] key5 = userKey("key5");

    byte[] key1From = isDir ? dirBytes("key1", 1L, BUCKET_OBJECT_ID) :
        keyBytes("key1", 1L, 0L, 100L);
    byte[] key2To = isDir ? dirBytes("key2", 2L, BUCKET_OBJECT_ID) :
        keyBytes("key2", 2L, 0L, 200L);
    byte[] key3From = isDir ? dirBytes("key3", 3L, BUCKET_OBJECT_ID) :
        keyBytes("key3", 3L, 0L, 300L);
    byte[] key3To = isDir ? dirBytes("key3", 3L, BUCKET_OBJECT_ID) :
        keyBytes("key3", 3L, 0L, 330L);
    byte[] key4From = isDir ? dirBytes("key4", 4L, BUCKET_OBJECT_ID) :
        keyBytes("key4", 4L, 0L, 400L);
    byte[] key5From = isDir ? dirBytes("key5", 5L, BUCKET_OBJECT_ID, metadata("ver", "from")) :
        keyBytes("key5", 5L, 0L, 550L);
    byte[] key5To = isDir ? dirBytes("key5", 5L, BUCKET_OBJECT_ID, metadata("ver", "from")) :
        keyBytes("key5", 5L, 0L, 505L);

    byte[] key1NativeValue = isDir ? dirBytes("key1", 101L, BUCKET_OBJECT_ID) :
        keyBytes("key1", 101L, 0L, 11L);
    byte[] key3NativeValue = isDir ? dirBytes("key3", 3L, BUCKET_OBJECT_ID) :
        keyBytes("key3", 3L, 0L, 30L);
    byte[] key5NativeValue = isDir ? dirBytes("key5", 5L, BUCKET_OBJECT_ID, metadata("ver", "native")) :
        keyBytes("key5", 5L, 0L, 50L);

    Table<byte[], byte[]> fromTable;
    Table<byte[], byte[]> toTable;

    if (isDir) {
      fromTable = rawDirectoryTable(key1, key1From, key3, key3From, key4, key4From, key5, key5From);
      toTable = rawDirectoryTable(key2, key2To, key3, key3To, key5, key5To);
    } else {
      fromTable = rawFileTable(key1, key1From, key3, key3From, key4, key4From, key5, key5From);
      toTable = rawFileTable(key2, key2To, key3, key3To, key5, key5To);
    }

    List<MergedKeyValue> nativeDelta = Arrays.asList(
        toMergedKV(key1, 70L, LatestVersionedKWayMergeIterator.ROCKS_TYPE_VALUE, key1NativeValue),
        toMergedKV(key2, 71L, 0, null),
        toMergedKV(key3, 72L, LatestVersionedKWayMergeIterator.ROCKS_TYPE_VALUE, key3NativeValue),
        toMergedKV(key4, 73L, 0, null),
        toMergedKV(key5, 74L, LatestVersionedKWayMergeIterator.ROCKS_TYPE_VALUE, key5NativeValue));

    try (SnapDiffJobStore store = newStore(true);
         ClosableIterator<MergedKeyValue> nativeKeys = mergeIterator(nativeDelta, 50L);
         ClosableIterator<byte[]> prunedKeys = byteKeyIterator(key1, key2, key3, key4, key5)) {
      DagDiffSequentialReader reader = new DagDiffSequentialReader(store, 50L);
      if (isDir) {
        reader.scanDirectoryTablesFromDelta(nativeKeys, prunedKeys, null, fromTable, toTable);
      } else {
        reader.scanFileTablesFromDelta(nativeKeys, prunedKeys, fromTable, toTable);
      }

      assertNull(store.getNewList(101L));
      assertNull(store.getNewList(1L));
      assertListSignature(key1From, store.getOldList(1L), "key1", isDir);
      assertListSignature(key2To, store.getNewList(2L), "key2", isDir);
      assertNull(store.getOldList(2L));
      assertListSignature(key3To, store.getNewList(3L), "key3", isDir);
      assertListSignature(key3From, store.getOldList(3L), "key3", isDir);
      assertNull(store.getNewList(4L));
      assertListSignature(key4From, store.getOldList(4L), "key4", isDir);
      assertListSignature(key5To, store.getNewList(5L), "key5", isDir);
      assertListSignature(key5From, store.getOldList(5L), "key5", isDir);
      if (isDir) {
        assertFalse(Arrays.equals(
            SnapshotDiffValueParser.computeDirectoryInfoCompareSignature(key5NativeValue),
            EntryValue.fromBytes(store.getNewList(5L)).getSignature()));
      } else {
        assertFalse(Arrays.equals(
            SnapshotDiffValueParser.computeKeyInfoCompareSignature(key5NativeValue),
            EntryValue.fromBytes(store.getNewList(5L)).getSignature()));
      }
    }
  }

  @Test
  void testKeyDiffShapes() throws Exception {
    long gate = 50L;
    byte[] modifyKey = userKey("modify");
    byte[] oldNameKey = userKey("oldname");
    byte[] newNameKey = userKey("newname");
    byte[] deletedKey = userKey("deleted");
    byte[] recreatedKey = userKey("recreated");
    byte[] reoccupiedKey = userKey("reoccupied");
    byte[] reoccupiedFromKey = userKey("reoccupiedFrom");

    byte[] modifyFrom = keyBytes("modify", 2L, 0L, 100L);
    byte[] modifyTo = keyBytes("modify", 2L, 0L, 200L);
    byte[] oldRename = keyBytes("oldname", 3L, 0L, 100L);
    byte[] newRename = keyBytes("newname", 3L, 0L, 100L);
    byte[] deletedFrom = keyBytes("deleted", 4L, 0L, 100L);
    byte[] oldRecreated = keyBytes("recreated", 5L, 0L, 100L);
    byte[] newRecreated = keyBytes("recreated", 8L, 0L, 200L);
    byte[] oldReoccupied = keyBytes("reoccupied", 6L, 0L, 100L);
    byte[] reoccupiedFrom = keyBytes("reoccupiedFrom", 7L, 0L, 100L);
    byte[] newReoccupied = keyBytes("reoccupied", 7L, 0L, 100L);

    List<MergedKeyValue> delta = Arrays.asList(
        toMergedKV(modifyKey, 70L, 1, modifyTo),
        toMergedKV(oldNameKey, 70L, 0, null),
        toMergedKV(newNameKey, 80L, 1, newRename),
        toMergedKV(deletedKey, 70L, 0, null),
        toMergedKV(userKey("create"), 80L, 1, keyBytes("create", 1L, 0L, 100L)),
        toMergedKV(recreatedKey, 80L, 1, newRecreated),
        toMergedKV(reoccupiedFromKey, 80L, 0, reoccupiedFrom),
        toMergedKV(reoccupiedKey, 80L, 1, newReoccupied));

    DirectoryTables directoryTables = directoryTables(InMemoryTestTable.forRawBytes(DIRECTORY_TABLE),
        InMemoryTestTable.forRawBytes(DIRECTORY_TABLE));

    try (SnapDiffJobStore store = newStore(false)) {
      runReader(store, false, gate, delta, Collections.emptyList(),
          rawFileTable(modifyKey, modifyFrom, oldNameKey, oldRename, deletedKey, deletedFrom,
              recreatedKey, oldRecreated, reoccupiedKey, oldReoccupied, reoccupiedFromKey, reoccupiedFrom),
          directoryTables);

      assertNotNull(store.getNewList(1L)); // CREATE
      assertNotNull(store.getNewList(2L)); // MODIFY
      assertNotNull(store.getNewList(3L)); // RENAME target
      assertNull(store.getNewList(4L));    // DELETE tombstone only
      assertNotNull(store.getNewList(8L)); // RECREATED key new entry
      assertNull(store.getNewList(5L));
      assertNotNull(store.getNewList(7L)); // REOCCUPIED path new entry
      assertNull(store.getNewList(6L));

      assertNull(store.getOldList(1L));    // CREATE has no from entry
      assertNotNull(store.getOldList(2L));
      assertNotNull(store.getOldList(3L));
      assertNotNull(store.getOldList(4L));
      assertNotNull(store.getOldList(5L)); // RECREATED key old entry which is deleted and recreated
      assertNotNull(store.getOldList(6L)); // REOCCUPIED path old entry that is deleted
      assertNotNull(store.getOldList(7L)); // source of REOCCUPIED path new entry

      assertEquals(0, store.getDiffCandidateCount());

      EntryValue newRenameVal = EntryValue.fromBytes(store.getNewList(3L));
      EntryValue oldRenameVal = EntryValue.fromBytes(store.getOldList(3L));
      assertEquals("newname", newRenameVal.getName());
      assertEquals("oldname", oldRenameVal.getName());
      assertArrayEquals(newRenameVal.getSignature(), oldRenameVal.getSignature());

      EntryValue newModify = EntryValue.fromBytes(store.getNewList(2L));
      EntryValue oldModify = EntryValue.fromBytes(store.getOldList(2L));
      assertFalse(Arrays.equals(newModify.getSignature(), oldModify.getSignature()));
    }
  }

  @Test
  void testDirectoryDiffShapes() throws Exception {
    long gate = 50L;
    byte[] createKey = userKey("create");
    byte[] modifyKey = userKey("modify");
    byte[] oldNameKey = userKey("oldname");
    byte[] newNameKey = userKey("newname");
    byte[] deletedKey = userKey("deleted");
    byte[] recreatedKey = userKey("recreated");
    byte[] reoccupiedKey = userKey("reoccupied");
    byte[] reoccupiedFromKey = userKey("reoccupiedFrom");

    byte[] createTo = dirBytes("create", 1L, BUCKET_OBJECT_ID);
    byte[] modifyFrom = dirBytes("modify", 2L, BUCKET_OBJECT_ID, metadata("ver", "from"));
    byte[] modifyTo = dirBytes("modify", 2L, BUCKET_OBJECT_ID, metadata("ver", "to"));
    byte[] oldRename = dirBytes("oldname", 3L, BUCKET_OBJECT_ID);
    byte[] newRename = dirBytes("newname", 3L, BUCKET_OBJECT_ID);
    byte[] deletedFrom = dirBytes("deleted", 4L, BUCKET_OBJECT_ID);
    byte[] oldRecreated = dirBytes("recreated", 5L, BUCKET_OBJECT_ID);
    byte[] newRecreated = dirBytes("recreated", 8L, BUCKET_OBJECT_ID);
    byte[] oldReoccupied = dirBytes("reoccupied", 6L, BUCKET_OBJECT_ID);
    byte[] reoccupiedFrom = dirBytes("reoccupiedFrom", 7L, BUCKET_OBJECT_ID);
    byte[] newReoccupied = dirBytes("reoccupied", 7L, BUCKET_OBJECT_ID);

    List<MergedKeyValue> dirDelta = Arrays.asList(
        toMergedKV(modifyKey, 70L, 1, modifyTo),
        toMergedKV(oldNameKey, 70L, 0, null),
        toMergedKV(newNameKey, 80L, 1, newRename),
        toMergedKV(deletedKey, 70L, 0, null),
        toMergedKV(createKey, 80L, 1, createTo),
        toMergedKV(recreatedKey, 80L, 1, newRecreated),
        toMergedKV(reoccupiedFromKey, 80L, 0, reoccupiedFrom),
        toMergedKV(reoccupiedKey, 80L, 1, newReoccupied));

    DirectoryTables dirTables = directoryTables(
        rawDirectoryTable(modifyKey, modifyFrom, oldNameKey, oldRename, deletedKey, deletedFrom,
            recreatedKey, oldRecreated, reoccupiedKey, oldReoccupied, reoccupiedFromKey, reoccupiedFrom),
        rawDirectoryTable(createKey, createTo, modifyKey, modifyTo, newNameKey, newRename,
            recreatedKey, newRecreated, reoccupiedKey, newReoccupied));

    try (SnapDiffJobStore store = newStore(true)) {
      runReader(store, true, gate, Collections.emptyList(), dirDelta, rawFileTable(), dirTables);

      assertNotNull(store.getNewList(1L)); // CREATE
      assertNotNull(store.getNewList(2L)); // MODIFY
      assertNotNull(store.getNewList(3L)); // RENAME target
      assertNull(store.getNewList(4L));    // DELETE tombstone only
      assertNotNull(store.getNewList(8L)); // RECREATED dir new entry
      assertNull(store.getNewList(5L));
      assertNotNull(store.getNewList(7L)); // REOCCUPIED dir new entry
      assertNull(store.getNewList(6L));

      assertNull(store.getOldList(1L));    // CREATE has no from entry
      assertNotNull(store.getOldList(2L));
      assertNotNull(store.getOldList(3L));
      assertNotNull(store.getOldList(4L));
      assertNotNull(store.getOldList(5L)); // RECREATED dir old entry which is deleted and recreated
      assertNotNull(store.getOldList(6L)); // REOCCUPIED dir old entry that is deleted
      assertNotNull(store.getOldList(7L)); // source of REOCCUPIED path new entry
      assertEquals(0, store.getDiffCandidateCount());

      EntryValue createVal = EntryValue.fromBytes(store.getNewList(1L));
      assertTrue(createVal.isDir());
      assertEquals("create", createVal.getName());
      assertEquals(BUCKET_OBJECT_ID, createVal.getParentId());

      EntryValue newRenameVal = EntryValue.fromBytes(store.getNewList(3L));
      EntryValue oldRenameVal = EntryValue.fromBytes(store.getOldList(3L));
      assertTrue(newRenameVal.isDir());
      assertTrue(oldRenameVal.isDir());
      assertEquals("newname", newRenameVal.getName());
      assertEquals("oldname", oldRenameVal.getName());
      assertArrayEquals(newRenameVal.getSignature(), oldRenameVal.getSignature());

      EntryValue newModify = EntryValue.fromBytes(store.getNewList(2L));
      EntryValue oldModify = EntryValue.fromBytes(store.getOldList(2L));
      assertFalse(Arrays.equals(newModify.getSignature(), oldModify.getSignature()));

      assertFromEdge(store, 1L, null, null);
      assertFromEdge(store, 2L, BUCKET_OBJECT_ID, "modify");
      assertFromEdge(store, 3L, BUCKET_OBJECT_ID, "oldname");
      assertFromEdge(store, 4L, BUCKET_OBJECT_ID, "deleted");
      assertFromEdge(store, 5L, BUCKET_OBJECT_ID, "recreated");
      assertFromEdge(store, 6L, BUCKET_OBJECT_ID, "reoccupied");

      assertToEdge(store, 1L, BUCKET_OBJECT_ID, "create");
      assertToEdge(store, 2L, BUCKET_OBJECT_ID, "modify");
      assertToEdge(store, 3L, BUCKET_OBJECT_ID, "newname");
      assertToEdge(store, 4L, null, null);
      assertToEdge(store, 8L, BUCKET_OBJECT_ID, "recreated");
      assertToEdge(store, 7L, BUCKET_OBJECT_ID, "reoccupied");
    }
  }

  /**
   * A bottommost compaction zeroes sequence numbers, so a sequence 0 delta entry may be older than the gate and
   * shadowed by a newer version in an SST shared with the from-snapshot. Its to-side value must come from the
   * to-snapshot table.
   */
  @Test
  void testSequenceZeroKeyReadsToSnapshotTable() throws Exception {
    long gate = 50L;
    byte[] shadowedKey = userKey("shadowed");
    byte[] createKey = userKey("create");
    byte[] shadowedStale = keyBytes("shadowed", 1L, 0L, 100L);
    byte[] shadowedLatest = keyBytes("shadowed", 1L, 0L, 200L);
    byte[] createTo = keyBytes("create", 2L, 0L, 100L);

    List<MergedKeyValue> delta = Arrays.asList(
        toMergedKV(createKey, 0L, 1, createTo),
        toMergedKV(shadowedKey, 0L, 1, shadowedStale));

    // Batch size 1 flushes the lookups inside the scan loop.
    try (SnapDiffJobStore store = newStore(false, 1)) {
      DagDiffSequentialReader reader = new DagDiffSequentialReader(store, gate);
      reader.scanFileTablesFromDelta(mergeIterator(delta, gate), null,
          rawFileTable(shadowedKey, shadowedLatest), rawFileTable(shadowedKey, shadowedLatest, createKey, createTo));

      assertListSignature(shadowedLatest, store.getNewList(1L), "shadowed", false);
      assertListSignature(shadowedLatest, store.getOldList(1L), "shadowed", false);
      assertListSignature(createTo, store.getNewList(2L), "create", false);
      assertNull(store.getOldList(2L));
    }
  }

  @Test
  void testSequenceZeroDirectoryReadsToSnapshotTable() throws Exception {
    long gate = 50L;
    byte[] shadowedKey = userKey("shadowed");
    byte[] createKey = userKey("create");
    byte[] shadowedStale = dirBytes("shadowed", 1L, BUCKET_OBJECT_ID, metadata("ver", "stale"));
    byte[] shadowedLatest = dirBytes("shadowed", 1L, BUCKET_OBJECT_ID, metadata("ver", "latest"));
    byte[] createTo = dirBytes("create", 2L, BUCKET_OBJECT_ID);

    List<MergedKeyValue> dirDelta = Arrays.asList(
        toMergedKV(createKey, 0L, 1, createTo),
        toMergedKV(shadowedKey, 0L, 1, shadowedStale));

    try (SnapDiffJobStore store = newStore(true)) {
      DagDiffSequentialReader reader = new DagDiffSequentialReader(store, gate);
      reader.scanDirectoryTablesFromDelta(mergeIterator(dirDelta, gate), null, null,
          rawDirectoryTable(shadowedKey, shadowedLatest),
          rawDirectoryTable(createKey, createTo, shadowedKey, shadowedLatest));

      assertListSignature(shadowedLatest, store.getNewList(1L), "shadowed", true);
      assertListSignature(shadowedLatest, store.getOldList(1L), "shadowed", true);
      assertListSignature(createTo, store.getNewList(2L), "create", true);
      assertNull(store.getOldList(2L));
    }
  }

  private static void assertFromEdge(SnapDiffJobStore store, long objectId, Long parentId, String name)
      throws IOException {
    assertEdge(store.multiGetFromEdgeValues(Collections.singletonList(objectId)).get(0), parentId, name);
  }

  private static void assertToEdge(SnapDiffJobStore store, long objectId, Long parentId, String name)
      throws IOException {
    assertEdge(store.multiGetToEdgeValues(Collections.singletonList(objectId)).get(0), parentId, name);
  }

  private static void assertEdge(byte[] value, Long parentId, String name) {
    if (parentId == null) {
      assertNull(value);
      return;
    }
    assertNotNull(value);
    assertEquals(parentId.longValue(), SnapDiffJobStore.decodeEdgeLinkParentId(value));
    if (name != null) {
      assertEquals(name, SnapDiffJobStore.decodeEdgeLinkName(value));
    }
  }

  private static SnapDiffJobStore newStore(boolean fso) throws IOException {
    return newStore(fso, null);
  }

  private static SnapDiffJobStore newStore(boolean fso, Integer writeBatchSize) throws IOException {
    return SnapDiffJobStore.open(db, codecRegistry, columnFamilyOptions,
        "job" + JOB_ID.incrementAndGet(), fso, snapDiffReportCfh, writeBatchSize, null);
  }

  private static void runReader(SnapDiffJobStore store, boolean fso, long gate,
      List<MergedKeyValue> fileDelta,
      List<MergedKeyValue> dirDelta,
      Table<byte[], byte[]> fromFileTable,
      DirectoryTables directoryTables) throws Exception {
    DagDiffSequentialReader reader = new DagDiffSequentialReader(store, gate);
    if (!fileDelta.isEmpty()) {
      reader.scanFileTablesFromDelta(mergeIterator(fileDelta, gate), null, fromFileTable, rawFileTable());
    }
    if (fso && !dirDelta.isEmpty()) {
      reader.scanDirectoryTablesFromDelta(mergeIterator(dirDelta, gate), null, null,
          directoryTables.fromTable, directoryTables.toTable);
    }
  }

  private static ClosableIterator<byte[]> byteKeyIterator(byte[]... keys) {
    return new ClosableIterator<byte[]>() {
      private final Iterator<byte[]> delegate = List.of(keys).iterator();

      @Override
      public boolean hasNext() {
        return delegate.hasNext();
      }

      @Override
      public byte[] next() {
        return delegate.next();
      }

      @Override
      public void close() {
        // no-op
      }
    };
  }

  private static LatestVersionedKWayMergeIterator mergeIterator(List<MergedKeyValue> entries, long gate) {
    ClosableIterator<MergedKeyValue> source = new ClosableIterator<MergedKeyValue>() {
      private final Iterator<MergedKeyValue> delegate = entries.iterator();

      @Override
      public boolean hasNext() {
        return delegate.hasNext();
      }

      @Override
      public MergedKeyValue next() {
        return delegate.next();
      }

      @Override
      public void close() {
        // no-op
      }
    };
    return LatestVersionedKWayMergeIterator.forTest(Collections.singletonList(source), gate);
  }

  private static Table<byte[], byte[]> rawFileTable(byte[]... keyValuePairs) {
    InMemoryTestTable<byte[], byte[]> table = InMemoryTestTable.forRawBytes(KEY_TABLE);
    for (int i = 0; i < keyValuePairs.length; i += 2) {
      table.put(keyValuePairs[i], keyValuePairs[i + 1]);
    }
    return table;
  }

  private static DirectoryTables directoryTables(Table<byte[], byte[]> fromTable,
      Table<byte[], byte[]> toTable) {
    return new DirectoryTables(fromTable, toTable);
  }

  private static Table<byte[], byte[]> rawDirectoryTable(byte[]... keyValuePairs) {
    InMemoryTestTable<byte[], byte[]> table = InMemoryTestTable.forRawBytes(DIRECTORY_TABLE);
    for (int i = 0; i < keyValuePairs.length; i += 2) {
      table.put(keyValuePairs[i], keyValuePairs[i + 1]);
    }
    return table;
  }

  private static MergedKeyValue toMergedKV(byte[] key, long sequence, int type, byte[] value) {
    return MergedKeyValue.of(key, sequence, type, value);
  }

  private static byte[] userKey(String name) {
    return name.getBytes(StandardCharsets.UTF_8);
  }

  private static void assertListSignature(byte[] infoBytes, byte[] listBytes,
      String name, boolean isDir) throws Exception {
    assertNotNull(listBytes);
    EntryValue entry = EntryValue.fromBytes(listBytes);
    assertEquals(name, entry.getName());
    byte[] expectedSignature = isDir ? SnapshotDiffValueParser.computeDirectoryInfoCompareSignature(infoBytes) :
        SnapshotDiffValueParser.computeKeyInfoCompareSignature(infoBytes);
    assertArrayEquals(expectedSignature, entry.getSignature());
  }

  private static byte[] keyBytes(String keyName, long objectId, long parentId, long dataSize) throws Exception {
    OmKeyInfo keyInfo = new OmKeyInfo.Builder()
        .setVolumeName(VOLUME)
        .setBucketName(BUCKET)
        .setKeyName(keyName)
        .setReplicationConfig(RatisReplicationConfig.getInstance(ReplicationFactor.ONE))
        .setObjectID(objectId)
        .setParentObjectID(parentId)
        .setUpdateID(10L)
        .setDataSize(dataSize)
        .build();
    return OmKeyInfo.getKeyTableCodec().toPersistedFormat(keyInfo);
  }

  private static byte[] dirBytes(String name, long objectId, long parentId) throws Exception {
    return dirBytes(name, objectId, parentId, Collections.emptyMap());
  }

  private static byte[] dirBytes(String name, long objectId, long parentId, Map<String, String> metadata)
      throws Exception {
    OmDirectoryInfo.Builder builder = OmDirectoryInfo.newBuilder()
        .setName(name)
        .setObjectID(objectId)
        .setParentObjectID(parentId)
        .setUpdateID(10L);
    if (!metadata.isEmpty()) {
      builder.addAllMetadata(metadata);
    }
    return OmDirectoryInfo.getCodec().toPersistedFormat(builder.build());
  }

  private static Map<String, String> metadata(String key, String value) {
    Map<String, String> metadata = new LinkedHashMap<>();
    metadata.put(key, value);
    return metadata;
  }

  private static void assertTableFormatResourcesOpen(ManagedBlockBasedTableConfig tableConfig,
      ManagedLRUCache blockCache, ManagedBloomFilter bloomFilter) {
    assertFalse(tableConfig.isClosed(), "table format config must stay open");
    assertTrue(blockCache.isOwningHandle(), "block cache native handle must be open");
    assertTrue(bloomFilter.isOwningHandle(), "bloom filter native handle must be open");
  }

  private static final class DirectoryTables {
    private final Table<byte[], byte[]> fromTable;
    private final Table<byte[], byte[]> toTable;

    private DirectoryTables(Table<byte[], byte[]> fromTable, Table<byte[], byte[]> toTable) {
      this.fromTable = fromTable;
      this.toTable = toTable;
    }
  }
}
