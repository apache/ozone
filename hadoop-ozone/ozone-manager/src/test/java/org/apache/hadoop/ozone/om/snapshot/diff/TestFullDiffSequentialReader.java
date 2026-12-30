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
import static org.apache.hadoop.ozone.OzoneConsts.DEFAULT_OM_UPDATE_ID;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.StringUtils;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.utils.db.CodecException;
import org.apache.hadoop.hdds.utils.db.CodecRegistry;
import org.apache.hadoop.hdds.utils.db.InMemoryTestTable;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdds.utils.db.StringCodec;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.managed.ManagedColumnFamilyOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedDBOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedRocksDB;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RocksDBException;

/**
 * Tests the full-diff Stage 1 multi-stage sequential read (HDDS-15394).
 */
class TestFullDiffSequentialReader {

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

    File dbDir = new File(tempDir, "full-diff-stage1.db");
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

  @Test
  void testKeyDiffShapesWithGating() throws Exception {
    long gate = 50L;
    Table<byte[], byte[]> toTable = InMemoryTestTable.forRawBytes();
    putKey(toTable, "k1", keyInfo("create", 1L, 0L, 60L, 100L));
    putKey(toTable, "k2", keyInfo("modify", 2L, 0L, 70L, 200L));
    putKey(toTable, "k3", keyInfo("newname", 3L, 0L, 70L, 100L));
    putKey(toTable, "k5", keyInfo("unchanged", 5L, 0L, 10L, 100L));

    Table<byte[], byte[]> fromTable = InMemoryTestTable.forRawBytes();
    putKey(fromTable, "k2", keyInfo("modify", 2L, 0L, 10L, 100L));
    putKey(fromTable, "k3", keyInfo("oldname", 3L, 0L, 10L, 100L));
    putKey(fromTable, "k4", keyInfo("deleted", 4L, 0L, 10L, 100L));
    putKey(fromTable, "k5", keyInfo("unchanged", 5L, 0L, 10L, 100L));

    try (SnapDiffJobStore store = newStore(false)) {
      scanFileTables(new FullDiffSequentialReader(store, gate), fromTable, toTable, null);

      assertTrue(isNewListCandidate(store, 1L));
      assertTrue(isNewListCandidate(store, 2L));
      assertTrue(isNewListCandidate(store, 3L));
      assertFalse(hasNewListEntry(store, 4L));
      assertTrue(hasNewListEntry(store, 5L));
      assertFalse(isNewListCandidate(store, 5L));

      assertNull(store.getOldList(1L));
      assertNotNull(store.getOldList(2L));
      assertNotNull(store.getOldList(3L));
      assertNotNull(store.getOldList(4L));
      assertNotNull(store.getOldList(5L));
      assertEquals(0, store.getDiffCandidateCount());

      EntryValue unchangedOld = EntryValue.fromBytes(store.getOldList(5L));
      assertEquals(0, unchangedOld.getSignature().length);

      EntryValue newRename = EntryValue.fromBytes(store.getNewList(3L));
      EntryValue oldRename = EntryValue.fromBytes(store.getOldList(3L));
      assertEquals("newname", newRename.getName());
      assertEquals("oldname", oldRename.getName());
      assertArrayEquals(newRename.getSignature(), oldRename.getSignature());

      EntryValue newModify = EntryValue.fromBytes(store.getNewList(2L));
      EntryValue oldModify = EntryValue.fromBytes(store.getOldList(2L));
      assertFalse(java.util.Arrays.equals(newModify.getSignature(), oldModify.getSignature()));

      SnapDiffJobStats stats = store.getStats();
      assertEquals(3L, stats.get(SnapDiffJobStats.Stat.UPDATE_ID_CANDIDATES));
      assertEquals(1L, stats.get(SnapDiffJobStats.Stat.UPDATE_ID_GATED_OUT));
      assertEquals(8L, stats.get(SnapDiffJobStats.Stat.TABLE_ROWS_SCANNED));
    }
  }

  @Test
  void testGatingDisabledAdmitsAllToEntries() throws Exception {
    Table<byte[], byte[]> toTable = InMemoryTestTable.forRawBytes();
    putKey(toTable, "k1", keyInfo("a", 1L, 0L, 5L, 100L));
    putKey(toTable, "k2", keyInfo("b", 2L, 0L, 5L, 100L));

    Table<byte[], byte[]> fromTable = InMemoryTestTable.forRawBytes();
    putKey(fromTable, "k1", keyInfo("a", 1L, 0L, 5L, 100L));

    try (SnapDiffJobStore store = newStore(false)) {
      scanFileTables(new FullDiffSequentialReader(store), fromTable, toTable, null);
      assertTrue(isNewListCandidate(store, 1L));
      assertTrue(isNewListCandidate(store, 2L));
      assertNotNull(store.getOldList(1L));
      assertEquals(0, store.getDiffCandidateCount());
      assertFalse(store.getStats().isRecorded(SnapDiffJobStats.Stat.UPDATE_ID_CANDIDATES));
      assertFalse(store.getStats().isRecorded(SnapDiffJobStats.Stat.UPDATE_ID_GATED_OUT));
      assertEquals(3L, store.getStats().get(SnapDiffJobStats.Stat.TABLE_ROWS_SCANNED));
    }
  }

  @Test
  void testDeleteCandidateHasMetadataWithoutSignature() throws Exception {
    long gate = 50L;
    Table<byte[], byte[]> toTable = InMemoryTestTable.forRawBytes();
    putKey(toTable, "k5", keyInfo("unchanged", 5L, 0L, 10L, 100L));

    Table<byte[], byte[]> fromTable = InMemoryTestTable.forRawBytes();
    putKey(fromTable, "k4", keyInfo("deleted", 4L, 0L, 10L, 100L));

    try (SnapDiffJobStore store = newStore(false)) {
      scanFileTables(new FullDiffSequentialReader(store, gate), fromTable, toTable, null);

      EntryValue deleted = EntryValue.fromBytes(store.getOldList(4L));
      assertEquals(0, deleted.getSignature().length);
      assertEquals("deleted", deleted.getName());
    }
  }

  @Test
  void testStaleUpdateIdValuesAreCandidates() throws Exception {
    long gate = 50L;
    Table<byte[], byte[]> toTable = InMemoryTestTable.forRawBytes();
    putKey(toTable, "k10", keyInfo("zero", 10L, 0L, 0L, 100L));
    putKey(toTable, "k11", keyInfo("default-id", 11L, 0L, DEFAULT_OM_UPDATE_ID, 100L));

    Table<byte[], byte[]> fromTable = InMemoryTestTable.forRawBytes();
    putKey(fromTable, "k10", keyInfo("zero", 10L, 0L, 0L, 100L));
    putKey(fromTable, "k11", keyInfo("default-id", 11L, 0L, DEFAULT_OM_UPDATE_ID, 100L));

    try (SnapDiffJobStore store = newStore(false)) {
      scanFileTables(new FullDiffSequentialReader(store, gate), fromTable, toTable, null);

      assertTrue(isNewListCandidate(store, 10L));
      assertTrue(isNewListCandidate(store, 11L));
      assertNotNull(store.getOldList(10L));
      assertNotNull(store.getOldList(11L));
      assertEquals(0, store.getDiffCandidateCount());
    }
  }

  @Test
  void testDiffCandidatesSpillToRocksDb() throws Exception {
    Table<byte[], byte[]> toTable = InMemoryTestTable.forRawBytes();
    putKey(toTable, "k1", keyInfo("a", 1L, 0L, 60L, 100L));
    putKey(toTable, "k2", keyInfo("b", 2L, 0L, 60L, 100L));
    putKey(toTable, "k3", keyInfo("c", 3L, 0L, 60L, 100L));

    Table<byte[], byte[]> fromTable = InMemoryTestTable.forRawBytes();
    putKey(fromTable, "k1", keyInfo("a", 1L, 0L, 10L, 100L));
    putKey(fromTable, "k2", keyInfo("b", 2L, 0L, 10L, 100L));
    putKey(fromTable, "k3", keyInfo("c", 3L, 0L, 10L, 100L));

    SnapDiffJobStore store = spy(SnapDiffJobStore.open(db, codecRegistry, columnFamilyOptions,
        "job" + JOB_ID.incrementAndGet(), false, snapDiffReportCfh, null, 2, () -> true));
    try (SnapDiffJobStore ignored = store) {
      doAnswer(invocation -> invocation.callRealMethod()).when(store).spillDiffCandidates();
      doAnswer(invocation -> {
        assertTrue(store.isDiffCandidate(1L));
        assertTrue(store.isDiffCandidate(2L));
        assertTrue(store.isDiffCandidate(3L));
        assertEquals(0, store.getDiffCandidateCount());
        return invocation.callRealMethod();
      }).when(store).clearDiffCandidates();

      scanFileTables(new FullDiffSequentialReader(store, 50L), fromTable, toTable, null);
      verify(store, times(1)).spillDiffCandidates();
    }
  }

  @Test
  void testBucketKeyPrefixScopesScan() throws Exception {
    byte[] bucketPrefix = tableKey("/vol/buck/");
    Table<byte[], byte[]> toTable = InMemoryTestTable.forRawBytes();
    putKey(toTable, "/vol/buck/in", keyInfo("in-bucket", 1L, 0L, 60L, 100L));
    putKey(toTable, "/other/out", keyInfo("out-bucket", 2L, 0L, 60L, 100L));

    Table<byte[], byte[]> fromTable = InMemoryTestTable.forRawBytes();
    putKey(fromTable, "/vol/buck/in", keyInfo("in-bucket", 1L, 0L, 10L, 100L));
    putKey(fromTable, "/other/out", keyInfo("out-bucket", 2L, 0L, 10L, 100L));

    try (SnapDiffJobStore store = newStore(false)) {
      scanFileTables(new FullDiffSequentialReader(store), fromTable, toTable, bucketPrefix);

      assertTrue(isNewListCandidate(store, 1L));
      assertFalse(hasNewListEntry(store, 2L));
      assertNotNull(store.getOldList(1L));
      assertNull(store.getOldList(2L));
    }
  }

  @Test
  void testFsoDirectoryEdgesPopulated() throws Exception {
    long gate = 50L;
    Table<byte[], byte[]> toTable = InMemoryTestTable.forRawBytes();
    putDir(toTable, "d1", dirInfo("create", 1L, BUCKET_OBJECT_ID, 60L));
    putDir(toTable, "d2", dirInfo("modify", 2L, BUCKET_OBJECT_ID, 70L, metadata("ver", "to")));
    putDir(toTable, "d3", dirInfo("newname", 3L, BUCKET_OBJECT_ID, 70L));
    putDir(toTable, "d5", dirInfo("unchanged", 5L, BUCKET_OBJECT_ID, 10L));

    Table<byte[], byte[]> fromTable = InMemoryTestTable.forRawBytes();
    putDir(fromTable, "d2", dirInfo("modify", 2L, BUCKET_OBJECT_ID, 10L, metadata("ver", "from")));
    putDir(fromTable, "d3", dirInfo("oldname", 3L, BUCKET_OBJECT_ID, 10L));
    putDir(fromTable, "d4", dirInfo("deleted", 4L, BUCKET_OBJECT_ID, 10L));
    putDir(fromTable, "d5", dirInfo("unchanged", 5L, BUCKET_OBJECT_ID, 10L));

    try (SnapDiffJobStore store = newStore(true)) {
      scanDirectoryTables(new FullDiffSequentialReader(store, gate), fromTable, toTable, null);

      assertTrue(isNewListCandidate(store, 1L));
      assertTrue(isNewListCandidate(store, 2L));
      assertTrue(isNewListCandidate(store, 3L));
      assertFalse(hasNewListEntry(store, 4L));
      assertTrue(hasNewListEntry(store, 5L));
      assertFalse(isNewListCandidate(store, 5L));

      assertNull(store.getOldList(1L));
      assertNotNull(store.getOldList(2L));
      assertNotNull(store.getOldList(3L));
      assertNotNull(store.getOldList(4L));
      assertNotNull(store.getOldList(5L));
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

      assertToEdge(store, 1L, BUCKET_OBJECT_ID, "create");
      assertToEdge(store, 2L, BUCKET_OBJECT_ID, "modify");
      assertToEdge(store, 3L, BUCKET_OBJECT_ID, "newname");
      assertToEdge(store, 4L, null, null);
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

  private static void scanFileTables(FullDiffSequentialReader reader,
      Table<byte[], byte[]> fromTable, Table<byte[], byte[]> toTable, byte[] keyPrefix)
      throws IOException {
    reader.scanFileTables(fromTable, toTable, keyPrefix, null,
        estimatedKeys(toTable), estimatedKeys(fromTable));
  }

  private static void scanDirectoryTables(FullDiffSequentialReader reader,
      Table<byte[], byte[]> fromTable, Table<byte[], byte[]> toTable, byte[] keyPrefix)
      throws IOException {
    reader.scanDirectoryTables(fromTable, toTable, keyPrefix, null,
        estimatedKeys(toTable), estimatedKeys(fromTable));
  }

  private static long estimatedKeys(Table<byte[], byte[]> table) throws RocksDatabaseException {
    return Math.max(1L, table.getEstimatedKeyCount());
  }

  private static boolean hasNewListEntry(SnapDiffJobStore store, long objectId) throws IOException {
    return store.getNewList(objectId) != null;
  }

  private static boolean isNewListCandidate(SnapDiffJobStore store, long objectId) throws IOException {
    byte[] value = store.getNewList(objectId);
    return value != null && !store.isPresentMarker(value);
  }

  private static SnapDiffJobStore newStore(boolean fso) throws IOException {
    return SnapDiffJobStore.open(db, codecRegistry, columnFamilyOptions,
        "job" + JOB_ID.incrementAndGet(), fso, snapDiffReportCfh, null, null, () -> true);
  }

  private static void putKey(Table<byte[], byte[]> table, String key, OmKeyInfo keyInfo)
      throws CodecException, RocksDatabaseException {
    table.put(tableKey(key), OmKeyInfo.getKeyTableCodec().toPersistedFormat(keyInfo));
  }

  private static void putDir(Table<byte[], byte[]> table, String key, OmDirectoryInfo dirInfo)
      throws CodecException, RocksDatabaseException {
    table.put(tableKey(key), OmDirectoryInfo.getCodec().toPersistedFormat(dirInfo));
  }

  private static byte[] tableKey(String key) throws CodecException {
    return StringCodec.get().toPersistedFormat(key);
  }

  private static OmKeyInfo keyInfo(String keyName, long objectId, long parentId, long updateId, long dataSize) {
    return new OmKeyInfo.Builder()
        .setVolumeName(VOLUME)
        .setBucketName(BUCKET)
        .setKeyName(keyName)
        .setReplicationConfig(RatisReplicationConfig.getInstance(ReplicationFactor.ONE))
        .setObjectID(objectId)
        .setParentObjectID(parentId)
        .setUpdateID(updateId)
        .setDataSize(dataSize)
        .build();
  }

  private static OmDirectoryInfo dirInfo(String name, long objectId, long parentId, long updateId) {
    return dirInfo(name, objectId, parentId, updateId, Collections.emptyMap());
  }

  private static OmDirectoryInfo dirInfo(String name, long objectId, long parentId, long updateId,
      Map<String, String> metadata) {
    OmDirectoryInfo.Builder builder = OmDirectoryInfo.newBuilder()
        .setName(name)
        .setObjectID(objectId)
        .setParentObjectID(parentId)
        .setUpdateID(updateId);
    if (!metadata.isEmpty()) {
      builder.addAllMetadata(metadata);
    }
    return builder.build();
  }

  private static Map<String, String> metadata(String key, String value) {
    Map<String, String> map = new LinkedHashMap<>();
    map.put(key, value);
    return map;
  }
}
