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

import static org.apache.hadoop.hdds.StringUtils.getLexicographicallyHigherString;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.DoubleConsumer;
import org.apache.hadoop.hdds.StringUtils;
import org.apache.hadoop.hdds.utils.db.CodecException;
import org.apache.hadoop.hdds.utils.db.IteratorType;
import org.apache.hadoop.hdds.utils.db.LatestVersionedKWayMergeIterator;
import org.apache.hadoop.hdds.utils.db.LatestVersionedKWayMergeIterator.MergedKeyValue;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdds.utils.db.SstFileSetReader;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.util.ClosableIterator;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The DAG-based diff multi-stage sequential read that produces the intermediate structures
 * consumed by the later merge-join and path-resolution stages.
 *
 * <p>Call {@link #scanFileTables} then {@link #scanDirectoryTables} (FSO only) in that order.
 * Each method runs the to-side delta SST scan first, then the from-side load for the same
 * table pair. Directory stages full-scan {@code fromSnapshot.directoryTable} before
 * {@code toSnapshot.directoryTable}.
 *
 * <p>Scans iterate the raw snapshot tables ({@code Table<byte[], byte[]>} from
 * {@code DBStore#getTable(String)}) or raw delta SST files so {@link SnapshotDiffValueParser} reads the exact
 * persisted protobuf bytes and compare signatures match on-disk layout.
 *
 * <p>File/key from-side loads are driven by delta table keys batched at {@code writeBatchSize}.
 * Directory delta SST keys (puts and tombstones) are recorded in a spilled lookup set consulted
 * during the from-side directory scan.
 *
 * <p>Sequence gating ({@code fromSnapshot.dbTxSequenceNumber}) is passed to the K-way merge
 * iterator over native delta SSTs; this reader consumes only entries the iterator emits
 * (tombstones and rows with {@code sequence > fromSnapshot.dbTxSequenceNumber}).
 *
 * <p>Value-pruned compaction-backup SSTs ({@link SstFileSetReader#hasExternalSstFile(Path)}) are
 * scanned before native files via {@link SstFileSetReader#getKeyStreamWithTombstone(byte[], byte[])} (deduped
 * across files). Old and New diff candidate Lists are hydrated from snapshot tables
 * with batched {@code multiGetSkipCache}.
 *
 * <p>Delta SST scans honor the bucket {@code keyPrefix} via native SST iterator bounds. The
 * {@code keyPrefix} array must not be modified for the duration of each delta SST scan.
 */
public class DagDiffSequentialReader {

  private static final Logger LOG = LoggerFactory.getLogger(DagDiffSequentialReader.class);

  private static final double DIRECTORY_DELTA_PROGRESS_END = 0.33;
  private static final double DIRECTORY_FROM_PROGRESS_END = 0.66;
  private static final double SCAN_END = 1.0;

  private final SnapDiffJobStore store;
  private final long exclusiveMinSequenceNumber;

  /**
   * @param store                      per-job temp column families for this DAG diff job
   * @param exclusiveMinSequenceNumber {@code fromSnapshot.dbTxSequenceNumber}; passed to the
   *                                   K-way merge iterator
   */
  public DagDiffSequentialReader(SnapDiffJobStore store, long exclusiveMinSequenceNumber) {
    this.store = store;
    this.exclusiveMinSequenceNumber = exclusiveMinSequenceNumber;
  }

  /**
   * Scans file/key-table delta SSTs with interleaved batched {@code multiGetSkipCache} against
   * {@code fromSnapshot.file/keyTable}.
   *
   * @param keyPrefix     optional bucket prefix as stored in RocksDB; {@code null} scans the full
   *                      delta SST key range
   * @param deltaSstFiles delta SST paths for the to-side file/key table
   * @param fromFileTable raw {@code fromSnapshot}'s file or key table
   * @param toFileTable   raw {@code toSnapshot}'s file or key table (for pruned delta SST hydration)
   */
  public void scanFileTables(byte[] keyPrefix, Collection<Path> deltaSstFiles,
      Table<byte[], byte[]> fromFileTable, Table<byte[], byte[]> toFileTable, DoubleConsumer progress,
      long estimatedDeltaKeys) throws IOException {
    long start = Time.monotonicNow();
    if (deltaSstFiles.isEmpty()) {
      if (progress != null) {
        progress.accept(SCAN_END);
      }
      LOG.info("SnapDiff job {} scan file delta stage elapsed: {}ms. Processed keys: 0", store.getJobId(),
          Time.monotonicNow() - start);
      return;
    }
    List<Path> nativeSstFiles = new ArrayList<>();
    List<Path> prunedSstFiles = new ArrayList<>();
    partitionNativeAndPruned(deltaSstFiles, nativeSstFiles, prunedSstFiles);
    long processedKeys = 0L;
    SnapDiffProgressHelper.TenPercentCheckpoint checkpoint =
        new SnapDiffProgressHelper.TenPercentCheckpoint();
    if (!prunedSstFiles.isEmpty()) {
      SstFileSetReader sstFileReader = new SstFileSetReader(prunedSstFiles);
      try (ClosableIterator<byte[]> iterator = sstFileReader.getKeyStreamWithTombstone(keyPrefix,
          prefixUpperBoundExclusive(keyPrefix))) {
        processedKeys = scanFileTablesFromPrunedSsts(iterator, fromFileTable, toFileTable,
            progress, estimatedDeltaKeys, processedKeys, checkpoint);
      }
    }
    if (!nativeSstFiles.isEmpty()) {
      try (LatestVersionedKWayMergeIterator iterator =
          LatestVersionedKWayMergeIterator.overRawSstFilesFromSequence(nativeSstFiles,
              exclusiveMinSequenceNumber, keyPrefix, prefixUpperBoundExclusive(keyPrefix))) {
        processedKeys = scanFileDeltaEntries(iterator, fromFileTable, toFileTable, progress, processedKeys,
            estimatedDeltaKeys, checkpoint);
      }
    }
    store.clearToLookupKeys();
    if (progress != null) {
      progress.accept(SCAN_END);
    }
    LOG.info("SnapDiff job {} scan file delta stage elapsed: {}ms. Processed keys: {}", store.getJobId(),
        Time.monotonicNow() - start, processedKeys);
  }

  /**
   * Scans directory-table delta SSTs, then full scans of {@code fromSnapshot.directoryTable}
   * and {@code toSnapshot.directoryTable} (FSO only).
   *
   * @param keyPrefix          optional bucket prefix as stored in RocksDB; {@code null} scans the
   *                           full table
   * @param deltaSstFiles      delta SST paths for the to-side directory table
   * @param fromDirectoryTable raw {@code fromSnapshot.directoryTable}
   * @param toDirectoryTable   raw {@code toSnapshot.directoryTable}
   */
  @SuppressWarnings("checkstyle:ParameterNumber")
  public void scanDirectoryTables(byte[] keyPrefix, Collection<Path> deltaSstFiles,
      Table<byte[], byte[]> fromDirectoryTable, Table<byte[], byte[]> toDirectoryTable,
      DoubleConsumer progress, long estimatedDeltaKeys, long estimatedFromDirectoryKeys,
      long estimatedToDirectoryKeys) throws IOException {
    long start = Time.monotonicNow();
    long processedDeltaKeys = 0L;
    if (!deltaSstFiles.isEmpty()) {
      List<Path> nativeSstFiles = new ArrayList<>();
      List<Path> prunedSstFiles = new ArrayList<>();
      partitionNativeAndPruned(deltaSstFiles, nativeSstFiles, prunedSstFiles);
      SnapDiffProgressHelper.TenPercentCheckpoint checkpoint =
          new SnapDiffProgressHelper.TenPercentCheckpoint();
      if (!prunedSstFiles.isEmpty()) {
        SstFileSetReader sstFileReader = new SstFileSetReader(prunedSstFiles);
        try (ClosableIterator<byte[]> iterator = sstFileReader.getKeyStreamWithTombstone(keyPrefix,
            prefixUpperBoundExclusive(keyPrefix))) {
          processedDeltaKeys = scanDirectoryDeltaFromPrunedSsts(iterator, progress,
              estimatedDeltaKeys, processedDeltaKeys, checkpoint);
        }
      }
      if (!nativeSstFiles.isEmpty()) {
        try (LatestVersionedKWayMergeIterator iterator =
            LatestVersionedKWayMergeIterator.overRawSstFilesFromSequence(nativeSstFiles,
                exclusiveMinSequenceNumber, keyPrefix, prefixUpperBoundExclusive(keyPrefix))) {
          processedDeltaKeys = scanDirectoryDeltaEntries(iterator, progress, estimatedDeltaKeys, processedDeltaKeys,
              checkpoint);
        }
      }
    }
    if (progress != null) {
      progress.accept(DIRECTORY_DELTA_PROGRESS_END);
    }
    long scanDeltaEnd = Time.monotonicNow();
    LOG.info("SnapDiff job {} scan directory delta stage elapsed: {}ms. Processed keys: {}", store.getJobId(),
        scanDeltaEnd - start, processedDeltaKeys);
    scanFromDirectoryTable(fromDirectoryTable, keyPrefix, progress, estimatedFromDirectoryKeys);
    long scanFromDirectoryEnd = Time.monotonicNow();
    LOG.info("SnapDiff job {} scan from directory table stage elapsed: {}ms.", store.getJobId(),
        scanFromDirectoryEnd - scanDeltaEnd);
    scanToDirectoryTable(toDirectoryTable, keyPrefix, progress, estimatedToDirectoryKeys);
    LOG.info("SnapDiff job {} scan to directory table stage elapsed: {}ms.",
        store.getJobId(), Time.monotonicNow() - scanFromDirectoryEnd);
  }

  @VisibleForTesting
  void scanFileTablesFromDelta(ClosableIterator<MergedKeyValue> nativeEntries, ClosableIterator<byte[]> prunedEntries,
      Table<byte[], byte[]> fromFileTable, Table<byte[], byte[]> toFileTable) throws IOException {
    if (prunedEntries != null) {
      scanFileTablesFromPrunedSsts(prunedEntries, fromFileTable, toFileTable, null, 1L, 0L,
          new SnapDiffProgressHelper.TenPercentCheckpoint());
    }
    scanFileDeltaEntries(nativeEntries, fromFileTable, toFileTable, null, 0L, 1L,
        new SnapDiffProgressHelper.TenPercentCheckpoint());
  }

  @VisibleForTesting
  void scanDirectoryTablesFromDelta(ClosableIterator<MergedKeyValue> nativeEntries,
      ClosableIterator<byte[]> prunedEntries, byte[] keyPrefix,
      Table<byte[], byte[]> fromDirectoryTable, Table<byte[], byte[]> toDirectoryTable)
      throws IOException {
    if (prunedEntries != null) {
      scanDirectoryDeltaFromPrunedSsts(prunedEntries, null, 1L, 0L,
          new SnapDiffProgressHelper.TenPercentCheckpoint());
    }
    scanDirectoryDeltaEntries(nativeEntries, null, 1L, 0L,
        new SnapDiffProgressHelper.TenPercentCheckpoint());
    scanFromDirectoryTable(fromDirectoryTable, keyPrefix, null, 1L);
    scanToDirectoryTable(toDirectoryTable, keyPrefix, null, 1L);
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private long scanFileDeltaEntries(ClosableIterator<MergedKeyValue> entries,
      Table<byte[], byte[]> fromFileTable, Table<byte[], byte[]> toFileTable, DoubleConsumer progress,
      long processedDeltaKeys, long estimatedDeltaKeys, SnapDiffProgressHelper.TenPercentCheckpoint checkpoint)
      throws IOException {
    store.flushWrites();
    int batchSize = store.getWriteBatchSize();
    List<byte[]> lookupBatch = new ArrayList<>(batchSize);
    // Sequence 0 entries come from a bottommost compaction and may be shadowed by a newer version in an SST
    // shared with the from-snapshot, so their to-side value is read from the to-snapshot table instead.
    List<byte[]> toLookupBatch = new ArrayList<>(batchSize);
    try {
      while (entries.hasNext()) {
        MergedKeyValue entry = entries.next();
        processedDeltaKeys++;
        SnapDiffProgressHelper.reportEveryTenPercentInSlice(
            progress, 0.0, 1.0, processedDeltaKeys, estimatedDeltaKeys, checkpoint);
        byte[] tableKey = entry.getUserKey();
        if (!store.isToLookupKey(tableKey)) {
          lookupBatch.add(tableKey);
          if (entry.getSequence() == 0) {
            toLookupBatch.add(tableKey);
          } else if (!entry.isTombstone()) {
            byte[] value = entry.getValue();
            SnapshotDiffValueParser.ParsedRequiredInfo info = parseRequired(value, false);
            byte[] signature = computeSignature(value, false);
            store.putNewList(info.getObjectId(),
                new EntryValue(info.getParentId(), info.getName(), false, signature).toBytes());
          }
          if (lookupBatch.size() >= batchSize) {
            multiGetAndPutInFileList(toLookupBatch, toFileTable, false);
            toLookupBatch.clear();
            multiGetAndPutInFileList(lookupBatch, fromFileTable, true);
            lookupBatch.clear();
          }
        }
      }
    } finally {
      entries.close();
    }
    if (!toLookupBatch.isEmpty()) {
      multiGetAndPutInFileList(toLookupBatch, toFileTable, false);
    }
    if (!lookupBatch.isEmpty()) {
      multiGetAndPutInFileList(lookupBatch, fromFileTable, true);
    }
    store.flushWrites();
    return processedDeltaKeys;
  }

  private long scanFileTablesFromPrunedSsts(ClosableIterator<byte[]> entries,
      Table<byte[], byte[]> fromFileTable, Table<byte[], byte[]> toFileTable, DoubleConsumer progress,
      long estimatedDeltaKeys, long processedDeltaKeys, SnapDiffProgressHelper.TenPercentCheckpoint checkpoint)
      throws IOException {
    store.flushWrites();
    int batchSize = store.getWriteBatchSize();
    List<byte[]> lookupBatch = new ArrayList<>(batchSize);
    try {
      while (entries.hasNext()) {
        byte[] tableKey = entries.next();
        lookupBatch.add(tableKey);
        store.addToLookupKey(tableKey);
        processedDeltaKeys++;
        SnapDiffProgressHelper.reportEveryTenPercentInSlice(
            progress, 0.0, 1.0, processedDeltaKeys, estimatedDeltaKeys, checkpoint);
        if (lookupBatch.size() >= batchSize) {
          multiGetAndPutInFileList(lookupBatch, toFileTable, false);
          multiGetAndPutInFileList(lookupBatch, fromFileTable, true);
          lookupBatch.clear();
        }
      }
      if (!lookupBatch.isEmpty()) {
        multiGetAndPutInFileList(lookupBatch, toFileTable, false);
        multiGetAndPutInFileList(lookupBatch, fromFileTable, true);
      }
    } finally {
      entries.close();
    }
    store.flushWrites();
    return processedDeltaKeys;
  }

  private long scanDirectoryDeltaEntries(ClosableIterator<MergedKeyValue> entries, DoubleConsumer progress,
      long estimatedDeltaKeys, long processedDeltaKeys,
      SnapDiffProgressHelper.TenPercentCheckpoint checkpoint) throws IOException {
    store.flushWrites();
    try {
      while (entries.hasNext()) {
        MergedKeyValue entry = entries.next();
        processedDeltaKeys++;
        SnapDiffProgressHelper.reportEveryTenPercentInSlice(progress, 0.0, DIRECTORY_DELTA_PROGRESS_END,
            processedDeltaKeys, estimatedDeltaKeys, checkpoint);
        byte[] tableKey = entry.getUserKey();
        if (!store.isToLookupKey(tableKey)) {
          store.addFromLookupKey(tableKey);
          if (entry.getSequence() == 0) {
            // Possibly shadowed by a newer version in a shared SST: hydrate from the to-snapshot table scan.
            store.addToLookupKey(tableKey);
          } else if (!entry.isTombstone()) {
            byte[] value = entry.getValue();
            SnapshotDiffValueParser.ParsedRequiredInfo info = parseRequired(value, true);
            byte[] signature = computeSignature(value, true);
            store.putNewList(info.getObjectId(),
                new EntryValue(info.getParentId(), info.getName(), true, signature).toBytes());
          }
        }
      }
    } finally {
      entries.close();
    }
    store.flushWrites();
    return processedDeltaKeys;
  }

  private long scanDirectoryDeltaFromPrunedSsts(ClosableIterator<byte[]> entries,
      DoubleConsumer progress, long estimatedDeltaKeys, long processedDeltaKeys,
      SnapDiffProgressHelper.TenPercentCheckpoint checkpoint) throws IOException {
    store.flushWrites();
    try {
      while (entries.hasNext()) {
        byte[] userKey = entries.next();
        store.addToLookupKey(userKey);
        store.addFromLookupKey(userKey);
        processedDeltaKeys++;
        SnapDiffProgressHelper.reportEveryTenPercentInSlice(progress, 0.0, DIRECTORY_DELTA_PROGRESS_END,
            processedDeltaKeys, estimatedDeltaKeys, checkpoint);
      }
    } finally {
      entries.close();
    }
    store.flushWrites();
    return processedDeltaKeys;
  }

  private void scanFromDirectoryTable(Table<byte[], byte[]> table, byte[] keyPrefix,
      DoubleConsumer progress, long estimatedDirectoryKeys) throws IOException {
    store.flushWrites();
    long processedRows = 0L;
    SnapDiffProgressHelper.TenPercentCheckpoint checkpoint =
        new SnapDiffProgressHelper.TenPercentCheckpoint();
    try (Table.KeyValueIterator<byte[], byte[]> iterator =
        table.iterator(keyPrefix, IteratorType.KEY_AND_VALUE)) {
      while (iterator.hasNext()) {
        Table.KeyValue<byte[], byte[]> kv = iterator.next();
        byte[] tableKey = kv.getKey();
        byte[] value = kv.getValue();
        SnapshotDiffValueParser.ParsedRequiredInfo info = parseRequired(value, true);
        long objectId = info.getObjectId();
        store.putFromEdge(info.getParentId(), objectId, nameBytes(info.getName()));

        if (store.isFromLookupKey(tableKey)) {
          byte[] signature = computeSignature(value, true);
          store.putOldList(objectId,
              new EntryValue(info.getParentId(), info.getName(), true, signature).toBytes());
        }
        processedRows++;
        SnapDiffProgressHelper.reportEveryTenPercentInSlice(progress, DIRECTORY_DELTA_PROGRESS_END,
            DIRECTORY_FROM_PROGRESS_END, processedRows, estimatedDirectoryKeys, checkpoint);
      }
    } catch (RocksDatabaseException | CodecException e) {
      throw new IOException(e);
    }
    store.clearFromLookupKeys();
    store.flushWrites();
    if (progress != null) {
      progress.accept(DIRECTORY_FROM_PROGRESS_END);
    }
  }

  private void scanToDirectoryTable(Table<byte[], byte[]> table, byte[] keyPrefix,
      DoubleConsumer progress, long estimatedDirectoryKeys) throws IOException {
    store.flushWrites();
    long processedRows = 0L;
    SnapDiffProgressHelper.TenPercentCheckpoint checkpoint =
        new SnapDiffProgressHelper.TenPercentCheckpoint();
    try (Table.KeyValueIterator<byte[], byte[]> iterator =
        table.iterator(keyPrefix, IteratorType.KEY_AND_VALUE)) {
      while (iterator.hasNext()) {
        Table.KeyValue<byte[], byte[]> kv = iterator.next();
        byte[] tableKey = kv.getKey();
        byte[] value = kv.getValue();
        SnapshotDiffValueParser.ParsedRequiredInfo info = parseRequired(value, true);
        long objectId = info.getObjectId();
        store.putToEdge(info.getParentId(), objectId, nameBytes(info.getName()));

        if (store.isToLookupKey(tableKey)) {
          byte[] signature = computeSignature(value, true);
          store.putNewList(objectId,
              new EntryValue(info.getParentId(), info.getName(), true, signature).toBytes());
        }
        processedRows++;
        SnapDiffProgressHelper.reportEveryTenPercentInSlice(progress, DIRECTORY_FROM_PROGRESS_END,
            SCAN_END, processedRows, estimatedDirectoryKeys, checkpoint);
      }
    } catch (RocksDatabaseException | CodecException e) {
      throw new IOException(e);
    }
    store.clearToLookupKeys();
    store.flushWrites();
    if (progress != null) {
      progress.accept(SCAN_END);
    }
  }

  private void multiGetAndPutInFileList(
      List<byte[]> keys, Table<byte[], byte[]> fileTable, boolean oldList)
      throws IOException {
    List<byte[]> values;
    try {
      values = fileTable.multiGetSkipCache(keys);
    } catch (RocksDatabaseException | CodecException e) {
      throw new IOException("Failed to read table keys in batch", e);
    }
    for (byte[] value : values) {
      if (value == null) {
        continue;
      }
      SnapshotDiffValueParser.ParsedRequiredInfo info = parseRequired(value, false);
      byte[] signature = computeSignature(value, false);
      if (oldList) {
        store.putOldList(info.getObjectId(),
            new EntryValue(info.getParentId(), info.getName(), false, signature).toBytes());
      } else {
        store.putNewList(info.getObjectId(),
            new EntryValue(info.getParentId(), info.getName(), false, signature).toBytes());
      }

    }
  }

  private static SnapshotDiffValueParser.ParsedRequiredInfo parseRequired(byte[] value, boolean isDir)
      throws IOException {
    return isDir
        ? SnapshotDiffValueParser.parseDirectoryInfoRequiredFields(value, false)
        : SnapshotDiffValueParser.parseKeyInfoRequiredFields(value, false);
  }

  private static byte[] computeSignature(byte[] value, boolean isDir) throws IOException {
    return isDir
        ? SnapshotDiffValueParser.computeDirectoryInfoCompareSignature(value)
        : SnapshotDiffValueParser.computeKeyInfoCompareSignature(value);
  }

  private static byte[] nameBytes(String name) {
    return (name == null ? "" : name).getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] prefixUpperBoundExclusive(byte[] keyPrefix) {
    if (keyPrefix == null || keyPrefix.length == 0) {
      return null;
    }
    return StringUtils.string2Bytes(
        getLexicographicallyHigherString(new String(keyPrefix, StandardCharsets.UTF_8)));
  }

  /**
   * Fills {@code nativeSstFiles} and {@code prunedSstFiles} from delta paths (pruned =
   * {@link SstFileSetReader#hasExternalSstFile(Path)}).
   */
  @VisibleForTesting
  static void partitionNativeAndPruned(Collection<Path> deltaSstFiles, List<Path> nativeSstFiles,
      List<Path> prunedSstFiles) throws IOException {
    try {
      for (Path sstFile : deltaSstFiles) {
        if (SstFileSetReader.hasExternalSstFile(sstFile)) {
          prunedSstFiles.add(sstFile);
        } else {
          nativeSstFiles.add(sstFile);
        }
      }
    } catch (RocksDatabaseException e) {
      throw new IOException("Failed to get pruned delta SST files.", e);
    }
  }
}
