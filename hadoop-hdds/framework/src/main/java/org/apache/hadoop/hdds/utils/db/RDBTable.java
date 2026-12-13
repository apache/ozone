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

package org.apache.hadoop.hdds.utils.db;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.MetadataKeyFilters.KeyPrefixFilter;
import org.apache.hadoop.hdds.utils.db.RocksDatabase.ColumnFamily;
import org.apache.hadoop.hdds.utils.db.managed.ManagedReadOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedRocksIterator;
import org.apache.hadoop.util.Time;
import org.rocksdb.ByteBufferGetStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * RocksDB implementation of ozone metadata store. This class should be only
 * used as part of TypedTable as it's underlying implementation to access the
 * metadata store content. All other user's using Table should use TypedTable.
 */
@InterfaceAudience.Private
class RDBTable implements Table<byte[], byte[]> {

  private static final Logger LOG =
      LoggerFactory.getLogger(RDBTable.class);

  private final RocksDatabase db;
  private final ColumnFamily family;
  private final RDBMetrics rdbMetrics;
  private final ParallelScanConfig parallelScanConfig;

  /**
   * Constructs a TableStore.
   *
   * @param db - DBstore that we are using.
   * @param family - ColumnFamily Handle.
   */
  RDBTable(RocksDatabase db, ColumnFamily family,
      RDBMetrics rdbMetrics) {
    this(db, family, rdbMetrics, ParallelScanConfig.DISABLED);
  }

  RDBTable(RocksDatabase db, ColumnFamily family,
      RDBMetrics rdbMetrics, ParallelScanConfig parallelScanConfig) {
    this.db = db;
    this.family = family;
    this.rdbMetrics = rdbMetrics;
    this.parallelScanConfig = parallelScanConfig;
  }

  @Override
  public long parallelScan(byte[] prefix, int numThreads, IteratorType type,
      java.util.function.Consumer<KeyValue<byte[], byte[]>> consumer)
      throws RocksDatabaseException {
    return parallelScanWithResult(prefix, numThreads, type, consumer).getKeys();
  }

  RDBParallelScanner.Result parallelScanWithResult(byte[] prefix,
      int numThreads,
      java.util.function.Consumer<KeyValue<byte[], byte[]>> consumer)
      throws RocksDatabaseException {
    return parallelScanWithResult(prefix, numThreads, IteratorType.KEY_AND_VALUE, consumer);
  }

  RDBParallelScanner.Result parallelScanWithResult(byte[] prefix,
      int numThreads, IteratorType type,
      java.util.function.Consumer<KeyValue<byte[], byte[]>> consumer)
      throws RocksDatabaseException {
    return RDBParallelScanner.scan(db, family, prefix, numThreads, type,
        parallelScanConfig, consumer);
  }

  RocksDatabase getDb() {
    return db;
  }

  public ColumnFamily getColumnFamily() {
    return family;
  }

  void put(ByteBuffer key, ByteBuffer value) throws RocksDatabaseException {
    db.put(family, key, value);
  }

  @Override
  public void put(byte[] key, byte[] value) throws RocksDatabaseException {
    db.put(family, key, value);
  }

  void putWithBatch(BatchOperation batch, CodecBuffer key, CodecBuffer value) {
    if (batch instanceof RDBBatchOperation) {
      ((RDBBatchOperation) batch).put(family, key, value);
    } else {
      throw new IllegalArgumentException("Unexpected batch class: "
          + batch.getClass().getSimpleName());
    }
  }

  @Override
  public void putWithBatch(BatchOperation batch, byte[] key, byte[] value) {
    if (batch instanceof RDBBatchOperation) {
      ((RDBBatchOperation) batch).put(family, key, value);
    } else {
      throw new IllegalArgumentException("batch should be RDBBatchOperation");
    }
  }

  @Override
  public boolean isEmpty() throws RocksDatabaseException {
    try (KeyValueIterator<byte[], byte[]> keyIter = iterator((byte[])null, IteratorType.NEITHER)) {
      keyIter.seekToFirst();
      return !keyIter.hasNext();
    }
  }

  @Override
  public boolean isExist(byte[] key) throws RocksDatabaseException {
    rdbMetrics.incNumDBKeyMayExistChecks();
    final Supplier<byte[]> valueSupplier = db.keyMayExist(family, key);
    if (valueSupplier == null) {
      return false;  // definitely not exists
    }
    final byte[] value = valueSupplier.get();
    if (value != null) {
      return true; // definitely exists
    }

    // keyMayExist could not return the value; confirm via point-get.
    final boolean exists = get(key) != null;
    if (!exists) {
      rdbMetrics.incNumDBKeyMayExistMisses();
    }
    return exists;
  }

  @Override
  public byte[] get(byte[] key) throws RocksDatabaseException {
    rdbMetrics.incNumDBKeyGets();
    return db.get(family, key);
  }

  @Override
  public List<byte[]> multiGetSkipCache(List<byte[]> keys) throws RocksDatabaseException {
    if (keys == null || keys.isEmpty()) {
      return Collections.emptyList();
    }
    for (byte[] ignored : keys) {
      rdbMetrics.incNumDBKeyGets();
    }
    return db.multiGet(family, keys);
  }

  Integer get(ByteBuffer key, ByteBuffer outValue) throws RocksDatabaseException {
    return db.get(family, key, outValue);
  }

  List<ByteBufferGetStatus> multiGetSkipCache(List<ByteBuffer> keys, List<ByteBuffer> values)
      throws RocksDatabaseException {
    if (keys == null || keys.isEmpty()) {
      return Collections.emptyList();
    }
    for (ByteBuffer ignored : keys) {
      rdbMetrics.incNumDBKeyGets();
    }
    return db.multiGet(family, keys, values);
  }

  /**
   * Skip checking cache and get the value mapped to the given key in byte
   * array or returns null if the key is not found.
   *
   * @param bytes metadata key
   * @return value in byte array or null if the key is not found.
   */
  @Override
  public byte[] getSkipCache(byte[] bytes) throws RocksDatabaseException {
    return get(bytes);
  }

  @Override
  public byte[] getIfExist(byte[] key) throws RocksDatabaseException {
    rdbMetrics.incNumDBKeyGetIfExistChecks();
    final Supplier<byte[]> valueSupplier = db.keyMayExist(family, key);
    if (valueSupplier == null) {
      return null; // definitely not exists
    }
    final byte[] value = valueSupplier.get();
    if (value != null) {
      return value; // definitely exists
    }

    // keyMayExist could not return the value; confirm via point-get.
    rdbMetrics.incNumDBKeyGetIfExistGets();
    final byte[] val = get(key);
    if (val == null) {
      rdbMetrics.incNumDBKeyGetIfExistMisses();
    }
    return val;
  }

  Integer getIfExist(ByteBuffer key, ByteBuffer outValue) throws RocksDatabaseException {
    rdbMetrics.incNumDBKeyGetIfExistChecks();
    // Note: RocksDatabase.keyMayExist duplicates the key internally, so the caller's
    // key buffer position is preserved for the fallback point-get below.
    final Supplier<Integer> value = db.keyMayExist(
        family, key, outValue.duplicate());
    if (value == null) {
      return null; // definitely not exists
    }
    final Integer length = value.get();
    if (length != null) {
      // definitely exists, return value size.
      return length;
    }

    // keyMayExist could not return the value; confirm via point-get. get()
    // advances the key position, so pass a duplicate to leave the caller's
    // key buffer unchanged.
    rdbMetrics.incNumDBKeyGetIfExistGets();
    final Integer val = get(key.duplicate(), outValue);
    if (val == null) {
      rdbMetrics.incNumDBKeyGetIfExistMisses();
    }
    return val;
  }

  @Override
  public void delete(byte[] key) throws RocksDatabaseException {
    db.delete(family, key);
  }

  public void delete(ByteBuffer key) throws RocksDatabaseException {
    db.delete(family, key);
  }

  @Override
  public void deleteRange(byte[] beginKey, byte[] endKey) throws RocksDatabaseException {
    db.deleteRange(family, beginKey, endKey);
  }

  void deleteWithBatch(BatchOperation batch, CodecBuffer key) {
    if (batch instanceof RDBBatchOperation) {
      ((RDBBatchOperation) batch).delete(family, key);
    } else {
      throw new IllegalArgumentException("Unexpected batch class: " + batch.getClass().getSimpleName());
    }
  }

  @Override
  public void deleteWithBatch(BatchOperation batch, byte[] key) {
    if (batch instanceof RDBBatchOperation) {
      ((RDBBatchOperation) batch).delete(family, key);
    } else {
      throw new IllegalArgumentException("batch should be RDBBatchOperation");
    }

  }

  @Override
  public KeyValueIterator<byte[], byte[]> iterator(byte[] prefix, IteratorType type)
      throws RocksDatabaseException {
    final ManagedReadOptions readOptions = RDBStoreAbstractIterator.newReadOptions(prefix, false);
    ManagedRocksIterator rocksIterator = null;
    try {
      rocksIterator = db.newIterator(family, readOptions);
      return new RDBStoreByteArrayIterator(rocksIterator, this, prefix, type, readOptions);
    } catch (RocksDatabaseException | RuntimeException | Error e) {
      IOUtils.closeAndSuppress(e, rocksIterator, readOptions);
      throw e;
    }
  }

  KeyValueIterator<CodecBuffer, CodecBuffer> iterator(
      CodecBuffer prefix, IteratorType type) throws RocksDatabaseException {
    final byte[] prefixBytes = prefix == null ? null : toArray(prefix.asReadOnlyByteBuffer());
    final ManagedReadOptions readOptions = RDBStoreAbstractIterator.newReadOptions(prefixBytes, false);
    ManagedRocksIterator rocksIterator = null;
    try {
      rocksIterator = db.newIterator(family, readOptions);
      return new RDBStoreCodecBufferIterator(rocksIterator, this, prefix, type, readOptions);
    } catch (RocksDatabaseException | RuntimeException | Error e) {
      IOUtils.closeAndSuppress(e, rocksIterator, readOptions);
      throw e;
    }
  }

  /**
   * @return the smallest key greater than every key starting with the given prefix,
   *         or null if there is no such key (null, empty or all 0xFF prefix).
   */
  static byte[] prefixUpperBound(byte[] prefix) {
    if (prefix == null) {
      return null;
    }
    for (int i = prefix.length - 1; i >= 0; i--) {
      if (prefix[i] != (byte) 0xFF) {
        final byte[] upperBound = Arrays.copyOf(prefix, i + 1);
        upperBound[i]++;
        return upperBound;
      }
    }
    return null;
  }

  private static byte[] toArray(ByteBuffer buffer) {
    final byte[] array = new byte[buffer.remaining()];
    buffer.get(array);
    return array;
  }

  boolean isClosed() {
    return db.isClosed();
  }

  @Override
  public String getName() {
    return family.getName();
  }

  @Override
  public long getEstimatedKeyCount() throws RocksDatabaseException {
    return db.estimateNumKeys(family);
  }

  @Override
  public void deleteBatchWithPrefix(BatchOperation batch, byte[] prefix)
      throws RocksDatabaseException, CodecException {
    try (KeyValueIterator<byte[], byte[]> iter = iterator(prefix)) {
      while (iter.hasNext()) {
        deleteWithBatch(batch, iter.next().getKey());
      }
    }
  }

  @Override
  public void dumpToFileWithPrefix(File externalFile, byte[] prefix)
      throws RocksDatabaseException, CodecException {
    CodecBuffer prefixBuffer = prefix == null || prefix.length == 0 ? null :
        CodecBufferCodec.get(true).fromPersistedFormat(prefix);
    KeyValueIterator<CodecBuffer, CodecBuffer> iter;
    try {
      iter = iterator(prefixBuffer, IteratorType.KEY_AND_VALUE);
    } catch (RocksDatabaseException e) {
      if (prefixBuffer != null) {
        prefixBuffer.close();
      }
      throw e;
    }
    try (RDBSstFileWriter fileWriter = new RDBSstFileWriter(externalFile)) {
      while (iter.hasNext()) {
        final KeyValue<CodecBuffer, CodecBuffer> entry = iter.next();
        fileWriter.put(entry.getKey(), entry.getValue());
      }
    } finally {
      iter.close();
    }
  }

  @Override
  public void loadFromFile(File externalFile) throws RocksDatabaseException {
    RDBSstFileLoader.load(db, family, externalFile);
  }

  @Override
  public List<KeyValue<byte[], byte[]>> getRangeKVs(
      byte[] startKey, int count, byte[] prefix, KeyPrefixFilter filter, boolean sequential)
      throws RocksDatabaseException, CodecException {
    long start = Time.monotonicNow();

    if (count < 0) {
      throw new IllegalArgumentException(
            "Invalid count given " + count + ", count must be greater than 0");
    }
    final List<KeyValue<byte[], byte[]>> result = new ArrayList<>();
    try (KeyValueIterator<byte[], byte[]> it = iterator(prefix)) {
      if (startKey == null) {
        it.seekToFirst();
      } else {
        // seek() positions the iterator and returns the landing entry without
        // consuming it, so the loop below still starts from startKey. Comparing
        // the landing key to startKey avoids a separate point-get just to check
        // that startKey exists.
        final KeyValue<byte[], byte[]> seeked = it.seek(startKey);
        if ((prefix == null || startKey.length > prefix.length)
            && (seeked == null || !Arrays.equals(seeked.getKey(), startKey))) {
          // start key not found, return empty list
          return result;
        }
      }

      while (it.hasNext() && result.size() < count) {
        final KeyValue<byte[], byte[]> currentEntry = it.next();
        if (filter == null || filter.filterKey(currentEntry.getKey())) {
          result.add(currentEntry);
        } else if (!result.isEmpty() && sequential) {
          // if the caller asks for a sequential range of results,
          // and we met a dis-match, abort iteration from here.
          // if result is empty, we continue to look for the first match.
          break;
        }
      }
    } finally {
      long end = Time.monotonicNow();
      long timeConsumed = end - start;
      if (LOG.isDebugEnabled()) {
        if (filter != null) {
          final int scanned = filter.getKeysScannedNum();
          final int hinted = filter.getKeysHintedNum();
          if (scanned > 0 || hinted > 0) {
            LOG.debug("getRangeKVs ({}) numOfKeysScanned={}, numOfKeysHinted={}",
                filter.getClass().getSimpleName(), scanned, hinted);
          }
        }
        LOG.debug("Time consumed for getRangeKVs() is {}ms, result length is {}.", timeConsumed, result.size());
      }
    }
    return result;
  }
}
