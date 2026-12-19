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

import static org.apache.ratis.util.Preconditions.assertTrue;

import com.google.common.base.Preconditions;
import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.db.RocksDatabase.ColumnFamily;
import org.apache.hadoop.hdds.utils.db.managed.ManagedDirectSlice;
import org.apache.hadoop.hdds.utils.db.managed.ManagedSlice;
import org.apache.hadoop.hdds.utils.db.managed.ManagedWriteBatch;
import org.apache.hadoop.hdds.utils.db.managed.ManagedWriteOptions;
import org.apache.ratis.util.TraditionalBinaryPrefix;
import org.apache.ratis.util.UncheckedAutoCloseable;
import org.rocksdb.AbstractSlice;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Batch operation implementation for rocks db.
 * Note that a {@link RDBBatchOperation} object only for one batch.
 * Also, this class is not threadsafe.
 */
public final class RDBBatchOperation implements BatchOperation {
  static final Logger LOG = LoggerFactory.getLogger(RDBBatchOperation.class);

  private static final AtomicInteger BATCH_COUNT = new AtomicInteger();
  private static final CodecBufferCodec DIRECT_CODEC_BUFFER_CODEC = CodecBufferCodec.get(true);

  private final String name = "Batch-" + BATCH_COUNT.getAndIncrement();

  private final ManagedWriteBatch writeBatch;

  private final OpCache opCache = new OpCache();

  public static RDBBatchOperation newAtomicOperation() {
    return newAtomicOperation(new ManagedWriteBatch());
  }

  public static RDBBatchOperation newAtomicOperation(ManagedWriteBatch writeBatch) {
    return new RDBBatchOperation(writeBatch);
  }

  private static void debug(Supplier<String> message) {
    if (LOG.isTraceEnabled()) {
      LOG.trace("\n{}", message.get());
    }
  }

  private static String byteSize2String(long length) {
    return TraditionalBinaryPrefix.long2String(length, "B", 2);
  }

  private static String countSize2String(int count, long size) {
    return count + " (" + byteSize2String(size) + ")";
  }

  /**
   * The key type of {@link RDBBatchOperation.OpCache.FamilyCache#ops}.
   * To implement {@link #equals(Object)} and {@link #hashCode()}
   * based on the contents of the bytes.
   */
  static final class Bytes implements Closeable {
    private final AbstractSlice<?> slice;
    /** Cache the hash value. */
    private final int hash;

    static Bytes newBytes(CodecBuffer buffer) {
      return buffer.isDirect() ? new Bytes(buffer.asReadOnlyByteBuffer()) : new Bytes(buffer.getArray());
    }

    /** Non-consuming {@link Bytes} view/copy for read-only lookups against {@code FamilyCache.ops}. */
    static Bytes copyForLookup(CodecBuffer buffer) {
      if (buffer.isDirect()) {
        return new Bytes(buffer.asReadOnlyByteBuffer());
      }
      ByteBuffer readOnly = buffer.asReadOnlyByteBuffer();
      byte[] copy = new byte[readOnly.remaining()];
      readOnly.get(copy);
      return new Bytes(copy);
    }

    Bytes(ByteBuffer buffer) {
      Objects.requireNonNull(buffer, "buffer == null");
      assertTrue(buffer.isDirect(), "buffer must be direct");
      this.slice = new ManagedDirectSlice(buffer);
      this.hash = buffer.hashCode();
    }

    Bytes(byte[] array) {
      Objects.requireNonNull(array, "array == null");
      this.slice = new ManagedSlice(array);
      this.hash = ByteBuffer.wrap(array).hashCode();
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) {
        return true;
      } else if (!(obj instanceof Bytes)) {
        return false;
      }
      final Bytes that = (Bytes) obj;
      if (this.hash != that.hash) {
        return false;
      }
      return slice.equals(that.slice);
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    public String toString() {
      return slice.toString();
    }

    @Override
    public void close() {
      slice.close();
    }
  }

  private abstract static class Op implements Closeable {
    private final AtomicBoolean closed = new AtomicBoolean(false);

    abstract void apply(ColumnFamily family, ManagedWriteBatch batch) throws RocksDatabaseException;

    abstract int totalLength();

    boolean closeImpl() {
      return closed.compareAndSet(false, true);
    }

    @Override
    public final void close() {
      closeImpl();
    }
  }

  private abstract static class SingleKeyOp extends Op {
    private final CodecBuffer keyBuffer;
    private final Bytes keyBytes;

    private SingleKeyOp(CodecBuffer keyBuffer) {
      this.keyBuffer = Objects.requireNonNull(keyBuffer);
      this.keyBytes = Bytes.newBytes(keyBuffer);
    }

    CodecBuffer getKeyBuffer() {
      return keyBuffer;
    }

    Bytes getKeyBytes() {
      return keyBytes;
    }

    int keyLen() {
      return getKeyBuffer().readableBytes();
    }

    int valLen() {
      return 0;
    }

    @Override
    int totalLength() {
      return keyLen() + valLen();
    }

    @Override
    boolean closeImpl() {
      if (super.closeImpl()) {
        IOUtils.close(LOG, keyBuffer, keyBytes);
        return true;
      }
      return false;
    }
  }

  /**
   * Delete operation to be applied to a {@link ColumnFamily} batch.
   */
  private static final class DeleteOp extends SingleKeyOp {

    private DeleteOp(CodecBuffer key) {
      super(key);
    }

    @Override
    public void apply(ColumnFamily family, ManagedWriteBatch batch) throws RocksDatabaseException {
      family.batchDelete(batch, this.getKeyBuffer().asReadOnlyByteBuffer());
    }
  }

  /**
   * Put operation to be applied to a {@link ColumnFamily} batch using the CodecBuffer api.
   */
  private final class PutOp extends SingleKeyOp {
    private final CodecBuffer value;

    private PutOp(CodecBuffer key, CodecBuffer value) {
      super(Objects.requireNonNull(key, "key == null"));
      this.value = Objects.requireNonNull(value, "value == null");
    }

    @Override
    public void apply(ColumnFamily family, ManagedWriteBatch batch) throws RocksDatabaseException {
      family.batchPut(batch, getKeyBuffer().asReadOnlyByteBuffer(), value.asReadOnlyByteBuffer());
    }

    @Override
    public int valLen() {
      return value.readableBytes();
    }

    @Override
    boolean closeImpl() {
      if (super.closeImpl()) {
        IOUtils.close(LOG, value);
        return true;
      }
      return false;
    }
  }

  /** Cache and deduplicate db ops (put/delete). */
  private class OpCache {
    /** A (family name -> {@link FamilyCache}) map. */
    private final Map<String, FamilyCache> name2cache = new HashMap<>();

    /** A cache for a {@link ColumnFamily}. */
    private class FamilyCache {
      private final ColumnFamily family;

      /**
       * A mapping of keys to operations for batch processing in the {@link FamilyCache}.
       * The keys are represented as {@link Bytes} objects, encapsulating the byte array or buffer
       * for efficient equality and hashing. The values are instances of {@link Op}, representing
       * different types of operations that can be applied to a {@link ColumnFamily}.
       *
       * This field is intended to store pending batch updates before they are written to the database.
       * It supports operations such as additions and deletions while maintaining the ability to overwrite
       * existing entries when necessary.
       */
      private final Map<Bytes, SingleKeyOp> ops = new HashMap<>();
      private boolean isCommit;

      private long batchSize;
      private long discardedSize;
      private int discardedCount;
      private int putCount;
      private int delCount;

      FamilyCache(ColumnFamily family) {
        this.family = family;
      }

      /** Prepare batch write for the entire family. */
      void prepareBatchWrite() throws RocksDatabaseException {
        Preconditions.checkState(!isCommit, "%s is already committed.", this);
        isCommit = true;
        for (Op op : ops.values()) {
          op.apply(family, writeBatch);
        }
        debug(this::summary);
      }

      private String summary() {
        return String.format("  %s %s, #put=%s, #del=%s", this,
            batchSizeDiscardedString(), putCount, delCount);
      }

      void clear() {
        final boolean warn = !isCommit && batchSize > 0;
        String details = warn ? summary() : null;

        IOUtils.close(LOG, ops.values());
        ops.clear();

        if (warn) {
          LOG.warn("discarding changes {}", details);
        }
      }

      private void deleteIfExist(Bytes key) {
        final SingleKeyOp previous = ops.remove(key);
        if (previous != null) {
          previous.close();
          discardedSize += previous.totalLength();
          discardedCount++;
          debug(() -> String.format("%s overwriting a previous %s[valLen => %s]", this,
              previous.getClass().getName(), previous.valLen()));
        }
      }

      void overwriteIfExists(SingleKeyOp op) {
        Preconditions.checkState(!isCommit, "%s is already committed.", this);
        Bytes key = op.getKeyBytes();
        deleteIfExist(key);
        batchSize += op.totalLength();
        Op overwritten = ops.put(key, op);
        Preconditions.checkState(overwritten == null);

        debug(() -> String.format("%s %s, %s; key=%s", this,
            op instanceof DeleteOp ? delString(op.totalLength()) : putString(op.keyLen(), op.valLen()),
            batchSizeDiscardedString(), key));
      }

      void put(CodecBuffer key, CodecBuffer value) {
        putCount++;
        overwriteIfExists(new PutOp(key, value));
      }

      void delete(CodecBuffer key) {
        delCount++;
        overwriteIfExists(new DeleteOp(key));
      }

      Boolean isPutPending(CodecBuffer key) {
        try (Bytes keyBytes = Bytes.copyForLookup(key)) {
          SingleKeyOp op = ops.get(keyBytes);
          return op == null ? null : op instanceof PutOp;
        }
      }

      String putString(int keySize, int valueSize) {
        return String.format("put(key: %s, value: %s), #put=%s",
            byteSize2String(keySize), byteSize2String(valueSize), putCount);
      }

      String delString(int keySize) {
        return String.format("del(key: %s), #del=%s", byteSize2String(keySize), delCount);
      }

      String batchSizeDiscardedString() {
        return String.format("batchSize=%s, discarded: %s",
            byteSize2String(batchSize), countSize2String(discardedCount, discardedSize));
      }

      @Override
      public String toString() {
        return name + ": " + family.getName();
      }
    }

    void put(ColumnFamily f, CodecBuffer key, CodecBuffer value) {
      name2cache.computeIfAbsent(f.getName(), k -> new FamilyCache(f))
          .put(key, value);
    }

    void delete(ColumnFamily family, CodecBuffer key) {
      name2cache.computeIfAbsent(family.getName(), k -> new FamilyCache(family)).delete(key);
    }

    Boolean isPutPending(ColumnFamily family, CodecBuffer key) {
      FamilyCache cache = name2cache.get(family.getName());
      return cache == null ? null : cache.isPutPending(key);
    }

    /** Prepare batch write for the entire cache. */
    UncheckedAutoCloseable prepareBatchWrite() throws RocksDatabaseException {
      for (Map.Entry<String, FamilyCache> e : name2cache.entrySet()) {
        e.getValue().prepareBatchWrite();
      }
      return this::clear;
    }

    private void clear() {
      for (Map.Entry<String, FamilyCache> e : name2cache.entrySet()) {
        e.getValue().clear();
      }
      name2cache.clear();
    }

    String getCommitString() {
      int putCount = 0;
      int delCount = 0;
      int opSize = 0;
      int discardedCount = 0;
      int discardedSize = 0;

      for (FamilyCache f : name2cache.values()) {
        putCount += f.putCount;
        delCount += f.delCount;
        opSize += f.batchSize;
        discardedCount += f.discardedCount;
        discardedSize += f.discardedSize;
      }

      final int opCount = putCount + delCount;
      return String.format(
          "#put=%s, #del=%s, batchSize: %s, discarded: %s, committed: %s",
          putCount, delCount,
          countSize2String(opCount, opSize),
          countSize2String(discardedCount, discardedSize),
          countSize2String(opCount - discardedCount, opSize - discardedSize));
    }
  }

  private RDBBatchOperation(ManagedWriteBatch writeBatch) {
    this.writeBatch = writeBatch;
  }

  @Override
  public String toString() {
    return name;
  }

  public void commit(RocksDatabase db) throws RocksDatabaseException {
    debug(() -> String.format("%s: commit %s",
        name, opCache.getCommitString()));
    try (UncheckedAutoCloseable ignored = opCache.prepareBatchWrite()) {
      db.batchWrite(writeBatch);
    }
  }

  public void commit(RocksDatabase db, ManagedWriteOptions writeOptions) throws RocksDatabaseException {
    debug(() -> String.format("%s: commit-with-writeOptions %s",
        name, opCache.getCommitString()));
    try (UncheckedAutoCloseable ignored = opCache.prepareBatchWrite()) {
      db.batchWrite(writeBatch, writeOptions);
    }
  }

  @Override
  public void close() {
    debug(() -> String.format("%s: close", name));
    writeBatch.close();
    opCache.clear();
  }

  public void delete(ColumnFamily family, byte[] key) {
    opCache.delete(family, DIRECT_CODEC_BUFFER_CODEC.fromPersistedFormat(key));
  }

  public void delete(ColumnFamily family, CodecBuffer key) {
    opCache.delete(family, key);
  }

  public void put(ColumnFamily family, CodecBuffer key, CodecBuffer value) {
    opCache.put(family, key, value);
  }

  public void put(ColumnFamily family, byte[] key, byte[] value) {
    opCache.put(family, DIRECT_CODEC_BUFFER_CODEC.fromPersistedFormat(key),
        DIRECT_CODEC_BUFFER_CODEC.fromPersistedFormat(value));
  }

  Boolean isPutPending(ColumnFamily family, CodecBuffer key) {
    return opCache.isPutPending(family, key);
  }

  Boolean isPutPending(ColumnFamily family, byte[] key) {
    try (CodecBuffer keyBuffer = DIRECT_CODEC_BUFFER_CODEC.fromPersistedFormat(key)) {
      return opCache.isPutPending(family, keyBuffer);
    }
  }
}
