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

import static org.apache.hadoop.hdds.utils.db.IteratorType.KEY_AND_VALUE;
import static org.apache.hadoop.hdds.utils.db.IteratorType.VALUE_ONLY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import org.apache.hadoop.hdds.utils.db.managed.ManagedReadOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedRocksIterator;
import org.apache.hadoop.hdds.utils.db.managed.ManagedRocksObjectUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.rocksdb.RocksIterator;

/**
 * Tests prefix bounds used by RocksDB table iterators.
 */
public class TestRDBStoreAbstractIterator {

  @BeforeEach
  public void setup() {
    ManagedRocksObjectUtils.loadRocksDBLibrary();
  }

  @Test
  public void testReadOptionsForNullAndEmptyPrefix() {
    try (ManagedReadOptions nullPrefix =
             RDBStoreAbstractIterator.newReadOptions(null, false);
         ManagedReadOptions emptyPrefix =
             RDBStoreAbstractIterator.newReadOptions(new byte[0], false)) {
      assertNull(nullPrefix.getLowerBound());
      assertNull(nullPrefix.getUpperBound());
      assertNull(emptyPrefix.getLowerBound());
      assertNull(emptyPrefix.getUpperBound());
    }
  }

  @Test
  public void testReadOptionsForNormalPrefix() {
    final byte[] prefix = new byte[] {'a', 'b', 'c'};
    try (ManagedReadOptions readOptions =
             RDBStoreAbstractIterator.newReadOptions(prefix, false)) {
      assertArrayEquals(prefix, readOptions.getLowerBound());
      assertArrayEquals(new byte[] {'a', 'b', 'd'},
          readOptions.getUpperBound());
    }
  }

  @Test
  public void testReadOptionsForAllFFPrefix() {
    final byte[] prefix = new byte[] {(byte) 0xFF, (byte) 0xFF};
    try (ManagedReadOptions readOptions =
             RDBStoreAbstractIterator.newReadOptions(prefix, false)) {
      assertArrayEquals(prefix, readOptions.getLowerBound());
      assertNull(readOptions.getUpperBound());
    }
  }

  @Test
  public void testIteratorClosesOwnedReadOptions() {
    final RocksIterator rocksIterator = mock(RocksIterator.class);
    final CountingReadOptions readOptions = new CountingReadOptions();
    final RDBStoreByteArrayIterator iterator = new RDBStoreByteArrayIterator(
        new ManagedRocksIterator(rocksIterator), null, null, KEY_AND_VALUE,
        readOptions);

    iterator.close();

    verify(rocksIterator, times(1)).close();
    assertEquals(1, readOptions.getCloseCount());

    iterator.close();
    assertEquals(1, readOptions.getCloseCount());
  }

  @Test
  public void testBoundSlicesClosedOnSuccessPath() {
    final RocksIterator rocksIterator = mock(RocksIterator.class);
    final ManagedReadOptions readOptions =
        RDBStoreAbstractIterator.newReadOptions(new byte[] {'a'}, false);
    assertTrue(readOptions.isLowerBoundSliceOwningHandle());
    assertTrue(readOptions.isUpperBoundSliceOwningHandle());

    try (RDBStoreByteArrayIterator iterator = new RDBStoreByteArrayIterator(
        new ManagedRocksIterator(rocksIterator), null, new byte[] {'a'},
        KEY_AND_VALUE, readOptions)) {
      when(rocksIterator.isValid()).thenReturn(false);
      assertFalse(iterator.hasNext());
    }

    assertFalse(readOptions.isLowerBoundSliceOwningHandle());
    assertFalse(readOptions.isUpperBoundSliceOwningHandle());
    assertFalse(readOptions.isOwningHandle());
  }

  @Test
  public void testBoundSlicesClosedOnExceptionPath() {
    final RocksIterator rocksIterator = mock(RocksIterator.class);
    final ManagedReadOptions readOptions =
        RDBStoreAbstractIterator.newReadOptions(new byte[] {'a'}, false);
    final IllegalStateException failure = new IllegalStateException("boom");
    when(rocksIterator.isValid()).thenThrow(failure);

    final IllegalStateException thrown = assertThrows(
        IllegalStateException.class, () -> {
          try (RDBStoreByteArrayIterator iterator =
                   new RDBStoreByteArrayIterator(
                       new ManagedRocksIterator(rocksIterator), null,
                       new byte[] {'a'}, KEY_AND_VALUE, readOptions)) {
            iterator.hasNext();
          }
        });
    assertSame(failure, thrown);
    verify(rocksIterator, times(1)).close();
    assertFalse(readOptions.isLowerBoundSliceOwningHandle());
    assertFalse(readOptions.isUpperBoundSliceOwningHandle());
  }

  @Test
  public void testReadOptionsClosedWhenRocksIteratorCloseFails() {
    final RocksIterator rocksIterator = mock(RocksIterator.class);
    doThrow(new IllegalStateException("close")).when(rocksIterator).close();
    final ManagedReadOptions readOptions =
        RDBStoreAbstractIterator.newReadOptions(new byte[] {'a'}, false);
    final RDBStoreByteArrayIterator iterator = new RDBStoreByteArrayIterator(
        new ManagedRocksIterator(rocksIterator), null, new byte[] {'a'},
        KEY_AND_VALUE, readOptions);

    assertThrows(IllegalStateException.class, iterator::close);
    assertFalse(readOptions.isLowerBoundSliceOwningHandle());
    assertFalse(readOptions.isUpperBoundSliceOwningHandle());
  }

  @Test
  public void testSeekBelowPrefixClampsToPrefix() {
    final RocksIterator rocksIterator = mock(RocksIterator.class);
    final byte[] prefix = new byte[] {'b', '0'};
    final ManagedReadOptions readOptions = RDBStoreAbstractIterator.newReadOptions(prefix, false);
    try (RDBStoreByteArrayIterator iterator = new RDBStoreByteArrayIterator(
        new ManagedRocksIterator(rocksIterator), null, prefix, KEY_AND_VALUE, readOptions)) {
      iterator.seek(new byte[] {'a', '9'});
      verify(rocksIterator, times(1)).seek(prefix);
    }

    final RocksIterator codecRocksIterator = mock(RocksIterator.class);
    final ManagedReadOptions codecReadOptions = RDBStoreAbstractIterator.newReadOptions(prefix, false);
    try (RDBStoreCodecBufferIterator codecIterator = new RDBStoreCodecBufferIterator(
        new ManagedRocksIterator(codecRocksIterator), null, CodecBuffer.wrap(prefix),
        KEY_AND_VALUE, codecReadOptions);
         CodecBuffer below = CodecBuffer.wrap(new byte[] {'a', '9'})) {
      codecIterator.seek(below);
      verify(codecRocksIterator, times(1)).seek(ByteBuffer.wrap(prefix));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testTableValueOnlyPrefixBounds(boolean useCodecBuffer) throws Exception {
    final RocksDatabase db = mock(RocksDatabase.class);
    final RocksDatabase.ColumnFamily family = mock(RocksDatabase.ColumnFamily.class);
    final RDBTable table = new RDBTable(db, family, null);
    final RocksIterator rocksIterator = mock(RocksIterator.class);
    final byte[] prefix = {'p'};
    when(rocksIterator.isValid()).thenReturn(true);
    when(db.newIterator(eq(family), any(ManagedReadOptions.class))).thenAnswer(invocation -> {
      ManagedReadOptions options = invocation.getArgument(1);
      assertArrayEquals(prefix, options.getLowerBound());
      assertArrayEquals(new byte[] {'q'}, options.getUpperBound());
      return new ManagedRocksIterator(rocksIterator);
    });

    try (Table.KeyValueIterator<?, ?> iterator = useCodecBuffer
        ? table.iterator(CodecBuffer.wrap(prefix), VALUE_ONLY) : table.iterator(prefix, VALUE_ONLY)) {
      assertTrue(iterator.hasNext());
      assertNull(iterator.next().getKey());
    }
    verify(rocksIterator, never()).key();
    verify(rocksIterator, never()).key(any(ByteBuffer.class));
  }

  @Test
  public void testValueOnlyWithNativeUpperBoundSkipsKeyRead() {
    final RocksIterator rocksIterator = mock(RocksIterator.class);
    final byte[] prefix = new byte[] {'p'};
    final byte[] val = new byte[] {'v'};
    when(rocksIterator.isValid()).thenReturn(true, true, true, false);
    when(rocksIterator.value()).thenReturn(val);
    final ManagedReadOptions readOptions = RDBStoreAbstractIterator.newReadOptions(prefix, false);

    try (RDBStoreByteArrayIterator iterator = new RDBStoreByteArrayIterator(
        new ManagedRocksIterator(rocksIterator), null, prefix, VALUE_ONLY, readOptions)) {
      assertTrue(iterator.hasNext());
      final Table.KeyValue<byte[], byte[]> kv = iterator.next();
      assertNull(kv.getKey());
      assertArrayEquals(val, kv.getValue());
      assertFalse(iterator.hasNext());
    }
    verify(rocksIterator, never()).key();
  }

  private static final class CountingReadOptions extends ManagedReadOptions {
    private int closeCount;

    @Override
    public void close() {
      closeCount++;
      super.close();
    }

    int getCloseCount() {
      return closeCount;
    }
  }
}
