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

package org.apache.hadoop.ozone.common.utils;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.GatheringByteChannel;
import java.nio.channels.ScatteringByteChannel;
import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestBufferUtils {

  private static final int CAPACITY = 100;

  @Test
  void slicePreservesSourceAndUsesRequestedRange() {
    ByteBuffer source = ByteBuffer.allocate(16);
    source.position(2);
    source.limit(12);

    ByteBuffer slice = BufferUtils.slice(source, 4, 5);

    assertEquals(2, source.position());
    assertEquals(12, source.limit());
    assertEquals(4, slice.position());
    assertEquals(9, slice.limit());
  }

  @Test
  void sliceRejectsNegativePosition() {
    IllegalArgumentException exception = assertThrows(
        IllegalArgumentException.class,
        () -> BufferUtils.slice(ByteBuffer.allocate(8), -1, 1));

    assertEquals("position (-1) must not be negative", exception.getMessage());
  }

  @Test
  void sliceRejectsNegativeLength() {
    IllegalArgumentException exception = assertThrows(
        IllegalArgumentException.class,
        () -> BufferUtils.slice(ByteBuffer.allocate(8), 0, -1));

    assertEquals("length (-1) must not be negative", exception.getMessage());
  }

  @Test
  void sliceRejectsPositionBeyondLimit() {
    IllegalArgumentException exception = assertThrows(
        IllegalArgumentException.class,
        () -> BufferUtils.slice(ByteBuffer.allocate(8), 9, 0));

    assertEquals("position (9) exceeds source limit (8)",
        exception.getMessage());
  }

  @Test
  void sliceRejectsRangeBeyondLimitWithoutOverflow() {
    IllegalArgumentException exception = assertThrows(
        IllegalArgumentException.class,
        () -> BufferUtils.slice(ByteBuffer.allocate(8), 1,
            Integer.MAX_VALUE));

    assertEquals(
        "position (1) + length (2147483647) exceeds source limit (8)",
        exception.getMessage());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 99, 100, 1600, 1601, 25_600, 25_650})
  void readAndWriteInBatches(int length) throws IOException {
    for (int maxPerCall : new int[] {7, 250, Integer.MAX_VALUE}) {
      final byte[] data = randomBytes(length);
      final MemoryChannel channel = new MemoryChannel(data, maxPerCall);

      final ByteBuffer[] read = BufferUtils.assignByteBuffers(length, CAPACITY);
      assertEquals(length, BufferUtils.readFully(channel, read));
      Arrays.stream(read).forEach(ByteBuffer::flip);
      assertArrayEquals(data, toArray(read, length));

      final MemoryChannel out = new MemoryChannel(new byte[length], maxPerCall);
      assertEquals(length, BufferUtils.writeFully(out, read));
      assertArrayEquals(data, out.data.array());
      assertTrue(Arrays.stream(read).noneMatch(ByteBuffer::hasRemaining));
    }
  }

  @Test
  void readStopsAtEndOfChannel() throws IOException {
    final MemoryChannel channel = new MemoryChannel(randomBytes(1950), Integer.MAX_VALUE);
    assertEquals(1950, BufferUtils.readFully(channel, BufferUtils.assignByteBuffers(5000, CAPACITY)));
    assertEquals(0, BufferUtils.readFully(channel, BufferUtils.assignByteBuffers(10, CAPACITY)));
  }

  @Test
  void emptyBuffersAreSkipped() throws IOException {
    final byte[] data = randomBytes(2 * CAPACITY);
    final ByteBuffer[] buffers = new ByteBuffer[3 * BufferUtils.MAX_BUFFERS_PER_IO];
    Arrays.fill(buffers, ByteBuffer.allocate(0));
    buffers[0] = ByteBuffer.wrap(data, 0, CAPACITY);
    buffers[buffers.length - 2] = ByteBuffer.wrap(data, CAPACITY, CAPACITY);

    final MemoryChannel out = new MemoryChannel(new byte[data.length], Integer.MAX_VALUE);
    assertEquals(data.length, BufferUtils.writeFully(out, buffers));
    assertArrayEquals(data, out.data.array());
    assertEquals(0, BufferUtils.writeFully(out, new ByteBuffer[0]));
  }

  @ParameterizedTest
  @CsvSource({"8, 64", "16, 64", "128, 8", "1024, 1", "4096, 1"})
  void batchSizeDependsOnBufferSize(int capacityKB, int expected) throws IOException {
    final int length = 4 * 1024 * 1024;
    final MemoryChannel channel = new MemoryChannel(new byte[length], Integer.MAX_VALUE);
    assertEquals(length, BufferUtils.readFully(channel, BufferUtils.assignByteBuffers(length, capacityKB * 1024)));
    assertEquals(expected, channel.maxBuffers);
  }

  private static byte[] randomBytes(int length) {
    final byte[] bytes = new byte[length];
    ThreadLocalRandom.current().nextBytes(bytes);
    return bytes;
  }

  private static byte[] toArray(ByteBuffer[] buffers, int length) {
    final ByteBuffer all = ByteBuffer.allocate(length);
    Arrays.stream(buffers).map(ByteBuffer::duplicate).forEach(all::put);
    return all.array();
  }

  /** Transfers at most the given number of bytes per call, and checks the number of buffers. */
  private static final class MemoryChannel implements ScatteringByteChannel, GatheringByteChannel {
    private final ByteBuffer data;
    private final int maxPerCall;
    private int maxBuffers;

    private MemoryChannel(byte[] data, int maxPerCall) {
      this.data = ByteBuffer.wrap(data);
      this.maxPerCall = maxPerCall;
    }

    private long transfer(ByteBuffer[] buffers, int offset, int length, boolean read) {
      assertTrue(length <= BufferUtils.MAX_BUFFERS_PER_IO, () -> "length = " + length);
      maxBuffers = Math.max(maxBuffers, length);
      if (read && !data.hasRemaining()) {
        return -1;
      }
      int total = 0;
      for (int i = offset; i < offset + length; i++) {
        final ByteBuffer from = read ? data : buffers[i];
        final ByteBuffer to = read ? buffers[i] : data;
        final int n = Math.min(maxPerCall - total, Math.min(from.remaining(), to.remaining()));
        final ByteBuffer slice = from.duplicate();
        slice.limit(slice.position() + n);
        to.put(slice);
        from.position(from.position() + n);
        total += n;
      }
      return total;
    }

    @Override
    public long read(ByteBuffer[] dsts, int offset, int length) {
      return transfer(dsts, offset, length, true);
    }

    @Override
    public long read(ByteBuffer[] dsts) {
      return read(dsts, 0, dsts.length);
    }

    @Override
    public int read(ByteBuffer dst) {
      return Math.toIntExact(read(new ByteBuffer[] {dst}));
    }

    @Override
    public long write(ByteBuffer[] srcs, int offset, int length) {
      return transfer(srcs, offset, length, false);
    }

    @Override
    public long write(ByteBuffer[] srcs) {
      return write(srcs, 0, srcs.length);
    }

    @Override
    public int write(ByteBuffer src) {
      return Math.toIntExact(write(new ByteBuffer[] {src}));
    }

    @Override
    public boolean isOpen() {
      return true;
    }

    @Override
    public void close() {
    }
  }
}
