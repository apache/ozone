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

package org.apache.hadoop.hdds.scm.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.BlockData;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChecksumData;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChecksumType;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfo;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.GetBlockResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Type;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.XceiverClientShortCircuit;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.ozone.util.CacheMetrics;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link ShortCircuitStreamCache}.
 */
class TestShortCircuitStreamCache {

  private static final long EXPIRY_MS = TimeUnit.MINUTES.toMillis(5);
  private static final int CHUNK_LEN = 512;
  private static final int BLOCK_LEN = 2 * CHUNK_LEN;

  @TempDir
  private Path dir;

  private static ScheduledExecutorService cleanupExecutor;
  private static ExecutorService closeExecutor;

  @BeforeAll
  static void init() {
    closeExecutor = new ThreadPoolExecutor(0, 1, 60, TimeUnit.SECONDS, new LinkedBlockingQueue<>(),
        new ThreadFactoryBuilder().setDaemon(true).build());
    cleanupExecutor = Executors.newSingleThreadScheduledExecutor(
        new ThreadFactoryBuilder().setDaemon(true).build());
  }

  @AfterAll
  static void cleanup() {
    closeExecutor.shutdownNow();
    cleanupExecutor.shutdownNow();
  }

  @Test
  void testPut() throws Exception {
    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, 1, closeExecutor, cleanupExecutor)) {
      ShortCircuitStreamCache.Replica replica = cache.put(blockID(1, 5), blockData(1, 5, 100), newStream());
      cache.release(replica);
      Thread.sleep(10);

      assertNull(cache.acquire(blockID(1, 5), 100));
      GenericTestUtils.waitFor(replica::isClosed, 10, 1000);
    }
  }

  @Test
  void testAcquire() throws Exception {
    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, EXPIRY_MS, closeExecutor, cleanupExecutor)) {
      ShortCircuitStreamCache.Replica replica = cache.put(blockID(1, 5), blockData(1, 5, 100), newStream());
      cache.release(replica);

      ShortCircuitStreamCache.Replica hit = cache.acquire(blockID(1, 5), 100);
      assertSame(replica, hit);
      cache.release(hit);
      assertSame(replica, cache.acquire(blockID(1, 4), 50));
      cache.release(replica);
      assertFalse(replica.isClosed());

      // Acquire failure will evict the old replica. BCSID is not match.
      assertNull(cache.acquire(blockID(1, 6), 100));
      final ShortCircuitStreamCache.Replica staleBcsId = replica;
      GenericTestUtils.waitFor(staleBcsId::isClosed, 10, 1000);

      replica = cache.put(blockID(1, 5), blockData(1, 5, 100), newStream());
      cache.release(replica);
      // Acquire failure will evict the old replica. Size is not match.
      assertNull(cache.acquire(blockID(1, 5), 101));
      final ShortCircuitStreamCache.Replica staleSize = replica;
      GenericTestUtils.waitFor(staleSize::isClosed, 10, 1000);
    }
  }

  @Test
  void testReplace() throws Exception {
    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, EXPIRY_MS, closeExecutor, cleanupExecutor)) {
      ShortCircuitStreamCache.Replica old = cache.put(blockID(1, 5), blockData(1, 5, 100), newStream());
      cache.release(old);
      ShortCircuitStreamCache.Replica replacement = cache.put(blockID(1, 6), blockData(1, 6, 200), newStream());

      GenericTestUtils.waitFor(() -> old.isClosed(), 100, 2000);
      assertFalse(replacement.isClosed());
      cache.release(replacement);
      assertSame(replacement, cache.acquire(blockID(1, 6), 200));
    }
  }

  @Test
  void testOverlyRelease() throws Exception {
    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, EXPIRY_MS, closeExecutor, cleanupExecutor)) {
      ShortCircuitStreamCache.Replica replica = cache.put(blockID(1, 5), blockData(1, 5, 100), newStream());
      cache.release(replica);
      assertThrows(IllegalStateException.class, () -> cache.release(replica));
    }
  }

  @Test
  void testInvalidate() throws Exception {
    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, EXPIRY_MS, closeExecutor, cleanupExecutor)) {
      ShortCircuitStreamCache.Replica replica = cache.put(blockID(1, 5), blockData(1, 5, 100), newStream());
      cache.invalidate(replica);
      assertNull(cache.acquire(blockID(1, 5), 100));
      assertFalse(replica.isClosed());

      cache.release(replica);
      GenericTestUtils.waitFor(() -> replica.isClosed(), 10, 1000);
    }
  }

  @Test
  void testRepeatedInvalidate() throws Exception {
    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, EXPIRY_MS, closeExecutor, cleanupExecutor)) {
      ShortCircuitStreamCache.Replica replica = cache.put(blockID(1, 5), blockData(1, 5, 100), newStream());
      cache.invalidate(replica);
      cache.invalidate(replica);
      assertFalse(replica.isClosed());

      cache.release(replica);
      GenericTestUtils.waitFor(() -> replica.isClosed(), 10, 1000);
      assertThrows(IllegalStateException.class, () -> cache.release(replica));
    }
  }

  @Test
  void testCacheSize() throws Exception {
    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(1, EXPIRY_MS, closeExecutor, cleanupExecutor)) {
      ShortCircuitStreamCache.Replica first = cache.put(blockID(1, 5), blockData(1, 5, 100), newStream());
      ShortCircuitStreamCache.Replica second = cache.put(blockID(2, 5), blockData(2, 5, 100), newStream());
      cache.release(first);
      GenericTestUtils.waitFor(() -> first.isClosed(), 10, 1000);
      cache.release(second);
      assertFalse(second.isClosed());
    }
  }

  @Test
  void testCacheMetrics() {
    ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, EXPIRY_MS, closeExecutor, cleanupExecutor);
    String sourceName = CacheMetrics.SOURCE_NAME + "-ShortCircuitStreamCache@" + Integer.toHexString(cache.hashCode());
    assertNotNull(DefaultMetricsSystem.instance().getSource(sourceName));
    cache.close();
    assertNull(DefaultMetricsSystem.instance().getSource(sourceName));
  }

  @Test
  void testCachedReplicaRemainsOpenWhileBlockInputStreamRetries() throws Exception {
    final int len = 100;
    final ChunkInputStream chunkStream = mock(ChunkInputStream.class);
    when(chunkStream.read(any(), anyInt(), anyInt()))
        .thenThrow(new IOException("first failure"))
        .thenThrow(new IOException("second failure"))
        .thenReturn(len);
    when(chunkStream.getRemaining()).thenReturn((long) len);

    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, EXPIRY_MS, closeExecutor, cleanupExecutor)) {
      BlockData blockData = blockData(1, 5, len).toBuilder()
          .addChunks(ChunkInfo.newBuilder().setChunkName("chunk").setOffset(0).setLen(len)
              .setChecksumData(ChecksumData.newBuilder().setType(ChecksumType.NONE).setBytesPerChecksum(len)))
          .build();
      ShortCircuitStreamCache.Replica replica = cache.put(blockID(1, 5), blockData, newStream());
      cache.release(replica);

      XceiverClientFactory clientFactory = mock(XceiverClientFactory.class);
      when(clientFactory.getShortCircuitStreamCache()).thenReturn(cache);
      BlockInputStream stream = new BlockInputStream(
          new BlockLocationInfo(new BlockLocationInfo.Builder().setBlockID(blockID(1, 5)).setLength(len)),
          MockPipeline.createSingleNodePipeline(), null, clientFactory, null,
          new OzoneConfiguration().getObject(OzoneClientConfig.class)) {
        @Override
        protected ChunkInputStream createChunkInputStream(ChunkInfo chunkInfo) {
          return chunkStream;
        }
      };

      assertEquals(len, stream.read(new byte[len], 0, len));
      assertFalse(replica.isClosed());
      assertNull(cache.acquire(blockID(1, 5), len));

      stream.close();
      GenericTestUtils.waitFor(replica::isClosed, 10, 1000);
    }
  }

  @Test
  void testPositionedRetryAfterPartialChunkListIsReplaced() throws Exception {
    byte[] data = new byte[BLOCK_LEN];
    data[CHUNK_LEN + 1] = 42;
    BlockData full = blockDataWithChunks();
    BlockData tail = full.toBuilder().removeChunks(0).build();
    Pipeline pipeline = MockPipeline.createSingleNodePipeline();
    XceiverClientSpi client = mock(XceiverClientSpi.class);
    when(client.getDatanodesInOrder(any(), eq(Type.GetBlock))).thenReturn(pipeline.getNodes());
    when(client.sendCommand(any(), any(), any())).thenReturn(ContainerCommandResponseProto.newBuilder()
        .setCmdType(Type.GetBlock).setResult(Result.SUCCESS)
        .setGetBlock(GetBlockResponseProto.newBuilder().setBlockData(tail)).build());
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    OzoneClientConfig config = new OzoneConfiguration().getObject(OzoneClientConfig.class);
    config.setChecksumVerify(false);
    config.setReadRetryInterval(0);

    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, EXPIRY_MS, closeExecutor, cleanupExecutor);
         BlockInputStream stream = newBlockInputStream(factory, pipeline, config, BLOCK_LEN)) {
      when(factory.getShortCircuitStreamCache()).thenReturn(cache);
      when(factory.acquireClientForReadData(any())).thenReturn(client).thenAnswer(invocation -> {
        // Another reader loads the full list from the cache while the tail read is in flight.
        cache.release(cache.put(stream.getBlockID(), full, newStream(data)));
        stream.initialize();
        throw new ClosedChannelException();
      });

      byte[] buffer = new byte[1];
      stream.readFully(CHUNK_LEN + 1, buffer);
      assertEquals(data[CHUNK_LEN + 1], buffer[0]);
      ShortCircuitStreamCache.Replica replica = cache.acquire(stream.getBlockID(), BLOCK_LEN);
      assertNotNull(replica, "The failed range read must not invalidate the replacement replica");
      cache.release(replica);
    }
  }

  @Test
  void testInterruptedReaderDoesNotFailOtherSequentialReader() throws Exception {
    assertOtherReaderRecoversFromInterruptedReader((stream, buffer) -> { },
        (stream, buffer) -> assertEquals(BLOCK_LEN, stream.read(buffer, 0, BLOCK_LEN)));
  }

  @Test
  void testInterruptedReaderDoesNotResetOtherSequentialReaderPosition() throws Exception {
    final int firstLen = CHUNK_LEN + CHUNK_LEN / 2;
    assertOtherReaderRecoversFromInterruptedReader(
        (stream, buffer) -> assertEquals(firstLen, stream.read(buffer, 0, firstLen)),
        (stream, buffer) -> assertEquals(BLOCK_LEN - firstLen, stream.read(buffer, firstLen, BLOCK_LEN - firstLen)));
  }

  @Test
  void testInterruptedReaderDoesNotFailOtherPositionedReader() throws Exception {
    assertOtherReaderRecoversFromInterruptedReader((stream, buffer) -> { },
        (stream, buffer) -> assertEquals(BLOCK_LEN, stream.read(0, ByteBuffer.wrap(buffer))));
  }

  @Test
  void testInterruptedReaderDoesNotFailOtherPositionedReaderFromNonZeroOffset() throws Exception {
    final int firstLen = CHUNK_LEN + CHUNK_LEN / 2;
    assertOtherReaderRecoversFromInterruptedReader(
        (stream, buffer) -> assertEquals(firstLen, stream.read(0, ByteBuffer.wrap(buffer, 0, firstLen))),
        (stream, buffer) -> assertEquals(BLOCK_LEN - firstLen,
            stream.read(firstLen, ByteBuffer.wrap(buffer, firstLen, BLOCK_LEN - firstLen))));
  }

  @Test
  void testInterruptedReaderDoesNotFailOtherPositionedReader2() throws Exception {
    final int firstLen = CHUNK_LEN + CHUNK_LEN / 2;
    assertOtherReaderRecoversFromInterruptedReader(
        (stream, buffer) -> assertEquals(firstLen, stream.read(buffer, 0, firstLen)),
        (stream, buffer) -> assertEquals(BLOCK_LEN - firstLen, stream.read(buffer, firstLen, BLOCK_LEN - firstLen)));
  }

  /** Reads into the buffer from the given stream. */
  @FunctionalInterface
  private interface BlockRead {
    void read(BlockInputStream stream, byte[] buffer) throws IOException;
  }

  /**
   * Two streams share a cached replica. Interrupting one of them while reading closes the shared channel; the other
   * stream must still read the whole block, through {@code beforeInterrupt} and then {@code afterInterrupt}.
   */
  private void assertOtherReaderRecoversFromInterruptedReader(BlockRead beforeInterrupt, BlockRead afterInterrupt)
      throws Exception {
    final int len = BLOCK_LEN;
    final byte[] data = new byte[len];
    ThreadLocalRandom.current().nextBytes(data);

    try (ShortCircuitStreamCache cache = new ShortCircuitStreamCache(10, EXPIRY_MS, closeExecutor, cleanupExecutor)) {
      BlockData blockData = blockDataWithChunks();
      ShortCircuitStreamCache.Replica replica = cache.put(blockID(1, 5), blockData, newStream(data));
      cache.release(replica);

      // After the cached replica is invalidated, GetBlock is sent again and returns a new file descriptor.
      Pipeline pipeline = MockPipeline.createSingleNodePipeline();
      XceiverClientShortCircuit shortCircuitClient = mock(XceiverClientShortCircuit.class);
      when(shortCircuitClient.getDn()).thenReturn(pipeline.getFirstNode());
      when(shortCircuitClient.getClientId()).thenReturn(ByteString.copyFromUtf8("client"));
      when(shortCircuitClient.sendCommand(any(), any())).thenReturn(ContainerCommandResponseProto.newBuilder()
          .setCmdType(Type.GetBlock)
          .setResult(Result.SUCCESS)
          .setGetBlock(GetBlockResponseProto.newBuilder().setBlockData(blockData))
          .build());
      when(shortCircuitClient.getFileInputStream(anyLong(), anyLong())).thenAnswer(invocation -> newStream(data));

      XceiverClientFactory clientFactory = mock(XceiverClientFactory.class);
      when(clientFactory.getShortCircuitStreamCache()).thenReturn(cache);
      when(clientFactory.isShortCircuitReady()).thenReturn(true);
      when(clientFactory.acquireClientForReadData(any(), eq(true))).thenReturn(shortCircuitClient);
      OzoneClientConfig config = new OzoneConfiguration().getObject(OzoneClientConfig.class);
      config.setChecksumVerify(false);
      config.setReadRetryInterval(0);

      try (BlockInputStream interrupted = newBlockInputStream(clientFactory, pipeline, config, len);
           BlockInputStream other = newBlockInputStream(clientFactory, pipeline, config, len)) {
        interrupted.initialize();
        other.initialize();
        assertSame(replica.getStream(), interrupted.getBlockFileInputStream());
        assertSame(replica.getStream(), other.getBlockFileInputStream());

        byte[] buffer = new byte[len];
        beforeInterrupt.read(other, buffer);

        // FileChannel closes itself when a read starts on an interrupted thread.
        AtomicReference<Throwable> interruptedFailure = new AtomicReference<>();
        Thread reader = new Thread(() -> {
          Thread.currentThread().interrupt();
          try {
            interrupted.read(new byte[len], 0, len);
          } catch (Throwable t) {
            interruptedFailure.set(t);
          }
        });
        reader.start();
        reader.join();
        assertNotNull(interruptedFailure.get());

        afterInterrupt.read(other, buffer);
        assertArrayEquals(data, buffer);
        verify(shortCircuitClient).getFileInputStream(anyLong(), anyLong());
        assertNotSame(replica.getStream(), other.getBlockFileInputStream());
      }
    }
  }

  private static BlockData blockDataWithChunks() {
    BlockData.Builder builder = blockData(1, 5, BLOCK_LEN).toBuilder();
    for (int offset = 0; offset < BLOCK_LEN; offset += CHUNK_LEN) {
      builder.addChunks(ChunkInfo.newBuilder().setChunkName("chunk_" + offset).setOffset(offset).setLen(CHUNK_LEN)
          .setChecksumData(ChecksumData.newBuilder().setType(ChecksumType.NONE).setBytesPerChecksum(CHUNK_LEN)));
    }
    return builder.build();
  }

  private static BlockInputStream newBlockInputStream(XceiverClientFactory clientFactory, Pipeline pipeline,
      OzoneClientConfig config, long length) throws IOException {
    return new BlockInputStream(
        new BlockLocationInfo(new BlockLocationInfo.Builder().setBlockID(blockID(1, 5)).setLength(length)),
        pipeline, null, clientFactory, null, config);
  }

  private static BlockID blockID(long localID, long bcsId) {
    BlockID blockID = new BlockID(1, localID);
    blockID.setBlockCommitSequenceId(bcsId);
    return blockID;
  }

  private static BlockData blockData(long localID, long bcsId, long size) {
    return BlockData.newBuilder()
        .setBlockID(blockID(localID, bcsId).getDatanodeBlockIDProtobuf())
        .setSize(size)
        .build();
  }

  private FileInputStream newStream() throws IOException {
    return newStream(new byte[0]);
  }

  @SuppressWarnings("PMD.AvoidFileStream")
  private FileInputStream newStream(byte[] data) throws IOException {
    File file = Files.write(Files.createTempFile(dir, "block", ".data"), data).toFile();
    return new FileInputStream(file);
  }
}
