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

import static org.apache.hadoop.hdds.scm.storage.PositionedReadTestHelper.SOURCE_SIZE;
import static org.apache.hadoop.hdds.scm.storage.TestChunkInputStream.generateRandomData;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.primitives.Bytes;
import java.io.EOFException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.ContainerBlockID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChecksumType;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfo;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.ozone.common.Checksum;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.invocation.InvocationOnMock;

/**
 * Tests for {@link MultipartInputStream}'s functionality.
 */
public class TestMultipartInputStream {

  private static final int PART_SIZE = SOURCE_SIZE / 2;

  @Test
  public void testPositionedReadPartialAtEof() throws Exception {
    int fileLen = 1024;
    byte[] partData = generateRandomData(fileLen);
    OzoneConfiguration conf = new OzoneConfiguration();
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(false);
    Pipeline pipeline = MockPipeline.createSingleNodePipeline();
    Function<BlockID, BlockLocationInfo> refreshFunction = mock(Function.class);
    Checksum checksum = new Checksum(ChecksumType.NONE, 1024);

    BlockInputStream part = createBlockStream(new BlockID(new ContainerBlockID(1, 1)),
        partData, pipeline, refreshFunction, clientConfig, checksum);
    try (MultipartInputStream multipartStream =
        new MultipartInputStream("test-key", Collections.singletonList(part))) {
      multipartStream.initialize();
      int position = 12;
      int expectedBytes = fileLen - position;
      ByteBuffer buffer = ByteBuffer.allocate(expectedBytes * 2);
      assertEquals(expectedBytes, multipartStream.read(position, buffer));
      buffer.clear();
      assertThrows(EOFException.class, () -> multipartStream.readFully(position, buffer));
      assertEquals(expectedBytes, buffer.position());
      ByteBuffer empty = ByteBuffer.allocate(0);
      for (long offset : new long[] {0, fileLen, fileLen + 1}) {
        assertEquals(0, multipartStream.readPositioned(offset, empty));
        assertEquals(0, multipartStream.read(offset, empty));
      }
    }
  }

  @Test
  public void testStreamBlockPositionedReadPartialAtEof() throws Exception {
    int fileLen = 1024;
    byte[] partData = generateRandomData(fileLen);
    StreamBlockInputStream part = stubStreamBlockPart(partData);
    try (MultipartInputStream multipartStream =
        new MultipartInputStream("test-key", Collections.singletonList(part))) {
      multipartStream.initialize();
      int position = 12;
      int expectedBytes = fileLen - position;
      ByteBuffer buffer = ByteBuffer.allocate(expectedBytes * 2);
      assertEquals(expectedBytes, multipartStream.read(position, buffer));
      buffer.clear();
      assertThrows(EOFException.class, () -> multipartStream.readFully(position, buffer));
      assertEquals(expectedBytes, buffer.position());
      verify(part, never()).seek(anyLong());
    }
  }

  @Test
  public void testPositionedReadBeyondStaleLengthOfUnderConstructionBlock() throws Exception {
    byte[] partData = generateRandomData(1024);
    int staleLength = 512;
    StreamBlockInputStream part = stubStreamBlockPart(partData);
    AtomicLong partLength = new AtomicLong(staleLength);
    when(part.getLength()).thenAnswer(invocation -> partLength.get());
    doAnswer(invocation -> {
      partLength.set(partData.length);
      return null;
    }).when(part).updateBlockLength();
    try (MultipartInputStream multipartStream = new MultipartInputStream("test-key", Collections.singletonList(part))) {
      ByteBuffer buffer = ByteBuffer.allocate(partData.length - staleLength);
      multipartStream.readFully(staleLength, buffer);
      assertArrayEquals(Arrays.copyOfRange(partData, staleLength, partData.length), buffer.array());
      assertEquals(partData.length, multipartStream.getLength());
      verify(part, never()).seek(anyLong());
    }
  }

  @Test
  public void testSeekBeyondStaleLengthOfUnderConstructionBlock() throws Exception {
    int staleLength = 512;
    int actualLength = 1024;
    BlockInputStream part = mock(BlockInputStream.class);
    AtomicLong partLength = new AtomicLong(staleLength);
    when(part.getLength()).thenAnswer(invocation -> partLength.get());
    doAnswer(invocation -> {
      partLength.set(actualLength);
      return null;
    }).when(part).updateBlockLength();
    try (MultipartInputStream multipartStream = new MultipartInputStream("test-key", Collections.singletonList(part))) {
      multipartStream.seek(staleLength + 1);
      assertEquals(actualLength, multipartStream.getLength());
      verify(part).seek(staleLength + 1);
    }
  }

  @Test
  public void testSeekGetsBlockDataOnlyForTheBlockItReads() throws Exception {
    byte[] part0Data = generateRandomData(PART_SIZE);
    byte[] part1Data = generateRandomData(PART_SIZE);
    OzoneConfiguration conf = new OzoneConfiguration();
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(false);
    Pipeline pipeline = MockPipeline.createSingleNodePipeline();
    Function<BlockID, BlockLocationInfo> refreshFunction = mock(Function.class);
    Checksum checksum = new Checksum(ChecksumType.NONE, 1024);

    BlockInputStream part0 = spy(createBlockStream(new BlockID(new ContainerBlockID(1, 1)),
        part0Data, pipeline, refreshFunction, clientConfig, checksum));
    BlockInputStream part1 = spy(createBlockStream(new BlockID(new ContainerBlockID(1, 2)),
        part1Data, pipeline, refreshFunction, clientConfig, checksum));
    try (MultipartInputStream multipartStream = new MultipartInputStream("test-key", Arrays.asList(part0, part1))) {
      int offsetInPart1 = 10;
      multipartStream.seek(PART_SIZE + offsetInPart1);
      byte[] buffer = new byte[16];
      assertEquals(buffer.length, multipartStream.read(buffer, 0, buffer.length));
      assertArrayEquals(Arrays.copyOfRange(part1Data, offsetInPart1, offsetInPart1 + buffer.length), buffer);
      verify(part0, never()).getBlockData();
      verify(part1).getBlockData();
    }
  }

  @Test
  public void testSequentialReadReleasesFinishedBlocks() throws Exception {
    int numParts = 3;
    byte[] keyData = generateRandomData(PART_SIZE * numParts);
    List<BlockInputStream> parts = createBlockStreams(keyData, numParts);
    try (MultipartInputStream multipartStream = new MultipartInputStream("test-key", parts)) {
      byte[] buffer = new byte[PART_SIZE];
      for (int i = 0; i < numParts; i++) {
        assertEquals(PART_SIZE, multipartStream.read(buffer, 0, PART_SIZE));
        assertArrayEquals(Arrays.copyOfRange(keyData, i * PART_SIZE, (i + 1) * PART_SIZE), buffer);
        assertEquals((i + 1) * PART_SIZE, multipartStream.getPos());
        for (int j = 0; j <= i && j < numParts - 1; j++) {
          assertNull(parts.get(j).getChunkStreams(), "part " + j + " after reading part " + i);
          assertNull(parts.get(j).getStreamBlockData(), "part " + j + " after reading part " + i);
        }
      }

      // Released blocks can be read again, both by position and after seeking back.
      int position = PART_SIZE - 10;
      ByteBuffer positioned = ByteBuffer.allocate(20);
      multipartStream.readFully(position, positioned);
      assertArrayEquals(Arrays.copyOfRange(keyData, position, position + 20), positioned.array());
      assertEquals(keyData.length, multipartStream.getPos());

      multipartStream.seek(position);
      assertEquals(position, multipartStream.getPos());
      byte[] rest = new byte[keyData.length - position];
      assertEquals(rest.length, multipartStream.read(rest, 0, rest.length));
      assertArrayEquals(Arrays.copyOfRange(keyData, position, keyData.length), rest);
    }
  }

  @Test
  public void testPositionedReadDuringSequentialRead() throws Exception {
    int numParts = 3;
    byte[] keyData = generateRandomData(PART_SIZE * numParts);
    List<BlockInputStream> parts = createBlockStreams(keyData, numParts);
    AtomicBoolean done = new AtomicBoolean();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (MultipartInputStream multipartStream = new MultipartInputStream("test-key", parts)) {
      Future<?> sequentialRead = executor.submit(() -> {
        byte[] actual = new byte[keyData.length];
        while (!done.get()) {
          multipartStream.seek(0);
          assertEquals(actual.length, multipartStream.read(actual, 0, actual.length));
          assertArrayEquals(keyData, actual);
        }
        return null;
      });
      try {
        for (int i = 0; i < 20; i++) {
          PositionedReadTestHelper.runConcurrentPositionedReads(keyData, multipartStream::readFully);
        }
      } finally {
        done.set(true);
      }
      sequentialRead.get(30, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
  }

  private static List<BlockInputStream> createBlockStreams(byte[] keyData, int numParts) throws Exception {
    OzoneClientConfig clientConfig = new OzoneConfiguration().getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(false);
    Pipeline pipeline = MockPipeline.createSingleNodePipeline();
    Function<BlockID, BlockLocationInfo> refreshFunction = mock(Function.class);
    Checksum checksum = new Checksum(ChecksumType.NONE, 1024);
    int partSize = keyData.length / numParts;
    List<BlockInputStream> parts = new ArrayList<>();
    for (int i = 0; i < numParts; i++) {
      parts.add(createBlockStream(new BlockID(new ContainerBlockID(1, i + 1)),
          Arrays.copyOfRange(keyData, i * partSize, (i + 1) * partSize), pipeline, refreshFunction, clientConfig,
          checksum));
    }
    return parts;
  }

  @Test
  public void testStreamBlockConcurrentPositionedRead() throws Exception {
    byte[] part0Data = generateRandomData(PART_SIZE);
    byte[] part1Data = generateRandomData(PART_SIZE);
    byte[] keyData = Bytes.concat(part0Data, part1Data);

    StreamBlockInputStream part0 = stubStreamBlockPart(part0Data);
    StreamBlockInputStream part1 = stubStreamBlockPart(part1Data);
    List<StreamBlockInputStream> parts = new ArrayList<>();
    parts.add(part0);
    parts.add(part1);
    try (MultipartInputStream multipartStream = new MultipartInputStream("test-key", parts)) {
      multipartStream.initialize();
      PositionedReadTestHelper.runConcurrentPositionedReads(keyData,
          multipartStream::readFully);
      verify(part0, never()).seek(anyLong());
      verify(part1, never()).seek(anyLong());
    }
  }

  @ParameterizedTest
  @CsvSource({"false, false", "true, false", "false, true"})
  public void testConcurrentPositionedRead(boolean streamPart0, boolean streamPart1) throws Exception {
    byte[] part0Data = generateRandomData(PART_SIZE);
    byte[] part1Data = generateRandomData(PART_SIZE);
    byte[] keyData = Bytes.concat(part0Data, part1Data);

    OzoneConfiguration conf = new OzoneConfiguration();
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(false);
    Pipeline pipeline = MockPipeline.createSingleNodePipeline();
    Function<BlockID, BlockLocationInfo> refreshFunction = mock(Function.class);
    Checksum checksum = new Checksum(ChecksumType.NONE, 1024);

    PartInputStream part0 = streamPart0 ? stubStreamBlockPart(part0Data)
        : createBlockStream(new BlockID(new ContainerBlockID(1, 1)),
        part0Data, pipeline, refreshFunction, clientConfig, checksum);
    PartInputStream part1 = streamPart1 ? stubStreamBlockPart(part1Data)
        : createBlockStream(new BlockID(new ContainerBlockID(1, 2)),
        part1Data, pipeline, refreshFunction, clientConfig, checksum);

    List<PartInputStream> parts = new ArrayList<>();
    parts.add(part0);
    parts.add(part1);
    try (MultipartInputStream multipartStream = new MultipartInputStream("test-key", parts)) {
      PositionedReadTestHelper.runConcurrentPositionedReads(keyData,
          multipartStream::readFully);
      ByteBuffer buffer = ByteBuffer.allocate(4);
      multipartStream.readFully(PART_SIZE - 2, buffer);
      assertArrayEquals(Arrays.copyOfRange(keyData, PART_SIZE - 2, PART_SIZE + 2), buffer.array());
      assertEquals(0, multipartStream.getPos());
    }
  }

  private static StreamBlockInputStream stubStreamBlockPart(byte[] partData) throws Exception {
    StreamBlockInputStream part = mock(StreamBlockInputStream.class);
    when(part.getLength()).thenReturn((long) partData.length);
    doAnswer(invocation -> readPositionedFrom(partData, invocation)).when(part)
        .read(anyLong(), any(ByteBuffer.class));
    return part;
  }

  private static int readPositionedFrom(byte[] data, InvocationOnMock invocation) {
    long offset = invocation.getArgument(0);
    ByteBuffer dst = invocation.getArgument(1);
    if (offset < 0 || offset >= data.length) {
      return -1;
    }
    int toCopy = Math.min(dst.remaining(), data.length - (int) offset);
    dst.put(data, (int) offset, toCopy);
    return toCopy;
  }

  private static BlockInputStream createBlockStream(BlockID blockID, byte[] blockData,
      Pipeline pipeline, Function<BlockID, BlockLocationInfo> refreshFunction,
      OzoneClientConfig clientConfig, Checksum checksum) throws Exception {
    List<ChunkInfo> chunks = new ArrayList<>(1);
    Map<String, byte[]> chunkDataMap = new HashMap<>();
    String chunkName = "chunk-" + blockID.getLocalID();
    ChunkInfo chunkInfo = ChunkInfo.newBuilder()
        .setChunkName(chunkName)
        .setOffset(0)
        .setLen(blockData.length)
        .setChecksumData(checksum.computeChecksum(
            blockData, 0, blockData.length).getProtoBufMessage())
        .build();
    chunkDataMap.put(chunkName, blockData);
    chunks.add(chunkInfo);
    return new DummyBlockInputStream(blockID, blockData.length, pipeline, null,
        null, refreshFunction, chunks, chunkDataMap, clientConfig);
  }
}
