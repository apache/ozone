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

package org.apache.hadoop.ozone.container.keyvalue.helpers;

import static org.apache.hadoop.ozone.OzoneConsts.INCREMENTAL_CHUNK_LIST;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChecksumType;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfo;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Test {@link BlockChunks}. */
class TestBlockChunks {
  private static final int BYTES_PER_CHECKSUM = 16;

  @ParameterizedTest
  @ValueSource(strings = {"64", "64,64,64,64", "64,64,20", "50,50,7", "1,1,1", "64,20,64", "64,64,80", "16,64,8,100"})
  void testParseChunksInRange(String layout) throws Exception {
    final BlockData block = newBlock(layout);
    block.addMetadata("TYPE", "KEY");
    final byte[] serialized = serialize(block);
    final long size = block.getSize();
    for (long offset = 0; offset <= size + 1; offset++) {
      for (long length : new long[] {1, 2, 15, 16, 17, 63, 64, 65, size, 2 * size, Long.MAX_VALUE - offset}) {
        final BlockChunks chunks = BlockChunks.parse(serialized, offset, length);
        assertNotNull(chunks, () -> "layout " + layout);
        assertEquals(size, chunks.getBlockSize());
        assertEquals(block.getBlockCommitSequenceId(), chunks.getBlockCommitSequenceId());
        assertEquals(overlapping(block, offset, length), chunks.getChunks(),
            "offset " + offset + ", length " + length + ", layout " + layout);
      }
    }
  }

  @Test
  void testParseAllChunksForInvalidRange() throws Exception {
    final BlockData block = newBlock("64,64,20");
    final byte[] serialized = serialize(block);
    assertEquals(block.getChunks(), BlockChunks.parse(serialized, 70, 0).getChunks());
    assertEquals(block.getChunks(), BlockChunks.parse(serialized, 70, -1).getChunks());
    assertEquals(block.getChunks(), BlockChunks.parse(serialized, -1, 10).getChunks());
    assertEquals(block.getChunks(), BlockChunks.parse(serialized, 70, Long.MAX_VALUE).getChunks());
  }

  @Test
  void testParseEmptyBlock() throws Exception {
    final BlockChunks chunks = BlockChunks.parse(serialize(newBlock("")), 0, 10);
    assertNotNull(chunks);
    assertEquals(0, chunks.getBlockSize());
    assertEquals(0, chunks.getChunks().size());
  }

  @Test
  void testParseSkipsOtherFields() throws Exception {
    final BlockData block = newBlock("64,64,20");
    final ChunkInfo chunk = block.getChunks().get(1).toBuilder()
        .addMetadata(ContainerProtos.KeyValue.newBuilder().setKey("k").setValue("v"))
        .setStripeChecksum(ByteString.copyFromUtf8("stripe"))
        .build();
    block.setChunks(Arrays.asList(block.getChunks().get(0), chunk, block.getChunks().get(2)));
    final ContainerProtos.BlockData proto = block.getProtoBufMessage().toBuilder().setFlags(1).build();
    final byte[] serialized = proto.toByteArray();

    assertEquals(Arrays.asList(block.getChunks().get(0)), BlockChunks.parse(serialized, 0, 10).getChunks());
    assertEquals(Arrays.asList(chunk), BlockChunks.parse(serialized, 64, 10).getChunks());
    assertEquals(Arrays.asList(block.getChunks().get(2)), BlockChunks.parse(serialized, 130, 10).getChunks());
  }

  @Test
  void testParseChunksWithDifferentChecksums() throws Exception {
    final BlockData block = newBlock("64");
    block.addChunk(newChunk(1, 64, 64, ChecksumType.CRC32, 2 * BYTES_PER_CHECKSUM));
    block.addChunk(newChunk(2, 128, 64, ChecksumType.NONE, BYTES_PER_CHECKSUM));
    final byte[] serialized = serialize(block);
    assertEquals(block.getChunks().subList(1, 2), BlockChunks.parse(serialized, 64, 10).getChunks());
    assertEquals(block.getChunks().subList(1, 3), BlockChunks.parse(serialized, 100, 100).getChunks());
  }

  @Test
  void testParseReturnsNullToParseWholeBlock() throws Exception {
    final BlockData incremental = newBlock("64,64,20");
    incremental.addMetadata(INCREMENTAL_CHUNK_LIST, "");
    assertNull(BlockChunks.parse(serialize(incremental), 0, 10));

    // An empty chunk, or chunks that are not contiguous
    assertNull(BlockChunks.parse(serialize(newBlock("64,0,64")), 0, 10));
    final BlockData gap = newBlock("64");
    gap.addChunk(newChunk(1, 70, 64, ChecksumType.CRC32, BYTES_PER_CHECKSUM));
    assertNull(BlockChunks.parse(serialize(gap), 0, 10));

    // Size mismatch, no block ID and bytes that cannot be parsed, which the full parse rejects
    final ContainerProtos.BlockData proto = newBlock("64,64,20").getProtoBufMessage();
    assertNull(BlockChunks.parse(proto.toBuilder().setSize(100).build().toByteArray(), 0, 10));
    assertNull(BlockChunks.parse(proto.toBuilder().clearBlockID().buildPartial().toByteArray(), 0, 10));
    assertNull(BlockChunks.parse(new byte[] {1, 2, 3}, 0, 10));

    // The size field is optional
    assertEquals(148, BlockChunks.parse(proto.toBuilder().clearSize().build().toByteArray(), 0, 10).getBlockSize());
  }

  private static List<ChunkInfo> overlapping(BlockData block, long offset, long length) {
    return block.getChunks().stream()
        .filter(c -> c.getOffset() < offset + length && offset < c.getOffset() + c.getLen())
        .collect(Collectors.toList());
  }

  /** @return a block with the given comma separated chunk lengths. */
  private static BlockData newBlock(String chunkLengths) {
    final BlockData block = new BlockData(new BlockID(1, 2));
    block.setBlockCommitSequenceId(3);
    long offset = 0;
    int index = 0;
    for (String length : chunkLengths.isEmpty() ? new String[0] : chunkLengths.split(",")) {
      block.addChunk(newChunk(index++, offset, Long.parseLong(length), ChecksumType.CRC32, BYTES_PER_CHECKSUM));
      offset += Long.parseLong(length);
    }
    return block;
  }

  private static ChunkInfo newChunk(int index, long offset, long length, ChecksumType type, int bytesPerChecksum) {
    final ContainerProtos.ChecksumData.Builder checksums = ContainerProtos.ChecksumData.newBuilder()
        .setType(type)
        .setBytesPerChecksum(bytesPerChecksum);
    for (int i = 0; i * (long) bytesPerChecksum < length; i++) {
      checksums.addChecksums(ByteString.copyFrom(new byte[] {(byte) index, (byte) i, 0, 0}));
    }
    return ChunkInfo.newBuilder()
        .setChunkName("chunk_" + index)
        .setOffset(offset)
        .setLen(length)
        .setChecksumData(checksums)
        .build();
  }

  private static byte[] serialize(BlockData block) throws Exception {
    return BlockData.getCodec().toPersistedFormat(block);
  }
}
