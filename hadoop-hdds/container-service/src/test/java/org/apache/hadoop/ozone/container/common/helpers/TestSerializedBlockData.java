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

package org.apache.hadoop.ozone.container.common.helpers;

import static org.apache.hadoop.ozone.OzoneConsts.INCREMENTAL_CHUNK_LIST;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChecksumType;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfo;
import org.apache.hadoop.hdds.utils.db.CodecException;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Test {@link SerializedBlockData}. */
class TestSerializedBlockData {
  private static final int BYTES_PER_CHECKSUM = 16;

  @ParameterizedTest
  @ValueSource(strings = {"64", "64,64,64,64", "64,64,20", "50,50,7", "1,1,1", "64,20,64", "64,64,80", "16,64,8,100",
      "1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20"})
  void testGetChunksInRange(String layout) throws Exception {
    final BlockData block = newBlock(layout);
    block.addMetadata("TYPE", "KEY");
    final SerializedBlockData serialized = SerializedBlockData.valueOf(block);
    assertEquals(block.getSize(), serialized.getSize());
    assertEquals(block.getBlockID(), serialized.getBlockID());
    assertEquals(3, serialized.getBlockCommitSequenceId());
    assertFalse(serialized.hasIncrementalChunkList());
    final long size = block.getSize();
    for (long offset = 0; offset < size; offset++) {
      for (long length : new long[] {1, 2, 15, 16, 17, 63, 64, 65, size - offset, 2 * size, Long.MAX_VALUE}) {
        assertEquals(overlapping(block, offset, Math.min(length, size - offset)), serialized.getChunks(offset, length),
            "offset " + offset + ", length " + length + ", layout " + layout);
      }
      assertEquals(overlapping(block, offset, 1), serialized.getChunks(offset, 0));
    }
  }

  @Test
  void testEmptyBlock() throws Exception {
    assertEquals(0, SerializedBlockData.valueOf(newBlock("")).getSize());
  }

  @Test
  void testOtherFieldsAreSkipped() throws Exception {
    final BlockData block = newBlock("64,64,20");
    final ChunkInfo chunk = block.getChunks().get(1).toBuilder()
        .addMetadata(ContainerProtos.KeyValue.newBuilder().setKey("k").setValue("v"))
        .setStripeChecksum(ByteString.copyFromUtf8("stripe"))
        .build();
    block.setChunks(Arrays.asList(block.getChunks().get(0), chunk, block.getChunks().get(2)));
    final SerializedBlockData serialized = parse(block.getProtoBufMessage().toBuilder().setFlags(1));
    assertEquals(block.getChunks().subList(0, 1), serialized.getChunks(0, 10));
    assertEquals(Arrays.asList(chunk), serialized.getChunks(64, 10));
    assertEquals(block.getChunks().subList(2, 3), serialized.getChunks(130, 10));
  }

  @Test
  void testChunksWithDifferentChecksums() throws Exception {
    final BlockData block = newBlock("64");
    block.addChunk(newChunk(1, 64, 64, ChecksumType.CRC32, 2 * BYTES_PER_CHECKSUM));
    block.addChunk(newChunk(2, 128, 64, ChecksumType.NONE, BYTES_PER_CHECKSUM));
    final SerializedBlockData serialized = SerializedBlockData.valueOf(block);
    assertEquals(block.getChunks().subList(1, 2), serialized.getChunks(64, 10));
    assertEquals(block.getChunks().subList(1, 3), serialized.getChunks(100, 100));
  }

  @Test
  void testAllChunksIfNotContiguous() throws Exception {
    final BlockData gap = newBlock("64");
    gap.addChunk(newChunk(1, 70, 64, ChecksumType.CRC32, BYTES_PER_CHECKSUM));
    assertEquals(128, SerializedBlockData.valueOf(gap).getSize());
    assertEquals(gap.getChunks(), SerializedBlockData.valueOf(gap).getChunks(0, 10));
    final BlockData empty = newBlock("64,0,64");
    assertEquals(empty.getChunks(), SerializedBlockData.valueOf(empty).getChunks(0, 10));
  }

  @Test
  void testChunkIsParsedOnce() throws Exception {
    final SerializedBlockData serialized = SerializedBlockData.valueOf(newBlock("64,64,20"));
    final ChunkInfo chunk = serialized.getChunks(70, 10).get(0);
    assertSame(chunk, serialized.getChunks(100, 1).get(0));
    assertSame(chunk, serialized.getChunks(0, 148).get(1));
  }

  @Test
  void testWithLastChunk() throws Exception {
    final BlockData block = newBlock("64,64");
    block.addMetadata(INCREMENTAL_CHUNK_LIST, "");
    final SerializedBlockData serialized = SerializedBlockData.valueOf(block);
    assertTrue(serialized.hasIncrementalChunkList());
    final ChunkInfo parsed = serialized.getChunks(0, 1).get(0);

    final BlockData lastChunk = new BlockData(new BlockID(1, 2));
    lastChunk.setBlockCommitSequenceId(9);
    lastChunk.addChunk(newChunk(2, 128, 20, ChecksumType.CRC32, BYTES_PER_CHECKSUM));
    final SerializedBlockData complete = serialized.withLastChunk(lastChunk);
    assertEquals(148, complete.getSize());
    assertEquals(9, complete.getBlockCommitSequenceId());
    assertEquals(lastChunk.getChunks(), complete.getChunks(130, 100));
    assertEquals(3, complete.getChunks(0, 148).size());
    assertSame(parsed, complete.getChunks(0, 1).get(0));
    assertEquals(128, serialized.getSize());
    assertEquals(3, serialized.getBlockCommitSequenceId());

    // an entry for a chunk that the block already has is ignored
    assertSame(complete, complete.withLastChunk(lastChunk));
    final BlockData mismatch = new BlockData(new BlockID(1, 2));
    mismatch.addChunk(newChunk(2, 130, 20, ChecksumType.CRC32, BYTES_PER_CHECKSUM));
    assertThrows(IllegalStateException.class, () -> serialized.withLastChunk(mismatch));

    final BlockData empty = newBlock("");
    lastChunk.setChunks(Arrays.asList(newChunk(0, 0, 20, ChecksumType.CRC32, BYTES_PER_CHECKSUM)));
    assertEquals(lastChunk.getChunks(), SerializedBlockData.valueOf(empty).withLastChunk(lastChunk).getChunks(0, 1));
  }

  @Test
  void testInvalidBytesAreHandledAsByTheBlockDataCodec() throws Exception {
    final ContainerProtos.BlockData proto = newBlock("64,64,20").getProtoBufMessage();
    final byte[] sizeMismatch = proto.toBuilder().setSize(100).build().toByteArray();
    assertThrows(CodecException.class, () -> BlockData.getCodec().fromPersistedFormat(sizeMismatch));
    assertThrows(CodecException.class, () -> SerializedBlockData.getCodec().fromPersistedFormat(sizeMismatch));

    final ContainerProtos.BlockData noLength = ContainerProtos.BlockData.newBuilder().setBlockID(proto.getBlockID())
        .addChunks(proto.getChunks(0).toBuilder().clearLen().buildPartial()).buildPartial();
    for (byte[] invalid : new byte[][] {
        {1, 2, 3}, proto.toBuilder().clearBlockID().buildPartial().toByteArray(), noLength.toByteArray()}) {
      assertNull(BlockData.getCodec().fromPersistedFormat(invalid));
      assertNull(SerializedBlockData.getCodec().fromPersistedFormat(invalid));
    }

    // The size field is optional
    assertEquals(148, parse(proto.toBuilder().clearSize()).getSize());
  }

  private static SerializedBlockData parse(ContainerProtos.BlockData.Builder proto) throws Exception {
    return SerializedBlockData.getCodec().fromPersistedFormat(proto.build().toByteArray());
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
}
