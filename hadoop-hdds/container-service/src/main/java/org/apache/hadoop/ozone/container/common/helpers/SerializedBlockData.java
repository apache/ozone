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

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfo;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfoProtoLight;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.CodecException;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.hadoop.hdds.utils.db.Proto3Codec;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.com.google.protobuf.DiscardUnknownFieldsParser;
import org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException;
import org.apache.ratis.thirdparty.com.google.protobuf.Parser;

/**
 * A {@link BlockData} that parses a chunk when {@link #getChunks} first returns it.
 * Most of a BlockData is chunk checksums, so a read parses only the chunks that cover its range.
 */
public final class SerializedBlockData {
  private static final Codec<SerializedBlockData> CODEC = DelegatedCodec.decodeOnly(
      // allow InvalidProtocolBufferException as the codec of BlockData does
      Proto3Codec.get(ContainerProtos.BlockDataProtoLight.getDefaultInstance(), true),
      SerializedBlockData::getFromProtoBuf, SerializedBlockData.class);
  /** Reads the offset and the length of a chunk, and skips its checksums. */
  private static final Parser<ChunkInfoProtoLight> CHUNK_RANGE_PARSER =
      DiscardUnknownFieldsParser.wrap(ChunkInfoProtoLight.parser());

  private final BlockID blockID;
  private final boolean incrementalChunkList;
  private final Chunk[] chunks;
  /** [0, end of chunk 0, end of chunk 1, ..., the block size]. */
  private final long[] chunkOffsets;
  /** Whether each chunk starts where the previous one ends and none is empty, so that chunkOffsets can be searched. */
  private final boolean contiguous;

  private SerializedBlockData(BlockID blockID, boolean incrementalChunkList, Chunk[] chunks, long[] chunkOffsets,
      boolean contiguous) {
    this.blockID = blockID;
    this.incrementalChunkList = incrementalChunkList;
    this.chunks = chunks;
    this.chunkOffsets = chunkOffsets;
    this.contiguous = contiguous;
  }

  private static SerializedBlockData getFromProtoBuf(ContainerProtos.BlockDataProtoLight data) throws CodecException {
    if (data == null) {
      return null;
    }
    final Chunk[] chunks = new Chunk[data.getChunksCount()];
    final long[] offsets = new long[chunks.length + 1];
    boolean contiguous = true;
    for (int i = 0; i < chunks.length; i++) {
      final ChunkInfoProtoLight chunk;
      try {
        chunk = CHUNK_RANGE_PARSER.parseFrom(data.getChunks(i));
      } catch (InvalidProtocolBufferException e) {
        return null;
      }
      chunks[i] = new Chunk(data.getChunks(i));
      contiguous &= chunk.getOffset() == offsets[i] && chunk.getLen() > 0;
      offsets[i + 1] = offsets[i] + chunk.getLen();
    }
    final BlockID blockID = BlockID.getFromProtobuf(data.getBlockID());
    if (data.hasSize() && data.getSize() != offsets[chunks.length]) {
      throw new CodecException("Size mismatch: size (=" + data.getSize() + ") != sum of chunks (="
          + offsets[chunks.length] + ") for block " + blockID);
    }
    final boolean incrementalChunkList = data.getMetadataList().stream()
        .anyMatch(metadata -> INCREMENTAL_CHUNK_LIST.equals(metadata.getKey()));
    return new SerializedBlockData(blockID, incrementalChunkList, chunks, offsets, contiguous);
  }

  public static Codec<SerializedBlockData> getCodec() {
    return CODEC;
  }

  public static SerializedBlockData valueOf(BlockData blockData) throws CodecException {
    return CODEC.fromPersistedFormat(BlockData.getCodec().toPersistedFormat(blockData));
  }

  public BlockID getBlockID() {
    return blockID;
  }

  public long getBlockCommitSequenceId() {
    return blockID.getBlockCommitSequenceId();
  }

  public boolean hasIncrementalChunkList() {
    return incrementalChunkList;
  }

  public long getSize() {
    return chunkOffsets[chunks.length];
  }

  /**
   * @param lastChunk the entry of this block in the last chunk info table.
   * @return this block with the last chunk of its incremental chunk list and the BCSID of that chunk,
   *     the same as DatanodeStoreWithIncrementalChunkList#getCompleteBlockData.
   */
  public SerializedBlockData withLastChunk(BlockData lastChunk) throws InvalidProtocolBufferException {
    Preconditions.checkState(lastChunk.getChunks().size() == 1);
    final ChunkInfo chunk = lastChunk.getChunks().get(0);
    final int count = chunks.length;
    if (count > 0) {
      final ChunkInfo stored = chunks[count - 1].get();
      if (stored.getOffset() >= chunk.getOffset()) {
        // a stale entry: see DatanodeStoreWithIncrementalChunkList#reconcilePartialChunks
        return this;
      }
      Preconditions.checkState(stored.getOffset() + stored.getLen() == chunk.getOffset(),
          "chunk offset does not match");
    }
    final BlockID id = new BlockID(blockID);
    id.setBlockCommitSequenceId(lastChunk.getBlockCommitSequenceId());
    final Chunk[] allChunks = Arrays.copyOf(chunks, count + 1);
    allChunks[count] = new Chunk(chunk);
    final long[] offsets = Arrays.copyOf(chunkOffsets, count + 2);
    offsets[count + 1] = offsets[count] + chunk.getLen();
    return new SerializedBlockData(id, incrementalChunkList, allChunks, offsets,
        contiguous && chunk.getOffset() == offsets[count] && chunk.getLen() > 0);
  }

  /**
   * Get the chunks that cover a range of the block, or the chunk that contains the offset if the length is 0.
   * All chunks are returned if they are not contiguous.
   *
   * @param offset the start of the range, which must be within the block.
   * @param length the length of the range, which may reach beyond the end of the block.
   */
  public List<ChunkInfo> getChunks(long offset, long length) throws InvalidProtocolBufferException {
    int first = 0;
    int last = chunks.length - 1;
    if (contiguous) {
      first = findChunk(offset);
      last = findChunk(offset + Math.max(1, Math.min(length, getSize() - offset)) - 1);
    }
    final List<ChunkInfo> range = new ArrayList<>(last - first + 1);
    for (int i = first; i <= last; i++) {
      range.add(chunks[i].get());
    }
    return range;
  }

  private int findChunk(long offset) {
    final int index = Arrays.binarySearch(chunkOffsets, 0, chunks.length, offset);
    return index >= 0 ? index : -index - 2;
  }

  /** A chunk in its stored form until a read first needs it, and in its parsed form from then on. */
  private static final class Chunk {
    private ByteString serialized;
    private ChunkInfo parsed;

    private Chunk(ByteString serialized) {
      this.serialized = serialized;
    }

    private Chunk(ChunkInfo parsed) {
      this.parsed = parsed;
    }

    private synchronized ChunkInfo get() throws InvalidProtocolBufferException {
      if (parsed == null) {
        parsed = ChunkInfo.parseFrom(serialized);
        serialized = null;
      }
      return parsed;
    }
  }
}
