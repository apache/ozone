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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfo;
import org.apache.hadoop.hdds.utils.db.ByteArrayCodec;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.CodecException;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.ratis.thirdparty.com.google.protobuf.CodedInputStream;
import org.apache.ratis.thirdparty.com.google.protobuf.ExtensionRegistryLite;
import org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException;
import org.apache.ratis.thirdparty.com.google.protobuf.WireFormat;

/**
 * A {@link BlockData} in its stored form, with an index of its chunks.
 * Most of it is chunk checksums, which are parsed only for the chunks that {@link #getChunks} returns.
 * <pre>
 *   bytes          | blockID, metadata |  chunk 0  |  chunk 1  |  chunk 2  | size |
 *                                      ^           ^           ^
 *   chunkPositions                     p0          p1          p2
 *   chunkOffsets   0, end of chunk 0, end of chunk 1, end of chunk 2 (the block size)
 * </pre>
 */
public final class SerializedBlockData {
  private static final Codec<SerializedBlockData> CODEC =
      DelegatedCodec.decodeOnly(ByteArrayCodec.get(), SerializedBlockData::parse, SerializedBlockData.class);

  private static final int BLOCK_ID_TAG =
      tag(ContainerProtos.BlockData.BLOCKID_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED);
  private static final int METADATA_TAG =
      tag(ContainerProtos.BlockData.METADATA_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED);
  private static final int CHUNK_TAG =
      tag(ContainerProtos.BlockData.CHUNKS_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED);
  private static final int SIZE_TAG = tag(ContainerProtos.BlockData.SIZE_FIELD_NUMBER, WireFormat.WIRETYPE_VARINT);
  private static final int CHUNK_OFFSET_TAG = tag(ChunkInfo.OFFSET_FIELD_NUMBER, WireFormat.WIRETYPE_VARINT);
  private static final int CHUNK_LEN_TAG = tag(ChunkInfo.LEN_FIELD_NUMBER, WireFormat.WIRETYPE_VARINT);

  private final byte[] bytes;
  private BlockID blockID;
  private boolean incrementalChunkList;
  private int chunkCount;
  private int[] chunkPositions = new int[16];
  private int[] chunkSizes = new int[16];
  private long[] chunkOffsets = new long[17];
  /** Whether each chunk starts where the previous one ends and none is empty, so that chunkOffsets can be searched. */
  private boolean contiguous = true;

  private SerializedBlockData(byte[] bytes) throws IOException {
    this.bytes = bytes;
    boolean hasSize = false;
    long size = 0;
    final CodedInputStream in = CodedInputStream.newInstance(bytes);
    for (int tag; (tag = in.readTag()) != 0;) {
      if (tag == CHUNK_TAG) {
        indexChunk(in);
      } else if (tag == BLOCK_ID_TAG) {
        blockID = BlockID.getFromProtobuf(
            in.readMessage(ContainerProtos.DatanodeBlockID.parser(), ExtensionRegistryLite.getEmptyRegistry()));
      } else if (tag == METADATA_TAG) {
        incrementalChunkList |= INCREMENTAL_CHUNK_LIST.equals(
            in.readMessage(ContainerProtos.KeyValue.parser(), ExtensionRegistryLite.getEmptyRegistry()).getKey());
      } else if (tag == SIZE_TAG) {
        hasSize = true;
        size = in.readInt64();
      } else {
        in.skipField(tag);
      }
    }
    if (blockID == null) {
      throw new InvalidProtocolBufferException("Missing blockID");
    }
    if (hasSize && size != getSize()) {
      throw new CodecException("Size mismatch: size (=" + size + ") != sum of chunks (=" + getSize()
          + ") for block " + blockID);
    }
    chunkPositions = Arrays.copyOf(chunkPositions, chunkCount);
    chunkSizes = Arrays.copyOf(chunkSizes, chunkCount);
    chunkOffsets = Arrays.copyOf(chunkOffsets, chunkCount + 1);
  }

  private void indexChunk(CodedInputStream in) throws IOException {
    final int size = in.readRawVarint32();
    final int position = in.getTotalBytesRead();
    final int oldLimit = in.pushLimit(size);
    long offset = -1;
    long length = -1;
    for (int tag; (tag = in.readTag()) != 0;) {
      if (tag == CHUNK_OFFSET_TAG) {
        offset = in.readUInt64();
      } else if (tag == CHUNK_LEN_TAG) {
        length = in.readUInt64();
      } else {
        in.skipField(tag);
      }
    }
    in.popLimit(oldLimit);
    if (offset < 0 || length < 0) {
      throw new InvalidProtocolBufferException("Missing offset or len in chunk " + chunkCount);
    }

    if (chunkCount == chunkPositions.length) {
      chunkPositions = Arrays.copyOf(chunkPositions, 2 * chunkCount);
      chunkSizes = Arrays.copyOf(chunkSizes, 2 * chunkCount);
      chunkOffsets = Arrays.copyOf(chunkOffsets, 2 * chunkCount + 1);
    }
    contiguous &= offset == chunkOffsets[chunkCount] && length > 0;
    chunkPositions[chunkCount] = position;
    chunkSizes[chunkCount] = size;
    chunkOffsets[chunkCount + 1] = chunkOffsets[chunkCount] + length;
    chunkCount++;
  }

  private static SerializedBlockData parse(byte[] bytes) throws CodecException {
    try {
      return new SerializedBlockData(bytes);
    } catch (InvalidProtocolBufferException e) {
      // the same as the codec of BlockData, for backward compatibility with Schema One
      return null;
    } catch (CodecException e) {
      throw e;
    } catch (IOException e) {
      throw new CodecException("Failed to parse BlockData", e);
    }
  }

  public static Codec<SerializedBlockData> getCodec() {
    return CODEC;
  }

  public static SerializedBlockData valueOf(BlockData blockData) throws CodecException {
    return parse(BlockData.getCodec().toPersistedFormat(blockData));
  }

  /** The wire format tag, the same as WireFormat.makeTag, which is not public. */
  private static int tag(int fieldNumber, int wireType) {
    return fieldNumber << 3 | wireType;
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
    return chunkOffsets[chunkCount];
  }

  /**
   * Parse the chunks that cover a range of the block, or the chunk that contains the offset if the length is 0.
   * All chunks are returned if they are not contiguous.
   *
   * @param offset the start of the range, which must be within the block.
   * @param length the length of the range, which may reach beyond the end of the block.
   */
  public List<ChunkInfo> getChunks(long offset, long length) throws InvalidProtocolBufferException {
    int first = 0;
    int last = chunkCount - 1;
    if (contiguous) {
      first = findChunk(offset);
      last = findChunk(offset + Math.max(1, Math.min(length, getSize() - offset)) - 1);
    }
    final List<ChunkInfo> chunks = new ArrayList<>(last - first + 1);
    for (int i = first; i <= last; i++) {
      chunks.add(ChunkInfo.parser().parseFrom(bytes, chunkPositions[i], chunkSizes[i]));
    }
    return chunks;
  }

  private int findChunk(long offset) {
    final int index = Arrays.binarySearch(chunkOffsets, 0, chunkCount, offset);
    return index >= 0 ? index : -index - 2;
  }
}
