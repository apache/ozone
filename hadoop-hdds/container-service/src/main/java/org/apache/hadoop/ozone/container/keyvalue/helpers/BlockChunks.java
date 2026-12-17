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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfo;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.ratis.thirdparty.com.google.protobuf.CodedInputStream;
import org.apache.ratis.thirdparty.com.google.protobuf.ExtensionRegistryLite;
import org.apache.ratis.thirdparty.com.google.protobuf.WireFormat;

/**
 * The size of a block and the consecutive chunks of the block that cover a range of it.
 * {@link SerializedBlockData#getChunks} gets them without parsing the other chunks,
 * whose checksums are most of a block's metadata.
 */
public final class BlockChunks {
  private static final int BLOCK_ID_TAG =
      tag(ContainerProtos.BlockData.BLOCKID_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED);
  private static final int METADATA_TAG =
      tag(ContainerProtos.BlockData.METADATA_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED);
  private static final int CHUNK_TAG =
      tag(ContainerProtos.BlockData.CHUNKS_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED);
  private static final int SIZE_TAG = tag(ContainerProtos.BlockData.SIZE_FIELD_NUMBER, WireFormat.WIRETYPE_VARINT);
  private static final int CHUNK_OFFSET_TAG = tag(ChunkInfo.OFFSET_FIELD_NUMBER, WireFormat.WIRETYPE_VARINT);
  private static final int CHUNK_LEN_TAG = tag(ChunkInfo.LEN_FIELD_NUMBER, WireFormat.WIRETYPE_VARINT);

  private final long blockCommitSequenceId;
  private final long blockSize;
  private final List<ChunkInfo> chunks;

  private BlockChunks(long blockCommitSequenceId, long blockSize, List<ChunkInfo> chunks) {
    this.blockCommitSequenceId = blockCommitSequenceId;
    this.blockSize = blockSize;
    this.chunks = chunks;
  }

  /** @return all chunks of the given block. */
  public static BlockChunks of(BlockData blockData) {
    return new BlockChunks(blockData.getBlockCommitSequenceId(), blockData.getSize(), blockData.getChunks());
  }

  /** Parse a serialized {@link ContainerProtos.BlockData} for {@link SerializedBlockData#getChunks}. */
  static BlockChunks parse(byte[] serialized, long offset, long length) {
    final long last = offset + length - 1;
    final boolean all = offset < 0 || length < 1 || last < offset;
    final List<ChunkInfo> chunks = new ArrayList<>();
    ContainerProtos.DatanodeBlockID blockID = null;
    boolean hasSize = false;
    long size = 0;
    long chunksEnd = 0;
    try {
      final CodedInputStream in = CodedInputStream.newInstance(serialized);
      for (int tag; (tag = in.readTag()) != 0;) {
        if (tag == CHUNK_TAG) {
          final int chunkSize = in.readRawVarint32();
          final int chunkStart = in.getTotalBytesRead();
          final int oldLimit = in.pushLimit(chunkSize);
          long chunkOffset = -1;
          long chunkLength = -1;
          for (int t; (t = in.readTag()) != 0;) {
            if (t == CHUNK_OFFSET_TAG) {
              chunkOffset = in.readUInt64();
            } else if (t == CHUNK_LEN_TAG) {
              chunkLength = in.readUInt64();
            } else {
              in.skipField(t);
            }
          }
          in.popLimit(oldLimit);

          if (chunkOffset != chunksEnd || chunkLength <= 0) {
            return null;
          }
          chunksEnd += chunkLength;
          if (all || chunkOffset <= last && offset < chunksEnd) {
            chunks.add(ChunkInfo.parser().parseFrom(serialized, chunkStart, chunkSize));
          }
        } else if (tag == BLOCK_ID_TAG) {
          blockID = in.readMessage(ContainerProtos.DatanodeBlockID.parser(), ExtensionRegistryLite.getEmptyRegistry());
        } else if (tag == METADATA_TAG) {
          final ContainerProtos.KeyValue metadata =
              in.readMessage(ContainerProtos.KeyValue.parser(), ExtensionRegistryLite.getEmptyRegistry());
          if (INCREMENTAL_CHUNK_LIST.equals(metadata.getKey())) {
            return null;
          }
        } else if (tag == SIZE_TAG) {
          hasSize = true;
          size = in.readInt64();
        } else {
          in.skipField(tag);
        }
      }
    } catch (IOException e) {
      return null;
    }

    if (blockID == null || hasSize && size != chunksEnd) {
      return null;
    }
    return new BlockChunks(blockID.getBlockCommitSequenceId(), chunksEnd, chunks);
  }

  /** The wire format tag, the same as WireFormat.makeTag, which is not public. */
  private static int tag(int fieldNumber, int wireType) {
    return fieldNumber << 3 | wireType;
  }

  public long getBlockCommitSequenceId() {
    return blockCommitSequenceId;
  }

  public long getBlockSize() {
    return blockSize;
  }

  /** @return consecutive chunks of the block, which cover the requested range within the block. */
  public List<ChunkInfo> getChunks() {
    return chunks;
  }
}
