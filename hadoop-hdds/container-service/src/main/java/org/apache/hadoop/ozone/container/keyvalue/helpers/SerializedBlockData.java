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

import org.apache.hadoop.hdds.utils.db.ByteArrayCodec;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;

/**
 * A block's {@link BlockData} as stored in the block data table, not parsed yet,
 * so that a read can parse only the chunks it needs.
 */
public final class SerializedBlockData {
  private static final Codec<SerializedBlockData> CODEC =
      DelegatedCodec.decodeOnly(ByteArrayCodec.get(), SerializedBlockData::new, SerializedBlockData.class);

  private final byte[] bytes;

  private SerializedBlockData(byte[] bytes) {
    this.bytes = bytes;
  }

  public static Codec<SerializedBlockData> getCodec() {
    return CODEC;
  }

  /**
   * Parse the chunks that overlap [offset, offset + length), reading only the offset and the length of the other
   * chunks. All chunks are parsed if the range is empty or invalid.
   *
   * @return the chunks; or null, so that the caller parses the whole block with {@link BlockData#getCodec()},
   *     if the block has an incremental chunk list (its last chunk is in the last chunk info table),
   *     if its chunks are not contiguous from offset 0 or one of them is empty,
   *     or if the bytes cannot be parsed.
   */
  public BlockChunks getChunks(long offset, long length) {
    return BlockChunks.parse(bytes, offset, length);
  }
}
