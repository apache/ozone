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

package org.apache.hadoop.ozone.container.keyvalue;

import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerDataProto.State.CLOSED;
import static org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion.FILE_PER_BLOCK;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.Scheduler;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DatanodeBlockID;
import org.apache.hadoop.ozone.container.common.helpers.ReadBlockContext;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.ratis.util.function.CheckedFunction;

/** Idle read contexts for Ratis, which opens a separate stream for each range of a block. */
final class RatisReadBlockContexts implements Closeable {
  private final Cache<Key, ReadBlockContext> idle;
  private boolean stopped;

  RatisReadBlockContexts(int capacity, Duration timeout) {
    idle = Caffeine.newBuilder()
        .maximumSize(capacity)
        .expireAfterAccess(timeout)
        .scheduler(Scheduler.systemScheduler())
        .executor(Runnable::run)
        // Explicit removal checks out the context for a read. Only automatic eviction should close it here.
        .evictionListener((Key key, ReadBlockContext context, RemovalCause cause) -> context.close())
        .build();
  }

  /** Only idle contexts are cached. Concurrent reads of the same block must never share the file position. */
  long read(Container<?> container, DatanodeBlockID block, CheckedFunction<ReadBlockContext, Long, IOException> read)
      throws IOException {
    final Key key = keyFor(container, block);
    final ReadBlockContext context = acquire(key);
    boolean success = false;
    try {
      long bytes = read.apply(context);
      success = bytes > 0;
      return bytes;
    } finally {
      if (!success || key == null || !recycle(key, context)) {
        context.close();
      }
    }
  }

  private synchronized ReadBlockContext acquire(Key key) {
    final ReadBlockContext cached = key == null ? null : idle.asMap().remove(key);
    return cached != null ? cached : new ReadBlockContext();
  }

  private synchronized boolean recycle(Key key, ReadBlockContext context) {
    return !stopped && idle.asMap().putIfAbsent(key, context) == null;
  }

  @Override
  public synchronized void close() {
    stopped = true;
    idle.asMap().values().forEach(ReadBlockContext::close);
    idle.invalidateAll();
  }

  // A closed container can still lose blocks to deletion or have a replica replaced. Recheck the path on every
  // request so an open descriptor cannot keep serving a removed file. Skip reuse without a filesystem identity.
  private static Key keyFor(Container<?> container, DatanodeBlockID block) throws IOException {
    if (container.getContainerState() != CLOSED) {
      return null;
    }
    final KeyValueContainerData data = (KeyValueContainerData) container.getContainerData();
    final Path path = FILE_PER_BLOCK.getChunkFile(data, BlockID.getFromProtobuf(block), null).toPath();
    final BasicFileAttributes file = Files.readAttributes(path, BasicFileAttributes.class);
    return file.fileKey() == null ? null : new Key(data, data.getDeleteTransactionId(), data.getBlockRepairVersion(),
        block, file.fileKey(), file.size(), file.lastModifiedTime());
  }

  private record Key(KeyValueContainerData container, long deleteTransactionId, long blockRepairVersion,
      DatanodeBlockID block, Object fileKey, long length, FileTime modified) {
  }
}
