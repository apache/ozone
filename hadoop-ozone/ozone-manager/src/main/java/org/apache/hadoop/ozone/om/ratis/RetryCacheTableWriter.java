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

package org.apache.hadoop.ozone.om.ratis;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.EnumSet;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.execution.OMExecutionFlow;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.storage.proto.OzoneManagerStorageProtos.PersistedRetryCacheEntry;
import org.apache.ratis.protocol.ClientInvocationId;
import org.apache.ratis.server.protocol.TermIndex;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the replies of the most recent transactions to the retry cache table, in the same batch as the
 * transactions that {@link OzoneManagerDoubleBuffer} flushes, and trims the older ones.
 */
public final class RetryCacheTableWriter {
  private static final Logger LOG = LoggerFactory.getLogger(RetryCacheTableWriter.class);

  /**
   * Replies that carry a secret or a token, which are not kept in the retry cache table. The key and block
   * allocations among them carry block tokens, and applying one of them again only leaves an unused open key or
   * block behind.
   */
  private static final EnumSet<Type> RETRY_CACHE_EXCLUDED_TYPES = EnumSet.of(
      Type.GetS3Secret, Type.SetS3Secret, Type.TenantAssignUserAccessId, Type.GetDelegationToken, Type.AssumeRole,
      Type.CreateKey, Type.CreateFile, Type.AllocateBlock);

  private final OMMetadataManager omMetadataManager;
  /** How many of the most recent transactions keep their reply in the retry cache table. 0 disables it. */
  private final int retryCachePersistedCount;
  /** The client call of each transaction that is being applied, until its reply is flushed with it. */
  private final Map<Long, ClientInvocationId> invocations = new ConcurrentHashMap<>();
  /** The last flushed transaction index divided by {@link #retryCachePersistedCount}. */
  private long retryCacheBlock;

  RetryCacheTableWriter(OMMetadataManager omMetadataManager, int retryCachePersistedCount) {
    this.omMetadataManager = omMetadataManager;
    this.retryCachePersistedCount = retryCachePersistedCount;
  }

  /**
   * Set the client call that the transaction at the given index belongs to. Its reply is then written to the
   * retry cache table in the same batch as the transaction, so that the two are flushed together or not at all.
   */
  public void setInvocation(TermIndex termIndex, ClientInvocationId invocationId) {
    if (retryCachePersistedCount > 0) {
      invocations.put(termIndex.getIndex(), invocationId);
    }
  }

  /** Forget the client call of a transaction that is not going to be applied. */
  public void removeInvocation(TermIndex termIndex) {
    invocations.remove(termIndex.getIndex());
  }

  void addRetryCacheEntry(long index, OMResponse omResponse, BatchOperation batchOperation) throws IOException {
    final ClientInvocationId invocationId = invocations.remove(index);
    final Type type = omResponse.getCmdType();
    // Neither the excluded replies nor those to OM's own services, which do not retry a call after a restart.
    final boolean excluded = RETRY_CACHE_EXCLUDED_TYPES.contains(type) || OMExecutionFlow.isInternalCmdType(type);
    if (invocationId != null && !excluded) {
      omMetadataManager.getRetryCacheTable().putWithBatch(batchOperation, index,
          PersistedRetryCacheEntry.newBuilder()
              .setClientId(ByteString.copyFrom(invocationId.getClientId().toByteString().asReadOnlyByteBuffer()))
              .setCallId(invocationId.getLongId())
              .setResponse(omResponse.toByteString())
              .build());
    }
  }

  /**
   * Drop the oldest block of {@link #retryCachePersistedCount} entries each time the flushed index enters a new
   * block, which leaves between one and two blocks in the table.
   */
  void purgeRetryCacheTable(long lastFlushedIndex) {
    if (retryCachePersistedCount <= 0) {
      return;
    }
    final long block = lastFlushedIndex / retryCachePersistedCount;
    if (block > retryCacheBlock) {
      retryCacheBlock = block;
      if (block > 1) {
        // Trimming is not part of the transactions, so a failure only leaves older entries for the next block.
        try {
          omMetadataManager.getRetryCacheTable().deleteRange(0L, (block - 1) * retryCachePersistedCount);
        } catch (IOException e) {
          LOG.warn("Failed to purge the retry cache table below index {}", (block - 1) * retryCachePersistedCount, e);
        }
      }
    }
  }
}
