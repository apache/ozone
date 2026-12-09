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

package org.apache.hadoop.hdds.scm.ha;

import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdds.scm.metadata.DBTransactionBuffer;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.hdds.utils.db.CodecException;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.ratis.statemachine.SnapshotInfo;

/**
 * DB transaction that buffers SCM DB transactions. Call the flush method
 * to flush a batch into SCM DB. This buffer also maintains a latest transaction
 * info to indicate the information of the latest transaction in the buffer.
 */
public interface SCMHADBTransactionBuffer
    extends DBTransactionBuffer {

  /**
   * Immutable snapshot of the latest durable flush state.
   */
  final class FlushState {
    private final long snapshotIndex;
    private final long snapshotTimeMs;

    /**
     * Creates a durable flush-state snapshot.
     *
     * @param snapshotIndex flushed transaction index
     * @param snapshotTimeMs flush completion time in milliseconds
     */
    public FlushState(long snapshotIndex, long snapshotTimeMs) {
      this.snapshotIndex = snapshotIndex;
      this.snapshotTimeMs = snapshotTimeMs;
    }

    /**
     * @return the latest flushed transaction index
     */
    public long getSnapshotIndex() {
      return snapshotIndex;
    }

    /**
     * @return the latest flush completion time in milliseconds
     */
    public long getSnapshotTimeMs() {
      return snapshotTimeMs;
    }
  }

  void updateLatestTrxInfo(TransactionInfo info);

  TransactionInfo getLatestTrxInfo();

  SnapshotInfo getLatestSnapshot();

  FlushState getLatestFlushState();

  default long getLatestSnapshotIndex() {
    return getLatestFlushState().getSnapshotIndex();
  }

  default long getLastSnapshotTimeMs() {
    return getLatestFlushState().getSnapshotTimeMs();
  }

  void setLatestSnapshot(SnapshotInfo latestSnapshot);

  AtomicReference<SnapshotInfo> getLatestSnapshotRef();

  void flush() throws RocksDatabaseException, CodecException;

  void flushIfNeeded(long snapshotWaitTime)
      throws RocksDatabaseException, CodecException;

  boolean shouldFlush(long snapshotWaitTime);

  boolean flushIfPendingLimitReached() throws RocksDatabaseException, CodecException;

  void init() throws RocksDatabaseException, CodecException;

  void beginApplyingTransaction();

  void endApplyingTransaction();

  void lock();

  void unlock();
}
