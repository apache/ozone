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

package org.apache.hadoop.ozone.om.service;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.apache.hadoop.hdds.StringUtils;
import org.apache.hadoop.hdds.utils.db.RDBStore;
import org.apache.hadoop.hdds.utils.db.RocksDatabase;
import org.apache.hadoop.hdds.utils.db.managed.ManagedCompactRangeOptions;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.util.Time;
import org.rocksdb.LiveFileMetaData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility class for compacting OM RocksDB column families.
 */
public final class CompactDBUtil {
  private static final Logger LOG =
      LoggerFactory.getLogger(CompactDBUtil.class);

  private CompactDBUtil() {
  }

  public static void compactTable(OMMetadataManager omMetadataManager, String tableName,
      ManagedCompactRangeOptions.BottommostLevelCompaction compactionType) throws IOException {
    long startTime = Time.monotonicNow();
    try (ManagedCompactRangeOptions options = new ManagedCompactRangeOptions()) {
      options.setBottommostLevelCompaction(compactionType);
      LOG.info("Compacting column family: {} with {} bottommost level compaction",
          tableName, options.bottommostLevelCompaction());
      // Note that setExclusiveManualCompaction should not be set to true
      // since this can cause write stall in high write throughput cluster. See HDDS-15990.
      RocksDatabase rocksDatabase =
          ((RDBStore) omMetadataManager.getStore()).getDb();

      RocksDatabase.ColumnFamily columnFamily =
          rocksDatabase.getColumnFamily(tableName);
      if (columnFamily == null) {
        LOG.error("Unable to trigger compaction for \"{}\". Column family not found ",
            tableName);
        throw new IOException("Column family \"" + tableName + "\" not found.");
      }
      rocksDatabase.compactRange(columnFamily, null, null, options);
      LOG.info("Compaction of column family: {} completed in {} ms",
          tableName, Time.monotonicNow() - startTime);
    }
  }

  /**
   * Counts the number of point deletion entries (tombstones) in the live SST files of the given column family,
   * considering only files whose tombstones the scheduled compaction can remove.
   * <p>
   * The bottommost level is the highest level that currently holds live SST files for the column family. Tombstones
   * in the bottommost level are excluded because the scheduled compaction uses the {@code kSkip} bottommost-level
   * compaction policy, which skips that level and does not remove its tombstones. Counting them would cause the
   * compaction service to repeatedly run without reducing the tombstone count.
   * <p>
   * L0 is always counted even when it is the only populated level: RocksDB never treats L0 as the bottommost level,
   * so {@code CompactRange} always compacts L0 files down to the base level and removes their tombstones.
   *
   * @param omMetadataManager the OM metadata manager backing the RocksDB store
   * @param tableName the target column family name
   * @return the number of point deletions the scheduled compaction can remove, or 0 if the column family has no
   *         live files
   */
  public static long countRemovableTombstones(OMMetadataManager omMetadataManager, String tableName)
      throws IOException {
    RocksDatabase rocksDatabase = ((RDBStore) omMetadataManager.getStore()).getDb();
    List<LiveFileMetaData> liveFiles = rocksDatabase.getLiveFilesMetaData();
    int bottommostLevel = -1;
    for (LiveFileMetaData file : liveFiles) {
      if (tableName.equals(StringUtils.bytes2String(file.columnFamilyName()))) {
        bottommostLevel = Math.max(bottommostLevel, file.level());
      }
    }
    if (bottommostLevel < 0) {
      return 0;
    }
    long tombstones = 0;
    for (LiveFileMetaData file : liveFiles) {
      if ((file.level() == 0 || file.level() < bottommostLevel)
          && tableName.equals(StringUtils.bytes2String(file.columnFamilyName()))) {
        tombstones += file.numDeletions();
      }
    }
    return tombstones;
  }

  public static CompletableFuture<Void> compactTableAsync(OMMetadataManager metadataManager, String tableName,
      ManagedCompactRangeOptions.BottommostLevelCompaction compactionType) {
    return CompletableFuture.runAsync(() -> {
      try {
        compactTable(metadataManager, tableName, compactionType);
      } catch (Exception e) {
        LOG.warn("Failed to compact column family: {}", tableName, e);
        throw new CompletionException("Compaction failed for column family: " + tableName, e);
      }
    });
  }

  /**
   * Converts the given RocksDB id to a
   * {@link ManagedCompactRangeOptions.BottommostLevelCompaction} enum value.
   * Defaults to {@code kSkip} if the id is invalid.
   *
   * @param bottommostLevelCompaction RocksDB id
   *                                  (0=kSkip, 1=kIfHaveCompactionFilter, 2=kForce, 3=kForceOptimized).
   */
  public static ManagedCompactRangeOptions.BottommostLevelCompaction getBottommostLevelCompaction(
      int bottommostLevelCompaction) {
    ManagedCompactRangeOptions.BottommostLevelCompaction level =
        ManagedCompactRangeOptions.BottommostLevelCompaction.fromRocksId(bottommostLevelCompaction);
    if (level == null) {
      LOG.warn("Invalid bottommost level compaction id: {}. Using default: kSkip.", bottommostLevelCompaction);
      return ManagedCompactRangeOptions.BottommostLevelCompaction.kSkip;
    }
    return level;
  }
}
