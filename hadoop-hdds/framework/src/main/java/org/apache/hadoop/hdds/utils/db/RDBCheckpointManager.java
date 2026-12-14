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

package org.apache.hadoop.hdds.utils.db;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * RocksDB Checkpoint Manager, used to create and cleanup checkpoints.
 */
public class RDBCheckpointManager implements Closeable {
  private final RocksDatabase db;
  public static final String RDB_CHECKPOINT_DIR_PREFIX = "checkpoint_";
  private static final Logger LOG =
      LoggerFactory.getLogger(RDBCheckpointManager.class);
  private final String checkpointNamePrefix;

  /**
   * Create a checkpoint manager with a prefix to be added to the
   * snapshots created.
   *
   * @param checkpointPrefix prefix string.
   */
  public RDBCheckpointManager(RocksDatabase db, String checkpointPrefix) {
    this.db = db;
    this.checkpointNamePrefix = checkpointPrefix;
  }

  /**
   * Create Ozone snapshot by saving a RocksDb checkpoint to a directory.
   *
   * @param parentDir The directory where the checkpoint needs to be created.
   * @param name name of checkpoint dir, (null for default name)
   * @return RocksDB specific Checkpoint information object.
   */
  public RocksDBCheckpoint createCheckpoint(String parentDir, String name)
      throws RocksDatabaseException {
    try {
      long currentTime = System.currentTimeMillis();

      StringBuilder checkpointDir = new StringBuilder();
      if (StringUtils.isNotEmpty(checkpointNamePrefix)) {
        checkpointDir.append(checkpointNamePrefix);
      }

      if (name == null) {
        checkpointDir.append('_')
            .append(RDB_CHECKPOINT_DIR_PREFIX)
            .append(currentTime);
      } else {
        checkpointDir.append(name);
      }

      Path checkpointPath = Paths.get(parentDir, checkpointDir.toString());
      Instant start = Instant.now();

      // Flush the DB WAL and mem table.
      db.flushWal(true);
      db.flush();

      // Best guesstimate here. Not accurate.
      final long latest = db.createCheckpoint(checkpointPath);

      Instant end = Instant.now();
      long duration = Duration.between(start, end).toMillis();
      LOG.info("Created checkpoint in rocksDB at {} in {} milliseconds",
              checkpointPath, duration);

      RDBCheckpointUtils.waitForCheckpointDirectoryExist(
          checkpointPath.toFile());

      return new RocksDBCheckpoint(
          checkpointPath,
          currentTime,
          latest,
          duration);
    } catch (IOException e) {
      LOG.error("Unable to create RocksDB Snapshot.", e);
      if (e instanceof RocksDatabaseException) {
        throw (RocksDatabaseException) e;
      }
      throw new RocksDatabaseException(
          "Unable to create RocksDB Snapshot.", e);
    }
  }

  /**
   * Create RocksDB snapshot by saving a checkpoint to a directory.
   *
   * @param parentDir The directory where the checkpoint needs to be created.
   * @return RocksDB specific Checkpoint information object.
   */
  public RocksDBCheckpoint createCheckpoint(String parentDir)
      throws RocksDatabaseException {
    return createCheckpoint(parentDir, null);
  }

  @Override
  public void close() throws IOException {
    // Checkpoints are created and closed per call, nothing to release here.
  }
}
