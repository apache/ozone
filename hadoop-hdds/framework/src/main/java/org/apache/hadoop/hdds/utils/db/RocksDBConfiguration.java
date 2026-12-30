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

import static org.apache.hadoop.hdds.conf.ConfigTag.DATANODE;
import static org.apache.hadoop.hdds.conf.ConfigTag.OM;
import static org.apache.hadoop.hdds.conf.ConfigTag.SCM;

import com.google.common.base.Preconditions;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigType;
import org.apache.hadoop.hdds.conf.PostConstruct;
import org.apache.hadoop.hdds.utils.db.managed.RocksDBCompression;

/**
 * Holds configuration items for OM RocksDB.
 */
@ConfigGroup(prefix = "hadoop.hdds.db")
public class RocksDBConfiguration {

  @Config(key = "hadoop.hdds.db.rocksdb.logging.enabled",
      type = ConfigType.BOOLEAN,
      defaultValue = "false",
      tags = {OM, SCM, DATANODE},
      description = "Enable/Disable RocksDB logging for OM.")
  private boolean rocksdbLogEnabled;

  @Config(key = "hadoop.hdds.db.rocksdb.logging.level",
      type = ConfigType.STRING,
      defaultValue = "INFO",
      tags = {OM, SCM, DATANODE},
      description = "OM RocksDB logging level (INFO/DEBUG/WARN/ERROR/FATAL)")
  private String rocksdbLogLevel;

  @Config(key = "hadoop.hdds.db.rocksdb.max.log.file.size",
      type = ConfigType.SIZE,
      defaultValue = "100MB",
      tags = {OM, SCM, DATANODE},
      description = "Maximum size of RocksDB application log file.")
  private long rocksdbMaxLogFileSize = 100 * 1024 * 1024;

  @Config(key = "hadoop.hdds.db.rocksdb.keep.log.file.num",
      type = ConfigType.INT,
      defaultValue = "10",
      tags = {OM, SCM, DATANODE},
      description = "Maximum number of RocksDB application log files.")
  private int rocksdbKeepLogFileNum = 10;

  @Config(key = "hadoop.hdds.db.rocksdb.writeoption.sync",
      type = ConfigType.BOOLEAN,
      defaultValue = "false",
      tags = {OM, SCM, DATANODE},
      description = "Enable/Disable Sync option. If true write will be " +
          "considered complete, once flushed to persistent storage. If false," +
          " writes are flushed asynchronously.")
  private boolean syncOption;

  @Config(key = "hadoop.hdds.db.rocksdb.WAL_ttl_seconds",
      type = ConfigType.LONG,
      defaultValue = "1200",
      tags = {OM, SCM, DATANODE},
      description = "The lifetime of WAL log files. Default 1200 seconds.")
  private long walTTL = 1200;

  @Config(key = "hadoop.hdds.db.rocksdb.WAL_size_limit_MB",
      type = ConfigType.SIZE,
      defaultValue = "0MB",
      tags = {OM, SCM, DATANODE},
      description = "The total size limit of WAL log files. Once the total log"
          + " file size exceeds this limit, the earliest files will be deleted."
          + "Default 0 means no limit.")
  private long walSizeLimit = 0;

  @Config(key = "hadoop.hdds.db.rocksdb.compaction.deletion.ratio",
      type = ConfigType.DOUBLE,
      defaultValue = "0",
      tags = {OM, SCM, DATANODE},
      description = "Request automatic compaction when the fraction of deletion tombstones in a newly created SST "
          + "reaches this ratio. Valid values are between 0 and 1; 0 disables the collector. "
          + "Applies to default DB profiles; explicit column family options and options files take precedence. "
          + "Does not flush tombstones from memtables or override disabled automatic compaction. Requires restart.")
  private double compactionDeletionRatio;

  @Config(key = "hadoop.hdds.db.rocksdb.compression",
      type = ConfigType.STRING,
      defaultValue = "SNAPPY",
      tags = {OM, SCM, DATANODE},
      description = "Compression of newly written SST files: NONE, SNAPPY, LZ4 or ZSTD. ZSTD may be followed by a "
          + "level from 1 to 22, e.g. ZSTD:3. Existing files keep their compression until a compaction rewrites them. "
          + "Applies to default DB profiles; explicit column family options and options files take precedence. "
          + "Requires restart.")
  private String compression = "SNAPPY";

  @Config(key = "hadoop.hdds.db.rocksdb.bottommost.compression",
      type = ConfigType.STRING,
      defaultValue = "",
      tags = {OM, SCM, DATANODE},
      description = "Compression of newly written SST files in the bottommost level, which holds most of the data. "
          + "Takes the same values as hadoop.hdds.db.rocksdb.compression, which is used if this is empty.")
  private String bottommostCompression = "";

  @PostConstruct
  public void validate() {
    Preconditions.checkArgument(compactionDeletionRatio >= 0 && compactionDeletionRatio <= 1,
        "hadoop.hdds.db.rocksdb.compaction.deletion.ratio must be between 0 and 1 inclusive: %s",
        compactionDeletionRatio);
    try {
      getCompression();
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid hadoop.hdds.db.rocksdb.compression or "
          + "hadoop.hdds.db.rocksdb.bottommost.compression: " + e.getMessage(), e);
    }
  }

  public RocksDBCompression getCompression() {
    return RocksDBCompression.parse(compression, bottommostCompression);
  }

  public double getCompactionDeletionRatio() {
    return compactionDeletionRatio;
  }

  public void setRocksdbLoggingEnabled(boolean enabled) {
    this.rocksdbLogEnabled = enabled;
  }

  public boolean isRocksdbLoggingEnabled() {
    return rocksdbLogEnabled;
  }

  public void setRocksdbLogLevel(String level) {
    this.rocksdbLogLevel = level;
  }

  public String getRocksdbLogLevel() {
    return rocksdbLogLevel;
  }

  public void setSyncOption(boolean enabled) {
    this.syncOption = enabled;
  }

  public boolean getSyncOption() {
    return syncOption;
  }

  public void setWalTTL(long ttl) {
    this.walTTL = ttl;
  }

  public long getWalTTL() {
    return walTTL;
  }

  public void setWalSizeLimit(long limit) {
    this.walSizeLimit = limit;
  }

  public long getWalSizeLimit() {
    return walSizeLimit;
  }

  public void setMaxLogFileSize(long fileSize) {
    rocksdbMaxLogFileSize = fileSize;
  }

  public long getMaxLogFileSize() {
    return rocksdbMaxLogFileSize;
  }

  public void setKeepLogFileNum(int fileNum) {
    rocksdbKeepLogFileNum = fileNum;
  }

  public int getKeepLogFileNum() {
    return rocksdbKeepLogFileNum;
  }
}
