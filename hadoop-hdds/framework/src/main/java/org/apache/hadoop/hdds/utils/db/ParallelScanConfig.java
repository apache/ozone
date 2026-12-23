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

import com.google.common.annotations.VisibleForTesting;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigTag;
import org.apache.hadoop.hdds.conf.ConfigType;
import org.apache.hadoop.hdds.conf.PostConstruct;

/**
 * Configuration for {@link RDBParallelScanner}. Disabled by default.
 */
@ConfigGroup(prefix = "ozone.metadata.db.parallel.scan")
public class ParallelScanConfig {

  public static final ParallelScanConfig DISABLED = new ParallelScanConfig();

  @Config(key = Keys.ENABLED,
      defaultValue = "false",
      type = ConfigType.BOOLEAN,
      tags = {ConfigTag.OZONE, ConfigTag.OM, ConfigTag.SCM, ConfigTag.RECON,
          ConfigTag.STORAGE, ConfigTag.PERFORMANCE},
      description = "Enable snapshot-consistent multi-threaded RocksDB table scans via "
          + "Table#parallelScan. When disabled, parallelScan falls back to a "
          + "single-threaded scan.")
  private boolean enabled;

  @Config(key = Keys.MAX_THREADS,
      defaultValue = "4",
      type = ConfigType.INT,
      tags = {ConfigTag.OZONE, ConfigTag.OM, ConfigTag.SCM, ConfigTag.RECON,
          ConfigTag.STORAGE, ConfigTag.PERFORMANCE},
      description = "Maximum number of worker threads used by a single Table#parallelScan "
          + "invocation when ozone.metadata.db.parallel.scan.enabled is true.")
  private int maxThreads = 4;

  public ParallelScanConfig() {
  }

  @VisibleForTesting
  public ParallelScanConfig(boolean enabled, int maxThreads) {
    this.enabled = enabled;
    this.maxThreads = maxThreads;
  }

  @PostConstruct
  void validate() {
    maxThreads = Math.max(1, maxThreads);
  }

  public boolean isEnabled() {
    return enabled;
  }

  public int getMaxThreads() {
    return maxThreads;
  }

  /** @return min(requested, splits, cap), at least 1. */
  int parallelism(int requested, int splits) {
    if (!enabled) {
      return 1;
    }
    return Math.max(1, Math.min(Math.min(requested, splits), maxThreads));
  }

  /**
   * String keys for tests and grep.
   */
  public static final class Keys {
    public static final String ENABLED = "ozone.metadata.db.parallel.scan.enabled";
    public static final String MAX_THREADS = "ozone.metadata.db.parallel.scan.max.threads";

    private Keys() {
    }
  }
}
