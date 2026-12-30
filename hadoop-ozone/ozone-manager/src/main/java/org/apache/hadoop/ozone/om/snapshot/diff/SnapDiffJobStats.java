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

package org.apache.hadoop.ozone.om.snapshot.diff;

import java.util.StringJoiner;

/**
 * Per-job statistics of one optimized snapshot diff job: delta SST size, time per stage, diff mode, keys iterated,
 * random lookups, {@code updateID} gating, classified entries and deleted children that were skipped.
 *
 * <p>A job runs its stages sequentially on one executor thread, so an instance is not thread safe. The values are
 * logged as one summary line when the job ends and are rolled up into the aggregate snapshot diff metrics.
 */
public final class SnapDiffJobStats {

  /** A statistic of a snapshot diff job. A timer is recorded in milliseconds, anything else is a count. */
  public enum Stat {
    DAG_DIFFS("NumSnapDiffDagDiffs", "Table scan stages that used the delta SST files computed from the DAG", false),
    FULL_DIFFS("NumSnapDiffFullDiffs", "Table scan stages that used a full diff", false),
    FULL_DIFF_FALLBACKS("NumSnapDiffFullDiffFallbacks",
        "Table scan stages that fell back to a full diff because the DAG diff was not available", false),
    DELTA_SST_FILES("SnapDiffDeltaSstFiles", "Delta SST files found between the snapshots", false),
    DELTA_SST_BYTES("SnapDiffDeltaSstBytes", "Total size in bytes of the delta SST files", false),
    DELTA_KEYS_ITERATED("SnapDiffDeltaKeysIterated", "Keys iterated from the delta SST files", false),
    TABLE_ROWS_SCANNED("SnapDiffTableRowsScanned", "Table rows iterated in full table scans", false),
    RANDOM_LOOKUPS("SnapDiffRandomLookups", "Keys looked up in the snapshot tables with multi get", false),
    UPDATE_ID_CANDIDATES("SnapDiffUpdateIdCandidates",
        "To-side rows of a full diff identified as diff candidates through updateID gating", false),
    UPDATE_ID_GATED_OUT("SnapDiffUpdateIdGatedOutRows",
        "To-side rows of a full diff skipped because the updateID gate excluded them", false),
    CREATE_ENTRIES("SnapDiffCreateEntries", "Objects classified as created", false),
    DELETE_ENTRIES("SnapDiffDeleteEntries", "Objects classified as deleted", false),
    MODIFY_ENTRIES("SnapDiffModifyEntries", "Objects classified as modified", false),
    RENAME_ENTRIES("SnapDiffRenameEntries", "Objects classified as renamed", false),
    CHILD_DELETES_AVOIDED("SnapDiffChildDeletesAvoided",
        "Deletes left out of the report because an ancestor directory is deleted", false),
    UNRESOLVED_ENTRIES_DROPPED("SnapDiffUnresolvedEntriesDropped",
        "Report entries dropped because their path could not be resolved", false),
    DIFF_ENTRIES("SnapDiffEntries", "Entries in the final report", false),
    JOB_TIME_MS("SnapDiffJobTimeMs", "Total time of a snapshot diff job", true),
    DELTA_FILES_MS("SnapDiffDeltaFilesTimeMs", "Time to compute the delta SST files, DAG walk included", true),
    SCAN_FILE_MS("SnapDiffScanFileTimeMs",
        "Time of the file or key table scan stage, delta SST files computation included", true),
    SCAN_DIRECTORY_MS("SnapDiffScanDirectoryTimeMs",
        "Time of the directory table scan stage, delta SST files computation included", true),
    CLASSIFY_MS("SnapDiffClassifyTimeMs", "Time of the merge join classify stage", true),
    RESOLVE_DELETES_MS("SnapDiffResolveDeletesTimeMs", "Time to filter and resolve the deletes", true),
    RESOLVE_PATHS_MS("SnapDiffResolvePathsTimeMs", "Time to resolve the paths of the report entries", true),
    ORDER_MS("SnapDiffOrderTimeMs", "Time to order the report entries by dependency", true);

    private final String metricName;
    private final String description;
    private final boolean timer;

    Stat(String metricName, String description, boolean timer) {
      this.metricName = metricName;
      this.description = description;
      this.timer = timer;
    }

    public String getMetricName() {
      return metricName;
    }

    public String getDescription() {
      return description;
    }

    public boolean isTimer() {
      return timer;
    }
  }

  private final long[] values = new long[Stat.values().length];
  private final boolean[] recorded = new boolean[Stat.values().length];

  /** Adds {@code delta} to {@code stat}; a timer that is never added to is not recorded. */
  public void add(Stat stat, long delta) {
    values[stat.ordinal()] += delta;
    recorded[stat.ordinal()] = true;
  }

  public long get(Stat stat) {
    return values[stat.ordinal()];
  }

  /** Returns whether {@code stat} was added to, so that a stage that did not run is not reported as 0 ms. */
  public boolean isRecorded(Stat stat) {
    return recorded[stat.ordinal()];
  }

  /** Returns the recorded values as {@code name=value} pairs for the job summary log. */
  public String summary() {
    StringJoiner joiner = new StringJoiner(", ");
    for (Stat stat : Stat.values()) {
      if (recorded[stat.ordinal()]) {
        joiner.add(stat.getMetricName() + "=" + values[stat.ordinal()]);
      }
    }
    return joiner.toString();
  }
}
