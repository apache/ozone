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

package org.apache.hadoop.ozone.recon.chatbot.agent;

import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_ENTITY_PATH;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_NAMESPACE_USAGE_FILES;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_NAMESPACE_USAGE_REPLICA;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_NAMESPACE_USAGE_SORT_SUB_PATHS;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_OPEN_KEY_INCLUDE_FSO;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_OPEN_KEY_INCLUDE_NON_FSO;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_BUCKET;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_COMPONENT;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_CONTAINER_ID;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_CONTAINER_SIZE;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_CONTAINER_STATE;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_CREATION_DATE;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_FILE_SIZE;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_FILTER;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_IP_ADDRESS;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_KEY_SIZE;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_LIMIT;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_MAX_CONTAINER_ID;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_MIN_CONTAINER_ID;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_REPLICATION_TYPE;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_START_PREFIX;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_UUID;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_VOLUME;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.ozone.recon.chatbot.llm.LLMClient.ToolSpec;

/**
 * Builds native LLM tool specifications (names, descriptions, parameters).
 * Descriptions are semantic (when to use / not use) and complement recon-tool-semantics.md.
 */
@Singleton
public class LlmToolSpecFactory {

  private static final String LIMIT_PARAM_DESCRIPTION =
      "Maximum records to return. Optional. Default 1000. Accepted 1-1000; larger values are reduced to 1000.";

  private final List<ToolSpec> toolSpecs;

  @Inject
  public LlmToolSpecFactory() {
    this.toolSpecs = Collections.unmodifiableList(buildToolSpecs());
  }

  public List<ToolSpec> getToolSpecs() {
    return toolSpecs;
  }

  private List<ToolSpec> buildToolSpecs() {
    List<ToolSpec> specs = new ArrayList<>();
    Map<String, Object> limitOnly = paramMap(RECON_QUERY_LIMIT, "integer");
    addClusterAndContainerToolSpecs(specs, limitOnly);
    addKeyToolSpecs(specs, limitOnly);
    addVolumeUtilizationAndNamespaceToolSpecs(specs, limitOnly);
    addDatanodeSyncAndPendingToolSpecs(specs, limitOnly);
    return specs;
  }

  private void addClusterAndContainerToolSpecs(List<ToolSpec> specs, Map<String, Object> limitOnly) {
    specs.add(createSpec("api_v1_clusterState",
        "Cluster-wide storage, pipeline, container, and key aggregates. Use for: overall health, capacity, "
            + "how much storage is used. Not for: per-datanode detail (api_v1_datanodes) or listing keys "
            + "(api_v1_keys_listKeys). Returns: capacity, usage, pipeline/container/key counts. Notes: one snapshot.",
        null));

    specs.add(createSpec("api_v1_datanodes",
        "Live datanode inventory with state and storage reports. Use for: node health, datanode counts, "
            + "DEAD nodes. Not for: decommission progress (api_v1_datanodes_decommission_info) or replica history "
            + "(api_v1_containers_replicaHistory). Returns: hostname, state, storage metadata. Notes: all datanodes.",
        null));

    specs.add(createSpec("api_v1_pipelines",
        "SCM pipeline list with leaders, members, and state. Use for: pipeline status, leaders, pipeline counts. "
            + "Not for: cluster overview only (api_v1_clusterState). Returns: pipeline records. Notes: all pipelines.",
        null));

    specs.add(createSpec("api_v1_containers",
        "Container inventory with ids, key counts, and pipelines (up to limit). Use for: list containers, sample "
            + "inventory. Not for: unhealthy/missing/deleted/mismatch views (specialized container tools). "
            + "Returns: container list. Notes: max 1000 per call.",
        limitOnly));

    specs.add(createSpec("api_v1_containers_missing",
        "Containers SCM reports as missing (lost/unreachable). Use for: missing/lost containers. Not for: deleted "
            + "(api_v1_containers_deleted) or state-filtered unhealthy lists (api_v1_containers_unhealthy_state). "
            + "Returns: missing container list. Notes: distinct from EMPTY_MISSING state filter.",
        limitOnly));

    specs.add(createSpec("api_v1_containers_unhealthy",
        "Unhealthy containers across all states with aggregate counts. Use for: broad unhealthy/replication "
            + "problems without naming one state. Not for: one specific state (api_v1_containers_unhealthy_state). "
            + "Returns: unhealthy container samples and counts by state. Notes: use state tool for one category.",
        paramMap(RECON_QUERY_LIMIT, "integer", RECON_QUERY_MAX_CONTAINER_ID, "integer",
            RECON_QUERY_MIN_CONTAINER_ID, "integer")));

    Map<String, Object> unhealthyStateParams = paramMap(
        RECON_QUERY_CONTAINER_STATE, "string", RECON_QUERY_LIMIT, "integer",
        RECON_QUERY_MAX_CONTAINER_ID, "integer", RECON_QUERY_MIN_CONTAINER_ID, "integer");
    specs.add(createSpec("api_v1_containers_unhealthy_state",
        "Unhealthy containers filtered to one SCM state. Use for: under-replicated, missing, or other named "
            + "unhealthy state. Not for: all unhealthy types combined (api_v1_containers_unhealthy). Returns: "
            + "containers in that state. Notes: state required; invalid state fails at endpoint.",
        unhealthyStateParams,
        Collections.singletonList(RECON_QUERY_CONTAINER_STATE)));

    specs.add(createSpec("api_v1_containers_deleted",
        "Containers deleted in SCM. Use for: deleted or removed containers. Not for: missing containers "
            + "(api_v1_containers_missing). Returns: deleted container list. Notes: SCM deletion view.",
        limitOnly));

    Map<String, Object> mismatchParams = paramMap(
        RECON_QUERY_LIMIT, "integer", RECON_QUERY_FILTER, "string");
    specs.add(createSpec("api_v1_containers_mismatch",
        "OM/SCM container metadata gaps. Use for: mismatch, inconsistent containers, missing in OM or SCM. "
            + "Not for: deleted-in-SCM-only view (api_v1_containers_mismatch_deleted). Returns: discrepancy list. "
            + "Notes: missingIn defaults to SCM.",
        mismatchParams));

    specs.add(createSpec("api_v1_containers_mismatch_deleted",
        "Containers deleted in SCM but still in OM. Use for: stale OM records after SCM delete. Not for: general "
            + "mismatch (api_v1_containers_mismatch). Returns: container discrepancy list. Notes: reconciliation view.",
        limitOnly));

    specs.add(createSpec("api_v1_containers_quasiClosed",
        "Quasi-closed containers in transitional closure. Use for: quasi-closed container questions only. "
            + "Not for: general container list (api_v1_containers). Returns: quasi-closed container list. "
            + "Notes: optional minContainerId bound.",
        paramMap(RECON_QUERY_LIMIT, "integer", RECON_QUERY_MIN_CONTAINER_ID, "integer")));

    specs.add(createSpec("api_v1_containers_keys",
        "Lists the keys that store data in one container (container-to-key mapping). Use for: which keys live in "
            + "container N, data affected if container N is missing. Not for: listing containers (api_v1_containers), "
            + "keys by path (api_v1_keys_listKeys). Returns: totalCount, lastKey, keys with path/size/versions/"
            + "blockIds. Notes: unknown container id gives totalCount 0; page may be partial.",
        linkedParams(RECON_QUERY_CONTAINER_ID, prop("integer", describeParam(RECON_QUERY_CONTAINER_ID, "integer")),
            RECON_QUERY_LIMIT, limitParam()),
        Collections.singletonList(RECON_QUERY_CONTAINER_ID)));

    specs.add(createSpec("api_v1_containers_replicaHistory",
        "Replica placement history Recon has recorded for one container. Use for: which datanodes held replicas, "
            + "replica timeline. Not for: live health checks (api_v1_containers_unhealthy*). Returns: datanodeUuid, "
            + "datanodeHost, firstSeenTime, lastSeenTime, lastBcsId, state, dataChecksum. Notes: unknown container "
            + "returns []; times are epoch ms.",
        linkedParams(RECON_QUERY_CONTAINER_ID, prop("integer", describeParam(RECON_QUERY_CONTAINER_ID, "integer"))),
        Collections.singletonList(RECON_QUERY_CONTAINER_ID)));

    specs.add(createSpec("api_v1_containers_unhealthy_export",
        "Lists unhealthy-container export jobs; does not start an export. Use for: unhealthy export job status, "
            + "is the export finished, queued jobs. Not for: listing unhealthy containers "
            + "(api_v1_containers_unhealthy) or starting/downloading an export (not available). Returns: jobId, state, "
            + "status, submittedAt, progressPercent, queuePosition, startedAt, completedAt, estimatedTotal, "
            + "totalRecords, fileName. Notes: Standard Mode only (not Code Mode); read-only; do not relay server "
            + "file paths.",
        null));
  }

  private void addKeyToolSpecs(List<ToolSpec> specs, Map<String, Object> limitOnly) {
    Map<String, Object> openKeysParams = paramMap(
        RECON_QUERY_LIMIT, "integer", RECON_QUERY_START_PREFIX, "string",
        RECON_OPEN_KEY_INCLUDE_FSO, "boolean", RECON_OPEN_KEY_INCLUDE_NON_FSO, "boolean");
    specs.add(createSpec("api_v1_keys_open",
        "Open (uncommitted) keys for active writes. Use for: open, in-progress, or unfinished uploads. "
            + "Not for: committed file listings (api_v1_keys_listKeys) or counts only (api_v1_keys_open_summary). "
            + "Returns: open key records. Notes: set includeFso/includeNonFso for bucket layout.",
        openKeysParams));

    specs.add(createSpec("api_v1_keys_open_summary",
        "Aggregate open-key counts cluster-wide. Use for: how many open keys without listing each. "
            + "Not for: listing open keys (api_v1_keys_open). Returns: summary counts. Notes: pairs with clusterState.",
        null));

    specs.add(createSpec("api_v1_keys_open_mpu_summary",
        "Summary of open multipart upload (MPU) keys. Use for: MPU or incomplete multipart uploads. "
            + "Not for: non-MPU open keys (api_v1_keys_open_summary). Returns: MPU open-key summary. "
            + "Notes: aggregate only; no tool lists only MPU keys (api_v1_keys_open has no MPU filter).",
        null));

    specs.add(createSpec("api_v1_keys_deletePending_summary",
        "Aggregate summary of keys marked for deletion. Use for: pending-delete counts/overview. "
            + "Not for: listing pending-delete keys (api_v1_keys_deletePending). Returns: summary totals. "
            + "Notes: cluster-wide aggregate only.",
        null));

    Map<String, Object> deletePendingParams = paramMap(
        RECON_QUERY_LIMIT, "integer", RECON_QUERY_START_PREFIX, "string");
    specs.add(createSpec("api_v1_keys_deletePending",
        "List keys pending deletion under an optional prefix. Use for: delete-pending/tombstoned files. "
            + "Not for: pending-delete directories (api_v1_keys_deletePending_dirs). Returns: key list. "
            + "Notes: optional startPrefix scopes results.",
        deletePendingParams));

    specs.add(createSpec("api_v1_keys_deletePending_dirs",
        "List directories pending deletion. Use for: pending-delete directory cleanup. Not for: pending-delete "
            + "files (api_v1_keys_deletePending). Returns: directory list. Notes: max limit applies.",
        paramMap(RECON_QUERY_LIMIT, "integer")));

    specs.add(createSpec("api_v1_keys_deletePending_dirs_summary",
        "Summary counts for directories pending deletion. Use for: directory pending-delete overview only. "
            + "Not for: listing dirs (api_v1_keys_deletePending_dirs). Returns: summary counts. "
            + "Notes: cluster-wide aggregate only.",
        null));

    Map<String, Object> listKeysParams = paramMap(
        RECON_QUERY_START_PREFIX, "string", RECON_QUERY_LIMIT, "integer",
        RECON_QUERY_REPLICATION_TYPE, "string", RECON_QUERY_CREATION_DATE, "string",
        RECON_QUERY_KEY_SIZE, "integer");
    specs.add(createSpec("api_v1_keys_listKeys",
        "List committed keys under a bucket-scoped prefix with optional filters. Use for: list files in bucket, "
            + "large keys, EC/RATIS keys. Not for: disk usage (api_v1_namespace_usage), open keys (api_v1_keys_open). "
            + "Returns: key metadata list. Notes: startPrefix required at /volume/bucket or deeper.",
        listKeysParams,
        Collections.singletonList(RECON_QUERY_START_PREFIX)));

    specs.add(createSpec("api_v1_keys_deletePending_buckets",
        "Buckets ranked by pending deletion bytes (replicated sizes). Use for: which bucket has most delete-pending "
            + "data. Not for: individual pending keys (api_v1_keys_deletePending). Returns: volumeName, bucketName, "
            + "pending byte counts. Notes: scans all delete-pending keys and directories on every call, so call it "
            + "at most once per question; can be slow on large clusters.",
        limitOnly));
  }

  private void addVolumeUtilizationAndNamespaceToolSpecs(List<ToolSpec> specs, Map<String, Object> limitOnly) {
    specs.add(createSpec("api_v1_volumes",
        "Ozone volume list (up to limit). Use for: list volumes, how many volumes exist. "
            + "Not for: buckets in a volume (api_v1_buckets). Returns: volume list. Notes: optional limit.",
        paramMap(RECON_QUERY_LIMIT, "integer")));

    specs.add(createSpec("api_v1_buckets",
        "Bucket list (up to limit), optionally filtered by volume. Use for: buckets in a volume, bucket inventory. "
            + "Not for: volume list (api_v1_volumes). Returns: bucket list. Notes: set volume when user names one.",
        paramMap(RECON_QUERY_VOLUME, "string", RECON_QUERY_LIMIT, "integer")));

    specs.add(createSpec("api_v1_task_status",
        "Recon background sync task status and delta lag. Use for: is Recon up to date, last sync time, task lag. "
            + "Not for: SCM snapshot download status (api_v1_triggerdbsync_scm_snapshot_status). Returns: task stats. "
            + "Notes: OM/SCM delta lag timestamps.",
        null));

    specs.add(createSpec("api_v1_utilization_fileCount",
        "File-count distribution by size tier (optional volume/bucket). Use for: small vs large file histogram. "
            + "Not for: listing files (api_v1_keys_listKeys). Returns: size-tier counts. Notes: fileSize is rounded "
            + "up to a bin; single-bin lookup only when volume, bucket, and fileSize are all set.",
        paramMap(RECON_QUERY_VOLUME, "string", RECON_QUERY_BUCKET, "string",
            RECON_QUERY_FILE_SIZE, "integer")));

    specs.add(createSpec("api_v1_utilization_containerCount",
        "Container-count distribution by size tier. Use for: container size histogram at cluster level. "
            + "Not for: container inventory (api_v1_containers). Returns: tier counts. "
            + "Notes: containerSize is bin bound.",
        paramMap(RECON_QUERY_CONTAINER_SIZE, "integer")));

    Map<String, Object> nsParams = paramMap(RECON_ENTITY_PATH, "string");
    List<String> pathRequired = Collections.singletonList(RECON_ENTITY_PATH);
    specs.add(createSpec("api_v1_namespace_summary",
        "Namespace metadata summary for a path. Use for: what is under this path (counts/overview). "
            + "Not for: disk usage totals (api_v1_namespace_usage) or file listing (api_v1_keys_listKeys). "
            + "Returns: path summary. Notes: path required.",
        nsParams, pathRequired));

    specs.add(createSpec("api_v1_namespace_usage",
        "Disk usage (du-style) for a path with optional sub-path breakdown. Use for: how much space, total size. "
            + "Not for: listing files (api_v1_keys_listKeys). Returns: usage totals and optional sub-paths. "
            + "Notes: sortSubPaths defaults true (top 30).",
        paramMap(RECON_ENTITY_PATH, "string", RECON_NAMESPACE_USAGE_FILES, "boolean",
            RECON_NAMESPACE_USAGE_REPLICA, "boolean", RECON_NAMESPACE_USAGE_SORT_SUB_PATHS, "boolean"),
        pathRequired));

    specs.add(createSpec("api_v1_namespace_quota",
        "Quota usage for a namespace path. Use for: quota limits and quota consumption. "
            + "Not for: general disk usage (api_v1_namespace_usage). Returns: quota usage. Notes: path required.",
        nsParams, pathRequired));

    specs.add(createSpec("api_v1_namespace_dist",
        "File size distribution under a namespace path. Use for: size histogram at a path. "
            + "Not for: listing keys (api_v1_keys_listKeys). Returns: distribution buckets. Notes: path required.",
        nsParams, pathRequired));

  }

  private void addDatanodeSyncAndPendingToolSpecs(List<ToolSpec> specs, Map<String, Object> limitOnly) {
    specs.add(createSpec("api_v1_triggerdbsync_scm_snapshot_status",
        "Read-only SCM DB snapshot sync status; does not start a sync. Use for: is SCM snapshot sync running, last "
            + "outcome. Not for: starting sync (no tool). Returns: status, phase, startedAt, finishedAt, durationMs, "
            + "cancelAllowed, lastError. Notes: 0 timestamps mean never; name contains trigger but call is read-only.",
        null));

    Map<String, Object> pendingDeletionParams = linkedParams(RECON_QUERY_COMPONENT,
        prop("string", describeParam(RECON_QUERY_COMPONENT, "string"), "scm"));
    specs.add(createSpec("api_v1_pendingDeletion",
        "Pending deletion backlog in SCM. Use for: how many blocks and bytes SCM has pending deletion. Not for: OM "
            + "backlog (api_v1_keys_deletePending_summary, api_v1_keys_deletePending_dirs_summary), datanode backlog "
            + "(not available) or per-bucket view (api_v1_keys_deletePending_buckets). Returns: totalBlocksize, "
            + "totalReplicatedBlockSize, totalBlocksCount. Notes: -1 values mean SCM could not be reached.",
        pendingDeletionParams,
        Collections.singletonList(RECON_QUERY_COMPONENT)));

    specs.add(createSpec("api_v1_datanodes_decommission_info",
        "Datanodes in DECOMMISSIONING with SCM metrics and container counts. Use for: which nodes decommissioning, "
            + "progress. Not for: all datanodes (api_v1_datanodes). Returns: DatanodesDecommissionInfo array with "
            + "datanodeDetails, metrics and containerCounts (a count per category, not container ids). "
            + "Notes: live SCM; excludes DECOMMISSIONED nodes.",
        null));

    specs.add(createSpec("api_v1_datanodes_decommission_info_datanode",
        "Decommission status for one datanode (uuid preferred over ipAddress). Use for: named decommissioning node. "
            + "Not for: full list (api_v1_datanodes_decommission_info). Returns: filtered DatanodesDecommissionInfo. "
            + "Notes: no match returns empty; need uuid or ipAddress.",
        linkedParams(RECON_QUERY_UUID, prop("string", describeParam(RECON_QUERY_UUID, "string")),
            RECON_QUERY_IP_ADDRESS, prop("string", describeParam(RECON_QUERY_IP_ADDRESS, "string"))),
        Collections.emptyList()));

    specs.add(createSpec("api_v1_features_disabledFeatures",
        "Recon features disabled in configuration. Use for: is heatmap disabled, which features are off. "
            + "Not for: cluster health (api_v1_clusterState). Returns: feature name strings. Notes: [] means none.",
        null));
  }

  private static Map<String, Object> linkedParams(Object... namePropPairs) {
    Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < namePropPairs.length; i += 2) {
      map.put((String) namePropPairs[i], namePropPairs[i + 1]);
    }
    return map;
  }

  private static Map<String, Object> prop(String type, String description, String... enumValues) {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("type", type);
    map.put("description", description);
    if (enumValues != null && enumValues.length > 0) {
      map.put("enum", Arrays.asList(enumValues));
    }
    return map;
  }

  private static Map<String, Object> limitParam() {
    return prop("integer", LIMIT_PARAM_DESCRIPTION);
  }

  private static Map<String, Object> paramMap(String... nameTypePairs) {
    Map<String, Object> params = new LinkedHashMap<>();
    for (int i = 0; i < nameTypePairs.length; i += 2) {
      String name = nameTypePairs[i];
      String type = nameTypePairs[i + 1];
      params.put(name, prop(type, describeParam(name, type), enumForParam(name)));
    }
    return params;
  }

  private static String describeParam(String name, String type) {
    switch (name) {
    case RECON_QUERY_LIMIT:
      return LIMIT_PARAM_DESCRIPTION;
    case RECON_ENTITY_PATH:
      return "Namespace path. Required on namespace_summary, namespace_usage, namespace_quota, and namespace_dist. "
          + "Accepted /volume, /volume/bucket, or deeper.";
    case RECON_QUERY_START_PREFIX:
      return "Key path prefix. Required on api_v1_keys_listKeys (at least /volume/bucket). "
          + "May narrow open-keys and delete-pending listings when not required. Accepted path starting with /.";
    case RECON_QUERY_CONTAINER_STATE:
      return "Unhealthy container SCM state. Required. No default. Accepted MISSING, EMPTY_MISSING, "
          + "UNDER_REPLICATED, OVER_REPLICATED, MIS_REPLICATED, ALL_REPLICAS_BAD, NEGATIVE_SIZE, REPLICA_MISMATCH.";
    case RECON_QUERY_FILTER:
      return "Which side lacks the container in OM/SCM mismatch. Optional. Default SCM. Accepted OM or SCM.";
    case RECON_QUERY_VOLUME:
      return "Volume name to scope the listing. Optional. Default all volumes in scope.";
    case RECON_QUERY_BUCKET:
      return "Bucket name to scope the listing. Optional. Default all buckets in scope.";
    case RECON_QUERY_REPLICATION_TYPE:
      return "Replication type filter for listKeys. Optional. Default no filter. Accepted RATIS or EC.";
    case RECON_QUERY_MAX_CONTAINER_ID:
      return "Upper bound container id (exclusive). Default 0 disables. When set, returns container ids strictly "
          + "less than this value (unhealthy listings). Accepted non-negative integer.";
    case RECON_QUERY_MIN_CONTAINER_ID:
      return "Lower bound container id (exclusive). Default 0 disables. When set without maxContainerId, returns "
          + "container ids strictly greater than this value. Accepted non-negative integer.";
    case RECON_QUERY_CONTAINER_ID:
      return "Container id to look up. Required for container-scoped tools. Accepted positive integer container id.";
    case RECON_OPEN_KEY_INCLUDE_FSO:
      return "Include open keys from FSO buckets. Optional. Default false. Accepted true or false.";
    case RECON_OPEN_KEY_INCLUDE_NON_FSO:
      return "Include open keys from OBS/legacy buckets. Optional. Default false. Accepted true or false.";
    case RECON_QUERY_CREATION_DATE:
      return "Filter keys created on or after this date. Optional. Default no filter. "
          + "Accepted format MM-dd-yyyy HH:mm:ss (matched created-on/after).";
    case RECON_QUERY_KEY_SIZE:
      return "Minimum key data size in bytes. Optional. Default 0 (no minimum). Accepted non-negative integer.";
    case RECON_QUERY_FILE_SIZE:
      return "File-count histogram bin selector in bytes. Default 0 returns all bins (optionally filtered by "
          + "volume/bucket). Recon rounds the value up to a bin upper bound; a single-bin result is returned only "
          + "when volume, bucket and fileSize are all set.";
    case RECON_QUERY_CONTAINER_SIZE:
      return "Container-count histogram bin upper bound in bytes. Optional. Default full distribution. "
          + "Accepted positive tier upper bound.";
    case RECON_NAMESPACE_USAGE_FILES:
      return "Include per-file breakdown in disk usage. Optional. Default false. Accepted true or false.";
    case RECON_NAMESPACE_USAGE_REPLICA:
      return "Include replicated sizes in disk usage. Optional. Default false. Accepted true or false.";
    case RECON_NAMESPACE_USAGE_SORT_SUB_PATHS:
      return "Sort sub-paths by size (top 30). Optional. Default true. Accepted true or false.";
    case RECON_QUERY_COMPONENT:
      return "Backlog component. Required. No default. Accepted scm (SCM block deletion, case-insensitive).";
    case RECON_QUERY_UUID:
      return "Datanode UUID. Optional. Default none. Accepted datanode UUID; preferred over ipAddress when both set.";
    case RECON_QUERY_IP_ADDRESS:
      return "Datanode hostname or IP. Optional. Default none. Accepted hostname or IP when uuid not given.";
    default:
      throw new IllegalStateException("Missing parameter description for " + name + " (" + type + ")");
    }
  }

  private static String[] enumForParam(String name) {
    if (RECON_QUERY_CONTAINER_STATE.equals(name)) {
      return new String[] {"MISSING", "EMPTY_MISSING", "UNDER_REPLICATED", "OVER_REPLICATED", "MIS_REPLICATED",
          "ALL_REPLICAS_BAD", "NEGATIVE_SIZE", "REPLICA_MISMATCH"};
    }
    if (RECON_QUERY_FILTER.equals(name)) {
      return new String[] {"OM", "SCM"};
    }
    if (RECON_QUERY_REPLICATION_TYPE.equals(name)) {
      return new String[] {"RATIS", "EC"};
    }
    return null;
  }

  private ToolSpec createSpec(String name, String description, Map<String, Object> params) {
    return createSpec(name, description, params, Collections.emptyList());
  }

  private ToolSpec createSpec(String name, String description, Map<String, Object> params,
                              List<String> required) {
    if (params == null) {
      params = new LinkedHashMap<>();
    }
    return new ToolSpec(name, description, params, required);
  }
}
