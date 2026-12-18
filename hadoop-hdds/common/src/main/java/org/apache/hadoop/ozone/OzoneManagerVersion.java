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

package org.apache.hadoop.ozone;

import static java.util.function.Function.identity;
import static java.util.stream.Collectors.toMap;

import java.util.Arrays;
import java.util.SortedMap;
import java.util.TreeMap;
import org.apache.hadoop.hdds.ComponentVersion;

/**
 * Versioning for Ozone Manager.
 */
public enum OzoneManagerVersion implements ComponentVersion {

  //////////////////////////////  //////////////////////////////

  DEFAULT_VERSION(0, "Initial version"),
  S3G_PERSISTENT_CONNECTIONS(1,
      "New S3G persistent connection support is present in OM."),
  ERASURE_CODED_STORAGE_SUPPORT(2, "OzoneManager version that supports"
      + "ECReplicationConfig"),
  OPTIMIZED_GET_KEY_INFO(3, "OzoneManager version that supports optimized"
      + " key lookups using cached container locations."),

  LIGHTWEIGHT_LIST_KEYS(4, "OzoneManager version that supports lightweight"
      + " listKeys API."),

  OBJECT_TAG(5, "OzoneManager version that supports object tags"),

  ATOMIC_REWRITE_KEY(6, "OzoneManager version that supports rewriting key as atomic operation"),
  HBASE_SUPPORT(7, "OzoneManager version that supports HBase integration"),
  LIGHTWEIGHT_LIST_STATUS(8, "OzoneManager version that supports lightweight"
      + " listStatus API."),

  S3_OBJECT_TAGGING_API(9, "OzoneManager version that supports S3 object tagging APIs, such as " +
      "PutObjectTagging, GetObjectTagging, and DeleteObjectTagging"),

  S3_PART_AWARE_GET(10, "OzoneManager version that supports S3 get for a specific multipart " +
                        "upload part number"),

  S3_LIST_MULTIPART_UPLOADS_PAGINATION(11,
      "OzoneManager version that supports S3 list multipart uploads API with pagination"),

  ATOMIC_CREATE_IF_NOT_EXISTS(12,
      "OzoneManager version that supports explicit create-if-not-exists key semantics"),
  S3_BUCKET_TAGGING_API(13,
      "OzoneManager version that supports S3 bucket tagging APIs, such as "
          + "PutBucketTagging, GetBucketTagging, and DeleteBucketTagging"),
  GET_FILE_STATUS_REJECTS_OBS(14,
      "OzoneManager version that rejects getFileStatus on OBJECT_STORE "
          + "buckets server-side, so file system clients no longer need the "
          + "client-side InfoBucket layout check"),
  LOOKUP_FILE_REJECTS_OBS(15,
      "OzoneManager version that rejects lookupFile on OBJECT_STORE buckets "
          + "server-side, so file system clients no longer need the "
          + "client-side InfoBucket layout check for getFileChecksum"),
  // Derived keys predate ZDU and are available before finalization.
  S3_DERIVED_KEY(16, "OzoneManager version that returns derived S3 signing keys for chunk verification"),
  // Conditional delete predates ZDU; pre-ZDU versions must not be added after 2.3.0 is released.
  CONDITIONAL_DELETE(17, "OzoneManager version that supports conditional key deletion"),
  CONDITIONAL_DELETE_KEYS(18, "OzoneManager version that supports expected ETags in DeleteKeys"),
  ZDU(100, "OzoneManager version that supports zero downtime upgrade"),
  LIST_STATUS_REJECTS_OBS(101,
      "OzoneManager version that rejects listStatus on OBJECT_STORE buckets "
          + "server-side when the request sets requireFileSystemLayout, so file "
          + "system clients no longer need the client-side InfoBucket layout "
          + "check for listStatus"),

  // Only operations included in the first release with version 102 may share it.
  // S3 volume context support added later needs a new version.
  S3_VOLUME_CONTEXT_RESOLUTION(102,
      "OzoneManager version that supports server-side S3 volume context resolution"),
  GET_KEY_INFO_REJECTS_OBS(103,
      "OzoneManager version that rejects getKeyInfo on OBJECT_STORE buckets "
          + "server-side when the request sets requireFileSystemLayout, so file "
          + "system clients no longer need the client-side InfoBucket layout "
          + "check for open"),
  S3_IF_NONE_MATCH_ETAG(104,
      "OzoneManager version that supports If-None-Match entity ETags for writes"),

  MULTIPART_PART_IV(105,
      "OzoneManager version that gives each multipart upload part in an "
          + "encrypted bucket its own IV"),

  RENAME_KEY_REJECTS_NON_FSO(106,
      "OzoneManager version that rejects renameKey on buckets that are not "
          + "FILE_SYSTEM_OPTIMIZED when the request sets requireFileSystemOptimized, "
          + "so file system clients no longer need the client-side InfoBucket "
          + "layout check for rename"),

  MULTIPART_PART_RENUMBERING(107,
      "OzoneManager version that numbers the parts of a completed multipart upload 1..N, "
          + "regardless of the part numbers used to upload them"),

  NON_RECURSIVE_DELETE_KEYS(108,
      "OzoneManager version that keeps the non-empty directories of an FSO bucket "
          + "when S3 Gateway deletes multiple keys"),
  UNKNOWN_VERSION(-1, "Used when a version cannot be deserialized to any version recognized by this" +
      " component, which may indicate it came from a component in a newer version");

  private static final SortedMap<Integer, OzoneManagerVersion> BY_VALUE =
      Arrays.stream(values())
          .collect(toMap(OzoneManagerVersion::serialize, identity(), (v1, v2) -> v1, TreeMap::new));

  public static final OzoneManagerVersion SOFTWARE_VERSION = BY_VALUE.get(BY_VALUE.lastKey());

  private final int version;
  private final String description;

  OzoneManagerVersion(int version, String description) {
    this.version = version;
    this.description = description;
  }

  @Override
  public String description() {
    return description;
  }

  @Override
  public int serialize() {
    return version;
  }

  /**
   * @param value The serialized version to convert.
   * @return The version corresponding to this serialized value, or {@link #UNKNOWN_VERSION} if no matching version is
   *    found.
   */
  public static OzoneManagerVersion deserialize(int value) {
    return BY_VALUE.getOrDefault(value, UNKNOWN_VERSION);
  }


  /**
   * @return The next version immediately following this one and excluding {@link #UNKNOWN_VERSION},
   *    or null if there is no such version.
   */
  @Override
  public OzoneManagerVersion nextVersion() {
    int nextOrdinal = ordinal() + 1;
    if (nextOrdinal >= values().length - 1) {
      return null;
    }
    return values()[nextOrdinal];
  }

  @Override
  public String toString() {
    return name() + " (" + serialize() + ")";
  }
}
