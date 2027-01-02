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

package org.apache.hadoop.ozone.recon.api.types;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Pending deletion data of a single bucket, taken from the bucketTable of the OM DB copy held by Recon.
 * The values are the snapshotUsedBytes and snapshotUsedNamespace of the bucket, which OM tracks for keys and
 * directories that are deleted but not yet purged. Bytes are replicated sizes.
 */
public class BucketPendingDeletion {
  @JsonProperty("volumeName")
  private final String volumeName;
  @JsonProperty("bucketName")
  private final String bucketName;
  @JsonProperty("pendingDeletionBytes")
  private final long pendingDeletionBytes;
  @JsonProperty("pendingDeletionNamespace")
  private final long pendingDeletionNamespace;

  public BucketPendingDeletion(String volumeName, String bucketName, long pendingDeletionBytes,
      long pendingDeletionNamespace) {
    this.volumeName = volumeName;
    this.bucketName = bucketName;
    this.pendingDeletionBytes = pendingDeletionBytes;
    this.pendingDeletionNamespace = pendingDeletionNamespace;
  }

  public String getVolumeName() {
    return volumeName;
  }

  public String getBucketName() {
    return bucketName;
  }

  public long getPendingDeletionBytes() {
    return pendingDeletionBytes;
  }

  public long getPendingDeletionNamespace() {
    return pendingDeletionNamespace;
  }
}
