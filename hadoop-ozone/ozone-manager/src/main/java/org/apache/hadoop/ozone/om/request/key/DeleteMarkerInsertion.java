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

package org.apache.hadoop.ozone.om.request.key;

import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;

/**
 * What inserting a delete marker changed, for the response to write out.
 *
 * <p>Produced by {@link OMKeyRequest#insertDeleteMarker}, which has already
 * applied the records to the table cache. The namespace it adds is left to
 * the caller to apply to the bucket, once every marker of the request is in:
 * the bucket is the cached instance, so counting a marker of a batch that
 * then fails would persist with the next write to it. A response only has to
 * put the same records into its WriteBatch.
 */
public final class DeleteMarkerInsertion {

  private final OmKeyInfo deleteMarker;
  private final String objectKey;
  private final String demotedVersionKey;
  private final OmKeyInfo demotedVersion;
  private final long addedNamespace;
  private final String fencedOpenKeyName;
  private final OmKeyInfo fencedOpenKey;

  @SuppressWarnings("checkstyle:ParameterNumber")
  DeleteMarkerInsertion(OmKeyInfo deleteMarker, String objectKey,
      String demotedVersionKey, OmKeyInfo demotedVersion,
      long addedNamespace, String fencedOpenKeyName, OmKeyInfo fencedOpenKey) {
    this.deleteMarker = deleteMarker;
    this.objectKey = objectKey;
    this.demotedVersionKey = demotedVersionKey;
    this.demotedVersion = demotedVersion;
    this.addedNamespace = addedNamespace;
    this.fencedOpenKeyName = fencedOpenKeyName;
    this.fencedOpenKey = fencedOpenKey;
  }

  /** Namespace the marker takes, not yet applied to the bucket. */
  public long getAddedNamespace() {
    return addedNamespace;
  }

  /** The marker that becomes the key's current version. */
  public OmKeyInfo getDeleteMarker() {
    return deleteMarker;
  }

  /** keyTable dbKey the marker takes. */
  public String getObjectKey() {
    return objectKey;
  }

  /**
   * versionedKeyTable dbKey the superseded version moves to, or null when the
   * key had no current version.
   */
  public String getDemotedVersionKey() {
    return demotedVersionKey;
  }

  public OmKeyInfo getDemotedVersion() {
    return demotedVersion;
  }

  /** openKeyTable dbKey of the fenced hsync open key, or null when the superseded version had none. */
  public String getFencedOpenKeyName() {
    return fencedOpenKeyName;
  }

  /** The superseded version's hsync open key, marked deleted, without the blocks the kept version references. */
  public OmKeyInfo getFencedOpenKey() {
    return fencedOpenKey;
  }
}
