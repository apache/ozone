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

package org.apache.hadoop.ozone.om.response.key;

import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.util.List;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;

/**
 * Response for S3 RenameObject in a FILE_SYSTEM_OPTIMIZED bucket. Besides moving the file, it writes the parent
 * directories created for the destination and moves the replaced destination file, if any, to the deleted table.
 */
public class OMObjectRenameResponseWithFSO extends OMKeyRenameResponseWithFSO {

  private final long volumeId;
  private final List<OmDirectoryInfo> missingParentInfos;
  private final OmKeyInfo replacedKey;
  private final OmBucketInfo bucketInfo;

  /**
   * @param missingParentInfos parent directories of the destination to create
   * @param replacedKey the destination file that is replaced, with its full key name, null if there is none
   * @param bucketInfo the bucket with updated quota usage, null if it did not change, which implies that no
   *                   directory is created and no file is replaced
   */
  @SuppressWarnings("checkstyle:ParameterNumber")
  public OMObjectRenameResponseWithFSO(@Nonnull OMResponse omResponse, String fromDBKey, String toDBKey,
      @Nonnull OmKeyInfo renameKeyInfo, long volumeId, @Nonnull List<OmDirectoryInfo> missingParentInfos,
      OmKeyInfo replacedKey, OmBucketInfo bucketInfo, BucketLayout bucketLayout) {
    super(omResponse, fromDBKey, toDBKey, null, null, renameKeyInfo, bucketInfo, false, bucketLayout);
    this.volumeId = volumeId;
    this.missingParentInfos = missingParentInfos;
    this.replacedKey = replacedKey;
    this.bucketInfo = bucketInfo;
  }

  @Override
  public void addToDBBatch(OMMetadataManager omMetadataManager, BatchOperation batchOperation) throws IOException {
    super.addToDBBatch(omMetadataManager, batchOperation);

    for (OmDirectoryInfo parentDirInfo : missingParentInfos) {
      omMetadataManager.getDirectoryTable().putWithBatch(batchOperation, omMetadataManager.getOzonePathKey(volumeId,
          bucketInfo.getObjectID(), parentDirInfo.getParentObjectID(), parentDirInfo.getName()), parentDirInfo);
    }
    // An empty key has no blocks to reclaim. The entry is keyed by the transaction, as key commit does for the key it
    // overwrites: the object ID of the replaced file comes back to this name if an overwrite of it commits later.
    if (replacedKey != null && !OmKeyInfo.isKeyEmpty(replacedKey)) {
      final long updateId = getRenameKeyInfo().getUpdateID();
      String dbDeletedKey = omMetadataManager.getOzoneDeletePathKey(
          OmUtils.getObjectIdFromTxId(omMetadataManager.getOmEpoch(), updateId), omMetadataManager.getOzoneKey(
              replacedKey.getVolumeName(), replacedKey.getBucketName(), replacedKey.getKeyName()));
      omMetadataManager.getDeletedTable().putWithBatch(batchOperation, dbDeletedKey, OmUtils.prepareKeyForDelete(
          bucketInfo.getObjectID(), replacedKey.withCommittedKeyDeletedFlag(true), updateId));
    }
  }
}
