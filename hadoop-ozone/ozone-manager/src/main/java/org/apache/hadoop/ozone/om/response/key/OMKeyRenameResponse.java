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
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmCompletedRequestInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.WithObjectID;
import org.apache.hadoop.ozone.om.request.OMClientRequestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;

/**
 * Response for RenameKey request.
 */
public class OMKeyRenameResponse extends OmKeyResponse {

  private String fromKeyName;
  private String toKeyName;
  private OmKeyInfo renameKeyInfo;

  public OMKeyRenameResponse(@Nonnull OMResponse omResponse,
      String fromKeyName, String toKeyName, @Nonnull OmKeyInfo renameKeyInfo) {
    super(omResponse);
    this.fromKeyName = fromKeyName;
    this.toKeyName = toKeyName;
    this.renameKeyInfo = renameKeyInfo;
  }

  public OMKeyRenameResponse(@Nonnull OMResponse omResponse, String fromKeyName,
      String toKeyName, @Nonnull OmKeyInfo renameKeyInfo,
      BucketLayout bucketLayout) {
    super(omResponse, bucketLayout);
    this.fromKeyName = fromKeyName;
    this.toKeyName = toKeyName;
    this.renameKeyInfo = renameKeyInfo;
  }

  /**
   * For when the request is not successful.
   * For a successful request, the other constructor should be used.
   */
  public OMKeyRenameResponse(@Nonnull OMResponse omResponse,
                             @Nonnull BucketLayout bucketLayout) {
    super(omResponse, bucketLayout);
    checkStatusNotOK();
  }

  @Override
  public void addToDBBatch(OMMetadataManager omMetadataManager,
      BatchOperation batchOperation) throws IOException {
    String volumeName = renameKeyInfo.getVolumeName();
    String bucketName = renameKeyInfo.getBucketName();
    String fromDbKey = omMetadataManager
        .getOzoneKey(volumeName, bucketName, fromKeyName);
    omMetadataManager.getKeyTable(getBucketLayout())
        .deleteWithBatch(batchOperation, fromDbKey);
    omMetadataManager.getKeyTable(getBucketLayout())
        .putWithBatch(batchOperation,
            omMetadataManager.getOzoneKey(volumeName, bucketName, toKeyName),
            renameKeyInfo);

    addToSnapshotRenamedTable(omMetadataManager, batchOperation, renameKeyInfo,
        omMetadataManager.getKeyTable(getBucketLayout()), fromDbKey);

    // Add to completed requests table.
    omMetadataManager.getCompletedRequestInfoTable()
        .putWithBatch(batchOperation, renameKeyInfo.getUpdateID(),
            getCompletedRequestInfo(renameKeyInfo.getUpdateID()));
  }

  /**
   * If the bucket is in snapshot scope and this is the first rename of the object since the latest snapshot,
   * records {@code fromDbKey} as the object's name in that snapshot in snapshotRenamedTable.
   */
  static void addToSnapshotRenamedTable(OMMetadataManager omMetadataManager, BatchOperation batchOperation,
      OmKeyInfo renameKeyInfo, Table<String, ? extends WithObjectID> fromTable, String fromDbKey) throws IOException {
    if (!OMClientRequestUtils.isSnapshotBucket(omMetadataManager, renameKeyInfo)) {
      return;
    }
    String renameDbKey = omMetadataManager.getRenameKey(
        renameKeyInfo.getVolumeName(), renameKeyInfo.getBucketName(), renameKeyInfo.getObjectID());
    if (omMetadataManager.getSnapshotRenamedTable().get(renameDbKey) != null) {
      return;
    }
    // The read above does not see a put made earlier in the same batch. If an earlier rename of this object is in
    // the batch, the committed DB does not hold the object at fromDbKey, and this rename must not replace the name
    // that rename recorded.
    WithObjectID committed = fromTable.getSkipCache(fromDbKey);
    if (committed != null && committed.getObjectID() == renameKeyInfo.getObjectID()) {
      omMetadataManager.getSnapshotRenamedTable().putWithBatch(batchOperation, renameDbKey, fromDbKey);
    }
  }

  public OmKeyInfo getRenameKeyInfo() {
    return renameKeyInfo;
  }

  public String getFromKeyName() {
    return fromKeyName;
  }

  public String getToKeyName() {
    return toKeyName;
  }

  protected String getFromKeyNameInRequest() {
    return fromKeyName;
  }

  protected String getToKeyNameInRequest() {
    return toKeyName;
  }

  protected OmCompletedRequestInfo getCompletedRequestInfo(long trxnLogIndex) {
    String fromKeyNameInRequest = getFromKeyNameInRequest();
    String toKeyNameInRequest = getToKeyNameInRequest();
    return OmCompletedRequestInfo.newBuilder()
        .setTrxLogIndex(trxnLogIndex)
        .setCmdType(Type.RenameKey)
        .setCreationTime(System.currentTimeMillis())
        .setVolumeName(renameKeyInfo.getVolumeName())
        .setBucketName(renameKeyInfo.getBucketName())
        .setKeyName(fromKeyNameInRequest)
        .setOpArgs(new OmCompletedRequestInfo.OperationArgs.RenameKeyArgs(toKeyNameInRequest))
        .build();
  }
}
