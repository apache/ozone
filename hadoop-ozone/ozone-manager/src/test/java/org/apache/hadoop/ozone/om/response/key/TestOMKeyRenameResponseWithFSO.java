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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.UUID;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.file.OMFileRequest;
import org.apache.hadoop.ozone.om.response.OMResponseTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests TestOMKeyRenameResponseWithFSO.
 */
public class TestOMKeyRenameResponseWithFSO extends TestOMKeyRenameResponse {
  @Override
  protected OmKeyInfo getOmKeyInfo(String keyName) {
    long bucketId = random.nextLong();
    return OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName, RatisReplicationConfig.getInstance(ONE))
        .setObjectID(bucketId + 100)
        .setParentObjectID(bucketId + 101)
        .build();
  }

  /**
   * Renames a directory twice in one batch in a snapshotted bucket. snapshotRenamedTable must keep the name the
   * directory has in the snapshot.
   */
  @Test
  public void testSecondDirectoryRenameInSameBatchKeepsSnapshotName() throws Exception {
    OMRequestTestUtils.addSnapshotToTable(volumeName, bucketName, "snap", omMetadataManager);
    OmKeyInfo fromDirInfo = getOmKeyInfo(UUID.randomUUID().toString());
    OmKeyInfo midDirInfo = getOmKeyInfo(fromDirInfo, UUID.randomUUID().toString());
    OmKeyInfo toDirInfo = getOmKeyInfo(fromDirInfo, UUID.randomUUID().toString());
    String dbFromKey = OMRequestTestUtils.addDirKeyToDirTable(false, OMFileRequest.getDirectoryInfo(fromDirInfo),
        volumeName, bucketName, txnLogId, omMetadataManager);

    getDirectoryRenameResponse(fromDirInfo, midDirInfo).addToDBBatch(omMetadataManager, batchOperation);
    getDirectoryRenameResponse(midDirInfo, toDirInfo).addToDBBatch(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    assertThat(omMetadataManager.getDirectoryTable().get(getDBKeyName(toDirInfo))).isNotNull();
    String renameDbKey = omMetadataManager.getRenameKey(volumeName, bucketName, toDirInfo.getObjectID());
    assertThat(omMetadataManager.getSnapshotRenamedTable().get(renameDbKey)).isEqualTo(dbFromKey);
  }

  /** An object rename records the name the file has in the snapshot, as the file system rename does. */
  @Test
  public void testObjectRenameRecordsSnapshotName() throws Exception {
    OMRequestTestUtils.addSnapshotToTable(volumeName, bucketName, "snap", omMetadataManager);
    OmKeyInfo fromKeyInfo = getOmKeyInfo(UUID.randomUUID().toString());
    String dbFromKey = addKeyToTable(fromKeyInfo);
    OmKeyInfo toKeyInfo = getOmKeyInfo(fromKeyInfo, "toKey");

    new OMObjectRenameResponseWithFSO(getOkRenameResponse(), dbFromKey, getDBKeyName(toKeyInfo), toKeyInfo,
        omMetadataManager.getVolumeId(volumeName), omBucketInfo.getObjectID(), Collections.emptyList(), null, null,
        getBucketLayout()).addToDBBatch(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    assertThat(omMetadataManager.getSnapshotRenamedTable().get(
        omMetadataManager.getRenameKey(volumeName, bucketName, toKeyInfo.getObjectID()))).isEqualTo(dbFromKey);
  }

  /**
   * Replacing a sibling key that shares the source's object ID and then renaming the destination again must keep the
   * source's snapshot name in snapshotRenamedTable regardless of whether both responses flush in the same batch or
   * whether the files have blocks or are empty.
   */
  @ParameterizedTest
  @CsvSource({"true, true", "true, false", "false, true", "false, false"})
  public void testObjectRenameReplaceThenRenameAgainKeepsSnapshotName(boolean sameBatch, boolean withBlocks)
      throws Exception {
    OMRequestTestUtils.addSnapshotToTable(volumeName, bucketName, "snap", omMetadataManager);
    long volumeId = omMetadataManager.getVolumeId(volumeName);
    OmBucketInfo bucket =
        omMetadataManager.getBucketTable().get(omMetadataManager.getBucketKey(volumeName, bucketName));
    OmKeyInfo keyA = getOmKeyInfo("keyA");
    OmKeyInfo keyB = getOmKeyInfo(keyA, "keyB");
    if (withBlocks) {
      addBlock(keyA, 100L, 1001L, 100L);
      addBlock(keyB, 100L, 1002L, 200L);
    }
    String dbKeyA = addKeyToTable(keyA);
    String dbKeyB = addKeyToTable(keyB);

    OmKeyInfo keyAAtB = keyA.toBuilder().setKeyName("keyB").setUpdateID(100L).build();
    OmKeyInfo keyAAtC = keyAAtB.toBuilder().setKeyName("keyC").setUpdateID(101L).build();
    String dbKeyC = getDBKeyName(keyAAtC);

    new OMObjectRenameResponseWithFSO(getOkRenameResponse(), dbKeyA, dbKeyB, keyAAtB, volumeId,
        bucket.getObjectID(), Collections.emptyList(), keyB, bucket, getBucketLayout())
        .addToDBBatch(omMetadataManager, batchOperation);
    if (!sameBatch) {
      omMetadataManager.getStore().commitBatchOperation(batchOperation);
      batchOperation.close();
      batchOperation = omMetadataManager.getStore().initBatchOperation();
    }
    new OMObjectRenameResponseWithFSO(getOkRenameResponse(), dbKeyB, dbKeyC, keyAAtC, volumeId,
        bucket.getObjectID(), Collections.emptyList(), null, null, getBucketLayout())
        .addToDBBatch(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    String renameDbKey = omMetadataManager.getRenameKey(volumeName, bucketName, keyA.getObjectID());
    assertThat(omMetadataManager.getSnapshotRenamedTable().get(renameDbKey)).isEqualTo(dbKeyA);
  }

  /**
   * Overwriting a snapshotted file (keeping its object ID while changing its blocks) and renaming it must record
   * the snapshot name whether or not the overwrite and rename flush in the same batch.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testOverwriteThenRenameKeepsSnapshotName(boolean sameBatch) throws Exception {
    OMRequestTestUtils.addSnapshotToTable(volumeName, bucketName, "snap", omMetadataManager);
    long volumeId = omMetadataManager.getVolumeId(volumeName);
    OmKeyInfo original = getOmKeyInfo("keyA");
    addBlock(original, 100L, 1001L, 100L);
    String dbKeyA = addKeyToTable(original);

    OmKeyInfo overwritten = getOmKeyInfo(original, "keyA");
    addBlock(overwritten, 100L, 1002L, 200L);
    omMetadataManager.getKeyTable(getBucketLayout()).putWithBatch(batchOperation, dbKeyA, overwritten);
    if (!sameBatch) {
      omMetadataManager.getStore().commitBatchOperation(batchOperation);
      batchOperation.close();
      batchOperation = omMetadataManager.getStore().initBatchOperation();
    }

    OmKeyInfo renamed = overwritten.toBuilder().setKeyName("keyB").setUpdateID(101L).build();
    new OMObjectRenameResponseWithFSO(getOkRenameResponse(), dbKeyA, getDBKeyName(renamed), renamed, volumeId,
        omBucketInfo.getObjectID(), Collections.emptyList(), null, null, getBucketLayout())
        .addToDBBatch(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    String renameDbKey = omMetadataManager.getRenameKey(volumeName, bucketName, original.getObjectID());
    assertThat(omMetadataManager.getSnapshotRenamedTable().get(renameDbKey)).isEqualTo(dbKeyA);
  }

  private static void addBlock(OmKeyInfo keyInfo, long containerId, long localId, long length) {
    Pipeline pipeline = Pipeline.newBuilder()
        .setState(Pipeline.PipelineState.OPEN)
        .setId(PipelineID.randomId())
        .setReplicationConfig(keyInfo.getReplicationConfig())
        .setNodes(new ArrayList<>())
        .build();
    OmKeyLocationInfo loc = new OmKeyLocationInfo.Builder()
        .setBlockID(new BlockID(containerId, localId))
        .setOffset(0L)
        .setLength(length)
        .setPipeline(pipeline)
        .build();
    keyInfo.appendNewBlocks(Collections.singletonList(loc), false);
  }

  /**
   * An object rename must flush missing parents with the IDs captured at apply time, even after bucket deletion.
   */
  @Test
  public void testObjectRenameFlushSucceedsAfterBucketDeletedInCache() throws Exception {
    long volumeId = omMetadataManager.getVolumeId(volumeName);
    long bucketId = volumeId + 1;
    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    OmBucketInfo bucket = OmBucketInfo.newBuilder().setVolumeName(volumeName).setBucketName(bucketName)
        .setBucketLayout(getBucketLayout()).setObjectID(bucketId).build();
    omMetadataManager.getBucketTable().addCacheEntry(bucketKey, bucket, txnLogId);
    OmKeyInfo fromKeyInfo = getOmKeyInfo(UUID.randomUUID().toString());
    String dbFromKey = addKeyToTable(fromKeyInfo);
    OmDirectoryInfo parent = OMRequestTestUtils.createOmDirectoryInfo("dir", bucketId + 1, bucketId);
    String dbParent = omMetadataManager.getOzonePathKey(volumeId, bucketId, bucketId, parent.getName());
    OmKeyInfo toKeyInfo = fromKeyInfo.toBuilder().setKeyName("toKey").setParentObjectID(parent.getObjectID()).build();
    String dbToKey = getDBKeyName(toKeyInfo);

    OMObjectRenameResponseWithFSO response = new OMObjectRenameResponseWithFSO(getOkRenameResponse(), dbFromKey,
        dbToKey, toKeyInfo, volumeId, bucketId, Collections.singletonList(parent), null, bucket, getBucketLayout());

    // Simulate a subsequent DeleteBucket transaction tombstoning the bucket before this response flushes.
    omMetadataManager.getBucketTable().addCacheEntry(new CacheKey<>(bucketKey), CacheValue.get(txnLogId + 1));

    response.checkAndUpdateDB(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    assertThat(omMetadataManager.getKeyTable(getBucketLayout()).getSkipCache(dbFromKey)).isNull();
    assertThat(omMetadataManager.getKeyTable(getBucketLayout()).getSkipCache(dbToKey)).isNotNull();
    assertThat(omMetadataManager.getDirectoryTable().getSkipCache(dbParent)).isEqualTo(parent);
  }

  /**
   * Deletes the bucket after the rename is applied but before it is flushed. The flush must not look up the bucket.
   */
  @Test
  public void testAddToDBBatchAfterBucketDeleted() throws Exception {
    OmKeyInfo toKeyInfo = getOmKeyInfo(UUID.randomUUID().toString());
    OmKeyInfo fromKeyInfo = getOmKeyInfo(toKeyInfo, keyName);
    String dbFromKey = addKeyToTable(fromKeyInfo);
    String dbToKey = getDBKeyName(toKeyInfo);
    OMKeyRenameResponse response = getOMKeyRenameResponse(getOkRenameResponse(), fromKeyInfo, toKeyInfo);
    String dbFromKeyParent = getDBKeyName(fromKeyParent);
    String dbToKeyParent = getDBKeyName(toKeyParent);

    omMetadataManager.getBucketTable().addCacheEntry(
        new CacheKey<>(omMetadataManager.getBucketKey(volumeName, bucketName)), CacheValue.get(txnLogId));

    response.checkAndUpdateDB(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    assertThat(omMetadataManager.getKeyTable(getBucketLayout()).isExist(dbFromKey)).isFalse();
    assertThat(omMetadataManager.getKeyTable(getBucketLayout()).isExist(dbToKey)).isTrue();
    assertThat(omMetadataManager.getDirectoryTable().isExist(dbFromKeyParent)).isTrue();
    assertThat(omMetadataManager.getDirectoryTable().isExist(dbToKeyParent)).isTrue();
  }

  private OMKeyRenameResponseWithFSO getDirectoryRenameResponse(OmKeyInfo fromDirInfo, OmKeyInfo toDirInfo)
      throws IOException {
    return new OMKeyRenameResponseWithFSO(getOkRenameResponse(), getDBKeyName(fromDirInfo),
        getDBKeyName(toDirInfo), null, null, toDirInfo, null, true, getBucketLayout(),
        omMetadataManager.getVolumeId(volumeName), omMetadataManager.getBucketId(volumeName, bucketName));
  }

  @Override
  protected OmKeyInfo getOmKeyInfo(OmKeyInfo toKeyInfo,
                                   String keyName) {
    return OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName, RatisReplicationConfig.getInstance(ONE))
        .setObjectID(toKeyInfo.getObjectID())
        .setParentObjectID(toKeyInfo.getParentObjectID())
        .setUpdateID(0L)
        .setCreationTime(toKeyInfo.getCreationTime())
        .build();
  }

  @Override
  protected String addKeyToTable(OmKeyInfo keyInfo) throws Exception {
    OMRequestTestUtils.addFileToKeyTable(false, false,
        keyInfo.getFileName(), keyInfo, clientID, txnLogId, omMetadataManager);
    return getDBKeyName(keyInfo);
  }

  @Override
  protected String getDBKeyName(OmKeyInfo keyInfo) throws IOException {
    return omMetadataManager.getOzonePathKey(
        omMetadataManager.getVolumeId(volumeName),
        omMetadataManager.getBucketId(volumeName, bucketName),
        keyInfo.getParentObjectID(), keyInfo.getKeyName());
  }

  @Override
  protected OMKeyRenameResponse getOMKeyRenameResponse(OMResponse response,
      OmKeyInfo fromKeyInfo, OmKeyInfo toKeyInfo) throws IOException {
    createParent();
    return new OMKeyRenameResponseWithFSO(response, getDBKeyName(fromKeyInfo),
        getDBKeyName(toKeyInfo), fromKeyParent, toKeyParent, toKeyInfo,
        bucketInfo, false, getBucketLayout(), omMetadataManager.getVolumeId(volumeName),
        omMetadataManager.getBucketId(volumeName, bucketName));
  }

  protected void createParent() {
    long bucketId = random.nextLong();
    String fromKeyParentName = UUID.randomUUID().toString();
    String toKeyParentName = UUID.randomUUID().toString();
    fromKeyParent = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, fromKeyParentName, replicationConfig)
        .setObjectID(bucketId + 100L)
        .setParentObjectID(bucketId)
        .build();
    toKeyParent = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, toKeyParentName, replicationConfig)
        .setObjectID(bucketId + 101L)
        .setParentObjectID(bucketId)
        .build();
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    bucketInfo = OMResponseTestUtils.createBucket(volumeName, bucketName);
  }

  @Override
  public BucketLayout getBucketLayout() {
    return BucketLayout.FILE_SYSTEM_OPTIMIZED;
  }
}
