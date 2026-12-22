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

import static org.apache.hadoop.ozone.om.lock.DAGLeveledResource.SNAPSHOT_DB_CONTENT_LOCK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.ozone.om.OmSnapshot;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.lock.IOzoneManagerLock;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.key.OMKeyPurgeResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketNameInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketPurgeKeysSize;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeletedKeys;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.PurgeKeysRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.PurgeKeysResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.ratis.util.function.UncheckedAutoCloseableSupplier;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link OMKeyPurgeRequest} and {@link OMKeyPurgeResponse}.
 */
public class TestOMKeyPurgeRequestAndResponse extends OMKeyRequestTests {

  private int numKeys = 10;

  /**
   * Creates volume, bucket and key entries and adds to OM DB and then
   * deletes these keys to move them to deletedKeys table.
   */
  private DeletedKeysAndRenamedEntries createAndDeleteKeysAndRenamedEntry(Integer trxnIndex, String bucket)
      throws Exception {
    if (bucket == null) {
      bucket = bucketName;
    }
    // Add volume, bucket and key entries to OM DB.
    OmBucketInfo omBucketInfo = OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucket,
        omMetadataManager);

    List<String> ozoneKeyNames = new ArrayList<>(numKeys);
    List<String> renamedEntries = new ArrayList<>(numKeys);
    for (int i = 1; i <= numKeys; i++) {
      String key = keyName + "-" + i;
      OMRequestTestUtils.addKeyToTable(false, false, volumeName, bucket,
          key, clientID, replicationConfig, trxnIndex++,
          omMetadataManager);
      renamedEntries.add(OMRequestTestUtils.addRenamedEntryToTable(trxnIndex, volumeName, bucket, key,
          omMetadataManager));
      ozoneKeyNames.add(omMetadataManager.getOzoneKey(
          volumeName, bucket, key));
    }

    List<String> deletedKeyNames = new ArrayList<>(numKeys);
    for (String ozoneKey : ozoneKeyNames) {
      String deletedKeyName = OMRequestTestUtils.deleteKey(
          ozoneKey, omBucketInfo.getObjectID(), omMetadataManager, trxnIndex++);
      deletedKeyNames.add(deletedKeyName);
    }

    return new DeletedKeysAndRenamedEntries(deletedKeyNames, renamedEntries);
  }

  /**
   * Create OMRequest which encapsulates DeleteKeyRequest.
   * @return OMRequest
   */
  private OMRequest createPurgeKeysRequest(List<String> deletedKeys, List<String> renamedEntries,
       String snapshotDbKey) {
    DeletedKeys deletedKeysInBucket = DeletedKeys.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .addAllKeys(deletedKeys)
        .build();
    PurgeKeysRequest.Builder purgeKeysRequest = PurgeKeysRequest.newBuilder()
        .addDeletedKeys(deletedKeysInBucket).addAllRenamedKeys(renamedEntries);

    if (snapshotDbKey != null) {
      purgeKeysRequest.setSnapshotTableKey(snapshotDbKey);
    }
    return OMRequest.newBuilder()
        .setPurgeKeysRequest(purgeKeysRequest)
        .setCmdType(Type.PurgeKeys)
        .setClientId(UUID.randomUUID().toString())
        .build();
  }

  private OMRequest preExecute(OMRequest originalOmRequest) throws IOException {
    OMKeyPurgeRequest omKeyPurgeRequest =
        new OMKeyPurgeRequest(originalOmRequest, omMetadataManager);

    OMRequest modifiedOmRequest = omKeyPurgeRequest.preExecute(ozoneManager);

    // Will not be equal, as UserInfo will be set.
    assertNotEquals(originalOmRequest, modifiedOmRequest);

    return modifiedOmRequest;
  }

  @Test
  public void testPurgedSizesReachCacheAndDb() throws Exception {
    DeletedKeysAndRenamedEntries deleteKeysAndRenamedEntry =
        createAndDeleteKeysAndRenamedEntry(1, null);

    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    OmBucketInfo bucketInfo = omMetadataManager.getBucketTable()
        .getCacheValue(new CacheKey<>(bucketKey)).getCacheValue();
    bucketInfo.incrSnapshotUsedBytes(500L);
    bucketInfo.incrSnapshotUsedNamespace(5L);

    BucketNameInfo bucketNameInfo = BucketNameInfo.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setBucketId(bucketInfo.getObjectID())
        .build();
    // A bucket id that does not match must leave the counters alone.
    BucketNameInfo staleBucketNameInfo = BucketNameInfo.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setBucketId(bucketInfo.getObjectID() + 1)
        .build();

    // Two entries for the same bucket, so the deltas have to accumulate on one copy.
    PurgeKeysRequest purgeKeysRequest = PurgeKeysRequest.newBuilder()
        .addDeletedKeys(DeletedKeys.newBuilder()
            .setVolumeName(volumeName)
            .setBucketName(bucketName)
            .addAllKeys(deleteKeysAndRenamedEntry.deletedKeys()))
        .addAllRenamedKeys(deleteKeysAndRenamedEntry.renamedEntries())
        .addBucketPurgeKeysSize(BucketPurgeKeysSize.newBuilder()
            .setBucketNameInfo(bucketNameInfo).setPurgedBytes(100L).setPurgedNamespace(1L))
        .addBucketPurgeKeysSize(BucketPurgeKeysSize.newBuilder()
            .setBucketNameInfo(bucketNameInfo).setPurgedBytes(200L).setPurgedNamespace(2L))
        .addBucketPurgeKeysSize(BucketPurgeKeysSize.newBuilder()
            .setBucketNameInfo(staleBucketNameInfo).setPurgedBytes(999L).setPurgedNamespace(9L))
        .build();

    OMRequest omRequest = OMRequest.newBuilder()
        .setPurgeKeysRequest(purgeKeysRequest)
        .setCmdType(Type.PurgeKeys)
        .setClientId(UUID.randomUUID().toString())
        .build();

    OMClientResponse omClientResponse =
        new OMKeyPurgeRequest(preExecute(omRequest), omMetadataManager).validateAndUpdateCache(ozoneManager, 100L);
    assertEquals(Status.OK, omClientResponse.getOMResponse().getStatus());

    OmBucketInfo cached = omMetadataManager.getBucketTable().get(bucketKey);
    assertEquals(500L - 300L, cached.getSnapshotUsedBytes());
    assertEquals(5L - 3L, cached.getSnapshotUsedNamespace());

    try (BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation()) {
      omClientResponse.checkAndUpdateDB(omMetadataManager, batchOperation);
      omMetadataManager.getStore().commitBatchOperation(batchOperation);
    }
    OmBucketInfo durable = omMetadataManager.getBucketTable().getSkipCache(bucketKey);
    assertEquals(cached.getSnapshotUsedBytes(), durable.getSnapshotUsedBytes());
    assertEquals(cached.getSnapshotUsedNamespace(), durable.getSnapshotUsedNamespace());
  }

  @Test
  public void testValidateAndUpdateCache() throws Exception {
    // Create and Delete keys. The keys should be moved to DeletedKeys table
    DeletedKeysAndRenamedEntries deleteKeysAndRenamedEntry = createAndDeleteKeysAndRenamedEntry(1, null);

    // The keys should be present in the DeletedKeys table before purging
    for (String deletedKey : deleteKeysAndRenamedEntry.deletedKeys()) {
      assertTrue(omMetadataManager.getDeletedTable().isExist(
          deletedKey));
    }
    for (String renamedKey : deleteKeysAndRenamedEntry.renamedEntries()) {
      assertTrue(omMetadataManager.getSnapshotRenamedTable().isExist(renamedKey));
    }

    // Create PurgeKeysRequest to purge the deleted keys
    OMRequest omRequest = createPurgeKeysRequest(deleteKeysAndRenamedEntry.deletedKeys(),
        deleteKeysAndRenamedEntry.renamedEntries(), null);

    OMRequest preExecutedRequest = preExecute(omRequest);
    OMKeyPurgeRequest omKeyPurgeRequest =
        new OMKeyPurgeRequest(preExecutedRequest, omMetadataManager);

    omKeyPurgeRequest.validateAndUpdateCache(ozoneManager, 100L);

    OMResponse omResponse = OMResponse.newBuilder()
        .setPurgeKeysResponse(PurgeKeysResponse.getDefaultInstance())
        .setCmdType(Type.PurgeKeys)
        .setStatus(Status.OK)
        .build();
    CompletableFuture<OMResponse> future = new CompletableFuture<>();
    CompletableFuture.runAsync(() -> {
      try (BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation()) {
        OMKeyPurgeResponse omKeyPurgeResponse = new OMKeyPurgeResponse(
            omResponse, deleteKeysAndRenamedEntry.deletedKeys(), deleteKeysAndRenamedEntry.renamedEntries(), null,
            null, null);
        omKeyPurgeResponse.addToDBBatch(omMetadataManager, batchOperation);

        // Do manual commit and see whether addToBatch is successful or not.
        omMetadataManager.getStore().commitBatchOperation(batchOperation);
      } catch (IOException e) {
        future.completeExceptionally(e);
        return;
      }
      future.complete(null);
    });
    future.get();

    // The keys should not exist in the DeletedKeys table
    for (String deletedKey : deleteKeysAndRenamedEntry.deletedKeys()) {
      assertFalse(omMetadataManager.getDeletedTable().isExist(deletedKey));
    }
    // Renamed entry should not exist
    for (String renamedKey : deleteKeysAndRenamedEntry.renamedEntries()) {
      assertFalse(omMetadataManager.getSnapshotRenamedTable().isExist(renamedKey));
    }
  }

  @Test
  public void testKeyPurgeInSnapshot() throws Exception {
    when(ozoneManager.getDefaultReplicationConfig())
        .thenReturn(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE));
    // Create and Delete keys. The keys should be moved to DeletedKeys table
    DeletedKeysAndRenamedEntries deleteKeysAndRenamedEntry = createAndDeleteKeysAndRenamedEntry(1, null);
    SnapshotInfo snapInfo = createSnapshot("snap1");
    assertEquals(snapInfo.getLastTransactionInfo(),
        TransactionInfo.valueOf(TransactionInfo.getTermIndex(1L)).toByteString());
    // The keys should be not present in the active Db's deletedTable
    for (String deletedKey : deleteKeysAndRenamedEntry.deletedKeys()) {
      assertFalse(omMetadataManager.getDeletedTable().isExist(deletedKey));
    }
    for (String renamedKey : deleteKeysAndRenamedEntry.renamedEntries()) {
      assertFalse(omMetadataManager.getSnapshotRenamedTable().isExist(renamedKey));
    }

    UncheckedAutoCloseableSupplier<OmSnapshot> rcOmSnapshot = ozoneManager.getOmSnapshotManager()
        .getSnapshot(snapInfo.getVolumeName(), snapInfo.getBucketName(), snapInfo.getName());
    OmSnapshot omSnapshot = rcOmSnapshot.get();

    // The keys should be present in the snapshot's deletedTable
    for (String deletedKey : deleteKeysAndRenamedEntry.deletedKeys()) {
      assertTrue(omSnapshot.getMetadataManager()
          .getDeletedTable().isExist(deletedKey));
    }
    // The keys should be present in the snapshot's deletedTable
    for (String renamedKey : deleteKeysAndRenamedEntry.renamedEntries()) {
      assertTrue(omSnapshot.getMetadataManager()
          .getSnapshotRenamedTable().isExist(renamedKey));
    }

    // Create PurgeKeysRequest to purge the deleted keys
    OMRequest omRequest = createPurgeKeysRequest(deleteKeysAndRenamedEntry.deletedKeys(),
        deleteKeysAndRenamedEntry.renamedEntries(), snapInfo.getTableKey());

    OMRequest preExecutedRequest = preExecute(omRequest);
    OMKeyPurgeRequest omKeyPurgeRequest =
        new OMKeyPurgeRequest(preExecutedRequest, omMetadataManager);

    omKeyPurgeRequest.validateAndUpdateCache(ozoneManager, 100L);

    SnapshotInfo snapshotInfoOnDisk = omMetadataManager.getSnapshotInfoTable().getSkipCache(snapInfo.getTableKey());
    SnapshotInfo updatedSnapshotInfo = omMetadataManager.getSnapshotInfoTable().get(snapInfo.getTableKey());
    assertEquals(snapshotInfoOnDisk, snapInfo);
    snapInfo.setLastTransactionInfo(TransactionInfo.valueOf(TransactionInfo.getTermIndex(100L))
        .toByteString());
    assertEquals(snapInfo, updatedSnapshotInfo);
    OMResponse omResponse = OMResponse.newBuilder()
        .setPurgeKeysResponse(PurgeKeysResponse.getDefaultInstance())
        .setCmdType(Type.PurgeKeys)
        .setStatus(Status.OK)
        .build();

    IOzoneManagerLock lock = spy(omMetadataManager.getLock());
    when(omMetadataManager.getLock()).thenReturn(lock);
    List<String> locks = Lists.newArrayList();
    doAnswer(i -> {
      locks.add(i.getArgument(1));
      return i.callRealMethod();
    }).when(lock).acquireReadLock(eq(SNAPSHOT_DB_CONTENT_LOCK), anyString());
    List<String> snapshotIds = Collections.singletonList(snapInfo.getSnapshotId().toString());
    CompletableFuture<Void> future = new CompletableFuture<>();
    CompletableFuture.runAsync(() -> {
      try (BatchOperation batchOperation =
               omMetadataManager.getStore().initBatchOperation()) {

        OMKeyPurgeResponse omKeyPurgeResponse = new OMKeyPurgeResponse(omResponse,
            deleteKeysAndRenamedEntry.deletedKeys(), deleteKeysAndRenamedEntry.renamedEntries(), snapInfo, null, null);
        omKeyPurgeResponse.addToDBBatch(omMetadataManager, batchOperation);

        // Do manual commit and see whether addToBatch is successful or not.
        omMetadataManager.getStore().commitBatchOperation(batchOperation);
      } catch (IOException e) {
        future.completeExceptionally(e);
        return;
      }
      future.complete(null);
    });
    future.get();
    assertEquals(snapshotIds, locks);
    snapshotInfoOnDisk = omMetadataManager.getSnapshotInfoTable().getSkipCache(snapInfo.getTableKey());
    assertEquals(snapshotInfoOnDisk, snapInfo);
    // The keys should not exist in the DeletedKeys table
    for (String deletedKey : deleteKeysAndRenamedEntry.deletedKeys()) {
      assertFalse(omSnapshot.getMetadataManager()
          .getDeletedTable().isExist(deletedKey));
    }

    for (String renamedEntry : deleteKeysAndRenamedEntry.renamedEntries()) {
      assertFalse(omSnapshot.getMetadataManager()
          .getSnapshotRenamedTable().isExist(renamedEntry));
    }

    omSnapshot = null;
    rcOmSnapshot.close();
  }

  /**
   * The names of the deleted keys paired with the renamed table entries created alongside them,
   * used as the keys to purge by the purge request and response tests.
   */
  private record DeletedKeysAndRenamedEntries(List<String> deletedKeys, List<String> renamedEntries) {
  }
}
