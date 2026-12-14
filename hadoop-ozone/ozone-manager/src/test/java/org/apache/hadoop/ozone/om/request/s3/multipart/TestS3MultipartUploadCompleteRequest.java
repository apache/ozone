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

package org.apache.hadoop.ozone.om.request.s3.multipart;

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.hdds.client.ContainerBlockID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfoGroup;
import org.apache.hadoop.ozone.om.helpers.OmMultipartKeyInfo;
import org.apache.hadoop.ozone.om.helpers.RepeatedOmKeyInfo;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyLocation;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Part;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests S3 Multipart Upload Complete request.
 */
public class TestS3MultipartUploadCompleteRequest
    extends S3MultipartRequestTests {

  @Test
  public void testPreExecute() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = UUID.randomUUID().toString();

    doPreExecuteCompleteMPU(volumeName, bucketName, keyName,
        UUID.randomUUID().toString(), new ArrayList<>());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testPreExecuteStampsRenumberParts(boolean renumberingFinalized) throws Exception {
    if (renumberingFinalized) {
      finalizeMultipartPartRenumbering();
    }
    OMRequest omRequest = OMRequestTestUtils.createCompleteMPURequest(UUID.randomUUID().toString(),
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), UUID.randomUUID().toString(),
        Collections.emptyList());
    // A client cannot opt in or out: preExecute overwrites whatever it sent with the OM's finalization state.
    omRequest = omRequest.toBuilder().setCompleteMultiPartUploadRequest(
        omRequest.getCompleteMultiPartUploadRequest().toBuilder().setRenumberParts(!renumberingFinalized)).build();

    OMRequest modifiedRequest = getS3MultipartUploadCompleteReq(omRequest).preExecute(ozoneManager);

    assertEquals(renumberingFinalized, modifiedRequest.getCompleteMultiPartUploadRequest().getRenumberParts());
  }

  @Test
  public void testPreExecuteWithInvalidUploadId() {
    OMRequest omRequest = OMRequestTestUtils.createCompleteMPURequest(UUID.randomUUID().toString(),
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), "invalid/" + UUID.randomUUID(),
        Collections.emptyList());

    OMException e = assertThrows(OMException.class,
        () -> getS3MultipartUploadCompleteReq(omRequest).preExecute(ozoneManager));
    assertEquals(NO_SUCH_MULTIPART_UPLOAD_ERROR, e.getResult());
  }

  @Test
  public void testPreExecutePermissionDeniedIsAudited() throws IOException {
    OMRequest omRequest = OMRequestTestUtils.createCompleteMPURequest(UUID.randomUUID().toString(),
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), UUID.randomUUID().toString(),
        Collections.emptyList());
    assertPreExecuteAclDenialIsAudited(getS3MultipartUploadCompleteReq(omRequest), OMAction.COMPLETE_MULTIPART_UPLOAD);
  }

  @ParameterizedTest
  @CsvSource({
      "false, unchanged, OK",
      "true, unchanged, OK",
      "true, uploadID, NO_SUCH_MULTIPART_UPLOAD_ERROR",
      "true, eTag, NO_SUCH_MULTIPART_UPLOAD_ERROR",
      "true, partNumber, NO_SUCH_MULTIPART_UPLOAD_ERROR",
      "true, emptyParts, NO_SUCH_MULTIPART_UPLOAD_ERROR",
      "true, overwritten, NO_SUCH_MULTIPART_UPLOAD_ERROR",
      "true, deleted, NO_SUCH_MULTIPART_UPLOAD_ERROR"
  })
  public void testCompleteMultipartUploadRetry(boolean flush, String change, OzoneManagerProtocolProtos.Status status)
      throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());

    OMRequest initiate = doPreExecuteInitiateMPU(volumeName, bucketName, keyName);
    OMClientResponse initiateResponse = getS3InitiateMultipartUploadReq(initiate)
        .validateAndUpdateCache(ozoneManager, 1L);
    String uploadID = initiateResponse.getOMResponse().getInitiateMultiPartUploadResponse().getMultipartUploadID();
    long clientID = Time.now();
    OMRequest commit = doPreExecuteCommitMPU(volumeName, bucketName, keyName, clientID, uploadID, 1);
    addKeyToTable(volumeName, bucketName, keyName, clientID);
    getS3MultipartUploadCommitReq(commit).validateAndUpdateCache(ozoneManager, 2L);
    String partETag = commit.getCommitMultiPartUploadRequest().getKeyArgs().getMetadataList().stream()
        .filter(kv -> kv.getKey().equals(OzoneConsts.ETAG)).findFirst().get().getValue();
    List<Part> parts = Collections.singletonList(Part.newBuilder().setETag(partETag).setPartName(partETag)
        .setPartNumber(1).build());
    OMClientResponse completed = getS3MultipartUploadCompleteReq(
        doPreExecuteCompleteMPU(volumeName, bucketName, keyName, uploadID, parts))
        .validateAndUpdateCache(ozoneManager, 3L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, completed.getOMResponse().getStatus());
    if (flush) {
      try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
        completed.checkAndUpdateDB(omMetadataManager, batch);
        omMetadataManager.getStore().commitBatchOperation(batch);
      }
      String persistedKey = getOzoneDBKey(volumeName, bucketName, keyName);
      omMetadataManager.getKeyTable(getBucketLayout()).cleanupCache(Collections.singletonList(3L));
      GenericTestUtils.waitFor(() -> omMetadataManager.getKeyTable(getBucketLayout())
          .getCacheValue(new CacheKey<>(persistedKey)) == null, 10, 5000);
    }

    String dbKey = getOzoneDBKey(volumeName, bucketName, keyName);
    switch (change) {
    case "uploadID":
      uploadID = UUID.randomUUID().toString();
      break;
    case "eTag":
      parts = Collections.singletonList(parts.get(0).toBuilder().setETag("different-etag").build());
      break;
    case "partNumber":
      parts = Collections.singletonList(parts.get(0).toBuilder().setPartNumber(2).build());
      break;
    case "emptyParts":
      parts = Collections.emptyList();
      break;
    case "overwritten":
      checkValidateAndUpdateCacheSuccess(volumeName, bucketName, keyName, new HashMap<>(), new HashMap<>());
      break;
    case "deleted":
      omMetadataManager.getKeyTable(getBucketLayout()).addCacheEntry(new CacheKey<>(dbKey), CacheValue.get(4L));
      break;
    default:
      break;
    }
    OmKeyInfo keyBeforeRetry = omMetadataManager.getKeyTable(getBucketLayout()).get(dbKey);
    String dbBucket = omMetadataManager.getBucketKey(volumeName, bucketName);
    OmBucketInfo bucketBeforeRetry = omMetadataManager.getBucketTable().get(dbBucket).copyObject();
    OMClientResponse retried = getS3MultipartUploadCompleteReq(
        doPreExecuteCompleteMPU(volumeName, bucketName, keyName, uploadID, parts))
        .validateAndUpdateCache(ozoneManager, 5L);

    assertEquals(status, retried.getOMResponse().getStatus());
    if (status == OzoneManagerProtocolProtos.Status.OK) {
      assertEquals(completed.getOMResponse().getCompleteMultiPartUploadResponse(),
          retried.getOMResponse().getCompleteMultiPartUploadResponse());
    }
    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      retried.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    OmKeyInfo keyAfterRetry = omMetadataManager.getKeyTable(getBucketLayout()).get(dbKey);
    assertEquals(keyBeforeRetry, keyAfterRetry);
    if (flush && keyBeforeRetry != null) {
      assertEquals(keyBeforeRetry, omMetadataManager.getKeyTable(getBucketLayout()).getSkipCache(dbKey));
    }
    OmBucketInfo bucketAfterRetry = omMetadataManager.getBucketTable().get(dbBucket);
    assertEquals(bucketBeforeRetry.getUsedBytes(), bucketAfterRetry.getUsedBytes());
    assertEquals(bucketBeforeRetry.getUsedNamespace(), bucketAfterRetry.getUsedNamespace());
  }

  @ParameterizedTest
  @CsvSource({"0, 1, false, true", "100, 99, false, true", "100, 101, false, true", "100, 0, false, true",
      "100, 99, true, true", "100, 99, false, false", "100, 99, true, false"})
  public void testCompleteWithExpectedSize(long actualSize, long expectedSize, boolean overwrite, boolean sizeSupported)
      throws Exception {
    when(ozoneManager.getVersionManager().isAllowed(OzoneManagerVersion.S3_MULTIPART_OBJECT_SIZE))
        .thenReturn(sizeSupported);
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    if (overwrite) {
      checkValidateAndUpdateCacheSuccess(volumeName, bucketName, keyName, new HashMap<>(), new HashMap<>());
    }
    OmKeyInfo original = overwrite ? omMetadataManager.getKeyTable(getBucketLayout())
        .get(getOzoneDBKey(volumeName, bucketName, keyName)) : null;
    OMRequest initiate = doPreExecuteInitiateMPU(volumeName, bucketName, keyName);
    OMClientResponse initiateResponse = getS3InitiateMultipartUploadReq(initiate)
        .validateAndUpdateCache(ozoneManager, 1L);
    String uploadID = initiateResponse.getOMResponse().getInitiateMultiPartUploadResponse().getMultipartUploadID();
    long clientID = Time.now();
    OMRequest commit = doPreExecuteCommitMPU(volumeName, bucketName, keyName, clientID, uploadID, 1,
        Collections.singletonList(createKeyLocation(1, 1).toBuilder().setLength(actualSize).build()));
    addKeyToTable(volumeName, bucketName, keyName, clientID);
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        getS3MultipartUploadCommitReq(commit).validateAndUpdateCache(ozoneManager, 2L).getOMResponse().getStatus());
    OMRequest unusedPart = doPreExecuteCommitMPU(volumeName, bucketName, keyName, clientID + 1, uploadID, 2,
        Collections.singletonList(createKeyLocation(2, 2)));
    addKeyToTable(volumeName, bucketName, keyName, clientID + 1);
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        getS3MultipartUploadCommitReq(unusedPart).validateAndUpdateCache(ozoneManager, 3L).getOMResponse().getStatus());
    String partETag = commit.getCommitMultiPartUploadRequest().getKeyArgs().getMetadataList().stream()
        .filter(kv -> kv.getKey().equals(OzoneConsts.ETAG)).findFirst().get().getValue();
    List<Part> parts = Collections.singletonList(Part.newBuilder().setETag(partETag).setPartName(partETag)
        .setPartNumber(1).build());
    OMRequest complete = doPreExecuteCompleteMPU(volumeName, bucketName, keyName, uploadID, parts);
    OMRequest mismatching = complete.toBuilder().setCompleteMultiPartUploadRequest(
        complete.getCompleteMultiPartUploadRequest().toBuilder().setKeyArgs(
            complete.getCompleteMultiPartUploadRequest().getKeyArgs().toBuilder().setDataSize(expectedSize))).build();
    OMRequest prepared = getS3MultipartUploadCompleteReq(mismatching).preExecute(ozoneManager);
    OMClientResponse failure = getS3MultipartUploadCompleteReq(prepared).validateAndUpdateCache(ozoneManager, 4L);
    if (!sizeSupported) {
      assertEquals(OzoneManagerProtocolProtos.Status.OK, failure.getOMResponse().getStatus());
      assertEquals(actualSize, omMetadataManager.getKeyTable(getBucketLayout())
          .get(getOzoneDBKey(volumeName, bucketName, keyName)).getDataSize());
      assertNull(omMetadataManager.getMultipartInfoTable()
          .get(getMultipartKey(volumeName, bucketName, keyName, uploadID)));
      return;
    }
    assertEquals(OzoneManagerProtocolProtos.Status.INVALID_REQUEST, failure.getOMResponse().getStatus());
    assertEquals(original, omMetadataManager.getKeyTable(getBucketLayout())
        .get(getOzoneDBKey(volumeName, bucketName, keyName)));
    assertNotNull(omMetadataManager.getMultipartInfoTable()
        .get(getMultipartKey(volumeName, bucketName, keyName, uploadID)));

    OMRequest matching = complete.toBuilder().setCompleteMultiPartUploadRequest(
        complete.getCompleteMultiPartUploadRequest().toBuilder().setKeyArgs(
            complete.getCompleteMultiPartUploadRequest().getKeyArgs().toBuilder().setDataSize(actualSize))).build();
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        getS3MultipartUploadCompleteReq(matching).validateAndUpdateCache(ozoneManager, 5L).getOMResponse().getStatus());
  }

  @Test
  public void testCompleteWithExcludedETag() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    checkValidateAndUpdateCacheSuccess(volumeName, bucketName, keyName, new HashMap<>(), new HashMap<>());
    OmKeyInfo existing = omMetadataManager.getKeyTable(getBucketLayout())
        .get(getOzoneDBKey(volumeName, bucketName, keyName));
    String existingETag = existing.getMetadata().get(OzoneConsts.ETAG);
    assertNotNull(existingETag);

    OMRequest initiate = doPreExecuteInitiateMPU(volumeName, bucketName, keyName);
    OMClientResponse initiateResponse = getS3InitiateMultipartUploadReq(initiate)
        .validateAndUpdateCache(ozoneManager, 4L);
    String uploadID = initiateResponse.getOMResponse().getInitiateMultiPartUploadResponse().getMultipartUploadID();
    long clientID = Time.now();
    OMRequest commit = doPreExecuteCommitMPU(volumeName, bucketName, keyName, clientID, uploadID, 1);
    addKeyToTable(volumeName, bucketName, keyName, clientID);
    getS3MultipartUploadCommitReq(commit).validateAndUpdateCache(ozoneManager, 5L);
    String partETag = commit.getCommitMultiPartUploadRequest().getKeyArgs().getMetadataList().stream()
        .filter(kv -> kv.getKey().equals(OzoneConsts.ETAG)).findFirst().get().getValue();
    List<Part> parts = Collections.singletonList(Part.newBuilder().setETag(partETag).setPartName(partETag)
        .setPartNumber(1).build());
    OMRequest complete = doPreExecuteCompleteMPU(volumeName, bucketName, keyName, uploadID, parts);
    OMRequest matching = complete.toBuilder().setCompleteMultiPartUploadRequest(
        complete.getCompleteMultiPartUploadRequest().toBuilder().setKeyArgs(
            complete.getCompleteMultiPartUploadRequest().getKeyArgs().toBuilder().setExcludedETag(existingETag)))
        .build();
    OMClientResponse failure = getS3MultipartUploadCompleteReq(matching).validateAndUpdateCache(ozoneManager, 6L);
    assertEquals(OzoneManagerProtocolProtos.Status.KEY_ALREADY_EXISTS, failure.getOMResponse().getStatus());
    assertEquals(existingETag, omMetadataManager.getKeyTable(getBucketLayout())
        .get(getOzoneDBKey(volumeName, bucketName, keyName)).getMetadata().get(OzoneConsts.ETAG));
    assertNotNull(omMetadataManager.getMultipartInfoTable()
        .get(getMultipartKey(volumeName, bucketName, keyName, uploadID)));

    OMRequest nonMatching = matching.toBuilder().setCompleteMultiPartUploadRequest(
        matching.getCompleteMultiPartUploadRequest().toBuilder().setKeyArgs(
            matching.getCompleteMultiPartUploadRequest().getKeyArgs().toBuilder().setExcludedETag("different-etag")))
        .build();
    OMClientResponse success = getS3MultipartUploadCompleteReq(nonMatching).validateAndUpdateCache(ozoneManager, 7L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, success.getOMResponse().getStatus());
  }

  @Test
  public void testValidateAndUpdateCacheSuccess() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    Map<String, String> customMetadata = new HashMap<>();
    customMetadata.put("custom-key1", "custom-value1");
    customMetadata.put("custom-key2", "custom-value2");

    Map<String, String> tags = new HashMap<>();
    tags.put("tag-key1", "tag-value1");
    tags.put("tag-key2", "tag-value2");


    String uploadId = checkValidateAndUpdateCacheSuccess(
        volumeName, bucketName, keyName, customMetadata, tags);
    checkDeleteTableCount(volumeName, bucketName, keyName, 0, uploadId);

    customMetadata.remove("custom-key1");
    customMetadata.remove("custom-key2");
    customMetadata.put("custom-key3", "custom-value3");

    tags.remove("tag-key1");
    tags.remove("tag-key2");
    tags.put("tag-key3", "tag-value3");

    // Do it twice to test overwrite
    uploadId = checkValidateAndUpdateCacheSuccess(volumeName, bucketName,
        keyName, customMetadata, tags);
    // The overwritten key has no blocks, so after filtering out blocks still
    // in use nothing is enqueued to the delete table.
    checkDeleteTableCount(volumeName, bucketName, keyName, 0, uploadId);
  }

  public void checkDeleteTableCount(String volumeName,
      String bucketName, String keyName, int count, String uploadId)
      throws Exception {
    String dbOzoneKey = getMultipartKey(volumeName, bucketName, keyName,
        uploadId);
    List<Table.KeyValue<String, RepeatedOmKeyInfo>> rangeKVs
        = omMetadataManager.getDeletedTable().getRangeKVs(
        null, 100, dbOzoneKey);

    // deleted key entries count is expected to be 0
    if (count == 0) {
      assertEquals(0, rangeKVs.size());
      return;
    }

    assertThat(rangeKVs.size()).isGreaterThanOrEqualTo(1);

    // Count must consider unused parts on commit
    assertEquals(count,
        rangeKVs.get(0).getValue().getOmKeyInfoList().size());
  }

  private String checkValidateAndUpdateCacheSuccess(String volumeName,
      String bucketName, String keyName, Map<String, String> metadata, Map<String, String> tags) throws Exception {

    OMRequest initiateMPURequest = doPreExecuteInitiateMPU(volumeName,
        bucketName, keyName, metadata, tags);

    S3InitiateMultipartUploadRequest s3InitiateMultipartUploadRequest =
        getS3InitiateMultipartUploadReq(initiateMPURequest);

    OMClientResponse omClientResponse =
        s3InitiateMultipartUploadRequest.validateAndUpdateCache(ozoneManager, 1L);

    long clientID = Time.now();
    String multipartUploadID = omClientResponse.getOMResponse()
        .getInitiateMultiPartUploadResponse().getMultipartUploadID();

    OMRequest commitMultipartRequest = doPreExecuteCommitMPU(volumeName,
        bucketName, keyName, clientID, multipartUploadID, 1);

    S3MultipartUploadCommitPartRequest s3MultipartUploadCommitPartRequest =
        getS3MultipartUploadCommitReq(commitMultipartRequest);

    // Add key to open key table.
    addKeyToTable(volumeName, bucketName, keyName, clientID);

    s3MultipartUploadCommitPartRequest.validateAndUpdateCache(ozoneManager, 2L);

    List<Part> partList = new ArrayList<>();

    String eTag = s3MultipartUploadCommitPartRequest.getOmRequest()
        .getCommitMultiPartUploadRequest()
        .getKeyArgs()
        .getMetadataList()
        .stream()
        .filter(keyValue -> keyValue.getKey().equals(OzoneConsts.ETAG))
        .findFirst().get().getValue();
    partList.add(Part.newBuilder().setETag(eTag).setPartName(eTag).setPartNumber(1)
        .build());

    OMRequest completeMultipartRequest = doPreExecuteCompleteMPU(volumeName,
        bucketName, keyName, multipartUploadID, partList);

    S3MultipartUploadCompleteRequest s3MultipartUploadCompleteRequest =
        getS3MultipartUploadCompleteReq(completeMultipartRequest);

    omClientResponse =
        s3MultipartUploadCompleteRequest.validateAndUpdateCache(ozoneManager, 3L);

    BatchOperation batchOperation
        = omMetadataManager.getStore().initBatchOperation();
    omClientResponse.checkAndUpdateDB(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omClientResponse.getOMResponse().getStatus());

    String multipartKey = getMultipartKey(volumeName, bucketName, keyName,
            multipartUploadID);

    assertNull(omMetadataManager
        .getOpenKeyTable(s3MultipartUploadCompleteRequest.getBucketLayout())
        .get(multipartKey));
    assertNull(omMetadataManager.getMultipartInfoTable().get(multipartKey));
    OmKeyInfo multipartKeyInfo = omMetadataManager
        .getKeyTable(s3MultipartUploadCompleteRequest.getBucketLayout())
        .get(getOzoneDBKey(volumeName, bucketName, keyName));
    assertNotNull(multipartKeyInfo);
    assertNotNull(multipartKeyInfo.getLatestVersionLocations());
    assertTrue(multipartKeyInfo.getLatestVersionLocations()
        .isMultipartKey());
    if (metadata != null) {
      assertThat(multipartKeyInfo.getMetadata()).containsAllEntriesOf(metadata);
    }
    if (tags != null) {
      assertThat(multipartKeyInfo.getTags()).containsAllEntriesOf(tags);
    }

    OmBucketInfo omBucketInfo = omMetadataManager.getBucketTable()
        .getCacheValue(new CacheKey<>(
            omMetadataManager.getBucketKey(volumeName, bucketName)))
        .getCacheValue();
    assertEquals(getNamespaceCount(),
        omBucketInfo.getUsedNamespace());
    return multipartUploadID;
  }

  @Test
  public void testOverwrittenKeySharedBlocksNotEnqueuedForDeletion()
      throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();

    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    OMRequest initiateMPURequest = doPreExecuteInitiateMPU(volumeName,
        bucketName, keyName);

    S3InitiateMultipartUploadRequest s3InitiateMultipartUploadRequest =
        getS3InitiateMultipartUploadReq(initiateMPURequest);

    OMClientResponse omClientResponse =
        s3InitiateMultipartUploadRequest.validateAndUpdateCache(ozoneManager, 1L);

    long clientID = Time.now();
    String multipartUploadID = omClientResponse.getOMResponse()
        .getInitiateMultiPartUploadResponse().getMultipartUploadID();

    // The part being completed commits this block; the key table entry
    // planted below references the same container ID and local ID.
    KeyLocation sharedKeyLocation = createKeyLocation(1000L, 100L);
    OmKeyLocationInfo sharedBlock =
        OmKeyLocationInfo.getFromProtobuf(sharedKeyLocation);
    OmKeyLocationInfo oldOnlyBlock =
        OmKeyLocationInfo.getFromProtobuf(createKeyLocation(2000L, 200L));

    OMRequest commitMultipartRequest = doPreExecuteCommitMPU(volumeName,
        bucketName, keyName, clientID, multipartUploadID, 1,
        Collections.singletonList(sharedKeyLocation));

    S3MultipartUploadCommitPartRequest s3MultipartUploadCommitPartRequest =
        getS3MultipartUploadCommitReq(commitMultipartRequest);

    // Add the part key to the open key table with the block pre-allocated.
    addKeyToTable(volumeName, bucketName, keyName, clientID,
        Collections.singletonList(sharedBlock));

    s3MultipartUploadCommitPartRequest.validateAndUpdateCache(ozoneManager, 2L);

    // The key being overwritten holds the shared block plus one block that
    // only the old key references.
    addCommittedKeyToTable(volumeName, bucketName, keyName,
        Arrays.asList(sharedBlock, oldOnlyBlock));

    List<Part> partList = new ArrayList<>();

    String eTag = s3MultipartUploadCommitPartRequest.getOmRequest()
        .getCommitMultiPartUploadRequest()
        .getKeyArgs()
        .getMetadataList()
        .stream()
        .filter(keyValue -> keyValue.getKey().equals(OzoneConsts.ETAG))
        .findFirst().get().getValue();
    partList.add(Part.newBuilder().setETag(eTag).setPartName(eTag)
        .setPartNumber(1).build());

    OMRequest completeMultipartRequest = doPreExecuteCompleteMPU(volumeName,
        bucketName, keyName, multipartUploadID, partList);

    S3MultipartUploadCompleteRequest s3MultipartUploadCompleteRequest =
        getS3MultipartUploadCompleteReq(completeMultipartRequest);

    omClientResponse =
        s3MultipartUploadCompleteRequest.validateAndUpdateCache(ozoneManager, 3L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omClientResponse.getOMResponse().getStatus());

    BatchOperation batchOperation
        = omMetadataManager.getStore().initBatchOperation();
    omClientResponse.checkAndUpdateDB(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    // The completed key must reference the committed part's block.
    OmKeyInfo completedKeyInfo = omMetadataManager
        .getKeyTable(s3MultipartUploadCompleteRequest.getBucketLayout())
        .get(getOzoneDBKey(volumeName, bucketName, keyName));
    assertNotNull(completedKeyInfo);
    assertEquals(
        Collections.singletonList(
            sharedBlock.getBlockID().getContainerBlockID()),
        completedKeyInfo.getLatestVersionLocations().createLocationList()
            .stream().map(loc -> loc.getBlockID().getContainerBlockID())
            .collect(Collectors.toList()));

    // The overwritten key's block that the completed key still references
    // must not be enqueued for deletion, while its other block must be.
    Set<ContainerBlockID> deletedBlockIds = new HashSet<>();
    List<Table.KeyValue<String, RepeatedOmKeyInfo>> rangeKVs
        = omMetadataManager.getDeletedTable().getRangeKVs(null, 100,
        getMultipartKey(volumeName, bucketName, keyName, multipartUploadID));
    for (Table.KeyValue<String, RepeatedOmKeyInfo> rangeKV : rangeKVs) {
      for (OmKeyInfo deletedKeyInfo : rangeKV.getValue().getOmKeyInfoList()) {
        for (OmKeyLocationInfoGroup group
            : deletedKeyInfo.getKeyLocationVersions()) {
          for (OmKeyLocationInfo loc : group.createLocationList()) {
            deletedBlockIds.add(loc.getBlockID().getContainerBlockID());
          }
        }
      }
    }
    assertThat(deletedBlockIds)
        .contains(oldOnlyBlock.getBlockID().getContainerBlockID())
        .doesNotContain(sharedBlock.getBlockID().getContainerBlockID());
  }

  private static KeyLocation createKeyLocation(long containerID, long localID) {
    return KeyLocation.newBuilder()
        .setBlockID(HddsProtos.BlockID.newBuilder()
            .setContainerBlockID(HddsProtos.ContainerBlockID.newBuilder()
                .setContainerID(containerID).setLocalID(localID).build()))
        .setOffset(0).setLength(100).setCreateVersion(0).build();
  }

  @ParameterizedTest
  @CsvSource({"true, false", "true, true", "false, false"})
  public void testCompletedKeyBlocksCarryPartIv(boolean hasPartIv, boolean splitPartsTable) throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    if (splitPartsTable) {
      finalizeMpuPartsTableSplit();
    }

    OMClientResponse omClientResponse = getS3InitiateMultipartUploadReq(
        doPreExecuteInitiateMPU(volumeName, bucketName, keyName)).validateAndUpdateCache(ozoneManager, 1L);
    String multipartUploadID = omClientResponse.getOMResponse()
        .getInitiateMultiPartUploadResponse().getMultipartUploadID();

    long clientID = Time.now();
    // A part IV sent by the client is not used.
    KeyLocation keyLocation = createKeyLocation(1000L, 100L).toBuilder()
        .setPartIv(ByteString.copyFrom(new byte[16])).build();
    S3MultipartUploadCommitPartRequest commitPartRequest = getS3MultipartUploadCommitReq(doPreExecuteCommitMPU(
        volumeName, bucketName, keyName, clientID, multipartUploadID, 1, Collections.singletonList(keyLocation)));
    addKeyToTable(volumeName, bucketName, keyName, clientID,
        Collections.singletonList(OmKeyLocationInfo.getFromProtobuf(keyLocation)));

    // The part's open key holds the IV OM generated when the part was created.
    byte[] partIv = new byte[16];
    Arrays.fill(partIv, (byte) 7);
    if (hasPartIv) {
      String openKey = commitPartRequest.getOpenKey(volumeName, bucketName, keyName, omMetadataManager, clientID);
      Table<String, OmKeyInfo> openKeyTable = omMetadataManager.getOpenKeyTable(getBucketLayout());
      openKeyTable.addCacheEntry(new CacheKey<>(openKey),
          CacheValue.get(1L, openKeyTable.get(openKey).toBuilder().setPartIv(partIv).build()));
    }
    commitPartRequest.validateAndUpdateCache(ozoneManager, 2L);

    String eTag = commitPartRequest.getOmRequest().getCommitMultiPartUploadRequest().getKeyArgs().getMetadataList()
        .stream().filter(keyValue -> keyValue.getKey().equals(OzoneConsts.ETAG)).findFirst().get().getValue();
    S3MultipartUploadCompleteRequest completeRequest = getS3MultipartUploadCompleteReq(doPreExecuteCompleteMPU(
        volumeName, bucketName, keyName, multipartUploadID,
        Collections.singletonList(Part.newBuilder().setETag(eTag).setPartName(eTag).setPartNumber(1).build())));
    omClientResponse = completeRequest.validateAndUpdateCache(ozoneManager, 3L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omClientResponse.getOMResponse().getStatus());
    BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation();
    omClientResponse.checkAndUpdateDB(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    OmKeyInfo completedKeyInfo = omMetadataManager.getKeyTable(completeRequest.getBucketLayout())
        .get(getOzoneDBKey(volumeName, bucketName, keyName));
    assertNotNull(completedKeyInfo);
    assertThat(completedKeyInfo.getLatestVersionLocations().createLocationList()).hasSize(1).allSatisfy(location -> {
      assertEquals(1, location.getPartNumber());
      if (hasPartIv) {
        assertArrayEquals(partIv, location.getPartIv());
      } else {
        assertNull(location.getPartIv());
      }
    });
  }

  @Test
  public void testValidateAndUpdateCacheUsesSchemaVersionOneBeforeFinalization()
      throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();

    // The base test fixture is pre-finalized by default.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    String multipartUploadID =
        initiateMultipartUploadWithSchemaVersion(volumeName, bucketName,
            keyName, 1);

    OMRequest completeMultipartRequest = doPreExecuteCompleteMPU(volumeName,
        bucketName, keyName, multipartUploadID, new ArrayList<>());

    S3MultipartUploadCompleteRequest s3MultipartUploadCompleteRequest =
        getS3MultipartUploadCompleteReq(completeMultipartRequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadCompleteRequest.validateAndUpdateCache(ozoneManager,
            3L);

    assertEquals(OzoneManagerProtocolProtos.Status.INVALID_REQUEST,
        omClientResponse.getOMResponse().getStatus());
  }

  @Test
  public void testValidateAndUpdateCacheAllowsSchemaVersionZeroAfterFinalization()
      throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();

    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    // Upload is initiated on a pre-finalized cluster, so it uses the legacy
    // (schema 0) inline layout.
    OMRequest initiateMPURequest = doPreExecuteInitiateMPU(volumeName,
        bucketName, keyName);
    S3InitiateMultipartUploadRequest s3InitiateMultipartUploadRequest =
        getS3InitiateMultipartUploadReq(initiateMPURequest);
    OMClientResponse initiateResponse =
        s3InitiateMultipartUploadRequest.validateAndUpdateCache(ozoneManager,
            1L);
    String multipartUploadID = initiateResponse.getOMResponse()
        .getInitiateMultiPartUploadResponse().getMultipartUploadID();

    String multipartKey = getMultipartKey(volumeName, bucketName, keyName,
        multipartUploadID);
    OmMultipartKeyInfo multipartKeyInfo = omMetadataManager
        .getMultipartInfoTable().get(multipartKey);
    assertNotNull(multipartKeyInfo);
    assertEquals(0, multipartKeyInfo.getSchemaVersion());

    // Cluster finalizes the split feature; completing the pre-existing legacy
    // upload must still behave as before.
    finalizeMpuPartsTableSplit();

    OMRequest completeMultipartRequest = doPreExecuteCompleteMPU(volumeName,
        bucketName, keyName, multipartUploadID, new ArrayList<>());

    S3MultipartUploadCompleteRequest s3MultipartUploadCompleteRequest =
        getS3MultipartUploadCompleteReq(completeMultipartRequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadCompleteRequest.validateAndUpdateCache(ozoneManager,
            3L);

    assertEquals(OzoneManagerProtocolProtos.Status.INVALID_REQUEST,
        omClientResponse.getOMResponse().getStatus());
  }

  protected void addVolumeAndBucket(String volumeName, String bucketName)
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());
  }

  @Test
  public void testInvalidPartOrderError() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();

    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    OMRequest initiateMPURequest = doPreExecuteInitiateMPU(volumeName,
        bucketName, keyName);

    S3InitiateMultipartUploadRequest s3InitiateMultipartUploadRequest =
        getS3InitiateMultipartUploadReq(initiateMPURequest);

    OMClientResponse omClientResponse =
        s3InitiateMultipartUploadRequest.validateAndUpdateCache(ozoneManager, 1L);

    long clientID = Time.now();
    String multipartUploadID = omClientResponse.getOMResponse()
        .getInitiateMultiPartUploadResponse().getMultipartUploadID();

    OMRequest commitMultipartRequest = doPreExecuteCommitMPU(volumeName,
        bucketName, keyName, clientID, multipartUploadID, 1);

    S3MultipartUploadCommitPartRequest s3MultipartUploadCommitPartRequest =
        getS3MultipartUploadCommitReq(commitMultipartRequest);

    // Add key to open key table.
    addKeyToTable(volumeName, bucketName, keyName, clientID);

    s3MultipartUploadCommitPartRequest.validateAndUpdateCache(ozoneManager, 2L);

    List<Part> partList = new ArrayList<>();

    String partName = getPartName(volumeName, bucketName, keyName,
        multipartUploadID, 23);

    partList.add(Part.newBuilder().setETag(partName).setPartName(partName).setPartNumber(23).build());

    partName = getPartName(volumeName, bucketName, keyName, multipartUploadID, 1);
    partList.add(Part.newBuilder().setETag(partName).setPartName(partName).setPartNumber(1).build());

    OMRequest completeMultipartRequest = doPreExecuteCompleteMPU(volumeName,
        bucketName, keyName, multipartUploadID, partList);

    S3MultipartUploadCompleteRequest s3MultipartUploadCompleteRequest =
        getS3MultipartUploadCompleteReq(completeMultipartRequest);

    omClientResponse =
        s3MultipartUploadCompleteRequest.validateAndUpdateCache(ozoneManager, 3L);

    assertEquals(OzoneManagerProtocolProtos.Status
        .INVALID_PART_ORDER, omClientResponse.getOMResponse().getStatus());
  }

  @Test
  public void testETagComputedFromCompletedPartsOnly() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());

    OMClientResponse initiateResponse = getS3InitiateMultipartUploadReq(
        doPreExecuteInitiateMPU(volumeName, bucketName, keyName)).validateAndUpdateCache(ozoneManager, 1L);
    String uploadID = initiateResponse.getOMResponse().getInitiateMultiPartUploadResponse().getMultipartUploadID();

    Map<Integer, String> partETags = new HashMap<>();
    long trxnLogIndex = 2L;
    for (int partNumber = 1; partNumber <= 3; partNumber++) {
      long clientID = Time.now() + partNumber;
      OMRequest commit = doPreExecuteCommitMPU(volumeName, bucketName, keyName, clientID, uploadID, partNumber);
      addKeyToTable(volumeName, bucketName, keyName, clientID);
      getS3MultipartUploadCommitReq(commit).validateAndUpdateCache(ozoneManager, trxnLogIndex++);
      partETags.put(partNumber, commit.getCommitMultiPartUploadRequest().getKeyArgs().getMetadataList().stream()
          .filter(kv -> kv.getKey().equals(OzoneConsts.ETAG)).findFirst().get().getValue());
    }

    // Complete with parts 1 and 3 only; part 2 is uploaded but not part of the object.
    List<Part> parts = Arrays.asList(
        Part.newBuilder().setETag(partETags.get(1)).setPartName(partETags.get(1)).setPartNumber(1).build(),
        Part.newBuilder().setETag(partETags.get(3)).setPartName(partETags.get(3)).setPartNumber(3).build());
    OMClientResponse completeResponse = getS3MultipartUploadCompleteReq(
        doPreExecuteCompleteMPU(volumeName, bucketName, keyName, uploadID, parts))
        .validateAndUpdateCache(ozoneManager, trxnLogIndex);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, completeResponse.getOMResponse().getStatus());

    BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation();
    completeResponse.checkAndUpdateDB(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    String expectedETag = DigestUtils.md5Hex(partETags.get(1) + partETags.get(3)) + "-2";
    assertEquals(expectedETag, completeResponse.getOMResponse().getCompleteMultiPartUploadResponse().getHash());
    assertEquals(expectedETag, omMetadataManager.getKeyTable(getBucketLayout())
        .get(getOzoneDBKey(volumeName, bucketName, keyName)).getMetadata().get(OzoneConsts.ETAG));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testPartsRenumberedSequentiallyOnComplete(boolean renumberingFinalized) throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    if (renumberingFinalized) {
      finalizeMultipartPartRenumbering();
    }

    OMClientResponse initiateResponse = getS3InitiateMultipartUploadReq(
        doPreExecuteInitiateMPU(volumeName, bucketName, keyName)).validateAndUpdateCache(ozoneManager, 1L);
    String uploadID = initiateResponse.getOMResponse().getInitiateMultiPartUploadResponse().getMultipartUploadID();

    Map<Integer, String> partETags = new HashMap<>();
    long trxnLogIndex = 2L;
    // Upload parts with non-contiguous part numbers 1, 3 and 5.
    for (int partNumber : new int[] {1, 3, 5}) {
      long clientID = Time.now() + partNumber;
      KeyLocation keyLocation = createKeyLocation(1000L + partNumber, 100L + partNumber);
      OMRequest commit = doPreExecuteCommitMPU(volumeName, bucketName, keyName,
          clientID, uploadID, partNumber, Collections.singletonList(keyLocation));
      addKeyToTable(volumeName, bucketName, keyName, clientID,
          Collections.singletonList(OmKeyLocationInfo.getFromProtobuf(keyLocation)));
      getS3MultipartUploadCommitReq(commit).validateAndUpdateCache(ozoneManager, trxnLogIndex++);
      partETags.put(partNumber, commit.getCommitMultiPartUploadRequest().getKeyArgs().getMetadataList().stream()
          .filter(kv -> kv.getKey().equals(OzoneConsts.ETAG)).findFirst().get().getValue());
    }

    List<Part> parts = Arrays.asList(
        Part.newBuilder().setETag(partETags.get(1)).setPartName(partETags.get(1)).setPartNumber(1).build(),
        Part.newBuilder().setETag(partETags.get(3)).setPartName(partETags.get(3)).setPartNumber(3).build(),
        Part.newBuilder().setETag(partETags.get(5)).setPartName(partETags.get(5)).setPartNumber(5).build());
    OMClientResponse completeResponse = getS3MultipartUploadCompleteReq(
        doPreExecuteCompleteMPU(volumeName, bucketName, keyName, uploadID, parts))
        .validateAndUpdateCache(ozoneManager, trxnLogIndex);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, completeResponse.getOMResponse().getStatus());

    BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation();
    completeResponse.checkAndUpdateDB(omMetadataManager, batchOperation);
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    OmKeyInfo completedKeyInfo = omMetadataManager.getKeyTable(getBucketLayout())
        .get(getOzoneDBKey(volumeName, bucketName, keyName));
    assertNotNull(completedKeyInfo);
    List<OmKeyLocationInfo> locations = completedKeyInfo.getLatestVersionLocations().getBlocksLatestVersionOnly();
    // Once MULTIPART_PART_RENUMBERING is finalized, parts uploaded as 1, 3 and 5 are renumbered to 1..3 at
    // completion; before that they keep their upload part numbers. The ascending order of the data is unchanged.
    assertEquals(renumberingFinalized ? Arrays.asList(1, 2, 3) : Arrays.asList(1, 3, 5),
        locations.stream().map(OmKeyLocationInfo::getPartNumber).collect(Collectors.toList()));
    assertEquals(Arrays.asList(1001L, 1003L, 1005L),
        locations.stream().map(OmKeyLocationInfo::getContainerID).collect(Collectors.toList()));
  }

  @Test
  public void testValidateAndUpdateCacheVolumeNotFound() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = UUID.randomUUID().toString();

    List<Part> partList = new ArrayList<>();

    OMRequest completeMultipartRequest = doPreExecuteCompleteMPU(volumeName,
        bucketName, keyName, UUID.randomUUID().toString(), partList);

    S3MultipartUploadCompleteRequest s3MultipartUploadCompleteRequest =
        getS3MultipartUploadCompleteReq(completeMultipartRequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadCompleteRequest.validateAndUpdateCache(ozoneManager, 3L);

    assertEquals(OzoneManagerProtocolProtos.Status.VOLUME_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());

  }

  @Test
  public void testValidateAndUpdateCacheBucketNotFound() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = UUID.randomUUID().toString();

    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    List<Part> partList = new ArrayList<>();

    OMRequest completeMultipartRequest = doPreExecuteCompleteMPU(volumeName,
        bucketName, keyName, UUID.randomUUID().toString(), partList);

    S3MultipartUploadCompleteRequest s3MultipartUploadCompleteRequest =
            getS3MultipartUploadCompleteReq(completeMultipartRequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadCompleteRequest.validateAndUpdateCache(ozoneManager, 3L);

    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());

  }

  @Test
  public void testValidateAndUpdateCacheNoSuchMultipartUploadError()
      throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = UUID.randomUUID().toString();

    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());
    List<Part> partList = new ArrayList<>();

    OMRequest completeMultipartRequest = doPreExecuteCompleteMPU(volumeName,
        bucketName, keyName, UUID.randomUUID().toString(), partList);

    // Doing  complete multipart upload request with out initiate.
    S3MultipartUploadCompleteRequest s3MultipartUploadCompleteRequest =
        getS3MultipartUploadCompleteReq(completeMultipartRequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadCompleteRequest.validateAndUpdateCache(ozoneManager, 3L);

    assertEquals(
        OzoneManagerProtocolProtos.Status.NO_SUCH_MULTIPART_UPLOAD_ERROR,
        omClientResponse.getOMResponse().getStatus());

  }

  protected void addKeyToTable(String volumeName, String bucketName,
                             String keyName, long clientID) throws Exception {
    OMRequestTestUtils.addKeyToTable(true, true, volumeName, bucketName,
        keyName, clientID, RatisReplicationConfig.getInstance(ONE), omMetadataManager);
  }

  protected void addKeyToTable(String volumeName, String bucketName,
      String keyName, long clientID, List<OmKeyLocationInfo> locationList)
      throws Exception {
    OMRequestTestUtils.addKeyToTable(true, true, volumeName, bucketName,
        keyName, clientID, RatisReplicationConfig.getInstance(ONE), 0L,
        omMetadataManager, locationList, 0L);
  }

  protected void addCommittedKeyToTable(String volumeName, String bucketName,
      String keyName, List<OmKeyLocationInfo> locationList) throws Exception {
    OMRequestTestUtils.addKeyToTable(false, false, volumeName, bucketName,
        keyName, 0L, RatisReplicationConfig.getInstance(ONE), 100L,
        omMetadataManager, locationList, 0L);
  }

  protected String getMultipartKey(String volumeName, String bucketName,
      String keyName, String multipartUploadID) throws IOException {
    return omMetadataManager.getMultipartKey(volumeName,
            bucketName, keyName, multipartUploadID);
  }

  private String getPartName(String volumeName, String bucketName,
      String keyName, String uploadID, int partNumber) {

    String dbOzoneKey = omMetadataManager.getOzoneKey(volumeName, bucketName,
        keyName);
    return S3MultipartUploadCommitPartRequest.getPartName(dbOzoneKey, uploadID,
        partNumber);
  }

  protected String getOzoneDBKey(String volumeName, String bucketName,
                                 String keyName) throws IOException {
    return omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);
  }

  protected String getKeyName() {
    return UUID.randomUUID().toString();
  }

  protected long getNamespaceCount() {
    return 1L;
  }
}

