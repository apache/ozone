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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfoGroup;
import org.apache.hadoop.ozone.om.helpers.OmMultipartKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OzoneFSUtils;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.file.OMFileRequest;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Part;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;

/**
 * Tests S3 Multipart Upload Complete request.
 */
public class TestS3MultipartUploadCompleteRequestWithFSO
    extends TestS3MultipartUploadCompleteRequest {

  @Override
  protected String getKeyName() {
    String parentDir = UUID.randomUUID().toString() + "/a/b/c";
    String fileName = "file1";
    String keyName = parentDir + OzoneConsts.OM_KEY_PREFIX + fileName;
    return keyName;
  }

  @Override
  protected long getNamespaceCount() {
    // parent directory count which is also created
    return 5L;
  }

  @Override
  protected void addVolumeAndBucket(String volumeName, String bucketName)
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, BucketLayout.FILE_SYSTEM_OPTIMIZED);
  }

  @Override
  protected void addKeyToTable(String volumeName, String bucketName,
      String keyName, long clientID) throws Exception {
    // need to initialize parentID
    String parentDir = OzoneFSUtils.getParentDir(keyName);
    assertNotEquals("Parent doesn't exists!", parentDir, keyName);

    // add parentDir to dirTable
    long parentID = getParentID(volumeName, bucketName, keyName);
    long txnId = 2;
    long objectId = parentID + 1;

    OmKeyInfo omKeyInfoFSO =
        OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName,
                RatisReplicationConfig.getInstance(ONE), new OmKeyLocationInfoGroup(0L, new ArrayList<>(), true))
            .setObjectID(objectId)
            .setParentObjectID(parentID)
            .setUpdateID(txnId)
            .build();

    // add key to openFileTable
    String fileName = OzoneFSUtils.getFileName(keyName);
    omKeyInfoFSO.setKeyName(fileName);
    OMRequestTestUtils.addFileToKeyTable(true, false,
            fileName, omKeyInfoFSO, clientID, omKeyInfoFSO.getObjectID(),
            omMetadataManager);
  }

  @Override
  protected void addKeyToTable(String volumeName, String bucketName,
      String keyName, long clientID, List<OmKeyLocationInfo> locationList)
      throws Exception {
    long parentID = getParentID(volumeName, bucketName, keyName);
    long txnId = 2;
    long objectId = parentID + 1;

    OmKeyInfo omKeyInfoFSO =
        OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName,
                RatisReplicationConfig.getInstance(ONE), new OmKeyLocationInfoGroup(0L, new ArrayList<>(), true))
            .setObjectID(objectId)
            .setParentObjectID(parentID)
            .setUpdateID(txnId)
            .build();
    omKeyInfoFSO.appendNewBlocks(locationList, false);

    // add key to openFileTable
    String fileName = OzoneFSUtils.getFileName(keyName);
    omKeyInfoFSO.setKeyName(fileName);
    OMRequestTestUtils.addFileToKeyTable(true, false,
            fileName, omKeyInfoFSO, clientID, omKeyInfoFSO.getObjectID(),
            omMetadataManager);
  }

  @Override
  protected void addCommittedKeyToTable(String volumeName, String bucketName,
      String keyName, List<OmKeyLocationInfo> locationList) throws Exception {
    long parentID = getParentID(volumeName, bucketName, keyName);

    OmKeyInfo omKeyInfoFSO =
        OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName,
                RatisReplicationConfig.getInstance(ONE), new OmKeyLocationInfoGroup(0L, new ArrayList<>(), false))
            .setObjectID(parentID + 2)
            .setParentObjectID(parentID)
            .setUpdateID(0L)
            .build();
    omKeyInfoFSO.appendNewBlocks(locationList, false);

    // add key to fileTable
    String fileName = OzoneFSUtils.getFileName(keyName);
    omKeyInfoFSO.setKeyName(fileName);
    OMRequestTestUtils.addFileToKeyTable(false, false,
            fileName, omKeyInfoFSO, 0L, 100L, omMetadataManager);
  }

  @Test
  public void testValidateAndUpdateCacheFileExistsInParentPath() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    addVolumeAndBucket(volumeName, bucketName);
    long volumeId = omMetadataManager.getVolumeId(volumeName);
    long bucketId = omMetadataManager.getBucketId(volumeName, bucketName);
    OMRequest initiateRequest = doPreExecuteInitiateMPU(volumeName, bucketName, "a/b");
    String uploadId = getS3InitiateMultipartUploadReq(initiateRequest).validateAndUpdateCache(ozoneManager, 1L)
        .getOMResponse().getInitiateMultiPartUploadResponse().getMultipartUploadID();
    String dirKey = omMetadataManager.getOzonePathKey(volumeId, bucketId, bucketId, "a");
    long dirId = omMetadataManager.getDirectoryTable().get(dirKey).getObjectID();
    String openKey = omMetadataManager.getMultipartKey(volumeId, bucketId, dirId, "b", uploadId);
    OmKeyInfo openKeyInfo = omMetadataManager.getOpenKeyTable(getBucketLayout()).get(openKey);
    assertNotNull(openKeyInfo);
    omMetadataManager.getDirectoryTable().addCacheEntry(new CacheKey<>(dirKey), CacheValue.get(2L));
    OmKeyInfo fileInfo = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, "a",
        RatisReplicationConfig.getInstance(ONE)).setParentObjectID(bucketId).build();
    OMRequestTestUtils.addFileToKeyTable(false, true, "a", fileInfo, 0L, 2L, omMetadataManager);

    OMRequest request = doPreExecuteCompleteMPU(volumeName, bucketName, "a/b", uploadId, new ArrayList<>());
    OMClientResponse response = getS3MultipartUploadCompleteReq(request).validateAndUpdateCache(ozoneManager, 3L);

    assertEquals(OzoneManagerProtocolProtos.Status.NOT_A_FILE, response.getOMResponse().getStatus());
    assertEquals(openKeyInfo, omMetadataManager.getOpenKeyTable(getBucketLayout()).get(openKey));
    assertNull(omMetadataManager.getOpenKeyTable(getBucketLayout())
        .get(omMetadataManager.getMultipartKey(volumeId, bucketId, bucketId, "b", uploadId)));
  }

  @Test
  public void testValidateAndUpdateCacheDirectoryExistsAtKey() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    addVolumeAndBucket(volumeName, bucketName);
    long volumeId = omMetadataManager.getVolumeId(volumeName);
    long bucketId = omMetadataManager.getBucketId(volumeName, bucketName);
    OMClientResponse initiateResponse = getS3InitiateMultipartUploadReq(
        doPreExecuteInitiateMPU(volumeName, bucketName, "x/a")).validateAndUpdateCache(ozoneManager, 1L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, initiateResponse.getOMResponse().getStatus());
    String uploadId = initiateResponse.getOMResponse().getInitiateMultiPartUploadResponse().getMultipartUploadID();
    long oldParentId = omMetadataManager.getDirectoryTable()
        .get(omMetadataManager.getOzonePathKey(volumeId, bucketId, bucketId, "x")).getObjectID();
    String openKey = omMetadataManager.getMultipartKey(volumeId, bucketId, oldParentId, "a", uploadId);
    String multipartKey = omMetadataManager.getMultipartKey(volumeName, bucketName, "x/a", uploadId);
    OmKeyInfo openKeyInfo = omMetadataManager.getOpenKeyTable(getBucketLayout()).get(openKey);
    OmMultipartKeyInfo multipartKeyInfo = omMetadataManager.getMultipartInfoTable().get(multipartKey);
    assertNotNull(openKeyInfo);
    assertNotNull(multipartKeyInfo);
    // Replace "x" with a new directory that has a directory "a" in it.
    OMRequestTestUtils.addParentsToDirTable(volumeName, bucketName, "x/a", omMetadataManager);
    long newParentId = omMetadataManager.getDirectoryTable()
        .get(omMetadataManager.getOzonePathKey(volumeId, bucketId, bucketId, "x")).getObjectID();
    assertNotEquals(oldParentId, newParentId);

    OMRequest request = doPreExecuteCompleteMPU(volumeName, bucketName, "x/a", uploadId, new ArrayList<>());
    OMClientResponse response = getS3MultipartUploadCompleteReq(request).validateAndUpdateCache(ozoneManager, 3L);

    assertEquals(OzoneManagerProtocolProtos.Status.NOT_A_FILE, response.getOMResponse().getStatus());
    assertEquals(openKeyInfo, omMetadataManager.getOpenKeyTable(getBucketLayout()).get(openKey));
    assertNull(omMetadataManager.getOpenKeyTable(getBucketLayout())
        .get(omMetadataManager.getMultipartKey(volumeId, bucketId, newParentId, "a", uploadId)));
    OmMultipartKeyInfo multipartKeyInfoAfter = omMetadataManager.getMultipartInfoTable().get(multipartKey);
    assertNotNull(multipartKeyInfoAfter);
    assertEquals(multipartKeyInfo.getUpdateID(), multipartKeyInfoAfter.getUpdateID());
  }

  @Test
  public void testValidateAndUpdateCacheParentDirectoryDeleted() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    addVolumeAndBucket(volumeName, bucketName);
    long volumeId = omMetadataManager.getVolumeId(volumeName);
    long bucketId = omMetadataManager.getBucketId(volumeName, bucketName);
    OMRequest initiateRequest = doPreExecuteInitiateMPU(volumeName, bucketName, "a/b");
    String uploadId = getS3InitiateMultipartUploadReq(initiateRequest).validateAndUpdateCache(ozoneManager, 1L)
        .getOMResponse().getInitiateMultiPartUploadResponse().getMultipartUploadID();
    long clientID = Time.now();
    S3MultipartUploadCommitPartRequest commitRequest = getS3MultipartUploadCommitReq(
        doPreExecuteCommitMPU(volumeName, bucketName, "a/b", clientID, uploadId, 1));
    addKeyToTable(volumeName, bucketName, "a/b", clientID);
    commitRequest.validateAndUpdateCache(ozoneManager, 2L);
    String eTag = commitRequest.getOmRequest().getCommitMultiPartUploadRequest().getKeyArgs().getMetadataList()
        .stream().filter(keyValue -> keyValue.getKey().equals(OzoneConsts.ETAG)).findFirst().get().getValue();
    String dirKey = omMetadataManager.getOzonePathKey(volumeId, bucketId, bucketId, "a");
    omMetadataManager.getDirectoryTable().addCacheEntry(new CacheKey<>(dirKey), CacheValue.get(3L));

    List<Part> parts = Collections.singletonList(Part.newBuilder().setETag(eTag).setPartName(eTag).setPartNumber(1)
        .build());
    OMRequest request = doPreExecuteCompleteMPU(volumeName, bucketName, "a/b", uploadId, parts);
    OMClientResponse response = getS3MultipartUploadCompleteReq(request).validateAndUpdateCache(ozoneManager, 4L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
  }

  private long getParentID(String volumeName, String bucketName,
                           String keyName) throws IOException {
    final long volumeId = omMetadataManager.getVolumeId(volumeName);
    final long bucketId = omMetadataManager.getBucketId(volumeName,
            bucketName);
    return OMFileRequest.getParentID(volumeId, bucketId,
            keyName, omMetadataManager);
  }

  @Override
  protected String getOzoneDBKey(String volumeName, String bucketName,
                                 String keyName) throws IOException {
    long parentID = getParentID(volumeName, bucketName, keyName);
    String fileName = OzoneFSUtils.getFileName(keyName);
    final long volumeId = omMetadataManager.getVolumeId(volumeName);
    final long bucketId = omMetadataManager.getBucketId(volumeName,
            bucketName);
    return omMetadataManager.getOzonePathKey(volumeId, bucketId,
            parentID, fileName);
  }

  @Override
  protected S3MultipartUploadCompleteRequest getS3MultipartUploadCompleteReq(
          OMRequest omRequest) throws IOException {
    S3MultipartUploadCompleteRequest request = new S3MultipartUploadCompleteRequestWithFSO(omRequest,
        BucketLayout.FILE_SYSTEM_OPTIMIZED, omMetadataManager);
    request.setUGI(UserGroupInformation.getCurrentUser());
    return request;
  }

  @Override
  protected S3MultipartUploadCommitPartRequest getS3MultipartUploadCommitReq(
      OMRequest omRequest) throws IOException {
    S3MultipartUploadCommitPartRequest request = new S3MultipartUploadCommitPartRequestWithFSO(omRequest,
        BucketLayout.FILE_SYSTEM_OPTIMIZED, omMetadataManager);
    request.setUGI(UserGroupInformation.getCurrentUser());
    return request;
  }

  @Override
  protected S3InitiateMultipartUploadRequest getS3InitiateMultipartUploadReq(
      OMRequest initiateMPURequest) throws IOException {
    S3InitiateMultipartUploadRequest request = new S3InitiateMultipartUploadRequestWithFSO(initiateMPURequest,
        BucketLayout.FILE_SYSTEM_OPTIMIZED, omMetadataManager);
    request.setUGI(UserGroupInformation.getCurrentUser());
    return request;
  }

  @Override
  public BucketLayout getBucketLayout() {
    return BucketLayout.FILE_SYSTEM_OPTIMIZED;
  }
}
