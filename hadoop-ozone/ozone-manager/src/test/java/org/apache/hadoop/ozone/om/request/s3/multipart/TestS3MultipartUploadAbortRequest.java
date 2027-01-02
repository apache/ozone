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

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.UUID;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.key.OMKeyRequest;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.MultipartInfoInitiateRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Test Multipart upload abort request.
 */
public class TestS3MultipartUploadAbortRequest extends S3MultipartRequestTests {

  @Test
  public void testPreExecute() throws IOException {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = UUID.randomUUID().toString();

    doPreExecuteAbortMPU(volumeName, bucketName, keyName,
        UUID.randomUUID().toString());
  }

  @Test
  public void testPreExecuteWithInvalidUploadId() {
    OMRequest omRequest = OMRequestTestUtils.createAbortMPURequest(UUID.randomUUID().toString(),
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), "invalid/" + UUID.randomUUID());

    OMException e = assertThrows(OMException.class,
        () -> getS3MultipartUploadAbortReq(omRequest).preExecute(ozoneManager));
    assertEquals(NO_SUCH_MULTIPART_UPLOAD_ERROR, e.getResult());
  }

  @Test
  public void testPreExecutePermissionDeniedIsAudited() throws IOException {
    OMRequest omRequest = OMRequestTestUtils.createAbortMPURequest(UUID.randomUUID().toString(),
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), UUID.randomUUID().toString());
    assertPreExecuteAclDenialIsAudited(getS3MultipartUploadAbortReq(omRequest), OMAction.ABORT_MULTIPART_UPLOAD);
  }

  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"OBJECT_STORE", "FILE_SYSTEM_OPTIMIZED"})
  public void testAssumeS3Context(BucketLayout layout) throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = UUID.randomUUID().toString();

    OMRequest original = doPreExecuteAbortMPU("s3v", bucketName, keyName,
        UUID.randomUUID().toString());
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, layout);
    when(ozoneManager.getS3VolumeContext()).thenReturn(new S3VolumeContext(
        OmVolumeArgs.newBuilder().setVolume(volumeName).setOwnerName("owner").setAdminName("admin").build(), "owner"));
    OMRequest request = original.toBuilder().setAssumeS3Context(true).build();
    OMKeyRequest resolved = (OMKeyRequest) OzoneManagerRatisUtils.createClientRequest(request, ozoneManager);
    assertEquals(layout, resolved.getBucketLayout());
    OMRequest replicated = resolved.getOmRequest().toBuilder().clearAssumeS3Context().build();
    assertEquals(volumeName, replicated.getAbortMultiPartUploadRequest().getKeyArgs().getVolumeName());
    assertEquals(layout,
        ((OMKeyRequest) OzoneManagerRatisUtils.createClientRequest(replicated, ozoneManager)).getBucketLayout());
    verify(ozoneManager).getS3VolumeContext();
  }

  @Test
  public void testValidateAndUpdateCache() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();

    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    createParentPath(volumeName, bucketName);

    OMRequest initiateMPURequest = doPreExecuteInitiateMPU(volumeName,
        bucketName, keyName);

    S3InitiateMultipartUploadRequest s3InitiateMultipartUploadRequest =
        getS3InitiateMultipartUploadReq(initiateMPURequest);

    OMClientResponse omClientResponse =
        s3InitiateMultipartUploadRequest.validateAndUpdateCache(ozoneManager, 1L);

    String multipartUploadID = omClientResponse.getOMResponse()
        .getInitiateMultiPartUploadResponse().getMultipartUploadID();

    OMRequest abortMPURequest =
        doPreExecuteAbortMPU(volumeName, bucketName, keyName,
            multipartUploadID);

    S3MultipartUploadAbortRequest s3MultipartUploadAbortRequest =
        getS3MultipartUploadAbortReq(abortMPURequest);

    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    OmBucketInfo cachedBeforeAbort = omMetadataManager.getBucketTable()
        .getCacheValue(new CacheKey<>(bucketKey)).getCacheValue();

    omClientResponse =
        s3MultipartUploadAbortRequest.validateAndUpdateCache(ozoneManager, 2L);

    String multipartKey = omMetadataManager.getMultipartKey(volumeName,
        bucketName, keyName, multipartUploadID);

    String multipartOpenKey = getMultipartOpenKey(volumeName, bucketName,
        keyName, multipartUploadID);

    // Check table and response.
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omClientResponse.getOMResponse().getStatus());
    assertNull(omMetadataManager.getMultipartInfoTable().get(multipartKey));
    assertNull(omMetadataManager
        .getOpenKeyTable(s3MultipartUploadAbortRequest.getBucketLayout())
        .get(multipartOpenKey));

    // No part was committed, so the released quota is zero and only the instance identity shows
    // that the abort published the copy it released on.
    assertNotSame(cachedBeforeAbort, omMetadataManager.getBucketTable()
        .getCacheValue(new CacheKey<>(bucketKey)).getCacheValue());
  }

  /**
   * An upload of a key with ':' in its name, started before such names were rejected, can be aborted (HDDS-18115).
   */
  @Test
  public void testAbortUploadWithColonInKeyName() throws Exception {
    when(ozoneManager.getEnableFileSystemPaths()).thenReturn(true);
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String validKeyName = getKeyName();
    String keyName = validKeyName + ":x";
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    createParentPath(volumeName, bucketName);

    // Initiate the upload with the name that an earlier OM version accepted.
    OMRequest initiateMPURequest = doPreExecuteInitiateMPU(volumeName, bucketName, validKeyName);
    MultipartInfoInitiateRequest initiate = initiateMPURequest.getInitiateMultiPartUploadRequest();
    initiateMPURequest = initiateMPURequest.toBuilder().setInitiateMultiPartUploadRequest(initiate.toBuilder()
        .setKeyArgs(initiate.getKeyArgs().toBuilder().setKeyName(keyName))).build();
    String multipartUploadID = getS3InitiateMultipartUploadReq(initiateMPURequest)
        .validateAndUpdateCache(ozoneManager, 1L).getOMResponse()
        .getInitiateMultiPartUploadResponse().getMultipartUploadID();

    OMRequest abortMPURequest = doPreExecuteAbortMPU(volumeName, bucketName, keyName, multipartUploadID);
    OMClientResponse omClientResponse =
        getS3MultipartUploadAbortReq(abortMPURequest).validateAndUpdateCache(ozoneManager, 2L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, omClientResponse.getOMResponse().getStatus());
    assertNull(omMetadataManager.getMultipartInfoTable().get(
        omMetadataManager.getMultipartKey(volumeName, bucketName, keyName, multipartUploadID)));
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

    createParentPath(volumeName, bucketName);

    String multipartUploadID =
        initiateMultipartUploadWithSchemaVersion(volumeName, bucketName,
            keyName, 1);

    String multipartKey = omMetadataManager.getMultipartKey(volumeName,
        bucketName, keyName, multipartUploadID);
    OmMultipartKeyInfo multipartKeyInfo = omMetadataManager
        .getMultipartInfoTable().get(multipartKey);
    assertNotNull(multipartKeyInfo);
    assertEquals(1, multipartKeyInfo.getSchemaVersion());

    OMRequest abortMPURequest =
        doPreExecuteAbortMPU(volumeName, bucketName, keyName,
            multipartUploadID);

    S3MultipartUploadAbortRequest s3MultipartUploadAbortRequest =
        getS3MultipartUploadAbortReq(abortMPURequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadAbortRequest.validateAndUpdateCache(ozoneManager, 2L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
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

    createParentPath(volumeName, bucketName);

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

    String multipartKey = omMetadataManager.getMultipartKey(volumeName,
        bucketName, keyName, multipartUploadID);
    OmMultipartKeyInfo multipartKeyInfo = omMetadataManager
        .getMultipartInfoTable().get(multipartKey);
    assertNotNull(multipartKeyInfo);
    assertEquals(0, multipartKeyInfo.getSchemaVersion());

    // Cluster finalizes the split feature, the pre-existing legacy upload must
    // still be abortable.
    finalizeMpuPartsTableSplit();

    OMRequest abortMPURequest =
        doPreExecuteAbortMPU(volumeName, bucketName, keyName,
            multipartUploadID);

    S3MultipartUploadAbortRequest s3MultipartUploadAbortRequest =
        getS3MultipartUploadAbortReq(abortMPURequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadAbortRequest.validateAndUpdateCache(ozoneManager, 2L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omClientResponse.getOMResponse().getStatus());
  }

  @Test
  public void testValidateAndUpdateCacheMultipartNotFound() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = UUID.randomUUID().toString();

    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    String multipartUploadID = "randomMPU";

    OMRequest abortMPURequest =
        doPreExecuteAbortMPU(volumeName, bucketName, keyName,
            multipartUploadID);

    S3MultipartUploadAbortRequest s3MultipartUploadAbortRequest =
        getS3MultipartUploadAbortReq(abortMPURequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadAbortRequest.validateAndUpdateCache(ozoneManager, 2L);

    // Check table and response.
    assertEquals(
        OzoneManagerProtocolProtos.Status.NO_SUCH_MULTIPART_UPLOAD_ERROR,
        omClientResponse.getOMResponse().getStatus());

  }

  /**
   * Test abort MPU when omKeyInfo is null in openKeyTable.
   * This simulates the case where OpenKeyCleanupService has deleted the key
   * from openKeyTable leaving behind orphan parts in multipartInfoTable.
   */
  @Test
  public void testValidateAndUpdateCacheWithOrphanMultipartInfo() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = getKeyName();

    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    createParentPath(volumeName, bucketName);

    // Step 1: Initiate multipart upload
    OMRequest initiateMPURequest = doPreExecuteInitiateMPU(volumeName,
        bucketName, keyName);

    S3InitiateMultipartUploadRequest s3InitiateMultipartUploadRequest =
        getS3InitiateMultipartUploadReq(initiateMPURequest);

    OMClientResponse omClientResponse =
        s3InitiateMultipartUploadRequest.validateAndUpdateCache(ozoneManager, 1L);

    String multipartUploadID = omClientResponse.getOMResponse()
        .getInitiateMultiPartUploadResponse().getMultipartUploadID();

    String multipartKey = omMetadataManager.getMultipartKey(volumeName,
        bucketName, keyName, multipartUploadID);
    String multipartOpenKey = getMultipartOpenKey(volumeName, bucketName,
        keyName, multipartUploadID);

    // Step 2: Verify initial state - both tables have entries
    assertNotNull(omMetadataManager.getMultipartInfoTable().get(multipartKey));
    assertNotNull(omMetadataManager.getOpenKeyTable(getBucketLayout()).get(multipartOpenKey));

    // Step 3: Simulate OpenKeyCleanupService deleting the entry from openKeyTable
    // while keeping the multipartInfoTable entry (orphan scenario)
    // Mark the entry as deleted in the cache
    omMetadataManager.getOpenKeyTable(getBucketLayout())
        .addCacheEntry(new CacheKey<>(multipartOpenKey),
            CacheValue.get(100L));

    // Verify orphan state: multipartInfoTable has entry, openKeyTable doesn't
    assertNotNull(omMetadataManager.getMultipartInfoTable().get(multipartKey));
    assertNull(omMetadataManager.getOpenKeyTable(getBucketLayout()).get(multipartOpenKey));

    // Step 4: Now abort the multipart upload with orphaned metadata
    OMRequest abortMPURequest =
        doPreExecuteAbortMPU(volumeName, bucketName, keyName,
            multipartUploadID);

    S3MultipartUploadAbortRequest s3MultipartUploadAbortRequest =
        getS3MultipartUploadAbortReq(abortMPURequest);

    // This should succeed despite omKeyInfo being null (orphan cleanup case)
    omClientResponse =
        s3MultipartUploadAbortRequest.validateAndUpdateCache(ozoneManager, 2L);

    // Check response - abort should succeed
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omClientResponse.getOMResponse().getStatus());

    // Verify cleanup: multipartInfoTable entry should be removed
    assertNull(omMetadataManager.getMultipartInfoTable().get(multipartKey));

    // Verify openKeyTable entry remains null
    assertNull(omMetadataManager
        .getOpenKeyTable(s3MultipartUploadAbortRequest.getBucketLayout())
        .get(multipartOpenKey));
  }

  @Test
  public void testValidateAndUpdateCacheVolumeNotFound() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = UUID.randomUUID().toString();


    String multipartUploadID = "randomMPU";

    OMRequest abortMPURequest =
        doPreExecuteAbortMPU(volumeName, bucketName, keyName,
            multipartUploadID);

    S3MultipartUploadAbortRequest s3MultipartUploadAbortRequest =
        new S3MultipartUploadAbortRequest(abortMPURequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadAbortRequest.validateAndUpdateCache(ozoneManager, 2L);

    // Check table and response.
    assertEquals(
        OzoneManagerProtocolProtos.Status.VOLUME_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());

  }

  @Test
  public void testValidateAndUpdateCacheBucketNotFound() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String keyName = UUID.randomUUID().toString();


    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);

    String multipartUploadID = "randomMPU";

    OMRequest abortMPURequest =
        doPreExecuteAbortMPU(volumeName, bucketName, keyName,
            multipartUploadID);

    S3MultipartUploadAbortRequest s3MultipartUploadAbortRequest =
        new S3MultipartUploadAbortRequest(abortMPURequest);

    OMClientResponse omClientResponse =
        s3MultipartUploadAbortRequest.validateAndUpdateCache(ozoneManager, 2L);

    // Check table and response.
    assertEquals(
        OzoneManagerProtocolProtos.Status.BUCKET_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());

  }

  protected String getKeyName() {
    return UUID.randomUUID().toString();
  }

  protected void createParentPath(String volumeName, String bucketName)
      throws Exception {
    // no parent hierarchy
  }

  protected String getMultipartOpenKey(String volumeName, String bucketName,
      String keyName, String multipartUploadID) throws IOException {
    return omMetadataManager.getMultipartKey(volumeName,
        bucketName, keyName, multipartUploadID);
  }
}
