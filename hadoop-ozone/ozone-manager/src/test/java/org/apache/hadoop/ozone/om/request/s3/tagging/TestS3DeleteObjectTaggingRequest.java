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

package org.apache.hadoop.ozone.om.request.s3.tagging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.key.OMKeyRequestTests;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteObjectTaggingRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Test delete object tagging request.
 */
public class TestS3DeleteObjectTaggingRequest extends OMKeyRequestTests {

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testS3VolumeContextBeforeLayoutSelection(boolean assumeS3Context) throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    String ozoneKey = addKeyToTable(getTags(2));
    when(ozoneManager.getS3VolumeContext()).thenReturn(new S3VolumeContext(
        OmVolumeArgs.newBuilder().setVolume(volumeName).setOwnerName("owner").setAdminName("admin").build(), "owner"));
    OMRequest original = createDeleteObjectTaggingRequest(assumeS3Context ? "s3v" : volumeName, bucketName, keyName)
        .toBuilder().setAssumeS3Context(assumeS3Context).build();

    S3DeleteObjectTaggingRequest resolved =
        (S3DeleteObjectTaggingRequest) OzoneManagerRatisUtils.createClientRequest(original, ozoneManager);
    assertThat(resolved.getBucketLayout()).isEqualTo(getBucketLayout());
    OMRequest replicated = resolved.preExecute(ozoneManager).toBuilder().clearAssumeS3Context().build();
    assertThat(replicated.getDeleteObjectTaggingRequest().getKeyArgs().getVolumeName()).isEqualTo(volumeName);
    S3DeleteObjectTaggingRequest replayed =
        (S3DeleteObjectTaggingRequest) OzoneManagerRatisUtils.createClientRequest(replicated, ozoneManager);
    assertThat(replayed.getBucketLayout()).isEqualTo(getBucketLayout());
    assertThat(replayed.validateAndUpdateCache(ozoneManager, 2L).getOMResponse().getStatus())
        .isEqualTo(OzoneManagerProtocolProtos.Status.OK);
    OmKeyInfo keyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    assertThat(keyInfo).isNotNull();
    assertThat(keyInfo.getTags()).isEmpty();
    verify(ozoneManager, times(assumeS3Context ? 1 : 0)).getS3VolumeContext();
  }

  @Test
  public void testPreExecute() throws Exception {
    doPreExecute(volumeName, bucketName, keyName);
  }

  @Test
  public void testPreExecutePermissionDeniedIsAudited() throws Exception {
    OMRequest originalRequest = createDeleteObjectTaggingRequest(volumeName, bucketName, keyName);
    assertPreExecuteAclDenialIsAudited(getDeleteObjectTaggingRequest(originalRequest), OMAction.DELETE_OBJECT_TAGGING);
  }

  @Test
  public void testPreExecutePermissionDeniedOnLinkAuditsSourceBucket() throws Exception {
    resolveRequestedBucketAsLinkTo("source-volume", "source-bucket");
    OMRequest originalRequest = createDeleteObjectTaggingRequest(volumeName, bucketName, keyName);
    AuditMessage message = assertPreExecuteAclDenialIsAudited(getDeleteObjectTaggingRequest(originalRequest),
        OMAction.DELETE_OBJECT_TAGGING);
    assertThat(message.getFormattedMessage())
        .contains("\"volume\":\"source-volume\"", "\"bucket\":\"source-bucket\"")
        .doesNotContain(bucketName);
  }

  @Test
  public void testValidateAndUpdateCacheSuccess() throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    Map<String, String> tags = getTags(5);
    String ozoneKey = addKeyToTable(tags);

    OmKeyInfo omKeyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    assertNotNull(omKeyInfo);
    assertEquals(tags.size(), omKeyInfo.getTags().size());

    OMRequest originalRequest = createDeleteObjectTaggingRequest(volumeName, bucketName, keyName);

    S3DeleteObjectTaggingRequest request = getDeleteObjectTaggingRequest(originalRequest);

    OMRequest modifiedRequest = request.preExecute(ozoneManager);

    request = getDeleteObjectTaggingRequest(modifiedRequest);

    OMClientResponse omClientResponse =
        request.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getDeleteObjectTaggingResponse());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.DeleteObjectTagging, omResponse.getCmdType());

    OmKeyInfo updatedKeyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    assertNotNull(updatedKeyInfo);
    assertEquals(omKeyInfo.getVolumeName(), updatedKeyInfo.getVolumeName());
    assertEquals(omKeyInfo.getBucketName(), updatedKeyInfo.getBucketName());
    assertEquals(omKeyInfo.getKeyName(), updatedKeyInfo.getKeyName());
    assertEquals(0, updatedKeyInfo.getTags().size());
  }

  @Test
  public void testValidateAndUpdateCacheVolumeNotFound() throws Exception {
    OMRequest modifiedOmRequest =
        doPreExecute(volumeName, bucketName, keyName);

    S3DeleteObjectTaggingRequest request = getDeleteObjectTaggingRequest(modifiedOmRequest);

    OMClientResponse omClientResponse =
        request.validateAndUpdateCache(ozoneManager, 2L);

    assertEquals(OzoneManagerProtocolProtos.Status.VOLUME_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());
  }

  @Test
  public void testValidateAndUpdateCacheBucketNotFound() throws Exception {
    OMRequestTestUtils.addVolumeToDB(volumeName, OzoneConsts.OZONE, omMetadataManager);

    OMRequest modifiedOmRequest =
        doPreExecute(volumeName, bucketName, keyName);

    S3DeleteObjectTaggingRequest request = getDeleteObjectTaggingRequest(modifiedOmRequest);

    OMClientResponse omClientResponse =
        request.validateAndUpdateCache(ozoneManager, 2L);

    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());
  }

  @Test
  public void testValidateAndUpdateCacheKeyNotFound() throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());

    OMRequest modifiedOmRequest =
        doPreExecute(volumeName, bucketName, keyName);

    S3DeleteObjectTaggingRequest request = getDeleteObjectTaggingRequest(modifiedOmRequest);

    OMClientResponse omClientResponse =
        request.validateAndUpdateCache(ozoneManager, 2L);

    assertEquals(OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());
  }

  protected OMRequest doPreExecute(String volumeName, String bucketName,
                                   String keyName) throws Exception {
    OMRequest originalRequest = createDeleteObjectTaggingRequest(
        volumeName, bucketName, keyName);

    S3DeleteObjectTaggingRequest request = getDeleteObjectTaggingRequest(originalRequest);

    OMRequest modifiedRequest = request.preExecute(ozoneManager);
    verifyRequest(modifiedRequest, originalRequest);

    return modifiedRequest;
  }

  public OMRequest createDeleteObjectTaggingRequest(String volumeName,
                                                    String bucketName,
                                                    String keyName) {
    KeyArgs.Builder keyArgs = KeyArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setKeyName(keyName);


    DeleteObjectTaggingRequest deleteObjectTaggingRequest =
        DeleteObjectTaggingRequest.newBuilder()
            .setKeyArgs(keyArgs)
            .build();

    return OMRequest.newBuilder()
        .setDeleteObjectTaggingRequest(deleteObjectTaggingRequest)
        .setCmdType(Type.DeleteObjectTagging)
        .setClientId(UUID.randomUUID().toString())
        .build();
  }

  private void verifyRequest(OMRequest modifiedRequest, OMRequest originalRequest) {

    KeyArgs original = originalRequest.getDeleteObjectTaggingRequest().getKeyArgs();

    KeyArgs updated = modifiedRequest.getDeleteObjectTaggingRequest().getKeyArgs();

    assertEquals(original.getVolumeName(), updated.getVolumeName());
    assertEquals(original.getBucketName(), updated.getBucketName());
    assertEquals(original.getKeyName(), updated.getKeyName());
    assertEquals(original.getTagsList(), updated.getTagsList());
    // Modification time will not be set for object tagging request
    assertFalse(updated.hasModificationTime());
  }

  protected String addKeyToTable(Map<String, String> tags) throws Exception {
    OmKeyInfo omKeyInfo = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName,
        RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE))
        .addAllTags(tags)
        .build();
    OMRequestTestUtils.addKeyToTable(false, false, omKeyInfo,
        clientID, 1L, omMetadataManager);
    return omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);
  }

  protected S3DeleteObjectTaggingRequest getDeleteObjectTaggingRequest(OMRequest originalRequest) {
    return new S3DeleteObjectTaggingRequest(originalRequest, getBucketLayout(), omMetadataManager);
  }

  protected Map<String, String> getTags(int size) {
    Map<String, String> tags = new HashMap<>();
    for (int i = 0; i < size; i++) {
      tags.put("tag-key-" + UUID.randomUUID(), "tag-value-" + UUID.randomUUID());
    }
    return tags;
  }
}
