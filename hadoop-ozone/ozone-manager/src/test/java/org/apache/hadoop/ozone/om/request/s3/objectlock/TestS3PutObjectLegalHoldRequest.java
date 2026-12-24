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

package org.apache.hadoop.ozone.om.request.s3.objectlock;

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OMAuditLogger;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.key.OMKeyRequestTests;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.PutObjectLegalHoldRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/**
 * Test put object legal hold request.
 */
public class TestS3PutObjectLegalHoldRequest extends OMKeyRequestTests {

  private static final Map<String, String> TAGS = ImmutableMap.of("tag1", "value1");
  private static final long MODIFICATION_TIME = 1_700_000_000_000L;

  @Override
  public BucketLayout getBucketLayout() {
    return BucketLayout.OBJECT_STORE;
  }

  @Test
  public void testPreExecute() throws Exception {
    addBucket(true);
    OMRequest originalRequest = createPutObjectLegalHoldRequest(true);

    OMRequest modifiedRequest = getPutObjectLegalHoldRequest(originalRequest).preExecute(ozoneManager);

    KeyArgs original = originalRequest.getPutObjectLegalHoldRequest().getKeyArgs();
    KeyArgs updated = modifiedRequest.getPutObjectLegalHoldRequest().getKeyArgs();
    assertEquals(original.getVolumeName(), updated.getVolumeName());
    assertEquals(original.getBucketName(), updated.getBucketName());
    assertEquals(original.getKeyName(), updated.getKeyName());
    // Modification time will not be set for object legal hold request
    assertFalse(updated.hasModificationTime());
    assertThat(modifiedRequest.getPutObjectLegalHoldRequest().getLegalHold()).isTrue();
    OmBucketInfo bucketInfo = omMetadataManager.getBucketTable().get(
        omMetadataManager.getBucketKey(volumeName, bucketName));
    assertEquals(bucketInfo.getObjectID(), modifiedRequest.getPutObjectLegalHoldRequest().getBucketObjectId());
  }

  @Test
  public void testPreExecuteBeforeFinalization() {
    OMVersionManager versionManager = OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager();
    when(ozoneManager.getVersionManager()).thenReturn(versionManager);
    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true));

    OMException e = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));

    assertEquals(NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION, e.getResult());
  }

  @ParameterizedTest
  @ValueSource(strings = {"admin", "bucketOwner", "volumeOwner"})
  public void testPreExecuteNativeAclsAllowOwnersAndAdmin(String user) throws Exception {
    addBucket(true);
    useNativeAcls(volumeName, bucketName);
    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true));
    request.setUGI(UserGroupInformation.createRemoteUser(user));

    OMRequest modifiedRequest = request.preExecute(ozoneManager);

    assertThat(modifiedRequest.getPutObjectLegalHoldRequest().getLegalHold()).isTrue();
  }

  @Test
  public void testPreExecuteNativeAclsDenyOtherUsers() throws Exception {
    useNativeAcls(volumeName, bucketName);
    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true));
    // The key ACL check is not stubbed, so it would allow this user.
    request.setUGI(UserGroupInformation.createRemoteUser("other"));

    OMException e = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));

    assertEquals(PERMISSION_DENIED, e.getResult());
    // OMExecutionFlow writes the audit builder of a request whose preExecute failed.
    OMAuditLogger.log(request.getAuditBuilder());
    AuditMessage message = getAuditMessage();
    assertEquals(OMAction.PUT_OBJECT_LEGAL_HOLD.getAction(), message.getOp());
    assertThat(message.getFormattedMessage()).contains("ret=FAILURE");
  }

  @ParameterizedTest
  @ValueSource(strings = {"admin", "bucketOwner", "volumeOwner"})
  public void testPreExecuteNativeAclsDenyBlacklisted(String user) throws Exception {
    useNativeAcls(volumeName, bucketName);
    when(ozoneManager.isBlacklisted(any(UserGroupInformation.class))).thenReturn(true);
    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true));
    request.setUGI(UserGroupInformation.createRemoteUser(user));

    OMException e = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));

    assertEquals(PERMISSION_DENIED, e.getResult());
  }

  @Test
  public void testPreExecuteNativeAclsOnLinkCheckSourceBucket() throws Exception {
    addBucket("source-volume", "source-bucket", true);
    resolveRequestedBucketAsLinkTo("source-volume", "source-bucket");
    useNativeAcls("source-volume", "source-bucket");
    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true));
    request.setUGI(UserGroupInformation.createRemoteUser("bucketOwner"));

    KeyArgs updated = request.preExecute(ozoneManager).getPutObjectLegalHoldRequest().getKeyArgs();

    assertEquals("source-volume", updated.getVolumeName());
    assertEquals("source-bucket", updated.getBucketName());
  }

  @Test
  public void testPreExecuteOtherAuthorizerChecksKeyWriteAcl() throws Exception {
    addBucket(true);
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(false);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    S3PutObjectLegalHoldRequest request = spy(getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true)));
    // Stub the ACL check so the branch can be asserted without a real authorizer.
    doNothing().when(request).checkAcls(eq(ozoneManager), eq(OzoneObj.ResourceType.KEY), eq(OzoneObj.StoreType.OZONE),
        eq(ACLType.WRITE), eq(volumeName), eq(bucketName), eq(keyName));

    request.preExecute(ozoneManager);

    verify(request).checkAcls(eq(ozoneManager), eq(OzoneObj.ResourceType.KEY), eq(OzoneObj.StoreType.OZONE),
        eq(ACLType.WRITE), eq(volumeName), eq(bucketName), eq(keyName));
  }

  @Test
  public void testPreExecuteResolveBucketLinkFailureAudited() throws Exception {
    when(ozoneManager.resolveBucketLink(any(KeyArgs.class), any(OMClientRequest.class)))
        .thenThrow(new OMException("READ denied on the link bucket", PERMISSION_DENIED));
    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true));

    OMException e = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));

    assertEquals(PERMISSION_DENIED, e.getResult());
    OMAuditLogger.log(request.getAuditBuilder());
    AuditMessage message = getAuditMessage();
    assertEquals(OMAction.PUT_OBJECT_LEGAL_HOLD.getAction(), message.getOp());
    assertThat(message.getFormattedMessage()).contains("ret=FAILURE");
  }

  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  public void testValidateAndUpdateCache(boolean legalHold, boolean hasRetention) throws Exception {
    addBucket(true);
    ObjectRetention retention = hasRetention ? new ObjectRetention(RetentionMode.COMPLIANCE, Long.MAX_VALUE, null)
        : null;
    String ozoneKey = addKeyToTable(retention, !legalHold);

    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(
        getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(legalHold)).preExecute(ozoneManager));
    OMResponse omResponse = request.validateAndUpdateCache(ozoneManager, 2L).getOMResponse();

    assertEquals(Status.OK, omResponse.getStatus());
    assertEquals(Type.PutObjectLegalHold, omResponse.getCmdType());
    assertThat(omResponse.hasPutObjectLegalHoldResponse()).isTrue();

    OmKeyInfo updatedKeyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    assertEquals(legalHold, updatedKeyInfo.getLegalHold());
    assertEquals(2L, updatedKeyInfo.getUpdateID());
    assertEquals(retention, updatedKeyInfo.getRetention());
    assertEquals(TAGS, updatedKeyInfo.getTags());
    assertEquals(MODIFICATION_TIME, updatedKeyInfo.getModificationTime());

    OMAuditLogger.log(request.getAuditBuilder());
    AuditMessage message = getAuditMessage();
    assertEquals(OMAction.PUT_OBJECT_LEGAL_HOLD.getAction(), message.getOp());
    assertThat(message.getFormattedMessage()).contains("ret=SUCCESS", "\"legalHold\":\"" + legalHold + "\"");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testValidateAndUpdateCacheKeyWithoutLegalHold(boolean legalHold) throws Exception {
    addBucket(true);
    String ozoneKey = addKeyToTable(null, null);
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey).getLegalHold());

    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(
        getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(legalHold)).preExecute(ozoneManager));
    OMResponse omResponse = request.validateAndUpdateCache(ozoneManager, 2L).getOMResponse();

    assertEquals(Status.OK, omResponse.getStatus());
    assertEquals(legalHold, omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey).getLegalHold());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testValidateAndUpdateCacheBucketWithoutObjectLock(boolean keyExists) throws Exception {
    addBucket(false);
    String ozoneKey = omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);
    if (keyExists) {
      addKeyToTable(null, false);
    }

    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(
        getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true)).preExecute(ozoneManager));
    OMResponse omResponse = request.validateAndUpdateCache(ozoneManager, 2L).getOMResponse();

    assertEquals(Status.INVALID_REQUEST, omResponse.getStatus());
    assertEquals("Bucket is missing Object Lock Configuration", omResponse.getMessage());
    OmKeyInfo keyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    if (keyExists) {
      assertFalse(keyInfo.getLegalHold());
    } else {
      assertNull(keyInfo);
    }
  }

  @Test
  public void testValidateAndUpdateCacheKeyNotFound() throws Exception {
    addBucket(true);

    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(
        getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true)).preExecute(ozoneManager));
    OMResponse omResponse = request.validateAndUpdateCache(ozoneManager, 2L).getOMResponse();

    assertEquals(Status.KEY_NOT_FOUND, omResponse.getStatus());
  }

  @Test
  public void testValidateAndUpdateCacheBucketReplaced() throws Exception {
    addBucket(true);
    String ozoneKey = addKeyToTable(null, false);
    OMRequest prepared = getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true)).preExecute(ozoneManager);
    // As if the bucket was deleted and created again after preExecute.
    PutObjectLegalHoldRequest putRequest = prepared.getPutObjectLegalHoldRequest();
    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(prepared.toBuilder()
        .setPutObjectLegalHoldRequest(putRequest.toBuilder().setBucketObjectId(putRequest.getBucketObjectId() + 1))
        .build());

    OMResponse omResponse = request.validateAndUpdateCache(ozoneManager, 2L).getOMResponse();

    assertEquals(Status.BUCKET_NOT_FOUND, omResponse.getStatus());
    assertFalse(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey).getLegalHold());
  }

  @Test
  public void testValidateAndUpdateCacheNotPreparedByLeader() throws Exception {
    addBucket(true);
    String ozoneKey = addKeyToTable(null, false);
    S3PutObjectLegalHoldRequest request = getPutObjectLegalHoldRequest(createPutObjectLegalHoldRequest(true));

    OMResponse omResponse = request.validateAndUpdateCache(ozoneManager, 2L).getOMResponse();

    assertEquals(Status.INVALID_REQUEST, omResponse.getStatus());
    assertEquals("Legal hold request was not prepared by the leader", omResponse.getMessage());
    assertFalse(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey).getLegalHold());
  }

  /** Enable ACLs with the native authorizer of the base class, and set the owners of the given volume and bucket. */
  private void useNativeAcls(String volume, String bucket) throws Exception {
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.isAdmin(any(UserGroupInformation.class)))
        .thenAnswer(invocation -> "admin".equals(invocation.<UserGroupInformation>getArgument(0).getShortUserName()));
    when(ozoneManager.isOwner(any(UserGroupInformation.class), any())).thenCallRealMethod();
    when(ozoneManager.getBucketOwner(eq(volume), eq(bucket), any(ACLType.class), any(OzoneObj.ResourceType.class)))
        .thenReturn("bucketOwner");
    when(ozoneManager.getVolumeOwner(eq(volume), any(ACLType.class), any(OzoneObj.ResourceType.class)))
        .thenReturn("volumeOwner");
  }

  private void addBucket(boolean objectLockEnabled) throws Exception {
    addBucket(volumeName, bucketName, objectLockEnabled);
  }

  private void addBucket(String volume, String bucket, boolean objectLockEnabled) throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volume, omMetadataManager, OmBucketInfo.newBuilder()
        .setVolumeName(volume)
        .setBucketName(bucket)
        .setBucketLayout(getBucketLayout())
        .setObjectLockEnabled(objectLockEnabled));
  }

  private String addKeyToTable(ObjectRetention retention, Boolean legalHold) throws Exception {
    OmKeyInfo omKeyInfo = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName,
            RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE))
        .setRetention(retention)
        .setLegalHold(legalHold)
        .setTags(TAGS)
        .setModificationTime(MODIFICATION_TIME)
        .build();
    OMRequestTestUtils.addKeyToTable(false, false, omKeyInfo, clientID, 1L, omMetadataManager);
    return omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);
  }

  private AuditMessage getAuditMessage() {
    ArgumentCaptor<AuditMessage> captor = ArgumentCaptor.forClass(AuditMessage.class);
    verify(auditLogger).logWrite(captor.capture());
    return captor.getValue();
  }

  private OMRequest createPutObjectLegalHoldRequest(boolean legalHold) {
    KeyArgs keyArgs = KeyArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setKeyName(keyName)
        .build();

    return OMRequest.newBuilder()
        .setPutObjectLegalHoldRequest(PutObjectLegalHoldRequest.newBuilder()
            .setKeyArgs(keyArgs)
            .setLegalHold(legalHold))
        .setCmdType(Type.PutObjectLegalHold)
        .setClientId(UUID.randomUUID().toString())
        .build();
  }

  private S3PutObjectLegalHoldRequest getPutObjectLegalHoldRequest(OMRequest originalRequest) {
    return new S3PutObjectLegalHoldRequest(originalRequest, getBucketLayout());
  }
}
