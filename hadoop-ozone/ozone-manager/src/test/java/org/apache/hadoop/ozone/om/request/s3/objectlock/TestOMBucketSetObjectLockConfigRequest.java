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

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode.COMPLIANCE;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit.DAYS;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit.YEARS;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType.READ;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType.WRITE;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.StoreType.OZONE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Map;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.BucketManagerImpl;
import org.apache.hadoop.ozone.om.IOmMetadataReader;
import org.apache.hadoop.ozone.om.OMPerformanceMetrics;
import org.apache.hadoop.ozone.om.OmMetadataReader;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.BucketRetention;
import org.apache.hadoop.ozone.om.helpers.OMAuditLogger;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.om.protocolPB.OmTransport;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolClientSideTranslatorPB;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.bucket.BucketRequestTests;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketObjectLockConfigRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType;
import org.apache.hadoop.ozone.security.acl.OzoneObjInfo;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ozone.test.HddsWhiteboxTestUtils;
import org.apache.ratis.util.ReferenceCountedObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.slf4j.Logger;

/**
 * Tests the OM bucket Object Lock configuration write.
 */
public class TestOMBucketSetObjectLockConfigRequest extends BucketRequestTests {

  private static final String VOLUME = "test-volume";
  private static final String BUCKET = "test-bucket";
  private static final String LINK_VOLUME = "link-volume";
  private static final String LINK_BUCKET = "link-bucket";
  private static final BucketRetention RETENTION =
      new BucketRetention(COMPLIANCE, new RetentionDuration(DAYS, 30), new RetentionDuration(DAYS, 7));

  @BeforeEach
  void setUpBucketResolution() throws Exception {
    HddsWhiteboxTestUtils.setInternalState(ozoneManager, "bucketManager",
        new BucketManagerImpl(ozoneManager, omMetadataManager));
    when(ozoneManager.resolveBucketLink(any(Pair.class), any(OMClientRequest.class)))
        .thenCallRealMethod();
  }

  @Test
  void enablesObjectLockAndPersistsTheDefault() throws Exception {
    OmBucketInfo original = addBucket(BucketLayout.OBJECT_STORE);
    OMClientResponse response = commit(request(RETENTION).preExecute(ozoneManager), 2);
    assertEquals(Status.OK, response.getOMResponse().getStatus());
    assertTrue(response.getOMResponse().hasSetBucketObjectLockConfigResponse());
    assertTrue(getBucket().isObjectLockEnabled());
    assertEquals(RETENTION, getBucket().getDefaultRetention());
    assertEquals(original.getObjectID(), getBucket().getObjectID());

    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      response.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    OmBucketInfo persisted = omMetadataManager.getBucketTable().getSkipCache(bucketKey());
    assertTrue(persisted.isObjectLockEnabled());
    assertEquals(RETENTION, persisted.getDefaultRetention());
  }

  @Test
  void enablesObjectLockWithEmptyRetention() throws Exception {
    OmBucketInfo original = addBucket(BucketLayout.OBJECT_STORE);
    assertFalse(original.isObjectLockEnabled());

    applyEmptyRetention(2);

    assertTrue(getBucket().isObjectLockEnabled());
    assertNull(getBucket().getDefaultRetention());
  }

  @Test
  void replacesDefaultWithoutDisablingTheLock() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    assertEquals(Status.OK, commit(request(RETENTION).preExecute(ozoneManager), 2).getOMResponse().getStatus());
    assertTrue(getBucket().isObjectLockEnabled());
    assertEquals(RETENTION, getBucket().getDefaultRetention());

    applyEmptyRetention(3);

    assertTrue(getBucket().isObjectLockEnabled());
    assertNull(getBucket().getDefaultRetention());
  }

  @Test
  void auditsDefaultRetentionChanges() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    assertEquals(Map.of(
        OzoneConsts.VOLUME, VOLUME,
        OzoneConsts.BUCKET, BUCKET,
        OzoneConsts.DEFAULT_RETENTION, "none"), applyAndGetAuditMap(null, 2));

    BucketRetention retention = new BucketRetention(COMPLIANCE, new RetentionDuration(YEARS, 1),
        new RetentionDuration(DAYS, 7));
    assertEquals(Map.of(
        OzoneConsts.VOLUME, VOLUME,
        OzoneConsts.BUCKET, BUCKET,
        "retentionMode", "COMPLIANCE",
        "retentionDuration", "1 YEARS",
        "defaultEventHold", "7 DAYS"), applyAndGetAuditMap(retention, 3));

    assertEquals(Map.of(
        OzoneConsts.VOLUME, VOLUME,
        OzoneConsts.BUCKET, BUCKET,
        OzoneConsts.DEFAULT_RETENTION, "cleared"), applyAndGetAuditMap(null, 4));
  }

  @Test
  void rejectsObjectLockBeforeFinalization() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    when(ozoneManager.getVersionManager().isAllowed(OzoneManagerVersion.S3_OBJECT_LOCK)).thenReturn(false);

    OMBucketSetObjectLockConfigRequest request = request(RETENTION);
    OMException error = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));

    assertEquals(NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"FILE_SYSTEM_OPTIMIZED", "LEGACY"})
  void rejectsUnsupportedLayouts(BucketLayout layout) throws Exception {
    addBucket(layout);
    OMException error = assertThrows(OMException.class, () -> request(null).preExecute(ozoneManager));
    assertEquals(INVALID_REQUEST, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void rejectsDefaultEventHoldLongerThanRetention() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    BucketRetention invalid = new BucketRetention(COMPLIANCE, new RetentionDuration(DAYS, 3),
        new RetentionDuration(DAYS, 7));
    OMException error = assertThrows(OMException.class, () -> request(invalid).preExecute(ozoneManager));
    assertEquals(INVALID_REQUEST, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void rejectsDurationWithAnOutOfRangeExpiration() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    BucketRetention invalid = new BucketRetention(COMPLIANCE, new RetentionDuration(DAYS, Long.MAX_VALUE), null);

    OMException error = assertThrows(OMException.class, () -> request(invalid).preExecute(ozoneManager));

    assertEquals(INVALID_REQUEST, error.getResult());
    assertEquals("Retention expiration time is out of range", error.getMessage());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void allowsNativeBucketOwnerToSetObjectLock() throws Exception {
    UserGroupInformation owner = UserGroupInformation.createRemoteUser("bucket-owner");
    OMRequestTestUtils.addVolumeAndBucketToDB(VOLUME, omMetadataManager, OmBucketInfo.newBuilder()
        .setVolumeName(VOLUME)
        .setBucketName(BUCKET)
        .setBucketLayout(BucketLayout.OBJECT_STORE)
        .setOwner(owner.getShortUserName()));

    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(true);
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    when(ozoneManager.isOwner(owner, owner.getShortUserName())).thenCallRealMethod();

    OMBucketSetObjectLockConfigRequest request = spy(request(RETENTION));
    doReturn(owner).when(request).createUGIForApi();
    OMRequest prepared = request.preExecute(ozoneManager);

    assertEquals(Status.OK, commit(prepared, 2).getOMResponse().getStatus());
    assertTrue(getBucket().isObjectLockEnabled());
    assertEquals(RETENTION, getBucket().getDefaultRetention());
  }

  @Test
  void rejectsNativeCallerOtherThanAnOwnerOrAdmin() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(true);
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    OMBucketSetObjectLockConfigRequest request = spy(request(RETENTION));
    doReturn(UserGroupInformation.createRemoteUser("another-user")).when(request).createUGIForApi();

    OMException error = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
    assertEquals(PERMISSION_DENIED, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
    assertPreExecuteFailureAudit(request, error);
  }

  @Test
  void rejectsABucketReplacedAfterPreExecute() throws Exception {
    OmBucketInfo original = addBucket(BucketLayout.OBJECT_STORE);
    OMRequest prepared = request(RETENTION).preExecute(ozoneManager);
    OmBucketInfo replacement = OmBucketInfo.newBuilder()
        .setVolumeName(VOLUME).setBucketName(BUCKET).setBucketLayout(BucketLayout.OBJECT_STORE)
        .setObjectID(original.getObjectID() + 1).build();
    omMetadataManager.getBucketTable().addCacheEntry(new CacheKey<>(bucketKey()), CacheValue.get(2, replacement));

    assertEquals(Status.BUCKET_NOT_FOUND, commit(prepared, 3).getOMResponse().getStatus());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void rejectsBlacklistedNativeOwner() throws Exception {
    OmBucketInfo bucket = addBucket(BucketLayout.OBJECT_STORE);
    UserGroupInformation user = UserGroupInformation.createRemoteUser("owner");
    OmBucketInfo ownedBucket = bucket.toBuilder().setOwner(user.getShortUserName()).build();
    omMetadataManager.getBucketTable().addCacheEntry(new CacheKey<>(bucketKey()), CacheValue.get(2, ownedBucket));

    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(true);
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    when(ozoneManager.isOwner(user, ownedBucket.getOwner())).thenReturn(true);
    when(ozoneManager.isBlacklisted(user)).thenReturn(true);

    OMBucketSetObjectLockConfigRequest request = spy(request(RETENTION));
    doReturn(user).when(request).createUGIForApi();
    OMException error = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
    assertEquals(PERMISSION_DENIED, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void writesConfigurationToTheLinkSource() throws Exception {
    OMRequest prepared = createLinkAndRequest().preExecute(ozoneManager);
    assertEquals(Status.OK, commit(prepared, 3).getOMResponse().getStatus());
    assertTrue(getBucket().isObjectLockEnabled());
    assertEquals(RETENTION, getBucket().getDefaultRetention());
    String linkKey = omMetadataManager.getBucketKey(LINK_VOLUME, LINK_BUCKET);
    assertFalse(omMetadataManager.getBucketTable().get(linkKey).isObjectLockEnabled());
  }

  @Test
  void rejectsWhenLinkReadIsDenied() throws Exception {
    OMBucketSetObjectLockConfigRequest request = createLinkAndRequest();
    denyBucketPermission(LINK_VOLUME, LINK_BUCKET, READ);

    OMException error = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
    assertEquals(PERMISSION_DENIED, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void rejectsWhenLinkSourceWriteIsDenied() throws Exception {
    OMBucketSetObjectLockConfigRequest request = createLinkAndRequest();
    denyBucketPermission(VOLUME, BUCKET, WRITE);

    OMException error = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
    assertEquals(PERMISSION_DENIED, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  private OMBucketSetObjectLockConfigRequest createLinkAndRequest() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    OMRequestTestUtils.addVolumeAndBucketToDB(LINK_VOLUME, omMetadataManager, OmBucketInfo.newBuilder()
        .setVolumeName(LINK_VOLUME)
        .setBucketName(LINK_BUCKET)
        .setBucketLayout(BucketLayout.OBJECT_STORE)
        .setSourceVolume(VOLUME)
        .setSourceBucket(BUCKET));

    OMBucketSetObjectLockConfigRequest request = request(LINK_VOLUME, LINK_BUCKET, RETENTION);
    request.setUGI(UserGroupInformation.createRemoteUser("link-caller"));
    return request;
  }

  private void denyBucketPermission(String volume, String bucket, ACLType permission) throws OMException {
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    OzoneObjInfo resource = OzoneObjInfo.Builder.newBuilder().setResType(ResourceType.BUCKET).setStoreType(OZONE)
        .setVolumeName(volume).setBucketName(bucket).build();
    when(authorizer.checkAccess(any(), any())).thenReturn(true);
    when(authorizer.checkAccess(eq(resource), argThat(context -> context.getAclRights() == permission)))
        .thenReturn(false);

    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    when(ozoneManager.getPerfMetrics()).thenReturn(mock(OMPerformanceMetrics.class));
    IOmMetadataReader reader =
        new OmMetadataReader(null, null, ozoneManager, mock(Logger.class), auditLogger, null, authorizer);
    HddsWhiteboxTestUtils.setInternalState(ozoneManager, "omMetadataReader", reader);
    when(ozoneManager.getOmMetadataReader())
        .thenAnswer(invocation -> ReferenceCountedObject.wrap(reader).retainAndReleaseOnClose());
    when(ozoneManager.checkAcls(any(), any(), any(), any(), any(), any(), any(), any(), any(), anyBoolean(), any()))
        .thenCallRealMethod();
  }

  private OMBucketSetObjectLockConfigRequest request(BucketRetention retention) {
    return request(VOLUME, BUCKET, retention);
  }

  private OMBucketSetObjectLockConfigRequest request(String volume, String bucket, BucketRetention retention) {
    SetBucketObjectLockConfigRequest.Builder config = SetBucketObjectLockConfigRequest.newBuilder()
        .setVolumeName(volume).setBucketName(bucket);
    if (retention != null) {
      config.setDefaultRetention(retention.toProto());
    }
    return new OMBucketSetObjectLockConfigRequest(OMRequest.newBuilder()
        .setClientId("object-lock-test")
        .setCmdType(Type.SetBucketObjectLockConfig)
        .setSetBucketObjectLockConfigRequest(config)
        .build());
  }

  private void applyEmptyRetention(long index) throws IOException {
    OmTransport transport = mock(OmTransport.class);
    when(transport.submitRequest(any(OMRequest.class))).thenAnswer(invocation -> {
      OMBucketSetObjectLockConfigRequest request = new OMBucketSetObjectLockConfigRequest(invocation.getArgument(0));
      return commit(request.preExecute(ozoneManager), index).getOMResponse();
    });
    OzoneManagerProtocolClientSideTranslatorPB client =
        new OzoneManagerProtocolClientSideTranslatorPB(transport, "object-lock-test");
    client.setBucketObjectLockConfiguration(VOLUME, BUCKET, BucketRetention.empty());
  }

  private void assertPreExecuteFailureAudit(OMBucketSetObjectLockConfigRequest request, OMException error) {
    OMAuditLogger.log(request.getAuditBuilder());
    ArgumentCaptor<AuditMessage> logged = ArgumentCaptor.forClass(AuditMessage.class);
    verify(auditLogger).logWrite(logged.capture());

    assertEquals(OMAction.SET_BUCKET_OBJECT_LOCK_CONFIG.name(), logged.getValue().getOp());
    assertEquals(error, logged.getValue().getThrowable());
    assertEquals(Map.of(OzoneConsts.VOLUME, VOLUME, OzoneConsts.BUCKET, BUCKET),
        request.getAuditBuilder().getAuditMap());
  }

  private Map<String, String> applyAndGetAuditMap(BucketRetention retention, long index) throws IOException {
    OMRequest prepared = request(retention).preExecute(ozoneManager);
    OMBucketSetObjectLockConfigRequest applied = new OMBucketSetObjectLockConfigRequest(prepared);
    assertEquals(Status.OK, applied.validateAndUpdateCache(ozoneManager, index).getOMResponse().getStatus());
    return applied.getAuditBuilder().getAuditMap();
  }

  private OMClientResponse commit(OMRequest prepared, long index) {
    return new OMBucketSetObjectLockConfigRequest(prepared).validateAndUpdateCache(ozoneManager, index);
  }

  private OmBucketInfo addBucket(BucketLayout layout) throws Exception {
    return OMRequestTestUtils.addVolumeAndBucketToDB(VOLUME, BUCKET, omMetadataManager, layout);
  }

  private String bucketKey() {
    return omMetadataManager.getBucketKey(VOLUME, BUCKET);
  }

  private OmBucketInfo getBucket() throws Exception {
    return omMetadataManager.getBucketTable().get(bucketKey());
  }
}
