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

package org.apache.hadoop.ozone.om.request.bucket;

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode.COMPLIANCE;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit.DAYS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.om.ResolvedBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.BucketRetention;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketObjectLockConfigRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Tests the OM bucket Object Lock configuration write.
 */
public class TestOMBucketSetObjectLockConfigRequest extends BucketRequestTests {

  private static final String VOLUME = "test-volume";
  private static final String BUCKET = "test-bucket";
  private static final BucketRetention RETENTION =
      new BucketRetention(COMPLIANCE, new RetentionDuration(DAYS, 30), new RetentionDuration(DAYS, 7));

  @BeforeEach
  void stubBucketResolution() throws Exception {
    when(ozoneManager.resolveBucketLink(any(Pair.class), any(OMClientRequest.class)))
        .thenAnswer(invocation -> new ResolvedBucket(VOLUME, BUCKET, getBucket()));
  }

  @Test
  void enablesObjectLockAndPersistsTheDefault() throws Exception {
    OmBucketInfo original = addBucket(BucketLayout.OBJECT_STORE);
    OMClientResponse response = commit(request(true, RETENTION).preExecute(ozoneManager), 2);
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
  void replacesDefaultWithoutDisablingTheLock() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    assertEquals(Status.OK, commit(request(true, RETENTION).preExecute(ozoneManager), 2).getOMResponse().getStatus());
    assertEquals(Status.OK, commit(request(true, null).preExecute(ozoneManager), 3).getOMResponse().getStatus());
    assertTrue(getBucket().isObjectLockEnabled());
    assertNull(getBucket().getDefaultRetention());

    OMException error = assertThrows(OMException.class, () -> request(false, null).preExecute(ozoneManager));
    assertEquals(INVALID_REQUEST, error.getResult());
    assertTrue(getBucket().isObjectLockEnabled());
  }

  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"FILE_SYSTEM_OPTIMIZED", "LEGACY"})
  void rejectsUnsupportedLayouts(BucketLayout layout) throws Exception {
    addBucket(layout);
    OMException error = assertThrows(OMException.class, () -> request(true, null).preExecute(ozoneManager));
    assertEquals(INVALID_REQUEST, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void rejectsDefaultEventHoldLongerThanRetention() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    BucketRetention invalid = new BucketRetention(COMPLIANCE, new RetentionDuration(DAYS, 3),
        new RetentionDuration(DAYS, 7));
    OMException error = assertThrows(OMException.class, () -> request(true, invalid).preExecute(ozoneManager));
    assertEquals(INVALID_REQUEST, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void rejectsNativeCallerOtherThanAnOwnerOrAdmin() throws Exception {
    addBucket(BucketLayout.OBJECT_STORE);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(true);
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    OMBucketSetObjectLockConfigRequest request = spy(request(true, RETENTION));
    doReturn(UserGroupInformation.createRemoteUser("another-user")).when(request).createUGIForApi();

    OMException error = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
    assertEquals(PERMISSION_DENIED, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void rejectsABucketReplacedAfterPreExecute() throws Exception {
    OmBucketInfo original = addBucket(BucketLayout.OBJECT_STORE);
    OMRequest prepared = request(true, RETENTION).preExecute(ozoneManager);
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

    OMBucketSetObjectLockConfigRequest request = spy(request(true, RETENTION));
    doReturn(user).when(request).createUGIForApi();
    OMException error = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
    assertEquals(PERMISSION_DENIED, error.getResult());
    assertFalse(getBucket().isObjectLockEnabled());
  }

  @Test
  void rejectsOwnerChangedAfterPreExecute() throws Exception {
    OmBucketInfo bucket = addBucket(BucketLayout.OBJECT_STORE).toBuilder().setOwner("alice").build();
    omMetadataManager.getBucketTable().addCacheEntry(new CacheKey<>(bucketKey()), CacheValue.get(2, bucket));
    OMRequest request = request(true, RETENTION, "alice").preExecute(ozoneManager);

    OmBucketInfo changedOwner = bucket.toBuilder().setOwner("bob").build();
    omMetadataManager.getBucketTable().addCacheEntry(new CacheKey<>(bucketKey()), CacheValue.get(3, changedOwner));

    assertEquals(Status.PERMISSION_DENIED, commit(request, 4).getOMResponse().getStatus());
    assertFalse(getBucket().isObjectLockEnabled());
    assertEquals(Status.OK,
        commit(request(true, RETENTION, "bob").preExecute(ozoneManager), 5).getOMResponse().getStatus());
  }

  private OMBucketSetObjectLockConfigRequest request(boolean enabled, BucketRetention retention) {
    return request(enabled, retention, null);
  }

  private OMBucketSetObjectLockConfigRequest request(boolean enabled, BucketRetention retention, String expectedOwner) {
    SetBucketObjectLockConfigRequest.Builder config = SetBucketObjectLockConfigRequest.newBuilder()
        .setVolumeName(VOLUME).setBucketName(BUCKET).setObjectLockEnabled(enabled);
    if (retention != null) {
      config.setDefaultRetention(retention.toProto());
    }
    if (expectedOwner != null) {
      config.setExpectedBucketOwner(expectedOwner);
    }
    return new OMBucketSetObjectLockConfigRequest(OMRequest.newBuilder()
        .setClientId("object-lock-test")
        .setCmdType(Type.SetBucketObjectLockConfig)
        .setSetBucketObjectLockConfigRequest(config)
        .build());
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
