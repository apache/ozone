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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.THREE;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.KEY_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type.DeleteKeys;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.nio.file.InvalidPathException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.OmMetadataReader;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.ResolvedBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.om.helpers.OmLCRule;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.apache.hadoop.ozone.om.helpers.VolumeBucket;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyError;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleScanState;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RequestSource;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Class tests OMKeysDeleteRequest.
 */
public class TestOMKeysDeleteRequest extends OMKeyRequestTests {

  private List<String> deleteKeyList;
  private OMRequest omRequest;
  private static final int KEY_COUNT = 10;

  public static Collection<Object[]> requestSourceType() {
    return Arrays.asList(
        new Object[]{RequestSource.USER},
        new Object[]{RequestSource.LIFECYCLE},
        new Object[]{RequestSource.TRASH});
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testS3VolumeContextBeforeLayoutSelection(boolean assumeS3Context) throws Exception {
    createPreRequisites();
    when(ozoneManager.getS3VolumeContext()).thenReturn(new S3VolumeContext(
        OmVolumeArgs.newBuilder().setVolume(volumeName).setOwnerName("owner").setAdminName("admin").build(), "owner"));
    OMRequest original = getOmRequest();
    original = original.toBuilder().setAssumeS3Context(assumeS3Context).setDeleteKeysRequest(
        original.getDeleteKeysRequest().toBuilder().setDeleteKeys(original.getDeleteKeysRequest().getDeleteKeys()
            .toBuilder().setVolumeName(assumeS3Context ? "s3v" : volumeName))).build();

    OMKeysDeleteRequest resolved =
        (OMKeysDeleteRequest) OzoneManagerRatisUtils.createClientRequest(original, ozoneManager);
    assertThat(resolved.getBucketLayout()).isEqualTo(getBucketLayout());
    OMRequest replicated = resolved.preExecute(ozoneManager).toBuilder().clearAssumeS3Context().build();
    assertThat(replicated.getDeleteKeysRequest().getDeleteKeys().getVolumeName()).isEqualTo(volumeName);
    assertThat(replicated.getDeleteKeysRequest().getDeleteKeys().getKeysList())
        .containsExactlyElementsOf(getDeleteKeyList());
    OMKeysDeleteRequest replayed =
        (OMKeysDeleteRequest) OzoneManagerRatisUtils.createClientRequest(replicated, ozoneManager);
    assertThat(replayed.getBucketLayout()).isEqualTo(getBucketLayout());
    checkDeleteKeysResponse(replayed);
    verify(ozoneManager, times(assumeS3Context ? 1 : 0)).getS3VolumeContext();
  }

  @Test
  public void testS3DeletePermissionDeniedIsAudited() throws Exception {
    createPreRequisites();
    OMRequest original = getOmRequest().toBuilder().setAssumeS3Context(true).build();
    AuditMessage message = assertPreExecuteAclDenialIsAudited(getOmKeysDeleteRequest(original), OMAction.DELETE_KEYS);
    assertThat(message.getFormattedMessage())
        .contains("\"volume\":\"" + volumeName + "\"", "\"bucket\":\"" + bucketName + "\"");
  }

  @Test
  public void testDeleteWithoutS3ContextSkipsBucketReadCheck() throws Exception {
    createPreRequisites();
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    OMKeysDeleteRequest request = spy(getOmKeysDeleteRequest(getOmRequest()));
    doThrow(new OMException("Bucket READ denied", OMException.ResultCodes.ACCESS_DENIED)).when(request)
        .checkAcls(ozoneManager, OzoneObj.ResourceType.BUCKET, OzoneObj.StoreType.OZONE,
            ACLType.READ, volumeName, bucketName, null);

    assertDoesNotThrow(() -> request.preExecute(ozoneManager));
  }

  @ParameterizedTest
  @MethodSource("requestSourceType")
  public void testKeysDeleteRequest(RequestSource sourceType) throws Exception {

    createPreRequisites(sourceType);

    OMKeysDeleteRequest omKeysDeleteRequest =
        new OMKeysDeleteRequest(omRequest, getBucketLayout());
    checkDeleteKeysResponse(omKeysDeleteRequest, sourceType);
  }

  protected void checkDeleteKeysResponse(
      OMKeysDeleteRequest omKeysDeleteRequest) throws java.io.IOException {
    checkDeleteKeysResponse(omKeysDeleteRequest, RequestSource.USER);
  }

  protected void checkDeleteKeysResponse(
      OMKeysDeleteRequest omKeysDeleteRequest, RequestSource sourceType) throws java.io.IOException {
    OMClientResponse omClientResponse =
        omKeysDeleteRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertTrue(omClientResponse.getOMResponse().getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omClientResponse.getOMResponse().getStatus());

    assertTrue(omClientResponse.getOMResponse()
        .getDeleteKeysResponse().getStatus());
    DeleteKeyArgs unDeletedKeys =
        omClientResponse.getOMResponse().getDeleteKeysResponse()
            .getUnDeletedKeys();
    assertEquals(0, unDeletedKeys.getKeysCount());
    List<DeleteKeyError> keyErrors =  omClientResponse.getOMResponse().getDeleteKeysResponse()
        .getErrorsList();
    assertEquals(0, keyErrors.size());

    // Check all keys are deleted.
    for (String deleteKey : deleteKeyList) {
      assertNull(omMetadataManager.getKeyTable(getBucketLayout())
          .get(omMetadataManager.getOzoneKey(volumeName, bucketName,
              deleteKey)));
    }
    switch (sourceType) {
    case USER:
      assertEquals(deleteKeyList.size(), ozoneManager.getMetrics().getNumKeyDeletes());
      break;
    case LIFECYCLE:
      assertEquals(deleteKeyList.size(), ozoneManager.getMetrics().getNumKeyLifecycleDeletes());
      break;
    case TRASH:
      assertEquals(deleteKeyList.size(), ozoneManager.getMetrics().getNumKeyTrashDeletes());
      break;
    default:
      break;
    }
  }

  @ParameterizedTest
  @MethodSource("requestSourceType")
  public void testKeysDeleteRequestFail(RequestSource sourceType) throws Exception {

    createPreRequisites(sourceType);

    // Add a key which not exist, which causes batch delete to fail.

    omRequest = omRequest.toBuilder()
            .setDeleteKeysRequest(DeleteKeysRequest.newBuilder()
                .setSourceType(sourceType)
                .setDeleteKeys(DeleteKeyArgs.newBuilder()
                .setBucketName(bucketName).setVolumeName(volumeName)
                    .addAllKeys(deleteKeyList).addKeys("dummy"))).build();

    OMKeysDeleteRequest omKeysDeleteRequest =
        new OMKeysDeleteRequest(omRequest, getBucketLayout());
    checkDeleteKeysResponseForFailure(omKeysDeleteRequest, Status.PARTIAL_DELETE, sourceType);
  }

  @Test
  public void testPartialDeletePublishesBucketUsage() throws Exception {
    createPreRequisites();

    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    // createPreRequisites adds the keys straight to the table cache, so charge the bucket for
    // them here; without it the released namespace would drive the counter negative.
    omMetadataManager.getBucketTable().getCacheValue(new CacheKey<>(bucketKey))
        .getCacheValue().incrUsedNamespace(KEY_COUNT);
    long usedNamespaceBefore = omMetadataManager.getBucketTable().get(bucketKey).getUsedNamespace();

    // One key does not exist, so the request succeeds partially.
    omRequest = omRequest.toBuilder()
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder()
            .setDeleteKeys(DeleteKeyArgs.newBuilder()
                .setBucketName(bucketName).setVolumeName(volumeName)
                .addAllKeys(deleteKeyList).addKeys("dummy"))).build();

    OMClientResponse omClientResponse = getOmKeysDeleteRequest(omRequest)
        .validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(Status.PARTIAL_DELETE, omClientResponse.getOMResponse().getStatus());

    // PARTIAL_DELETE still persists the accepted keys and the bucket row, so the released
    // namespace has to reach the cache too. Only the keys that existed are released; "dummy" is
    // counted as undeleted.
    long usedNamespaceCached = omMetadataManager.getBucketTable().get(bucketKey).getUsedNamespace();
    assertEquals(usedNamespaceBefore - expectedNamespaceReleasedOnPartialDelete(),
        usedNamespaceCached);

    try (BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation()) {
      omClientResponse.checkAndUpdateDB(omMetadataManager, batchOperation);
      omMetadataManager.getStore().commitBatchOperation(batchOperation);
    }
    assertEquals(usedNamespaceCached,
        omMetadataManager.getBucketTable().getSkipCache(bucketKey).getUsedNamespace());
  }

  @Test
  public void testDuplicateKeysReleaseQuotaOnce() throws Exception {
    createPreRequisites();
    DeleteKeyArgs keys = omRequest.getDeleteKeysRequest().getDeleteKeys();
    OMRequest request = omRequest.toBuilder().setDeleteKeysRequest(omRequest.getDeleteKeysRequest().toBuilder()
        .setDeleteKeys(keys.toBuilder().addAllKeys(deleteKeyList))).build();
    checkDuplicateKeysReleaseQuotaOnce(request, deleteKeyList.size());
  }

  protected void checkDuplicateKeysReleaseQuotaOnce(OMRequest request, int uniqueKeys) throws Exception {
    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    // The fixtures insert entries directly, so account for the entries being deleted here.
    omMetadataManager.getBucketTable().getCacheValue(new CacheKey<>(bucketKey))
        .getCacheValue().incrUsedNamespace(uniqueKeys);
    long usedNamespace = omMetadataManager.getBucketTable().get(bucketKey).getUsedNamespace();
    long totalNamespace = omMetadataManager.getBucketTable().get(bucketKey).getTotalBucketNamespace();
    OMClientResponse response = getOmKeysDeleteRequest(request).validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(Status.OK, response.getOMResponse().getStatus());
    assertEquals(0, response.getOMResponse().getDeleteKeysResponse().getUnDeletedKeys().getKeysCount());
    assertEquals(0, response.getOMResponse().getDeleteKeysResponse().getErrorsCount());
    assertEquals(usedNamespace - uniqueKeys, omMetadataManager.getBucketTable().get(bucketKey).getUsedNamespace());
    if (!getBucketLayout().isFileSystemOptimized()) {
      // The base fixture contains empty keys, whose namespace is released immediately.
      assertEquals(totalNamespace - uniqueKeys,
          omMetadataManager.getBucketTable().get(bucketKey).getTotalBucketNamespace());
    }
    try (BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation()) {
      response.checkAndUpdateDB(omMetadataManager, batchOperation);
      omMetadataManager.getStore().commitBatchOperation(batchOperation);
    }
    assertEquals(usedNamespace - uniqueKeys,
        omMetadataManager.getBucketTable().getSkipCache(bucketKey).getUsedNamespace());
    assertEquals(uniqueKeys, ozoneManager.getMetrics().getNumKeyDeletes());
  }

  protected long expectedNamespaceReleasedOnPartialDelete() {
    return KEY_COUNT;
  }

  @ParameterizedTest
  @MethodSource("requestSourceType")
  public void testUpdateIDCountNoMatchKeyCount() throws Exception {

    createPreRequisites();

    // Add a key which not exist, which causes batch delete to fail.

    omRequest = omRequest.toBuilder()
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder()
            .setDeleteKeys(DeleteKeyArgs.newBuilder()
                .setBucketName(bucketName).setVolumeName(volumeName)
                .addAllKeys(deleteKeyList).addUpdateIDs(1000))).build();

    OMKeysDeleteRequest omKeysDeleteRequest =
        new OMKeysDeleteRequest(omRequest, getBucketLayout());
    checkDeleteKeysResponseForFailure(omKeysDeleteRequest, Status.INVALID_REQUEST);

    OMException e = assertThrows(OMException.class, () -> preExecute(getOmKeysDeleteRequest(omRequest)));
    assertEquals(OMException.ResultCodes.INVALID_REQUEST, e.getResult());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testScanStateSavedOnlyIfLifecycleExists(boolean lifecycleExists) throws Exception {
    createPreRequisites(RequestSource.LIFECYCLE);
    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    long lccUpdateID = 10L;
    if (lifecycleExists) {
      omMetadataManager.getLifecycleConfigurationTable().put(bucketKey, new OmLifecycleConfiguration.Builder()
          .setVolume(volumeName)
          .setBucket(bucketName)
          .setBucketLayout(getBucketLayout())
          .addRule(new OmLCRule.Builder().setPrefix("")
              .addAction(new OmLCExpiration.Builder().setDays(30).build())
              .build())
          .setCreationTime(Time.now())
          .setObjectID(1L)
          .setUpdateID(lccUpdateID)
          .build());
    }
    omRequest = omRequest.toBuilder().setDeleteKeysRequest(omRequest.getDeleteKeysRequest().toBuilder()
        .setScanState(LifecycleScanState.newBuilder()
            .setBucketKey(bucketKey)
            .setBucketObjID(omMetadataManager.getBucketTable().get(bucketKey).getObjectID())
            .setLifecycleConfigurationUpdateID(lccUpdateID)
            .setScanStartTime(1L))).build();

    OMClientResponse response = getOmKeysDeleteRequest(omRequest).validateAndUpdateCache(ozoneManager, 100L);
    assertEquals(Status.OK, response.getOMResponse().getStatus());
    try (BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation()) {
      response.checkAndUpdateDB(omMetadataManager, batchOperation);
      omMetadataManager.getStore().commitBatchOperation(batchOperation);
    }
    assertEquals(lifecycleExists, omMetadataManager.getLifecycleScanStateTable().get(bucketKey) != null);
    // keys are deleted regardless of the scan state
    for (String deleteKey : deleteKeyList) {
      assertNull(omMetadataManager.getKeyTable(getBucketLayout())
          .get(omMetadataManager.getOzoneKey(volumeName, bucketName, deleteKey)));
    }
  }

  @Test
  public void testPreExecuteAdminCheckForPiggybackedScanState() throws Exception {
    OzoneManager ozoneManager = mock(OzoneManager.class);
    OMVersionManager versionManager = OMVersionManagerTestUtils.mockFinalizedOmVersionManager();
    when(ozoneManager.getVersionManager()).thenReturn(versionManager);

    when(ozoneManager.getPerfMetrics()).thenReturn(perfMetrics);
    when(ozoneManager.resolveBucketLink(any(VolumeBucket.class), any(OMClientRequest.class))).thenReturn(
        new ResolvedBucket(new VolumeBucket("vol", "bucket"), new VolumeBucket("vol", "bucket"), "owner",
            getBucketLayout()));

    when(ozoneManager.isAdminAuthorizationEnabled()).thenReturn(true);
    when(ozoneManager.isAdmin(any(UserGroupInformation.class))).thenReturn(false);

    omRequest = OMRequest.newBuilder()
        .setCmdType(DeleteKeys)
        .setClientId(UUID.randomUUID().toString())
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder()
            .setSourceType(RequestSource.LIFECYCLE)
            .setScanState(LifecycleScanState.newBuilder()
                .setBucketKey("vol/bucket")
                .setScanStartTime(1L)
                .build())
            .setDeleteKeys(DeleteKeyArgs.newBuilder()
                .setVolumeName("vol")
                .setBucketName("bucket")
                .addKeys("key1")
                .build())
            .build())
        .build();

    OMKeysDeleteRequest request = new OMKeysDeleteRequest(omRequest, getBucketLayout());
    request.setUGI(UserGroupInformation.getCurrentUser());

    OMException exception = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
    assertEquals(OMException.ResultCodes.ACCESS_DENIED, exception.getResult());
    assertTrue(exception.getMessage().contains("Superuser privilege is required"));

    when(ozoneManager.isAdmin(any(UserGroupInformation.class))).thenReturn(true);
    assertDoesNotThrow(() -> request.preExecute(ozoneManager));

    when(ozoneManager.isAdminAuthorizationEnabled()).thenReturn(false);
    when(ozoneManager.isAdmin(any(UserGroupInformation.class))).thenReturn(false);
    assertDoesNotThrow(() -> request.preExecute(ozoneManager));
  }

  @Test
  public void testUpdateIDCountMatchKeyCount() throws Exception {

    createPreRequisites();

    // Add a key which not exist, which causes batch delete to fail.
    // updateID of every deleteKeyList is same 1L.
    List<Long> updateIDList = new ArrayList<>(KEY_COUNT);
    updateIDList.forEach(id -> id = 1L);
    omRequest = omRequest.toBuilder()
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder()
            .setDeleteKeys(DeleteKeyArgs.newBuilder()
                .setBucketName(bucketName).setVolumeName(volumeName)
                .addAllKeys(deleteKeyList).addAllUpdateIDs(updateIDList))).build();

    OMKeysDeleteRequest omKeysDeleteRequest =
        new OMKeysDeleteRequest(omRequest, getBucketLayout());
    checkDeleteKeysResponse(omKeysDeleteRequest);
  }

  @Test
  public void testAclsCheckedOnlyInPreExecute() throws Exception {
    createPreRequisites();
    String deniedKey = deleteKeyList.get(0);
    String invalidKey = deleteKeyList.get(1);
    List<String> allowedKeys = deleteKeyList.subList(2, deleteKeyList.size());
    OMException denied = new OMException("denied", PERMISSION_DENIED);
    OmMetadataReader omMetadataReader = failAclChecks(ImmutableMap.of(
        deniedKey, denied, "missing", denied, invalidKey, new InvalidPathException(invalidKey, "invalid in test")));
    DeleteKeyArgs.Builder args = DeleteKeyArgs.newBuilder().setVolumeName(volumeName).setBucketName(bucketName)
        .addKeys("missing").addUpdateIDs(-1);
    List<Long> allowedUpdateIDs = new ArrayList<>();
    for (String key : deleteKeyList) {
      long updateID = getKeyInfo(key).getUpdateID();
      args.addKeys(key).addUpdateIDs(updateID);
      if (allowedKeys.contains(key)) {
        allowedUpdateIDs.add(updateID);
      }
    }

    OMRequest preExecuted = preExecute(getOmKeysDeleteRequest(deleteKeysRequest(args)));

    DeleteKeyArgs checkedArgs = preExecuted.getDeleteKeysRequest().getDeleteKeys();
    assertThat(checkedArgs.getKeysList()).containsExactlyElementsOf(allowedKeys);
    assertThat(checkedArgs.getUpdateIDsList()).containsExactlyElementsOf(allowedUpdateIDs);
    for (String key : allowedKeys) {
      verifyAclCheck(omMetadataReader, OzoneObj.ResourceType.KEY, ACLType.DELETE, key);
    }

    clearInvocations(omMetadataReader);
    OMResponse response = getOmKeysDeleteRequest(preExecuted).validateAndUpdateCache(ozoneManager, 100L)
        .getOMResponse();

    verifyNoAclChecks(omMetadataReader);
    assertEquals(Status.PARTIAL_DELETE, response.getStatus());
    assertThat(response.getDeleteKeysResponse().getUnDeletedKeys().getKeysList())
        .containsExactlyInAnyOrder("missing", deniedKey, invalidKey);
    assertThat(response.getDeleteKeysResponse().getErrorsList())
        .extracting(DeleteKeyError::getKey, DeleteKeyError::getErrorCode)
        .containsExactlyInAnyOrder(
            tuple("missing", KEY_NOT_FOUND.name()),
            tuple(deniedKey, OMException.ResultCodes.ACCESS_DENIED.name()),
            tuple(invalidKey, OMException.ResultCodes.ACCESS_DENIED.name()));
    assertNotNull(getKeyInfo(deniedKey));
    assertNotNull(getKeyInfo(invalidKey));
    for (String key : allowedKeys) {
      assertNull(getKeyInfo(key), key);
    }
  }

  @Test
  public void testUnreadableLinkIsAudited() throws Exception {
    createPreRequisites();
    assertUnreadableLinkIsAudited(getOmKeysDeleteRequest(omRequest), OMAction.DELETE_KEYS);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testDeletesFromBucketCheckedInPreExecute(boolean aclsEnabled) throws Exception {
    createPreRequisites();
    failAclChecks(Collections.emptyMap());
    when(ozoneManager.getAclsEnabled()).thenReturn(aclsEnabled);
    OMRequest linkRequest = deleteKeysRequest(DeleteKeyArgs.newBuilder()
        .setVolumeName("link-volume").setBucketName("link-bucket").addAllKeys(deleteKeyList));

    OMRequest preExecuted = preExecuteThenReplaceLink(getOmKeysDeleteRequest(linkRequest),
        "link-volume", "link-bucket");
    OMResponse response = getOmKeysDeleteRequest(preExecuted).validateAndUpdateCache(ozoneManager, 100L)
        .getOMResponse();

    assertEquals(Status.OK, response.getStatus());
    for (String key : deleteKeyList) {
      assertNull(getKeyInfo(key), key);
    }
  }

  private OMRequest deleteKeysRequest(DeleteKeyArgs.Builder args) {
    return omRequest.toBuilder()
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder().setDeleteKeys(args))
        .build();
  }

  private OmKeyInfo getKeyInfo(String key) throws IOException {
    return getOmKeysDeleteRequest(omRequest)
        .getOmKeyInfo(ozoneManager, omMetadataManager, volumeName, bucketName, key);
  }

  protected void checkDeleteKeysResponseForFailure(
      OMKeysDeleteRequest omKeysDeleteRequest, Status failureStatus) throws IOException {
    checkDeleteKeysResponseForFailure(omKeysDeleteRequest, failureStatus, RequestSource.USER);
  }

  protected void checkDeleteKeysResponseForFailure(
      OMKeysDeleteRequest omKeysDeleteRequest, Status failureStatus, RequestSource sourceType)
      throws java.io.IOException {
    OMClientResponse omClientResponse =
        omKeysDeleteRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertFalse(omClientResponse.getOMResponse().getSuccess());
    assertEquals(failureStatus, omClientResponse.getOMResponse().getStatus());

    assertFalse(omClientResponse.getOMResponse()
        .getDeleteKeysResponse().getStatus());

    // Check keys are deleted and in response check unDeletedKey.
    if (failureStatus != Status.INVALID_REQUEST) {
      for (String deleteKey : deleteKeyList) {
        assertNull(omMetadataManager.getKeyTable(getBucketLayout())
            .get(omMetadataManager.getOzoneKey(volumeName, bucketName,
                deleteKey)));
      }

      DeleteKeyArgs unDeletedKeys = omClientResponse.getOMResponse()
          .getDeleteKeysResponse().getUnDeletedKeys();
      assertEquals(1,
          unDeletedKeys.getKeysCount());
      List<DeleteKeyError> keyErrors = omClientResponse.getOMResponse().getDeleteKeysResponse()
          .getErrorsList();
      assertEquals(1, keyErrors.size());
      assertEquals("dummy", unDeletedKeys.getKeys(0));
      switch (sourceType) {
      case USER:
        assertEquals(1, ozoneManager.getMetrics().getNumKeyDeletesFails());
        break;
      case LIFECYCLE:
        assertEquals(1, ozoneManager.getMetrics().getNumKeyLifecycleDeleteFails());
        break;
      case TRASH:
        assertEquals(1, ozoneManager.getMetrics().getNumKeyTrashDeleteFails());
        break;
      default:
        break;
      }

    }
  }

  protected void createPreRequisites() throws Exception {
    createPreRequisites(RequestSource.USER);
  }

  protected OMKeysDeleteRequest getOmKeysDeleteRequest(OMRequest request) {
    return new OMKeysDeleteRequest(request, getBucketLayout());
  }

  protected void createPreRequisites(RequestSource sourceType) throws Exception {

    deleteKeyList = new ArrayList<>();
    // Add volume, bucket and key entries to OM DB.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager);

    DeleteKeyArgs.Builder deleteKeyArgs = DeleteKeyArgs.newBuilder()
        .setBucketName(bucketName).setVolumeName(volumeName);

    // Create 10 keys
    String parentDir = "/user";
    String key;


    for (int i = 0; i < KEY_COUNT; i++) {
      key = parentDir.concat("/key" + i);
      OMRequestTestUtils.addKeyToTableCache(volumeName, bucketName,
          parentDir.concat("/key" + i), RatisReplicationConfig.getInstance(THREE), omMetadataManager);
      deleteKeyArgs.addKeys(key);
      deleteKeyList.add(key);
    }

    omRequest =
        OMRequest.newBuilder().setClientId(UUID.randomUUID().toString())
            .setCmdType(DeleteKeys)
            .setDeleteKeysRequest(DeleteKeysRequest.newBuilder()
                .setDeleteKeys(deleteKeyArgs)
                .setSourceType(sourceType)
                .build()
            ).build();
  }

  public List<String> getDeleteKeyList() {
    return deleteKeyList;
  }

  public void setDeleteKeyList(List<String> deleteKeyList) {
    this.deleteKeyList = deleteKeyList;
  }

  public OMRequest getOmRequest() {
    return omRequest;
  }

  public void setOmRequest(OMRequest omRequest) {
    this.omRequest = omRequest;
  }
}
