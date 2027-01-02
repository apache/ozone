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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.UUID;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OMAuditLogger;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.validation.RequestValidations;
import org.apache.hadoop.ozone.om.request.validation.ValidationContext;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/**
 * Tests OmKeyDelete request.
 */
public class TestOMKeyDeleteRequest extends OMKeyRequestTests {

  private static final long KEY_MODIFICATION_TIME = 1_700_000_000_500L;

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testS3VolumeContextBeforeLayoutSelection(boolean assumeS3Context) throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    String ozoneKey = addKeyToTable();
    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    omMetadataManager.getBucketTable().getCacheValue(new CacheKey<>(bucketKey)).getCacheValue().incrUsedNamespace(1L);
    when(ozoneManager.getS3VolumeContext()).thenReturn(new S3VolumeContext(
        OmVolumeArgs.newBuilder().setVolume(volumeName).setOwnerName("owner").setAdminName("admin").build(), "owner"));
    OMRequest original = createDeleteKeyRequest();
    original = original.toBuilder().setAssumeS3Context(assumeS3Context).setDeleteKeyRequest(
        original.getDeleteKeyRequest().toBuilder().setKeyArgs(original.getDeleteKeyRequest().getKeyArgs().toBuilder()
            .setVolumeName(assumeS3Context ? "s3v" : volumeName))).build();

    OMKeyDeleteRequest resolved =
        (OMKeyDeleteRequest) OzoneManagerRatisUtils.createClientRequest(original, ozoneManager);
    assertThat(resolved.getBucketLayout()).isEqualTo(getBucketLayout());
    OMRequest replicated = resolved.preExecute(ozoneManager).toBuilder().clearAssumeS3Context().build();
    assertThat(replicated.getDeleteKeyRequest().getKeyArgs().getVolumeName()).isEqualTo(volumeName);
    OMKeyDeleteRequest replayed =
        (OMKeyDeleteRequest) OzoneManagerRatisUtils.createClientRequest(replicated, ozoneManager);
    assertThat(replayed.getBucketLayout()).isEqualTo(getBucketLayout());
    assertThat(replayed.validateAndUpdateCache(ozoneManager, 100L).getOMResponse().getStatus())
        .isEqualTo(OzoneManagerProtocolProtos.Status.OK);
    assertThat(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey)).isNull();
    verify(ozoneManager, times(assumeS3Context ? 1 : 0)).getS3VolumeContext();
  }

  @ParameterizedTest
  @ValueSource(strings = {"keyName", "a/b/keyName", "a/.snapshot/keyName", "a.snapshot/b/keyName"})
  public void testPreExecute(String testKeyName) throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    String ozoneKey = addKeyToTable(testKeyName);
    OmKeyInfo omKeyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    assertNotNull(omKeyInfo);

    doPreExecute(createDeleteKeyRequest(testKeyName));
  }

  @ParameterizedTest
  @CsvSource(value = {".snapshot,Cannot delete key with reserved name: .snapshot",
      ".snapshot/snapName,Cannot delete key under path reserved for snapshot: .snapshot/",
      ".snapshot/snapName/keyName,Cannot delete key under path reserved for snapshot: .snapshot/"})
  public void testPreExecuteFailure(String testKeyName,
                                    String expectedExceptionMessage) {
    OMKeyDeleteRequest deleteKeyRequest =
        getOmKeyDeleteRequest(createDeleteKeyRequest(testKeyName));
    OMException omException = assertThrows(OMException.class,
        () -> deleteKeyRequest.preExecute(ozoneManager));
    assertEquals(expectedExceptionMessage, omException.getMessage());
    assertEquals(OMException.ResultCodes.INVALID_KEY_NAME, omException.getResult());
  }

  @Test
  public void preExecutePermissionDeniedWhenAclEnabled() throws Exception {
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    OMKeyDeleteRequest req = createDeniedDeleteRequest();

    OMException e = assertThrows(OMException.class, () -> req.preExecute(ozoneManager));
    assertEquals(OMException.ResultCodes.PERMISSION_DENIED, e.getResult());

    OMAuditLogger.log(req.getAuditBuilder());
    ArgumentCaptor<AuditMessage> captor = ArgumentCaptor.forClass(AuditMessage.class);
    verify(auditLogger).logWrite(captor.capture());
    AuditMessage message = captor.getValue();
    assertEquals(OMAction.DELETE_KEY.getAction(), message.getOp());
    assertSame(e, message.getThrowable());
  }

  /**
   * Creates a delete request whose ACL check always throws PERMISSION_DENIED.
   * Subclasses should override to use the layout-appropriate request class.
   */
  protected OMKeyDeleteRequest createDeniedDeleteRequest() {
    return new OMKeyDeleteRequest(createDeleteKeyRequest(), getBucketLayout()) {
      @Override
      protected void checkKeyAcls(OzoneManager ozoneManager, String volume,
          String bucket, String key, IAccessAuthorizer.ACLType aclType,
          OzoneObj.ResourceType type) throws IOException {
        throw new OMException("denied", OMException.ResultCodes.PERMISSION_DENIED);
      }
    };
  }

  @Test
  public void testValidateAndUpdateCache() throws Exception {
    // Add volume, bucket and key entries to OM DB.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    String ozoneKey = addKeyToTable();

    OmKeyInfo omKeyInfo =
        omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);

    // As we added manually to key table.
    assertNotNull(omKeyInfo);

    OMRequest modifiedOmRequest =
            doPreExecute(createDeleteKeyRequest());

    OMKeyDeleteRequest omKeyDeleteRequest =
            getOmKeyDeleteRequest(modifiedOmRequest);

    // The key was added straight to the table, so charge the bucket for it here; the delete
    // releases it on a copy that only reaches the cache if the request publishes it.
    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    omMetadataManager.getBucketTable().getCacheValue(new CacheKey<>(bucketKey))
        .getCacheValue().incrUsedNamespace(1L);

    OMClientResponse omClientResponse =
        omKeyDeleteRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omClientResponse.getOMResponse().getStatus());
    // Now after calling validateAndUpdateCache, it should be deleted.

    omKeyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);

    assertNull(omKeyInfo);
    assertEquals(0, omMetadataManager.getBucketTable().get(bucketKey).getUsedNamespace());
  }

  @Test
  public void testValidateAndUpdateCacheWithKeyNotFound() throws Exception {
    // Add only volume and bucket entry to DB.
    // In actual implementation we don't check for bucket/volume exists
    // during delete key.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    OMKeyDeleteRequest omKeyDeleteRequest =
        getOmKeyDeleteRequest(createDeleteKeyRequest());

    OMClientResponse omClientResponse =
        omKeyDeleteRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());
  }

  @Test
  public void testValidateAndUpdateCacheWithVolumeNotFound() throws Exception {

    OMKeyDeleteRequest omKeyDeleteRequest = getOmKeyDeleteRequest(
        createDeleteKeyRequest());

    OMClientResponse omClientResponse = omKeyDeleteRequest
        .validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.VOLUME_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());
  }

  @Test
  public void testValidateAndUpdateCacheWithBucketNotFound() throws Exception {
    OMKeyDeleteRequest omKeyDeleteRequest =
            getOmKeyDeleteRequest(createDeleteKeyRequest());

    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);

    OMClientResponse omClientResponse = omKeyDeleteRequest
        .validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_NOT_FOUND,
            omClientResponse.getOMResponse().getStatus());
  }

  @Test
  public void testValidateAndUpdateCacheWithExpectedETagSuccess()
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    String ozoneKey = addKeyToTableWithETag("matching-etag");

    OMRequest modifiedOmRequest =
        doPreExecute(createDeleteKeyRequestWithExpectedETag("matching-etag"));
    OMKeyDeleteRequest omKeyDeleteRequest =
        getOmKeyDeleteRequest(modifiedOmRequest);

    OMClientResponse omClientResponse =
        omKeyDeleteRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omClientResponse.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey));
  }

  @Test
  public void testValidateAndUpdateCacheWithExpectedETagMismatch()
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    String ozoneKey = addKeyToTableWithETag("actual-etag");

    OMRequest modifiedOmRequest =
        doPreExecute(createDeleteKeyRequestWithExpectedETag("expected-etag"));
    OMKeyDeleteRequest omKeyDeleteRequest =
        getOmKeyDeleteRequest(modifiedOmRequest);

    OMClientResponse omClientResponse =
        omKeyDeleteRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.ETAG_MISMATCH,
        omClientResponse.getOMResponse().getStatus());
    assertNotNull(omMetadataManager.getKeyTable(getBucketLayout())
        .get(ozoneKey));
  }

  @Test
  public void testValidateAndUpdateCacheWithExpectedETagMissingOnKey()
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    String ozoneKey = addKeyToTable();

    OMRequest modifiedOmRequest =
        doPreExecute(createDeleteKeyRequestWithExpectedETag("expected-etag"));
    OMKeyDeleteRequest omKeyDeleteRequest =
        getOmKeyDeleteRequest(modifiedOmRequest);

    OMClientResponse omClientResponse =
        omKeyDeleteRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.ETAG_NOT_AVAILABLE,
        omClientResponse.getOMResponse().getStatus());
    assertNotNull(omMetadataManager.getKeyTable(getBucketLayout())
        .get(ozoneKey));
  }

  /** A wildcard asks only whether the key exists, so a key written without an ETag (e.g. through ofs) matches it. */
  @Test
  public void testValidateAndUpdateCacheWithExpectedWildcardETag()
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    String ozoneKey = addKeyToTable();

    OMRequest modifiedOmRequest =
        doPreExecute(createDeleteKeyRequestWithExpectedETag("*"));
    OMKeyDeleteRequest omKeyDeleteRequest =
        getOmKeyDeleteRequest(modifiedOmRequest);

    OMClientResponse omClientResponse =
        omKeyDeleteRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omClientResponse.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey));
  }

  /**
   * A key ending with {@code /} is a directory marker. A wildcard does not match it without an ETag; directory markers
   * are left to HDDS-18188.
   */
  @Test
  public void testValidateAndUpdateCacheWithExpectedWildcardETagOnDirectoryMarker() throws Exception {
    assumeFalse(getBucketLayout().isFileSystemOptimized(), "FSO resolves the marker to a directory");
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());

    String marker = "dir/";
    String ozoneKey = addKeyToTable(marker);

    OMClientResponse omClientResponse = getOmKeyDeleteRequest(doPreExecute(createDeleteKeyRequest(marker, "*")))
        .validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.ETAG_NOT_AVAILABLE, omClientResponse.getOMResponse().getStatus());
    assertNotNull(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey));
  }

  @Test
  public void testValidateAndUpdateCacheWithExpectedWildcardETagOnKeyWithETag() throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());

    String ozoneKey = addKeyToTableWithETag("actual-etag");

    OMClientResponse omClientResponse = getOmKeyDeleteRequest(doPreExecute(createDeleteKeyRequestWithExpectedETag("*")))
        .validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, omClientResponse.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey));
  }

  @Test
  public void testValidateAndUpdateCacheWithExpectedWildcardETagKeyNotFound()
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    OMKeyDeleteRequest omKeyDeleteRequest =
        getOmKeyDeleteRequest(createDeleteKeyRequest("missing-key", "*"));

    OMClientResponse omClientResponse =
        omKeyDeleteRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND,
        omClientResponse.getOMResponse().getStatus());
  }

  @ParameterizedTest
  @ValueSource(longs = {1_700_000_000_000L, 1_700_000_000_999L})
  public void testValidateAndUpdateCacheWithExpectedModificationTimeInSameSecond(long expectedModificationTime)
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    String ozoneKey = addKeyToTableWithModificationTime(KEY_MODIFICATION_TIME);

    OMRequest modifiedOmRequest =
        doPreExecute(withExpectedModificationTime(createDeleteKeyRequest(), expectedModificationTime));
    OMClientResponse omClientResponse =
        getOmKeyDeleteRequest(modifiedOmRequest).validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, omClientResponse.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey));
  }

  @ParameterizedTest
  @ValueSource(longs = {1_699_999_999_999L, 1_700_000_001_000L})
  public void testValidateAndUpdateCacheWithExpectedModificationTimeInAnotherSecond(long expectedModificationTime)
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    String ozoneKey = addKeyToTableWithModificationTime(KEY_MODIFICATION_TIME);

    OMVersionManager boundaryVersionManager = mock(OMVersionManager.class);
    when(boundaryVersionManager.getApparentVersion())
        .thenReturn(OzoneManagerVersion.CONDITIONAL_DELETE_BY_MODIFICATION_TIME);
    when(ozoneManager.getVersionManager()).thenReturn(boundaryVersionManager);
    OMRequest modifiedOmRequest =
        doPreExecute(withExpectedModificationTime(createDeleteKeyRequest(), expectedModificationTime));
    assertEquals(OzoneManagerVersion.CONDITIONAL_DELETE_BY_MODIFICATION_TIME.serialize(),
        modifiedOmRequest.getLayoutVersion().getVersion());
    OMClientResponse omClientResponse =
        getOmKeyDeleteRequest(modifiedOmRequest).validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.MODIFICATION_TIME_MISMATCH,
        omClientResponse.getOMResponse().getStatus());
    assertNotNull(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testValidateAndUpdateCacheIgnoresExpectedModificationTimeFromOlderLeader(boolean localFinalized)
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    String ozoneKey = addKeyToTableWithModificationTime(KEY_MODIFICATION_TIME);

    // Leader before CONDITIONAL_DELETE_BY_MODIFICATION_TIME stamps its apparent version into the request.
    OMVersionManager olderLeaderVersionManager = mock(OMVersionManager.class);
    when(olderLeaderVersionManager.getApparentVersion()).thenReturn(OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO);
    when(ozoneManager.getVersionManager()).thenReturn(olderLeaderVersionManager);
    OMRequest modifiedOmRequest =
        doPreExecute(withExpectedModificationTime(createDeleteKeyRequest(), KEY_MODIFICATION_TIME + 1_000L));
    assertEquals(OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO.serialize(),
        modifiedOmRequest.getLayoutVersion().getVersion());

    // Upgraded follower applies it either pre-finalization or during replay after finalization.
    OMVersionManager followerVersionManager = localFinalized
        ? OMVersionManagerTestUtils.mockFinalizedOmVersionManager()
        : OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager();
    when(ozoneManager.getVersionManager()).thenReturn(followerVersionManager);
    OMClientResponse omClientResponse =
        getOmKeyDeleteRequest(modifiedOmRequest).validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, omClientResponse.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey));
  }

  @Test
  public void testExpectedModificationTimeRejectedBeforeFinalization() {
    RequestValidations validations = new RequestValidations()
        .fromPackage(OMKeyDeleteRequest.class.getPackage().getName())
        .withinContext(
            ValidationContext.of(OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager(), omMetadataManager))
        .load();
    OMRequest request = withExpectedModificationTime(createDeleteKeyRequest(), KEY_MODIFICATION_TIME).toBuilder()
        .setVersion(ClientVersion.CURRENT.serialize())
        .build();

    OMException ex = assertThrows(OMException.class, () -> validations.validateRequest(request));

    assertEquals(OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION, ex.getResult());
  }

  @Test
  public void testUnconditionalDeleteAllowedBeforeFinalization() throws Exception {
    ValidationContext ctx =
        ValidationContext.of(OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager(), omMetadataManager);
    OMRequest request = createDeleteKeyRequest();

    assertSame(request, OMKeyDeleteRequest.disallowDeleteKeyWithExpectedModificationTime(request, ctx));
  }

  @Test
  public void testExpectedModificationTimeAllowedAfterFinalization() throws Exception {
    ValidationContext ctx =
        ValidationContext.of(OMVersionManagerTestUtils.mockFinalizedOmVersionManager(), omMetadataManager);
    OMRequest request = withExpectedModificationTime(createDeleteKeyRequest(), KEY_MODIFICATION_TIME);

    assertSame(request, OMKeyDeleteRequest.disallowDeleteKeyWithExpectedModificationTime(request, ctx));
  }

  /**
   * This method calls preExecute and verify the modified request.
   * @param originalOmRequest
   * @return OMRequest - modified request returned from preExecute.
   * @throws Exception
   */
  protected OMRequest doPreExecute(OMRequest originalOmRequest) throws Exception {

    OMKeyDeleteRequest omKeyDeleteRequest =
            getOmKeyDeleteRequest(originalOmRequest);

    OMRequest modifiedOmRequest = omKeyDeleteRequest.preExecute(ozoneManager);

    // Will not be equal, as UserInfo will be set.
    assertNotEquals(originalOmRequest, modifiedOmRequest);

    return modifiedOmRequest;
  }

  /**
   * Create OMRequest which encapsulates DeleteKeyRequest.
   * @return OMRequest
   */
  protected OMRequest createDeleteKeyRequest() {
    return createDeleteKeyRequest(keyName);
  }

  protected OMRequest createDeleteKeyRequest(String testKeyName) {
    return createDeleteKeyRequest(testKeyName, null);
  }

  protected OMRequest createDeleteKeyRequestWithExpectedETag(
      String expectedETag) {
    return createDeleteKeyRequest(keyName, expectedETag);
  }

  protected OMRequest createDeleteKeyRequest(
      String testKeyName, String expectedETag) {
    KeyArgs.Builder keyArgs = KeyArgs.newBuilder().setBucketName(bucketName)
        .setVolumeName(volumeName).setKeyName(testKeyName);
    if (expectedETag != null) {
      keyArgs.setExpectedETag(expectedETag);
    }

    DeleteKeyRequest deleteKeyRequest =
        DeleteKeyRequest.newBuilder().setKeyArgs(keyArgs).build();

    return OMRequest.newBuilder().setDeleteKeyRequest(deleteKeyRequest)
        .setCmdType(OzoneManagerProtocolProtos.Type.DeleteKey)
        .setClientId(UUID.randomUUID().toString()).build();
  }

  protected static OMRequest withExpectedModificationTime(OMRequest request, long expectedModificationTime) {
    DeleteKeyRequest deleteKeyRequest = request.getDeleteKeyRequest();
    return request.toBuilder()
        .setDeleteKeyRequest(deleteKeyRequest.toBuilder()
            .setKeyArgs(deleteKeyRequest.getKeyArgs().toBuilder()
                .setExpectedModificationTime(expectedModificationTime)))
        .build();
  }

  protected String addKeyToTable() throws Exception {
    return addKeyToTable(keyName);
  }

  protected String addKeyToTable(String key) throws Exception {
    OMRequestTestUtils.addKeyToTable(false, volumeName,
        bucketName, key, clientID, replicationConfig,
        omMetadataManager);

    return omMetadataManager.getOzoneKey(volumeName, bucketName, key);
  }

  protected String addKeyToTableWithETag(String eTag) throws Exception {
    String ozoneKey = addKeyToTable();
    OmKeyInfo omKeyInfo = omMetadataManager.getKeyTable(getBucketLayout())
        .get(ozoneKey);
    omMetadataManager.getKeyTable(getBucketLayout()).put(ozoneKey,
        omKeyInfo.withMetadataMutations(
            metadata -> metadata.put(OzoneConsts.ETAG, eTag)));
    return ozoneKey;
  }

  private String addKeyToTableWithModificationTime(long modificationTime) throws Exception {
    String ozoneKey = addKeyToTable();
    OmKeyInfo omKeyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    omMetadataManager.getKeyTable(getBucketLayout()).put(ozoneKey,
        omKeyInfo.toBuilder().setModificationTime(modificationTime).build());
    return ozoneKey;
  }

  protected OMKeyDeleteRequest getOmKeyDeleteRequest(
      OMRequest modifiedOmRequest) {
    return new OMKeyDeleteRequest(modifiedOmRequest, BucketLayout.DEFAULT);
  }
}
