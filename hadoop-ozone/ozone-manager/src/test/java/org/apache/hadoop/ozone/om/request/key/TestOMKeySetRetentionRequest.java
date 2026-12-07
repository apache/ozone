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

import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.KEY_TABLE;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode.COMPLIANCE;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode.GOVERNANCE;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit.DAYS;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.INVALID_REQUEST;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.PERMISSION_DENIED;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType.KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.om.OmConfig;
import org.apache.hadoop.ozone.om.OmMetadataReader;
import org.apache.hadoop.ozone.om.OmMetadataReaderMetrics;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.EventHold;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.om.lock.OzoneLockProvider;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetObjectRetentionRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.ozone.security.acl.RequestContext;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;

/** Tests for the OM request that updates a key's retention. */
class TestOMKeySetRetentionRequest extends OMKeyRequestTests {
  private static final UserGroupInformation USER = UserGroupInformation.createRemoteUser("retention-test");

  @BeforeEach
  void configureKeyLock() {
    when(ozoneManager.getOzoneLockProvider()).thenReturn(new OzoneLockProvider(true, false));
  }

  @Override
  public BucketLayout getBucketLayout() {
    return BucketLayout.OBJECT_STORE;
  }

  @Test
  void writesRetentionToCacheAndDb() throws Exception {
    addBucket(true);
    addKey(null);
    OmKeyInfo original = getKey();
    ObjectRetention retention = fixed(GOVERNANCE, 5);

    OMClientResponse response = commit(prepare(retention, false), 2);
    assertEquals(OK, response.getOMResponse().getStatus());
    assertEquals(retention, getKey().getRetention());
    assertTrue(response.removeCleanupTables().contains(KEY_TABLE));
    assertEquals(original.getModificationTime(), getKey().getModificationTime());
    assertTrue(getKey().getLegalHold());

    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      response.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    assertEquals(retention, omMetadataManager.getKeyTable(getBucketLayout()).getSkipCache(dbKey()).getRetention());
  }

  @Test
  void governanceReductionAndRemovalRequireBypass() throws Exception {
    addBucket(true);
    ObjectRetention original = fixed(GOVERNANCE, 20);
    addKey(original);
    ObjectRetention sooner = fixed(GOVERNANCE, 10);

    assertEquals(PERMISSION_DENIED, apply(sooner, false, 2));
    assertEquals(original, getKey().getRetention());
    assertEquals(OK, apply(sooner, true, 3));
    assertEquals(sooner, getKey().getRetention());

    assertEquals(PERMISSION_DENIED, apply(ObjectRetention.empty(), false, 4));
    assertEquals(OK, apply(ObjectRetention.empty(), true, 5));
    assertNull(getKey().getRetention());
    assertTrue(getKey().getLegalHold());
  }

  @Test
  void complianceReductionRequiresAdminAndEnabledSwitch() throws Exception {
    addBucket(true);
    addKey(fixed(COMPLIANCE, 20));
    ObjectRetention sooner = fixed(COMPLIANCE, 10);
    ObjectRetention later = fixed(COMPLIANCE, 30);

    assertEquals(OK, apply(later, false, 2));
    assertEquals(PERMISSION_DENIED, apply(sooner, true, 3));

    enableComplianceReduction();
    when(ozoneManager.isAdmin(USER)).thenReturn(false);
    assertEquals(PERMISSION_DENIED, apply(sooner, true, 4));
    assertEquals(later, getKey().getRetention());

    when(ozoneManager.isAdmin(USER)).thenReturn(true);
    assertEquals(OK, apply(sooner, false, 5));
    assertEquals(sooner, getKey().getRetention());
  }

  @Test
  void cannotUseComplianceApprovalForDifferentRevision() throws Exception {
    addBucket(true);
    addKey(fixed(COMPLIANCE, 20));
    enableComplianceReduction();

    OMRequest approved = prepare(ObjectRetention.empty(), false);
    assertTrue(approved.getSetObjectRetentionRequest().hasApprovedComplianceKeyId());
    ObjectRetention later = fixed(COMPLIANCE, 30);
    assertEquals(OK, apply(later, false, 2));

    assertEquals(PERMISSION_DENIED, commit(approved, 3).getOMResponse().getStatus());
    assertEquals(later, getKey().getRetention());
  }

  @Test
  void shorteningAnEventHoldKeepsTheEffectiveDate() throws Exception {
    addBucket(true);
    addKey(withHold(10));
    OMRequest prepared = prepare(withHold(2), false);
    long now = prepared.getSetObjectRetentionRequest().getEvaluationTime();

    assertEquals(OK, commit(prepared, 2).getOMResponse().getStatus());
    assertEquals(now + TimeUnit.DAYS.toMillis(10), getKey().getRetention().getRetentionDate());
    assertEquals(new RetentionDuration(DAYS, 2), getKey().getRetention().getEventHold().getDuration());
  }

  @Test
  void releasesEventHoldUsingItsEffectiveDate() throws Exception {
    addBucket(true);
    addKey(withHold(10));

    OMRequest prepared = prepare(new ObjectRetention(GOVERNANCE, 0, new EventHold(false, null)), false);
    long now = prepared.getSetObjectRetentionRequest().getEvaluationTime();
    assertEquals(OK, commit(prepared, 2).getOMResponse().getStatus());
    assertEquals(now + TimeUnit.DAYS.toMillis(10), getKey().getRetention().getRetentionDate());
    assertFalse(getKey().getRetention().getEventHold().getEnabled());
  }

  @ParameterizedTest
  @ValueSource(ints = {-5, 5})
  void eventHoldOffPreservesFutureDateWhenNoHoldIsActive(int daysOffset) throws Exception {
    addBucket(true);
    ObjectRetention original = fixed(GOVERNANCE, 30);
    addKey(original);

    long requestedDate = original.getRetentionDate() + TimeUnit.DAYS.toMillis(daysOffset);
    ObjectRetention requested = new ObjectRetention(GOVERNANCE, requestedDate, new EventHold(false, null));
    assertEquals(OK, apply(requested, false, 2));
    assertEquals(original, getKey().getRetention());
  }

  @Test
  void shorteningAnActiveHoldWithDateOnlyRequiresExplicitEventHold() throws Exception {
    addBucket(true);
    addKey(withHold(10));

    assertEquals(PERMISSION_DENIED, apply(fixed(GOVERNANCE, 5), false, 2));
    assertEquals(INVALID_REQUEST, apply(fixed(GOVERNANCE, 5), true, 3));
    assertEquals(withHold(10), getKey().getRetention());
  }

  @Test
  void rejectsMissingKey() throws Exception {
    addBucket(true);

    assertEquals(KEY_NOT_FOUND, apply(fixed(GOVERNANCE, 5), false, 2));
  }

  @Test
  void rejectsBucketWithoutObjectLock() throws Exception {
    addBucket(false);
    OMException error = assertThrows(OMException.class, () -> prepare(fixed(GOVERNANCE, 5), false));
    assertEquals(OMException.ResultCodes.INVALID_REQUEST, error.getResult());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void deniesUnauthorizedCallerRegardlessOfObjectLockState(boolean objectLockEnabled) throws Exception {
    addBucket(objectLockEnabled);
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.isAdmin(USER)).thenReturn(false);

    OMException error = assertThrows(OMException.class, () -> prepare(fixed(GOVERNANCE, 5), false));
    assertEquals(OMException.ResultCodes.PERMISSION_DENIED, error.getResult());
  }

  @Test
  void rejectsOperationBeforeFinalization() {
    OMVersionManager versionManager = OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager();
    when(ozoneManager.getVersionManager()).thenReturn(versionManager);

    OMException error = assertThrows(OMException.class, () -> prepare(fixed(GOVERNANCE, 5), false));
    assertEquals(NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION, error.getResult());
  }

  @ParameterizedTest
  @EnumSource(value = ACLType.class, names = {"WRITE", "DELETE"})
  void rangerBypassRequiresBothDependentChecks(ACLType denied) throws Exception {
    addBucket(true);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.checkAccess(any(), any())).thenAnswer(invocation -> {
      OzoneObj resource = invocation.getArgument(0);
      RequestContext context = invocation.getArgument(1);
      return resource.getResourceType() != KEY || context.getAclRights() != denied
          || !"BypassGovernanceRetention".equals(context.getS3Action());
    });
    installRangerAuthorizer(authorizer);

    try {
      OzoneManager.setS3Auth(S3Authentication.newBuilder().setS3Action("PutObjectRetention").buildPartial());
      prepare(fixed(GOVERNANCE, 5), false);
      OMException error = assertThrows(OMException.class, () -> prepare(fixed(GOVERNANCE, 5), true));
      assertEquals(OMException.ResultCodes.PERMISSION_DENIED, error.getResult());
    } finally {
      OzoneManager.setS3Auth(null);
    }
  }

  @Test
  void rangerClientWithoutS3ActionStillNeedsDeleteForBypass() throws Exception {
    addBucket(true);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.checkAccess(any(), any())).thenAnswer(invocation -> {
      RequestContext context = invocation.getArgument(1);
      return context.getAclRights() != ACLType.DELETE || context.getS3Action() != null;
    });
    installRangerAuthorizer(authorizer);

    try {
      OzoneManager.setS3Auth(S3Authentication.getDefaultInstance());
      prepare(fixed(GOVERNANCE, 5), false);
      OMException error = assertThrows(OMException.class, () -> prepare(fixed(GOVERNANCE, 5), true));
      assertEquals(OMException.ResultCodes.PERMISSION_DENIED, error.getResult());
    } finally {
      OzoneManager.setS3Auth(null);
    }
  }

  private void installRangerAuthorizer(IAccessAuthorizer authorizer) {
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    OmMetadataReader reader = new OmMetadataReader(null, null, ozoneManager, mock(Logger.class),
        auditLogger, mock(OmMetadataReaderMetrics.class), authorizer);
    when(ozoneManager.getOmMetadataReader().get()).thenReturn(reader);
  }

  private void enableComplianceReduction() {
    OmConfig config = mock(OmConfig.class);
    when(config.isComplianceRetentionReductionEnabled()).thenReturn(true);
    when(ozoneManager.getConfig()).thenReturn(config);
  }

  private void addBucket(boolean objectLockEnabled) throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, omMetadataManager, OmBucketInfo.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setBucketLayout(getBucketLayout())
        .setObjectLockEnabled(objectLockEnabled));
  }

  private void addKey(ObjectRetention retention) throws Exception {
    OMRequestTestUtils.addKeyToTable(false, false, volumeName, bucketName, keyName, clientID,
        replicationConfig, 1L, omMetadataManager);
    OmKeyInfo updated = getKey().toBuilder().setRetention(retention).setLegalHold(true).build();
    omMetadataManager.getKeyTable(getBucketLayout()).put(dbKey(), updated);
  }

  private String dbKey() {
    return omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);
  }

  private OmKeyInfo getKey() throws IOException {
    return omMetadataManager.getKeyTable(getBucketLayout()).get(dbKey());
  }

  private OMRequest prepare(ObjectRetention retention, boolean bypass) throws IOException {
    KeyArgs args = KeyArgs.newBuilder().setVolumeName(volumeName).setBucketName(bucketName).setKeyName(keyName)
        .setBypassGovernanceRetention(bypass).build();
    SetObjectRetentionRequest.Builder payload = SetObjectRetentionRequest.newBuilder().setKeyArgs(args);
    if (!retention.isEmpty()) {
      payload.setRetention(retention.toProto());
    }
    OMRequest request = OMRequest.newBuilder().setCmdType(Type.SetObjectRetention).setClientId("test")
        .setSetObjectRetentionRequest(payload).build();
    OMKeySetRetentionRequest command = new OMKeySetRetentionRequest(request, getBucketLayout());
    command.setUGI(USER);
    return command.preExecute(ozoneManager);
  }

  private OMClientResponse commit(OMRequest prepared, long index) throws IOException {
    return OzoneManagerRatisUtils.createClientRequest(prepared, ozoneManager)
        .validateAndUpdateCache(ozoneManager, index);
  }

  private Status apply(ObjectRetention retention, boolean bypass, long index) throws IOException {
    return commit(prepare(retention, bypass), index).getOMResponse().getStatus();
  }

  private static ObjectRetention fixed(RetentionMode mode, long days) {
    return new ObjectRetention(mode, Time.now() + TimeUnit.DAYS.toMillis(days), null);
  }

  private static ObjectRetention withHold(long days) {
    return new ObjectRetention(GOVERNANCE, 0, new EventHold(true, new RetentionDuration(DAYS, days)));
  }
}
