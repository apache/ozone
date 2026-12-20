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

package org.apache.hadoop.ozone.security;

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.junit.jupiter.api.Test;

class TestS3ActionValidator {

  private static final Set<String> S3_ACTION_NAMES_WITH_OM_MAPPING = Collections.unmodifiableSet(
      actions(
          "ListBucket", "ListBucketVersions", "CreateBucket", "DeleteBucket", "GetBucketAcl", "PutBucketAcl",
          "GetBucketTagging", "PutBucketTagging", "GetLifecycleConfiguration", "PutLifecycleConfiguration",
          "ListBucketMultipartUploads", "DeleteObject", "ListAllMyBuckets", "PutObject", "ListMultipartUploadParts",
          "GetObject", "GetObjectAttributes", "AbortMultipartUpload", "GetObjectTagging", "PutObjectTagging",
          "DeleteObjectTagging"));

  // S3GActionIamMapper maps these, but the object ACL handler is not implemented.
  private static final Set<String> S3_ACTION_NAMES_WITHOUT_OM_MAPPING = Collections.unmodifiableSet(
      actions("GetObjectAcl", "PutObjectAcl"));

  // S3 Gateway STS operations with no corresponding S3 IAM action.
  private static final Set<Type> S3_NO_ACTION_MAPPING_CMD_TYPES = Collections.unmodifiableSet(
      EnumSet.of(Type.AssumeRole, Type.GetCallerIdentity));

  // OM command types never sent with S3 authentication by S3 Gateway.
  // Keep this list exhaustive so new OM command types require an explicit classification.
  private static final Set<Type> CMD_TYPES_NEVER_SENT_WITH_S3_AUTH = Collections.unmodifiableSet(
      EnumSet.of(
          Type.AbortExpiredMultiPartUploads, Type.CancelDelegationToken, Type.CancelPrepare, Type.CancelSnapshotDiff,
          Type.CheckVolumeAccess, Type.CompleteFinalizeUpgrade, Type.CreateFile, Type.CreateSnapshot, Type.CreateTenant,
          Type.CreateVolume, Type.DBUpdates, Type.DeleteOpenKeys, Type.DeleteRevokedSTSTokens, Type.DeleteSnapshot,
          Type.DeleteTenant, Type.DeleteVolume, Type.EchoRPC, Type.FinalizeUpgrade, Type.FinalizeUpgradeProgress,
          Type.GetBucketDeletedBytes, Type.GetDelegationToken, Type.GetLifecycleServiceStatus,
          Type.GetQuotaRepairStatus, Type.GetS3Secret, Type.GetSnapshotInfo, Type.InfoVolume, Type.ListOpenFiles,
          Type.ListSnapshot, Type.ListSnapshotDiffJobs, Type.ListTenant, Type.ListTrash, Type.ListVolume,
          Type.LookupFile, Type.Prepare, Type.PrepareStatus, Type.PrintCompactionLogDag, Type.PurgeDirectories,
          Type.PurgeKeys, Type.PurgePaths, Type.QueryUpgradeStatus, Type.QuotaRepair, Type.RangerBGSync,
          Type.RecoverLease, Type.RecoverTrash, Type.RefetchSecretKey, Type.RenameKey, Type.RenameKeys,
          Type.RenameSnapshot, Type.RenewDelegationToken, Type.RevokeS3Secret, Type.RevokeSTSToken,
          Type.SaveLifecycleScanState, Type.SetBucketProperty, Type.SetLifecycleServiceStatus,
          Type.SetRangerServiceVersion, Type.SetS3Secret, Type.SetSafeMode, Type.SetSnapshotProperty, Type.SetTimes,
          Type.SetVolumeProperty, Type.SnapshotCount, Type.SnapshotDiff, Type.SnapshotMoveDeletedKeys,
          Type.SnapshotMoveTableKeys, Type.SnapshotPurge, Type.StartFinalizeUpgrade, Type.StartQuotaRepair,
          Type.SubmitSnapshotDiff, Type.TenantAssignAdmin, Type.TenantAssignUserAccessId, Type.TenantGetUserInfo,
          Type.TenantListUser, Type.TenantRevokeAdmin, Type.TenantRevokeUserAccessId, Type.TransferLeadership,
          Type.UnknownCommand));

  @Test
  void validatesEveryS3ActionAgainstEveryCmdType() {
    final Map<Type, Set<String>> actionsByCmdType = expectedS3ActionsByCmdType();
    final Set<String> knownActions = new HashSet<>(S3_ACTION_NAMES_WITH_OM_MAPPING);
    knownActions.addAll(S3_ACTION_NAMES_WITHOUT_OM_MAPPING);
    final Set<String> expectedActionNames = new HashSet<>();
    actionsByCmdType.values().forEach(expectedActionNames::addAll);
    assertTrue(
        knownActions.containsAll(expectedActionNames),
        "Expected OM mappings contain unknown S3 actions: " + difference(expectedActionNames, knownActions));

    for (Type cmdType : Type.values()) {
      final Set<String> expectedActions = actionsByCmdType.getOrDefault(cmdType, Collections.emptySet());
      for (String action : knownActions) {
        if (expectedActions.contains(action)) {
          assertDoesNotThrow(
              () -> S3ActionValidator.validate(request(cmdType, action), true), cmdType + " with " + action);
        } else {
          assertDenied(cmdType, action, true);
        }
      }
    }
  }

  @Test
  void classifiesEveryOmCommandType() {
    final Set<Type> mappedTypes = expectedS3ActionsByCmdType().keySet();
    assertDisjoint("mapped", mappedTypes, "without an S3 action mapping", S3_NO_ACTION_MAPPING_CMD_TYPES);
    assertDisjoint("mapped", mappedTypes, "never sent with S3 authentication by S3 Gateway",
        CMD_TYPES_NEVER_SENT_WITH_S3_AUTH);
    assertDisjoint(
        "without an S3 action mapping", S3_NO_ACTION_MAPPING_CMD_TYPES,
        "never sent with S3 authentication by S3 Gateway", CMD_TYPES_NEVER_SENT_WITH_S3_AUTH);

    final EnumSet<Type> unclassifiedTypes = EnumSet.allOf(Type.class);
    unclassifiedTypes.removeAll(mappedTypes);
    unclassifiedTypes.removeAll(S3_NO_ACTION_MAPPING_CMD_TYPES);
    unclassifiedTypes.removeAll(CMD_TYPES_NEVER_SENT_WITH_S3_AUTH);
    assertTrue(
        unclassifiedTypes.isEmpty(), "OM command types need an S3 Gateway classification: " + unclassifiedTypes);
  }

  @Test
  void rejectsMismatchedActions() {
    assertDenied(Type.CommitKey, "PutObjectTagging", true);
    assertDenied(Type.DeleteKey, "GetObject", true);
    assertDenied(Type.GetKeyInfo, "PutObject", true);
    // PutObject is only wired to the OBS object write pipeline not FSO CreateFile
    assertDenied(Type.CreateFile, "PutObject", true);
    assertDenied(Type.CreateVolume, "GetObject", true);
    assertDenied(Type.InfoBucket, "NotAnS3Action", true);
    assertDenied(Type.GetS3VolumeContext, "NotAnS3Action", true);
    assertDenied(Type.GetCallerIdentity, "GetObject", true);
    assertDenied(Type.AssumeRole, "PutObject", false);
  }

  @Test
  void requiresActionForStsRequestsExceptIdentityAndServiceList() {
    assertDenied(Type.GetKeyInfo, null, true);
    assertDenied(Type.GetKeyInfo, "", true);
    assertDoesNotThrow(() -> S3ActionValidator.validate(request(Type.GetCallerIdentity, null), true));
    assertDoesNotThrow(() -> S3ActionValidator.validate(request(Type.ServiceList, null), true));
  }

  @Test
  void doesNotRequireActionForPermanentCredentials() {
    // This is testing that if permanent credentials are used, action is not required.  However, if action is supplied
    // with permanent credentials, it will be validated
    assertDoesNotThrow(() -> S3ActionValidator.validate(request(Type.CreateVolume, null), false));
  }

  @Test
  void sanitizesAndBoundsRejectionLogValues() {
    assertEquals("client??Id", S3ActionValidator.sanitizeLogValue("client\r\nId"));
    assertEquals("line?separator", S3ActionValidator.sanitizeLogValue("line" + (char) 0x2028 + "separator"));
    assertEquals("<missing>", S3ActionValidator.sanitizeLogValue(""));
    assertEquals("<missing>", S3ActionValidator.sanitizeLogValue(null));

    final String longValue = "x".repeat(300);
    assertEquals("x".repeat(256) + "...", S3ActionValidator.sanitizeLogValue(longValue));

    final String controlAtLimit = "x".repeat(255) + "\n" + "tail";
    assertEquals("x".repeat(255) + "?...", S3ActionValidator.sanitizeLogValue(controlAtLimit));

    final String supplementaryCharacter = new String(Character.toChars(0x1F600));
    final String supplementaryCharacterAtLimit = "x".repeat(255) + supplementaryCharacter;
    assertEquals("x".repeat(255) + "...", S3ActionValidator.sanitizeLogValue(supplementaryCharacterAtLimit));
  }

  @Test
  void logsAccessIdAndSanitizedActionOnRejection() {
    try (LogCapturer logs = LogCapturer.captureLogs(S3ActionValidator.class)) {
      S3ActionValidator.resetRejectionLogRateLimiter();
      try {
        final OMException exception = assertThrows(
            OMException.class, () -> S3ActionValidator.validate(
                request(Type.InfoBucket, "invalid\r\naction", "client\nid"), true));
        assertEquals(PERMISSION_DENIED, exception.getResult());
        assertTrue(logs.getOutput().contains("accessId=client?id"), logs.getOutput());
        assertTrue(logs.getOutput().contains("s3Action=invalid??action"), logs.getOutput());

        logs.clearOutput();
        S3ActionValidator.resetRejectionLogRateLimiter();
        final OMException missingActionException = assertThrows(
            OMException.class, () -> S3ActionValidator.validate(request(Type.GetKeyInfo, null, "client\nid"), true));
        assertEquals(PERMISSION_DENIED, missingActionException.getResult());
        assertTrue(logs.getOutput().contains("accessId=client?id"), logs.getOutput());
        assertTrue(logs.getOutput().contains("s3Action=<missing>"), logs.getOutput());
      } finally {
        S3ActionValidator.resetRejectionLogRateLimiter();
      }
    }
  }

  private static Map<Type, Set<String>> expectedS3ActionsByCmdType() {
    final Map<Type, Set<String>> actionsByCmdType = new HashMap<>();
    // S3 volume/bucket lookups and ServiceList refreshes carry the active request action.
    addActions(actionsByCmdType, S3_ACTION_NAMES_WITH_OM_MAPPING, Type.GetS3VolumeContext, Type.InfoBucket,
        Type.ServiceList);
    // FSO list iteration uses GetFileStatus for prefix and continuation-key checks.
    addActions(actionsByCmdType, actions("ListBucket", "ListBucketVersions"), Type.ListKeys, Type.ListKeysLight,
        Type.ListStatus, Type.ListStatusLight, Type.GetFileStatus);
    addActions(actionsByCmdType, actions("ListAllMyBuckets"), Type.ListBuckets);
    addActions(actionsByCmdType, actions("CreateBucket"), Type.GetS3VolumeContext, Type.CreateBucket);
    addActions(actionsByCmdType, actions("DeleteBucket"), Type.InfoBucket, Type.DeleteBucket);
    addActions(actionsByCmdType, actions("DeleteObject"), Type.InfoBucket, Type.DeleteKey, Type.DeleteKeys);
    addActions(actionsByCmdType, actions("GetBucketAcl", "PutBucketAcl"), Type.InfoBucket, Type.GetAcl);
    addActions(actionsByCmdType, actions("PutBucketAcl"), Type.GetS3VolumeContext, Type.SetAcl, Type.AddAcl,
        Type.RemoveAcl);
    addActions(actionsByCmdType, actions("GetBucketTagging"), Type.InfoBucket, Type.GetBucketTagging);
    addActions(actionsByCmdType, actions("PutBucketTagging"), Type.InfoBucket, Type.PutBucketTagging,
        Type.DeleteBucketTagging);
    addActions(actionsByCmdType, actions("GetLifecycleConfiguration"), Type.InfoBucket,
        Type.GetLifecycleConfiguration);
    addActions(actionsByCmdType, actions("PutLifecycleConfiguration"), Type.InfoBucket,
        Type.SetLifecycleConfiguration, Type.DeleteLifecycleConfiguration);
    addActions(actionsByCmdType, actions("ListBucketMultipartUploads"), Type.InfoBucket, Type.ListMultipartUploads);
    addActions(actionsByCmdType, actions("ListMultipartUploadParts"), Type.ListMultiPartUploadParts);
    addActions(actionsByCmdType, actions("AbortMultipartUpload"), Type.AbortMultiPartUpload);
    addActions(actionsByCmdType, actions("PutObject"), Type.InfoBucket, Type.CreateKey, Type.AllocateBlock,
        Type.CommitKey, Type.CommitMultiPartUpload, Type.InitiateMultiPartUpload, Type.CompleteMultiPartUpload,
        Type.CreateDirectory);
    addActions(actionsByCmdType, actions("GetObject", "GetObjectAttributes"), Type.GetKeyInfo);
    addActions(actionsByCmdType, actions("GetObject"), Type.LookupKey);
    addActions(actionsByCmdType, actions("GetObjectTagging"), Type.GetObjectTagging);
    addActions(actionsByCmdType, actions("PutObjectTagging"), Type.GetS3VolumeContext, Type.PutObjectTagging);
    addActions(actionsByCmdType, actions("DeleteObjectTagging"), Type.DeleteObjectTagging);
    return actionsByCmdType;
  }

  private static void assertDenied(Type cmdType, String action, boolean isSts) {
    final OMException exception = assertThrows(
        OMException.class, () -> S3ActionValidator.validate(request(cmdType, action), isSts));
    assertEquals(PERMISSION_DENIED, exception.getResult());
  }

  // Ensures an OM command type belongs to at most one S3 action classification.
  private static void assertDisjoint(String firstClassification, Set<Type> firstTypes, String secondClassification,
      Set<Type> secondTypes) {
    final EnumSet<Type> overlappingTypes = EnumSet.noneOf(Type.class);
    overlappingTypes.addAll(firstTypes);
    overlappingTypes.retainAll(secondTypes);
    assertTrue(
        overlappingTypes.isEmpty(), firstClassification + " and " + secondClassification +
            " command types overlap: " + overlappingTypes);
  }

  private static Set<String> difference(Set<String> first, Set<String> second) {
    final Set<String> difference = new HashSet<>(first);
    difference.removeAll(second);
    return difference;
  }

  private static OMRequest request(Type cmdType, String action) {
    return request(cmdType, action, "");
  }

  private static OMRequest request(Type cmdType, String action, String accessId) {
    final S3Authentication.Builder authentication = S3Authentication.newBuilder();
    authentication.setAccessId(accessId);
    if (action != null) {
      authentication.setS3Action(action);
    }
    return OMRequest.newBuilder()
        .setClientId("test-client")
        .setCmdType(cmdType)
        .setS3Authentication(authentication)
        .build();
  }

  private static Set<String> actions(String... actions) {
    return new HashSet<>(Arrays.asList(actions));
  }

  private static void addActions(Map<Type, Set<String>> actionsByCmdType, Set<String> actions, Type... cmdTypes) {
    for (final Type cmdType : cmdTypes) {
      actionsByCmdType.computeIfAbsent(cmdType, ignored -> new HashSet<>()).addAll(actions);
    }
  }
}
