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

import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.junit.jupiter.api.Test;

class TestS3ActionValidator {

  @Test
  void allowsS3GatewayActionPerCmdType() {
    final Map<Type, Set<String>> actionsByCmdType = new EnumMap<>(Type.class);
    final Set<String> allActions = actions(
        "ListBucket", "ListBucketVersions", "CreateBucket", "DeleteBucket", "GetBucketAcl", "PutBucketAcl",
        "GetBucketTagging", "PutBucketTagging", "GetLifecycleConfiguration", "PutLifecycleConfiguration",
        "ListBucketMultipartUploads", "DeleteObject", "ListAllMyBuckets", "PutObject", "ListMultipartUploadParts",
        "GetObject", "GetObjectAttributes", "AbortMultipartUpload", "GetObjectTagging", "PutObjectTagging",
        "DeleteObjectTagging");
    addActions(actionsByCmdType, allActions, Type.GetS3VolumeContext, Type.InfoBucket, Type.ServiceList);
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

    for (final Map.Entry<Type, Set<String>> entry : actionsByCmdType.entrySet()) {
      for (final String action : entry.getValue()) {
        assertDoesNotThrow(() -> S3ActionValidator.validate(request(entry.getKey(), action), true),
            entry.getKey() + " with " + action);
      }
    }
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

  private static void assertDenied(Type cmdType, String action, boolean isSts) {
    final OMException exception = assertThrows(OMException.class,
        () -> S3ActionValidator.validate(request(cmdType, action), isSts));
    assertEquals(PERMISSION_DENIED, exception.getResult());
  }

  private static OMRequest request(Type cmdType, String action) {
    final S3Authentication.Builder authentication = S3Authentication.newBuilder();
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
