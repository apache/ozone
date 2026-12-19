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

import java.time.Clock;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Validates that an S3 action is compatible with the OM request type.
 */
final class S3ActionValidator {

  private static final Clock CLOCK = Clock.system(ZoneOffset.UTC);
  private static final Logger LOG = LoggerFactory.getLogger(S3ActionValidator.class);
  private static final long ACTION_REJECTION_LOG_INTERVAL_MILLIS = 60_000;
  private static final AtomicLong LAST_ACTION_REJECTION_LOG_TIME_MILLIS = new AtomicLong();

  // STS: require s3Action on OM requests except GetCallerIdentity and ServiceList, which are not S3 IAM operations.
  private static final Set<Type> STS_ACTION_OPTIONAL_CMD_TYPES = Collections.unmodifiableSet(
      EnumSet.of(Type.GetCallerIdentity, Type.ServiceList));

  private static final Map<Type, Set<String>> S3_ACTIONS_BY_CMD_TYPE = createS3ActionsByCmdType();

  private S3ActionValidator() {
  }

  /**
   * Validates {@code omRequest}'s S3 action against its OM cmd type after S3 authentication.
   * STS requests require a non-empty action except GetCallerIdentity and ServiceList.
   *
   * @param isSts {@code true} for STS session-token authentication
   * @throws OMException on missing (STS) or mismatched action
   */
  static void validate(OMRequest omRequest, boolean isSts) throws OMException {
    final Type cmdType = omRequest.getCmdType();
    final String s3Action = omRequest.getS3Authentication().getS3Action();

    if (s3Action.isEmpty()) {
      if (isSts && !STS_ACTION_OPTIONAL_CMD_TYPES.contains(cmdType)) {
        logRejection(cmdType, "missing action");
        throw new OMException("STS request requires an S3 action for OM request type " + cmdType, PERMISSION_DENIED);
      }
      return;
    }

    if (!S3_ACTIONS_BY_CMD_TYPE.getOrDefault(cmdType, Collections.emptySet()).contains(s3Action)) {
      logRejection(cmdType, "action does not match request type");
      throw new OMException("S3 action is not permitted for OM request type " + cmdType, PERMISSION_DENIED);
    }
  }

  // Rate-limit logging
  private static void logRejection(Type cmdType, String reason) {
    final long currentTimeMillis = CLOCK.millis();
    final long lastLogTimeMillis = LAST_ACTION_REJECTION_LOG_TIME_MILLIS.get();
    if (currentTimeMillis - lastLogTimeMillis >= ACTION_REJECTION_LOG_INTERVAL_MILLIS
        && LAST_ACTION_REJECTION_LOG_TIME_MILLIS.compareAndSet(lastLogTimeMillis, currentTimeMillis)) {
      LOG.info("Rejecting OM request with invalid S3 action: cmdType={}, reason={}", cmdType, reason);
    }
  }

  private static Map<Type, Set<String>> createS3ActionsByCmdType() {
    final Map<Type, Set<String>> actionsByCmdType = new EnumMap<>(Type.class);
    addActions(actionsByCmdType, actions("ListAllMyBuckets"), Type.ListBuckets);
    addActions(actionsByCmdType, actions("ListBucket", "ListBucketVersions"), Type.ListKeys, Type.ListKeysLight,
        Type.ListStatus, Type.ListStatusLight, Type.GetFileStatus);
    addActions(actionsByCmdType, actions("CreateBucket"), Type.CreateBucket);
    addActions(actionsByCmdType, actions("DeleteBucket"), Type.DeleteBucket);
    addActions(actionsByCmdType, actions("DeleteObject"), Type.DeleteKey, Type.DeleteKeys);
    // PutBucketAcl does a GetAcl read after it writes
    addActions(actionsByCmdType, actions("GetBucketAcl", "PutBucketAcl"), Type.GetAcl);
    addActions(actionsByCmdType, actions("PutBucketAcl"), Type.SetAcl, Type.AddAcl, Type.RemoveAcl);
    addActions(actionsByCmdType, actions("GetBucketTagging"), Type.GetBucketTagging);
    addActions(actionsByCmdType, actions("PutBucketTagging"), Type.PutBucketTagging, Type.DeleteBucketTagging);
    addActions(actionsByCmdType, actions("GetLifecycleConfiguration"), Type.GetLifecycleConfiguration);
    addActions(actionsByCmdType, actions("PutLifecycleConfiguration"), Type.SetLifecycleConfiguration,
        Type.DeleteLifecycleConfiguration);
    addActions(actionsByCmdType, actions("ListBucketMultipartUploads"), Type.ListMultipartUploads);
    addActions(actionsByCmdType, actions("ListMultipartUploadParts"), Type.ListMultiPartUploadParts);
    addActions(actionsByCmdType, actions("AbortMultipartUpload"), Type.AbortMultiPartUpload);
    addActions(actionsByCmdType, actions("PutObject"), Type.CreateKey, Type.AllocateBlock, Type.CommitKey,
        Type.CommitMultiPartUpload, Type.InitiateMultiPartUpload, Type.CompleteMultiPartUpload, Type.CreateDirectory);
    addActions(actionsByCmdType, actions("GetObject", "GetObjectAttributes"), Type.GetKeyInfo);
    addActions(actionsByCmdType, actions("GetObject"), Type.LookupKey);
    addActions(actionsByCmdType, actions("GetObjectTagging"), Type.GetObjectTagging);
    addActions(actionsByCmdType, actions("PutObjectTagging"), Type.PutObjectTagging);
    addActions(actionsByCmdType, actions("DeleteObjectTagging"), Type.DeleteObjectTagging);

    // S3 client lookups and ServiceList version refreshes carry the active request action.
    final Set<String> allS3Actions = new HashSet<>();
    actionsByCmdType.values().forEach(allS3Actions::addAll);
    addActions(actionsByCmdType, Collections.unmodifiableSet(allS3Actions), Type.GetS3VolumeContext, Type.InfoBucket,
        Type.ServiceList);
    return Collections.unmodifiableMap(actionsByCmdType);
  }

  private static Set<String> actions(String... actions) {
    return Collections.unmodifiableSet(new HashSet<>(Arrays.asList(actions)));
  }

  private static void addActions(Map<Type, Set<String>> actionsByCmdType, Set<String> actions, Type... cmdTypes) {
    for (final Type cmdType : cmdTypes) {
      actionsByCmdType.put(cmdType, actions);
    }
  }
}
