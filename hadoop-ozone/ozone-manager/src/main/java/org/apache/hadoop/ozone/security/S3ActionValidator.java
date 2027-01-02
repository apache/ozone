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

import com.google.common.annotations.VisibleForTesting;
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
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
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
  private static final int MAX_REJECTION_LOG_FIELD_LENGTH = 256;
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
    final S3Authentication authentication = omRequest.getS3Authentication();
    final String accessId = authentication.getAccessId();
    final String s3Action = authentication.getS3Action();

    if (s3Action.isEmpty()) {
      if (isSts && !STS_ACTION_OPTIONAL_CMD_TYPES.contains(cmdType)) {
        logRejection(cmdType, "missing action", accessId, s3Action);
        throw new OMException("STS request requires an S3 action for OM request type " + cmdType, PERMISSION_DENIED);
      }
      return;
    }

    if (!S3_ACTIONS_BY_CMD_TYPE.getOrDefault(cmdType, Collections.emptySet()).contains(s3Action)) {
      logRejection(cmdType, "action does not match request type", accessId, s3Action);
      throw new OMException("S3 action is not permitted for OM request type " + cmdType, PERMISSION_DENIED);
    }
  }

  // Rate-limit logging
  private static void logRejection(Type cmdType, String reason, String accessId, String s3Action) {
    final long currentTimeMillis = CLOCK.millis();
    final long lastLogTimeMillis = LAST_ACTION_REJECTION_LOG_TIME_MILLIS.get();
    if (currentTimeMillis - lastLogTimeMillis >= ACTION_REJECTION_LOG_INTERVAL_MILLIS
        && LAST_ACTION_REJECTION_LOG_TIME_MILLIS.compareAndSet(lastLogTimeMillis, currentTimeMillis)) {
      // accessId and s3Action come from the client so they must be sanitized
      LOG.info(
          "Rejecting OM request with invalid S3 action: cmdType={}, accessId={}, s3Action={}, reason={}", cmdType,
          sanitizeLogValue(accessId), sanitizeLogValue(s3Action), reason);
    }
  }

  // Replace control characters to prevent log forging, and bound untrusted fields.
  @VisibleForTesting
  static String sanitizeLogValue(String value) {
    if (value == null || value.isEmpty()) {
      return "<missing>";
    }

    final StringBuilder sanitized = new StringBuilder(Math.min(value.length(), MAX_REJECTION_LOG_FIELD_LENGTH));
    int offset = 0;
    while (offset < value.length()) {
      final int codePoint = value.codePointAt(offset);
      final int codePointLength = Character.charCount(codePoint);
      final boolean isControl = Character.isISOControl(codePoint) || codePoint == '\u2028' || codePoint == '\u2029';
      final int sanitizedLength = isControl ? 1 : codePointLength;
      if (sanitized.length() + sanitizedLength > MAX_REJECTION_LOG_FIELD_LENGTH) {
        break;
      }

      if (isControl) {
        sanitized.append('?');
      } else {
        sanitized.appendCodePoint(codePoint);
      }
      offset += codePointLength;
    }
    if (offset < value.length()) {
      sanitized.append("...");
    }
    return sanitized.toString();
  }

  @VisibleForTesting
  static void resetRejectionLogRateLimiter() {
    LAST_ACTION_REJECTION_LOG_TIME_MILLIS.set(0);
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
