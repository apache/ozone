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

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.BUCKET_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.KEY_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.RETENTION_DATE_BEFORE_EVENT_HOLD;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType.DELETE;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType.WRITE;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType.KEY;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.StoreType.OZONE;

import java.io.IOException;
import java.util.Map;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.IOmMetadataReader;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmMetadataReader;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.OzoneManagerUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.execution.flowcontrol.ExecutionContext;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.EventHold;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.RetentionUtil;
import org.apache.hadoop.ozone.om.helpers.RetentionUtil.RetainUntilDateBeforeEventHoldException;
import org.apache.hadoop.ozone.om.lock.OzoneLockStrategy;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.key.OMKeySetRetentionResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetObjectRetentionRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetObjectRetentionResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.UserInfo;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLIdentityType;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.ozone.security.acl.OzoneObjInfo;
import org.apache.hadoop.ozone.security.acl.RequestContext;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.apache.ratis.util.function.UncheckedAutoCloseableSupplier;

/** Set or clear Object Lock retention on an existing object. */
public class OMKeySetRetentionRequest extends OMKeyRequest {
  private static final String BYPASS_GOVERNANCE_ACTION = "BypassGovernanceRetention";

  public OMKeySetRetentionRequest(OMRequest omRequest, BucketLayout bucketLayout) {
    super(omRequest, bucketLayout);
  }

  @Override
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    SetObjectRetentionRequest request = getOmRequest().getSetObjectRetentionRequest();
    KeyArgs args = request.getKeyArgs();
    Map<String, String> auditMap = buildKeyArgsAuditMap(args);
    auditMap.put("bypassGovernanceRetention", Boolean.toString(args.getBypassGovernanceRetention()));
    UserInfo userInfo = null;
    try {
      final OMRequest omRequest = super.preExecute(ozoneManager);
      userInfo = omRequest.getUserInfo();
      if (!ozoneManager.getVersionManager().isAllowed(OzoneManagerVersion.S3_OBJECT_LOCK)) {
        throw new OMException("Object Lock retention is not supported before finalization",
            NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION);
      }
      if (!omRequest.hasSetObjectRetentionRequest()) {
        throw new OMException("Missing object retention request", INVALID_REQUEST);
      }

      long now = Time.now();
      ObjectRetention retention = readRetention(request, now);
      String key = validateAndNormalizeKey(ozoneManager.getEnableFileSystemPaths(),
          args.getKeyName(), getBucketLayout());
      KeyArgs resolved = resolveBucketLink(ozoneManager, args.toBuilder().setKeyName(key).build(), auditMap);
      OMMetadataManager metadata = ozoneManager.getMetadataManager();
      OmBucketInfo bucket = OzoneManagerUtils.getBucketInfo(metadata, resolved.getVolumeName(),
          resolved.getBucketName());
      if (ozoneManager.getAclsEnabled()) {
        checkRetentionAccess(ozoneManager, bucket, resolved);
      }
      validateObjectLockBucket(bucket);

      SetObjectRetentionRequest.Builder prepared = request.toBuilder()
          .setKeyArgs(resolved)
          .setEvaluationTime(now)
          .setBucketObjectId(bucket.getObjectID())
          .clearApprovedComplianceKeyId()
          .clearApprovedComplianceUpdateId();
      if (ozoneManager.getConfig().isComplianceRetentionReductionEnabled()
          && ozoneManager.isAdmin(createUGIForApi())) {
        String dbKey = metadata.getOzoneKey(resolved.getVolumeName(), resolved.getBucketName(), key);
        OmKeyInfo existing = metadata.getKeyTable(getBucketLayout()).get(dbKey);
        if (existing != null && existing.getRetention() != null
            && existing.getRetention().getRetentionMode() == RetentionMode.COMPLIANCE
            && planUpdate(existing.getRetention(), retention, now).reducesRetention()) {
          prepared.setApprovedComplianceKeyId(existing.getObjectID())
              .setApprovedComplianceUpdateId(existing.getUpdateID());
        }
      }
      return omRequest.toBuilder().setSetObjectRetentionRequest(prepared).build();
    } catch (IOException e) {
      audit(ozoneManager, auditMap, e, userInfo != null ? userInfo : getPreExecuteFailureUserInfo());
      throw e;
    }
  }

  private UserInfo getPreExecuteFailureUserInfo() {
    try {
      return getAuthenticatedUserInfo(getOmRequest());
    } catch (IOException e) {
      // Preserve the original failure if authentication could not be completed.
      return null;
    }
  }

  @Override
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager, ExecutionContext context) {
    OMRequest omRequest = getOmRequest();
    SetObjectRetentionRequest request = omRequest.getSetObjectRetentionRequest();
    KeyArgs args = request.getKeyArgs();
    String volume = args.getVolumeName();
    String bucket = args.getBucketName();
    String key = args.getKeyName();
    OMMetadataManager metadata = ozoneManager.getMetadataManager();
    OzoneLockStrategy lockStrategy = getOzoneLockStrategy(ozoneManager);
    OMResponse.Builder response = OmResponseUtil.getOMResponseBuilder(omRequest);
    Map<String, String> auditMap = buildKeyArgsAuditMap(args);
    auditMap.put("bypassGovernanceRetention", Boolean.toString(args.getBypassGovernanceRetention()));

    OMClientResponse result;
    IOException exception = null;
    boolean locked = false;
    try {
      if (!request.hasEvaluationTime() || !request.hasBucketObjectId()) {
        throw new OMException("Object retention request was not prepared by the leader", INVALID_REQUEST);
      }
      mergeOmLockDetails(lockStrategy.acquireWriteLock(metadata, volume, bucket, key));
      locked = getOmLockDetails().isLockAcquired();
      if (!locked) {
        throw new OMException("Could not lock key for updating retention", INVALID_REQUEST);
      }
      OmBucketInfo bucketInfo = OzoneManagerUtils.getBucketInfo(metadata, volume, bucket);
      validateObjectLockBucket(bucketInfo);
      if (bucketInfo.getObjectID() != request.getBucketObjectId()) {
        throw new OMException("Bucket was replaced while updating object retention", BUCKET_NOT_FOUND);
      }
      String dbKey = metadata.getOzoneKey(volume, bucket, key);
      OmKeyInfo current = metadata.getKeyTable(getBucketLayout()).get(dbKey);
      if (current == null) {
        throw new OMException("Key not found: " + key, KEY_NOT_FOUND);
      }

      long now = request.getEvaluationTime();
      ObjectRetention requested = readRetention(request, now);
      ObjectRetention previous = current.getRetention();
      RetentionUpdate update = planUpdate(previous, requested, now);
      auditMap.put("previousRetention", describeRetention(previous));
      auditMap.put("requestedRetention", describeRetention(requested));
      checkReduction(request, current, update);
      if (update.earlierDateWithoutEventHold()) {
        throw new OMException("Shortening retention while an event hold is active requires EventHold",
            INVALID_REQUEST);
      }

      OmKeyInfo updated = current.toBuilder()
          .setRetention(update.retention())
          .setUpdateID(context.getIndex())
          .build();
      auditMap.put("newRetention", describeRetention(updated.getRetention()));
      metadata.getKeyTable(getBucketLayout()).addCacheEntry(new CacheKey<>(dbKey),
          CacheValue.get(context.getIndex(), updated));
      result = new OMKeySetRetentionResponse(
          response.setSetObjectRetentionResponse(SetObjectRetentionResponse.getDefaultInstance()).build(),
          updated, getBucketLayout());
    } catch (IOException e) {
      exception = e;
      result = new OMKeySetRetentionResponse(createErrorOMResponse(response, e), getBucketLayout());
    } finally {
      if (locked) {
        mergeOmLockDetails(lockStrategy.releaseWriteLock(metadata, volume, bucket, key));
      }
    }
    result.setOmLockDetails(getOmLockDetails());
    audit(ozoneManager, auditMap, exception, omRequest.getUserInfo());
    return result;
  }

  private static void validateObjectLockBucket(OmBucketInfo bucket) throws OMException {
    if (bucket.getBucketLayout() != BucketLayout.OBJECT_STORE || !bucket.isObjectLockEnabled()) {
      throw new OMException("Object retention requires an OBJECT_STORE bucket with Object Lock enabled",
          INVALID_REQUEST);
    }
  }

  private static ObjectRetention readRetention(SetObjectRetentionRequest request, long now) throws OMException {
    if (!request.hasRetention()) {
      return null;
    }
    try {
      ObjectRetention retention = ObjectRetention.fromProto(request.getRetention());
      RetentionUtil.validateObjectRetention(retention, now);
      return retention;
    } catch (RetainUntilDateBeforeEventHoldException e) {
      throw new OMException(e.getMessage(), e, RETENTION_DATE_BEFORE_EVENT_HOLD);
    } catch (IllegalArgumentException e) {
      throw new OMException(e.getMessage(), e, INVALID_REQUEST);
    }
  }

  private void checkRetentionAccess(OzoneManager ozoneManager, OmBucketInfo bucket, KeyArgs args)
      throws IOException {
    String volume = args.getVolumeName();
    String name = args.getBucketName();
    String key = args.getKeyName();
    UserGroupInformation user = createUGIForApi();
    String volumeOwner = ozoneManager.getVolumeOwner(volume, WRITE, KEY);
    if (ozoneManager.getAccessAuthorizer().isNative()) {
      if (ozoneManager.isBlacklisted(user) ||
          (!ozoneManager.isAdmin(user) && !ozoneManager.isOwner(user, bucket.getOwner())
              && !ozoneManager.isOwner(user, volumeOwner))) {
        throw new OMException("Updating object retention requires the bucket owner, volume owner, or Ozone admin",
            PERMISSION_DENIED);
      }
      return;
    }

    checkAcls(ozoneManager, KEY, OZONE, WRITE, volume, name, key, volumeOwner, bucket.getOwner());
    if (args.getBypassGovernanceRetention()) {
      OzoneObj obj = OzoneObjInfo.Builder.newBuilder().setResType(KEY).setStoreType(OZONE)
          .setVolumeName(volume).setBucketName(name).setKeyName(key).build();
      RequestContext.Builder context = RequestContext.newBuilder()
          .setClientUgi(user)
          .setIp(getRemoteAddress())
          .setHost(getHostName())
          .setAclType(ACLIdentityType.USER)
          .setOwnerName(ozoneManager.isOwner(user, volumeOwner) ? volumeOwner : bucket.getOwner());
      S3Authentication s3Auth = OzoneManager.getS3Auth();
      String action = s3Auth != null && !s3Auth.getS3Action().isEmpty() ? BYPASS_GOVERNANCE_ACTION : null;
      try (UncheckedAutoCloseableSupplier<IOmMetadataReader> reader = ozoneManager.getOmMetadataReader()) {
        OmMetadataReader metadataReader = (OmMetadataReader) reader.get();
        metadataReader.checkAcls(obj, context.setAclRights(WRITE), true, action);
        metadataReader.checkAcls(obj, context.setAclRights(DELETE), true, action);
      }
    }
  }

  private static RetentionUpdate planUpdate(ObjectRetention previous, ObjectRetention requested, long now)
      throws OMException {
    if (requested == null) {
      return new RetentionUpdate(null, previous != null, false);
    }
    EventHold oldHold = previous == null ? null : previous.getEventHold();
    boolean wasOn = oldHold != null && oldHold.getEnabled();
    long oldDate = previous == null ? 0 : previous.getRetentionDate();
    long oldHoldDate = wasOn ? RetentionUtil.calculateRetainUntilDate(oldHold.getDuration(), now) : 0;
    long oldEffectiveDate = Math.max(oldDate, oldHoldDate);
    long requestedDate = requested.getRetentionDate();
    boolean earlierDate = requestedDate != 0 && requestedDate < oldEffectiveDate;
    boolean downgrade = previous != null && previous.getRetentionMode() == RetentionMode.COMPLIANCE
        && requested.getRetentionMode() == RetentionMode.GOVERNANCE;

    EventHold hold = requested.getEventHold();
    boolean earlierWithoutHold = hold == null && wasOn && earlierDate;
    long date = requestedDate;
    if (hold == null) {
      hold = oldHold;
    } else if (hold.getEnabled()) {
      if (date == 0) {
        date = oldDate;
      }
      long holdDate = RetentionUtil.calculateRetainUntilDate(hold.getDuration(), now);
      if (wasOn && holdDate < oldHoldDate) {
        // Keep the current effective expiry even when the new hold has a shorter duration.
        date = Math.max(date, oldEffectiveDate);
      }
    } else if (wasOn) {
      if (date == 0) {
        date = oldEffectiveDate;
      }
    } else {
      hold = oldHold;
      if (oldDate > now) {
        // There is no hold to release, so keep the existing future expiry.
        date = oldDate;
        earlierDate = false;
      } else if (date <= now) {
        throw new OMException("EventHold=OFF requires a future RetainUntilDate when no hold is active",
            INVALID_REQUEST);
      }
    }
    return new RetentionUpdate(new ObjectRetention(requested.getRetentionMode(), date, hold),
        earlierDate || downgrade, earlierWithoutHold);
  }

  private static void checkReduction(SetObjectRetentionRequest request, OmKeyInfo current, RetentionUpdate update)
      throws OMException {
    if (!update.reducesRetention()) {
      return;
    }
    if (current.getRetention().getRetentionMode() == RetentionMode.GOVERNANCE) {
      if (!request.getKeyArgs().getBypassGovernanceRetention()) {
        throw new OMException("Shortening or removing Governance retention requires governance bypass",
            PERMISSION_DENIED);
      }
    } else if (!request.hasApprovedComplianceKeyId() || !request.hasApprovedComplianceUpdateId()
        || request.getApprovedComplianceKeyId() != current.getObjectID()
        || request.getApprovedComplianceUpdateId() != current.getUpdateID()) {
      throw new OMException("Shortening, removing, or downgrading Compliance retention requires Ozone admin approval",
          PERMISSION_DENIED);
    }
  }

  private void audit(OzoneManager ozoneManager, Map<String, String> fields, Exception exception, UserInfo userInfo) {
    markForAudit(ozoneManager.getAuditLogger(), buildAuditMessage(
        OMAction.PUT_OBJECT_RETENTION, fields, exception, userInfo));
  }

  private static String describeRetention(ObjectRetention retention) {
    if (retention == null) {
      return "none";
    }
    String details = retention.getRetentionMode() + ", retainUntil=" + retention.getRetentionDate();
    EventHold hold = retention.getEventHold();
    if (hold == null) {
      return details;
    }
    if (!hold.getEnabled()) {
      return details + ", eventHold=OFF";
    }
    return details + ", eventHold=ON " + hold.getDuration().getDuration() + " " + hold.getDuration().getTimeUnit();
  }

  private record RetentionUpdate(ObjectRetention retention, boolean reducesRetention,
                                 boolean earlierDateWithoutEventHold) {
  }
}
