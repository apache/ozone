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

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.BUCKET_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.BUCKET_LOCK;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType.WRITE;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType.BUCKET;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.StoreType.OZONE;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OMMetrics;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.OzoneManagerUtils;
import org.apache.hadoop.ozone.om.ResolvedBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.execution.flowcontrol.ExecutionContext;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.BucketRetention;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.om.helpers.RetentionUtil;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.bucket.OMBucketSetPropertyResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketObjectLockConfigRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketObjectLockConfigResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.UserInfo;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;

/**
 * Enables Object Lock and replaces the default retention on an OBS bucket.
 */
public class OMBucketSetObjectLockConfigRequest extends OMClientRequest {

  public OMBucketSetObjectLockConfigRequest(OMRequest omRequest) {
    super(omRequest);
  }

  @Override
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    boolean userInfoCaptured = false;
    try {
      if (!ozoneManager.getVersionManager().isAllowed(OzoneManagerVersion.S3_OBJECT_LOCK)) {
        throw new OMException("S3 Object Lock configuration is not supported before finalization",
            NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION);
      }

      final OMRequest omRequest = super.preExecute(ozoneManager);
      userInfoCaptured = true;
      return prepareObjectLockRequest(ozoneManager, omRequest);
    } catch (IOException e) {
      OMRequest omRequest = getOmRequest();
      Map<String, String> auditMap = new LinkedHashMap<>();
      if (omRequest.hasSetBucketObjectLockConfigRequest()) {
        SetBucketObjectLockConfigRequest request = omRequest.getSetBucketObjectLockConfigRequest();
        auditMap.put(OzoneConsts.VOLUME, request.getVolumeName());
        auditMap.put(OzoneConsts.BUCKET, request.getBucketName());
      }
      UserInfo userInfo = userInfoCaptured ? omRequest.getUserInfo() : getPreExecuteFailureUserInfo();
      markForAudit(ozoneManager.getAuditLogger(),
          buildAuditMessage(OMAction.SET_BUCKET_OBJECT_LOCK_CONFIG, auditMap, e, userInfo));
      throw e;
    }
  }

  private UserInfo getPreExecuteFailureUserInfo() {
    try {
      return getAuthenticatedUserInfo(getOmRequest());
    } catch (IOException e) {
      // Preserve the original rejection if authentication failed before the request was prepared.
      return null;
    }
  }

  private OMRequest prepareObjectLockRequest(OzoneManager ozoneManager, OMRequest omRequest) throws IOException {
    if (!omRequest.hasSetBucketObjectLockConfigRequest()) {
      throw new OMException("Missing bucket Object Lock configuration request", INVALID_REQUEST);
    }
    SetBucketObjectLockConfigRequest request = omRequest.getSetBucketObjectLockConfigRequest();
    OmUtils.validateVolumeName(request.getVolumeName(), ozoneManager.isStrictS3());
    OmUtils.validateBucketName(request.getBucketName(), ozoneManager.isStrictS3());

    long modificationTime = Time.now();
    if (request.hasDefaultRetention()) {
      try {
        BucketRetention retention = BucketRetention.fromProto(request.getDefaultRetention());
        RetentionUtil.validateBucketRetention(retention, modificationTime);
      } catch (IllegalArgumentException e) {
        throw new OMException(e.getMessage(), e, INVALID_REQUEST);
      }
    }

    ResolvedBucket resolved = ozoneManager.resolveBucketLink(Pair.of(request.getVolumeName(), request.getBucketName()),
        this);
    OMMetadataManager metadata = ozoneManager.getMetadataManager();
    OmBucketInfo bucket = OzoneManagerUtils.getBucketInfo(metadata, resolved.realVolume(), resolved.realBucket());
    if (ozoneManager.getAclsEnabled()) {
      checkBucketAccess(ozoneManager, bucket);
    }
    validateBucketLayout(bucket);

    return omRequest.toBuilder()
        .setSetBucketObjectLockConfigRequest(request.toBuilder()
            .setVolumeName(bucket.getVolumeName())
            .setBucketName(bucket.getBucketName())
            .setBucketObjectId(bucket.getObjectID())
            .setModificationTime(modificationTime))
        .build();
  }

  @Override
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager, ExecutionContext context) {
    OMRequest omRequest = getOmRequest();
    SetBucketObjectLockConfigRequest request = omRequest.getSetBucketObjectLockConfigRequest();
    String volume = request.getVolumeName();
    String name = request.getBucketName();
    long index = context.getIndex();
    OMMetadataManager metadata = ozoneManager.getMetadataManager();
    OMMetrics omMetrics = ozoneManager.getMetrics();
    omMetrics.incNumBucketUpdates();
    OMResponse.Builder response = OmResponseUtil.getOMResponseBuilder(omRequest);
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.VOLUME, volume);
    auditMap.put(OzoneConsts.BUCKET, name);
    OMClientResponse result;
    IOException failure = null;
    boolean locked = false;
    try {
      mergeOmLockDetails(metadata.getLock().acquireWriteLock(BUCKET_LOCK, volume, name));
      locked = getOmLockDetails().isLockAcquired();

      OmBucketInfo bucket = OzoneManagerUtils.getBucketInfo(metadata, volume, name);
      if (!request.hasBucketObjectId() || bucket.getObjectID() != request.getBucketObjectId()) {
        throw new OMException("Bucket was replaced after Object Lock configuration was validated", BUCKET_NOT_FOUND);
      }
      validateBucketLayout(bucket);

      OmBucketInfo updated = bucket.toBuilder()
          .setObjectLockEnabled(true)
          .setDefaultRetention(request.hasDefaultRetention()
              ? BucketRetention.fromProto(request.getDefaultRetention()) : null)
          .setModificationTime(request.getModificationTime())
          .setUpdateID(index)
          .build();
      metadata.getBucketTable().addCacheEntry(new CacheKey<>(metadata.getBucketKey(volume, name)),
          CacheValue.get(index, updated));
      response.setSetBucketObjectLockConfigResponse(SetBucketObjectLockConfigResponse.getDefaultInstance());
      result = new OMBucketSetPropertyResponse(response.build(), updated);
      addRetentionAuditFields(auditMap, updated.getDefaultRetention(), bucket.getDefaultRetention() != null);
    } catch (IOException e) {
      omMetrics.incNumBucketUpdateFails();
      failure = e;
      result = new OMBucketSetPropertyResponse(createErrorOMResponse(response, e));
    } finally {
      if (locked) {
        mergeOmLockDetails(metadata.getLock().releaseWriteLock(BUCKET_LOCK, volume, name));
      }
    }
    result.setOmLockDetails(getOmLockDetails());
    markForAudit(ozoneManager.getAuditLogger(), buildAuditMessage(OMAction.SET_BUCKET_OBJECT_LOCK_CONFIG,
        auditMap, failure, omRequest.getUserInfo()));
    return result;
  }

  private static void addRetentionAuditFields(Map<String, String> auditMap, BucketRetention retention,
      boolean hadDefaultRetention) {
    if (retention == null) {
      auditMap.put(OzoneConsts.DEFAULT_RETENTION, hadDefaultRetention ? "cleared" : "none");
      return;
    }

    auditMap.put("retentionMode", retention.getRetentionMode().name());
    RetentionDuration duration = retention.getDuration();
    if (duration != null) {
      auditMap.put("retentionDuration", duration.getDuration() + " " + duration.getTimeUnit());
    }
    RetentionDuration eventHold = retention.getDefaultEventHold();
    if (eventHold != null) {
      auditMap.put("defaultEventHold", eventHold.getDuration() + " " + eventHold.getTimeUnit());
    }
  }

  private static void validateBucketLayout(OmBucketInfo bucket) throws OMException {
    if (bucket.getBucketLayout() != BucketLayout.OBJECT_STORE) {
      throw new OMException("Object Lock is only supported on OBJECT_STORE buckets", INVALID_REQUEST);
    }
  }

  private void checkBucketAccess(OzoneManager ozoneManager, OmBucketInfo bucket) throws IOException {
    String volume = bucket.getVolumeName();
    String name = bucket.getBucketName();
    if (ozoneManager.getAccessAuthorizer().isNative()) {
      UserGroupInformation user = createUGIForApi();
      if (ozoneManager.isBlacklisted(user)) {
        throw new OMException("User is on the Ozone Manager blacklist", PERMISSION_DENIED);
      }
      if (!ozoneManager.isAdmin(user) && !ozoneManager.isOwner(user, bucket.getOwner()) &&
          !ozoneManager.isOwner(user, ozoneManager.getVolumeOwner(volume, WRITE, BUCKET))) {
        throw new OMException("Object Lock configuration can only be set by the bucket owner, volume owner, or admin",
            PERMISSION_DENIED);
      }
    } else {
      checkAcls(ozoneManager, BUCKET, OZONE, WRITE, volume, name, null);
    }
  }
}
