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

package org.apache.hadoop.ozone.om.request.s3.objectlock;

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.BUCKET_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.KEY_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.BUCKET_LOCK;

import java.io.IOException;
import java.util.Map;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OMMetrics;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.OzoneManagerUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.execution.flowcontrol.ExecutionContext;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.request.OMClientRequestUtils;
import org.apache.hadoop.ozone.om.request.key.OMKeyRequest;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.s3.objectlock.S3PutObjectLegalHoldResponse;
import org.apache.hadoop.ozone.om.upgrade.DisallowedUntilOmVersion;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.PutObjectLegalHoldRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.PutObjectLegalHoldResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.UserInfo;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles put object legal hold request.
 */
public class S3PutObjectLegalHoldRequest extends OMKeyRequest {

  private static final Logger LOG = LoggerFactory.getLogger(S3PutObjectLegalHoldRequest.class);

  public S3PutObjectLegalHoldRequest(OMRequest omRequest, BucketLayout bucketLayout) {
    super(omRequest, bucketLayout);
  }

  @Override
  @DisallowedUntilOmVersion(OzoneManagerVersion.S3_OBJECT_LOCK)
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    // Audited with the requested key args until the bucket link is resolved.
    KeyArgs auditArgs = getOmRequest().getPutObjectLegalHoldRequest().getKeyArgs();
    boolean userInfoSet = false;
    try {
      PutObjectLegalHoldRequest putObjectLegalHoldRequest =
          super.preExecute(ozoneManager).getPutObjectLegalHoldRequest();
      userInfoSet = true;

      KeyArgs keyArgs = putObjectLegalHoldRequest.getKeyArgs();

      String keyPath = validateAndNormalizeKey(ozoneManager.getEnableFileSystemPaths(), keyArgs.getKeyName(),
          getBucketLayout());

      KeyArgs resolvedArgs = resolveBucketLink(ozoneManager, keyArgs.toBuilder().setKeyName(keyPath).build());
      auditArgs = resolvedArgs;
      if (ozoneManager.getAclsEnabled()) {
        checkAclPermission(ozoneManager, resolvedArgs);
      }

      // validateAndUpdateCache rejects the request if the bucket is replaced after it was authorized here.
      OmBucketInfo bucketInfo = OzoneManagerUtils.getBucketInfo(ozoneManager.getMetadataManager(),
          resolvedArgs.getVolumeName(), resolvedArgs.getBucketName());
      return getOmRequest().toBuilder()
          .setUserInfo(getUserInfo())
          .setPutObjectLegalHoldRequest(putObjectLegalHoldRequest.toBuilder()
              .setKeyArgs(resolvedArgs)
              .setBucketObjectId(bucketInfo.getObjectID()))
          .build();
    } catch (IOException ex) {
      UserInfo userInfo = userInfoSet ? getOmRequest().getUserInfo() : getPreExecuteFailureUserInfo();
      markForAudit(ozoneManager.getAuditLogger(), buildAuditMessage(OMAction.PUT_OBJECT_LEGAL_HOLD,
          buildKeyArgsAuditMap(auditArgs), ex, userInfo));
      throw ex;
    }
  }

  private UserInfo getPreExecuteFailureUserInfo() {
    try {
      return getAuthenticatedUserInfo(getOmRequest());
    } catch (IOException e) {
      // Preserve the original failure if authentication failed before the request was prepared.
      return null;
    }
  }

  /**
   * With native ACLs a legal hold can only be changed by the bucket owner, the volume owner or an Ozone
   * administrator, because any ACL type can be granted to other users. A blacklisted user is denied first, as in
   * {@code OzoneNativeAuthorizer}. Other authorizers check WRITE on the key.
   */
  private void checkAclPermission(OzoneManager ozoneManager, KeyArgs keyArgs) throws IOException {
    String volumeName = keyArgs.getVolumeName();
    String bucketName = keyArgs.getBucketName();
    if (ozoneManager.getAccessAuthorizer().isNative()) {
      UserGroupInformation ugi = createUGIForApi();
      String bucketOwner = ozoneManager.getBucketOwner(volumeName, bucketName, ACLType.WRITE,
          OzoneObj.ResourceType.KEY);
      String volumeOwner = ozoneManager.getVolumeOwner(volumeName, ACLType.WRITE, OzoneObj.ResourceType.KEY);
      if (ozoneManager.isBlacklisted(ugi) || (!ozoneManager.isAdmin(ugi)
          && !ozoneManager.isOwner(ugi, bucketOwner) && !ozoneManager.isOwner(ugi, volumeOwner))) {
        throw new OMException("Legal hold can only be set by cluster Admin, bucket Owner or volume Owner",
            PERMISSION_DENIED);
      }
    } else {
      checkAcls(ozoneManager, OzoneObj.ResourceType.KEY, OzoneObj.StoreType.OZONE, ACLType.WRITE, volumeName,
          bucketName, keyArgs.getKeyName());
    }
  }

  @Override
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager, ExecutionContext context) {
    final long trxnLogIndex = context.getIndex();

    PutObjectLegalHoldRequest putObjectLegalHoldRequest = getOmRequest().getPutObjectLegalHoldRequest();

    KeyArgs keyArgs = putObjectLegalHoldRequest.getKeyArgs();
    String volumeName = keyArgs.getVolumeName();
    String bucketName = keyArgs.getBucketName();
    String keyName = keyArgs.getKeyName();
    boolean legalHold = putObjectLegalHoldRequest.getLegalHold();

    OMMetrics omMetrics = ozoneManager.getMetrics();
    omMetrics.incNumPutObjectLegalHold();

    Map<String, String> auditMap = buildKeyArgsAuditMap(keyArgs);
    auditMap.put(OzoneConsts.LEGAL_HOLD, String.valueOf(legalHold));

    OMResponse.Builder omResponse = OmResponseUtil.getOMResponseBuilder(getOmRequest());

    OMMetadataManager omMetadataManager = ozoneManager.getMetadataManager();
    boolean acquiredLock = false;
    OMClientResponse omClientResponse = null;
    IOException exception = null;
    Result result = null;
    try {
      if (!putObjectLegalHoldRequest.hasBucketObjectId()) {
        throw new OMException("Legal hold request was not prepared by the leader", INVALID_REQUEST);
      }
      mergeOmLockDetails(omMetadataManager.getLock().acquireWriteLock(BUCKET_LOCK, volumeName, bucketName));
      acquiredLock = getOmLockDetails().isLockAcquired();

      validateBucketAndVolume(omMetadataManager, volumeName, bucketName);

      OmBucketInfo bucketInfo = getBucketInfo(omMetadataManager, volumeName, bucketName);
      // Checked before the key: AWS S3 returns InvalidRequest for a missing key in such a bucket too.
      if (!bucketInfo.isObjectLockEnabled()) {
        throw new OMException("Bucket is missing Object Lock Configuration", INVALID_REQUEST);
      }
      if (bucketInfo.getObjectID() != putObjectLegalHoldRequest.getBucketObjectId()) {
        throw new OMException("Bucket was replaced while setting the legal hold", BUCKET_NOT_FOUND);
      }

      String dbOzoneKey = omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);

      OmKeyInfo omKeyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(dbOzoneKey);
      if (omKeyInfo == null) {
        throw new OMException("Key not found", KEY_NOT_FOUND);
      }

      // Only the legal hold changes. The retention never blocks it, and the modification time is kept
      // because S3 last modified time only changes when there are changes in the object content.
      omKeyInfo = omKeyInfo.toBuilder()
          .setLegalHold(legalHold)
          .setUpdateID(trxnLogIndex)
          .build();

      // Update table cache
      omMetadataManager.getKeyTable(getBucketLayout()).addCacheEntry(new CacheKey<>(dbOzoneKey),
          CacheValue.get(trxnLogIndex, omKeyInfo));

      omClientResponse = new S3PutObjectLegalHoldResponse(
          omResponse.setPutObjectLegalHoldResponse(PutObjectLegalHoldResponse.newBuilder()).build(), omKeyInfo);

      result = Result.SUCCESS;
    } catch (IOException ex) {
      result = Result.FAILURE;
      exception = ex;
      omClientResponse = new S3PutObjectLegalHoldResponse(createErrorOMResponse(omResponse, exception),
          getBucketLayout());
    } finally {
      if (acquiredLock) {
        mergeOmLockDetails(omMetadataManager.getLock().releaseWriteLock(BUCKET_LOCK, volumeName, bucketName));
      }
      if (omClientResponse != null) {
        omClientResponse.setOmLockDetails(getOmLockDetails());
      }
    }

    markForAudit(ozoneManager.getAuditLogger(), buildAuditMessage(OMAction.PUT_OBJECT_LEGAL_HOLD, auditMap, exception,
        getOmRequest().getUserInfo()));

    switch (result) {
    case SUCCESS:
      LOG.debug("Put object legal hold success. Volume:{}, Bucket:{}, Key:{}.", volumeName, bucketName, keyName);
      break;
    case FAILURE:
      omMetrics.incNumPutObjectLegalHoldFails();
      if (OMClientRequestUtils.shouldLogClientRequestFailure(exception)) {
        LOG.error("Put object legal hold failed. Volume:{}, Bucket:{}, Key:{}.", volumeName, bucketName, keyName,
            exception);
      }
      break;
    default:
      LOG.error("Unrecognized Result for S3PutObjectLegalHoldRequest: {}", putObjectLegalHoldRequest);
    }

    return omClientResponse;
  }
}
