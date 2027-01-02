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

import static org.apache.hadoop.ozone.OzoneConsts.BUCKET;
import static org.apache.hadoop.ozone.OzoneConsts.DATA_SIZE;
import static org.apache.hadoop.ozone.OzoneConsts.DELETED_HSYNC_KEY;
import static org.apache.hadoop.ozone.OzoneConsts.DELETED_KEYS_LIST;
import static org.apache.hadoop.ozone.OzoneConsts.DELETED_KEY_SOURCE_TYPE;
import static org.apache.hadoop.ozone.OzoneConsts.KEY;
import static org.apache.hadoop.ozone.OzoneConsts.REPLICATION_CONFIG;
import static org.apache.hadoop.ozone.OzoneConsts.UNDELETED_KEYS_LIST;
import static org.apache.hadoop.ozone.OzoneConsts.VOLUME;
import static org.apache.hadoop.ozone.audit.OMAction.DELETE_KEYS;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.KEY_NOT_FOUND;
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.BUCKET_LOCK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.PARTIAL_DELETE;

import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.InvalidPathException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OMMetrics;
import org.apache.hadoop.ozone.om.OMPerformanceMetrics;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.ResolvedBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.execution.flowcontrol.ExecutionContext;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleScanState;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.helpers.VolumeBucket;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.file.OMFileRequest;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.request.validation.RequestFeatureValidator;
import org.apache.hadoop.ozone.om.request.validation.ValidationCondition;
import org.apache.hadoop.ozone.om.request.validation.ValidationContext;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.key.OMKeysDeleteResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyError;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyEntry;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RequestSource;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.request.validation.RequestProcessingPhase;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles DeleteKey request.
 */
public class OMKeysDeleteRequest extends OMKeyRequest {

  private static final Logger LOG =
      LoggerFactory.getLogger(OMKeysDeleteRequest.class);

  private static final Set<ResultCodes> CONDITIONAL_DELETE_ERRORS = EnumSet.of(
      ResultCodes.ETAG_MISMATCH, ResultCodes.ETAG_NOT_AVAILABLE, ResultCodes.DIRECTORY_NOT_EMPTY);

  public OMKeysDeleteRequest(OMRequest omRequest, BucketLayout bucketLayout) {
    super(omRequest, bucketLayout);
  }

  @Override
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    final OMRequest omRequest = super.preExecute(ozoneManager);
    DeleteKeysRequest deleteKeysRequest = omRequest.getDeleteKeysRequest();
    Objects.requireNonNull(deleteKeysRequest, "deleteKeysRequest == null");

    if (deleteKeysRequest.getSourceType() == RequestSource.LIFECYCLE && deleteKeysRequest.hasScanState()) {
      if (ozoneManager.isAdminAuthorizationEnabled()) {
        UserGroupInformation ugi = createUGIForApi();
        if (!ozoneManager.isAdmin(ugi)) {
          throw new OMException("Access denied for user " + ugi + ". "
              + "Superuser privilege is required to save Lifecycle Service task state.",
              OMException.ResultCodes.ACCESS_DENIED);
        }
      }
    }

    final DeleteKeysRequest checkedRequest;
    try {
      checkedRequest = resolveBucketAndCheckAcls(ozoneManager, deleteKeysRequest);
    } catch (IOException ex) {
      final DeleteKeyArgs deleteKeyArgs = deleteKeysRequest.getDeleteKeys();
      final Map<String, String> auditMap = new LinkedHashMap<>();
      auditMap.put(VOLUME, deleteKeyArgs.getVolumeName());
      auditMap.put(BUCKET, deleteKeyArgs.getBucketName());
      List<String> keys = deleteKeyArgs.getEntriesCount() == 0 ? deleteKeyArgs.getKeysList() :
          deleteKeyArgs.getEntriesList().stream().map(KeyEntry::getKey).collect(Collectors.toList());
      addDeletedKeys(auditMap, Collections.emptyList(), keys, deleteKeysRequest.getSourceType());
      markForAudit(ozoneManager.getAuditLogger(),
          buildAuditMessage(DELETE_KEYS, auditMap, ex, omRequest.getUserInfo()));
      throw ex;
    }
    return omRequest.toBuilder()
        .setDeleteKeysRequest(checkedRequest)
        .build();
  }

  /**
   * Resolve bucket links and check delete permissions on the leader. Filter denied legacy keys with their update IDs.
   * Keep entries in place so both the original error indices and the batch's ETag conditions survive ACL failures.
   */
  private DeleteKeysRequest resolveBucketAndCheckAcls(OzoneManager ozoneManager, DeleteKeysRequest request)
      throws IOException {
    final DeleteKeyArgs args = request.getDeleteKeys();
    final OMPerformanceMetrics perfMetrics = ozoneManager.getPerfMetrics();
    validateDeleteKeyArgs(args);

    final long startNanosResolveBucket = Time.monotonicNowNanos();
    final ResolvedBucket bucket = ozoneManager.resolveBucketLink(
        new VolumeBucket(args.getVolumeName(), args.getBucketName()), this);
    perfMetrics.setDeleteKeysResolveBucketLatencyNs(Time.monotonicNowNanos() - startNanosResolveBucket);

    final String volumeName = bucket.realVolume();
    final String bucketName = bucket.realBucket();
    final DeleteKeyArgs.Builder checkedArgs = args.toBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName);
    final DeleteKeysRequest.Builder checkedRequest = request.toBuilder().clearAclCheckErrors();

    if (ozoneManager.getAclsEnabled()) {
      final String volumeOwner = getVolumeOwner(ozoneManager.getMetadataManager(), volumeName);
      final boolean useEntries = args.getEntriesCount() > 0;
      final int count = useEntries ? args.getEntriesCount() : args.getKeysCount();
      final Set<String> allowedEntries = new HashSet<>();
      checkedArgs.clearKeys().clearUpdateIDs();
      for (int i = 0; i < count; i++) {
        final String keyName = useEntries ? args.getEntries(i).getKey() : args.getKeys(i);
        if (useEntries && allowedEntries.contains(keyName)) {
          continue;
        }
        try {
          final long startNanosAclCheck = Time.monotonicNowNanos();
          checkKeyAcls(ozoneManager, volumeName, bucketName, keyName,
              IAccessAuthorizer.ACLType.DELETE, OzoneObj.ResourceType.KEY, volumeOwner);
          perfMetrics.setDeleteKeysAclCheckLatencyNs(Time.monotonicNowNanos() - startNanosAclCheck);
        } catch (IOException | InvalidPathException ex) {
          LOG.warn("ACL check failed for key {}/{}/{}: {}", volumeName, bucketName, keyName, ex.getMessage());
          DeleteKeyError.Builder error = createAclCheckError(ozoneManager, volumeName, bucketName, keyName, ex);
          if (useEntries) {
            error.setIndex(i);
          }
          checkedRequest.addAclCheckErrors(error);
          continue;
        }
        if (useEntries) {
          allowedEntries.add(keyName);
          continue;
        }
        checkedArgs.addKeys(keyName);
        if (args.getUpdateIDsCount() > 0) {
          checkedArgs.addUpdateIDs(args.getUpdateIDs(i));
        }
      }
    }
    return checkedRequest.setDeleteKeys(checkedArgs).build();
  }

  /**
   * A missing key is reported as such even if the user may not delete it, because S3 treats it as deleted.
   */
  private DeleteKeyError.Builder createAclCheckError(OzoneManager ozoneManager, String volumeName, String bucketName,
      String keyName, Exception failure) {
    boolean missing;
    try {
      missing = getOmKeyInfo(ozoneManager, ozoneManager.getMetadataManager(), volumeName, bucketName, keyName) == null;
    } catch (IOException | InvalidPathException ex) {
      missing = false;
    }
    ErrorInfo error = missing ? new ErrorInfo(KEY_NOT_FOUND.name(), "Key does not exist") : getDeleteError(failure);
    return DeleteKeyError.newBuilder()
        .setKey(keyName)
        .setErrorCode(error.getCode())
        .setErrorMsg(error.getMessage());
  }

  private static ErrorInfo getDeleteError(Exception ex) {
    Status status = OzoneManagerRatisUtils.exceptionToResponseStatus(ex);
    return switch (status) {
    case ACCESS_DENIED, PERMISSION_DENIED, UNAUTHORIZED, INVALID_TOKEN, REVOKED_TOKEN ->
        new ErrorInfo(ResultCodes.ACCESS_DENIED.name(), "ACL check failed");
    case INTERNAL_ERROR, METADATA_ERROR -> new ErrorInfo(ResultCodes.INTERNAL_ERROR.name(), "Failed to delete key");
    default -> new ErrorInfo(status.name(), Objects.toString(ex.getMessage(), ""));
    };
  }

  private static void validateDeleteKeyArgs(DeleteKeyArgs args) throws OMException {
    if (args.getEntriesCount() > 0 && (args.getKeysCount() > 0 || args.getUpdateIDsCount() > 0)) {
      throw new OMException("entries cannot be combined with keys or updateIDs", INVALID_REQUEST);
    }
    if (args.getUpdateIDsCount() > 0 && args.getUpdateIDsCount() != args.getKeysCount()) {
      throw new OMException("updateIDs count doesn't match the keys count", INVALID_REQUEST);
    }
  }

  @Override @SuppressWarnings("methodlength")
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager, ExecutionContext context) {
    final long trxnLogIndex = context.getIndex();
    DeleteKeysRequest deleteKeyRequest = getOmRequest().getDeleteKeysRequest();

    OzoneManagerProtocolProtos.DeleteKeyArgs deleteKeyArgs =
        deleteKeyRequest.getDeleteKeys();
    OMResponse.Builder omResponse =
        OmResponseUtil.getOMResponseBuilder(getOmRequest());

    RequestSource sourceType = deleteKeyRequest.getSourceType();
    List<OmKeyInfo> deleteKeysInfo = new ArrayList<>();

    Exception exception = null;
    OMClientResponse omClientResponse = null;
    Result result = null;
    // ACL failures arrive before apply-time failures. Return them together in request order.
    Map<Integer, ErrorInfo> errors = new TreeMap<>();
    Map<String, DeleteKeyError> legacyErrors = new HashMap<>();

    OMMetrics omMetrics = ozoneManager.getMetrics();
    OMPerformanceMetrics perfMetrics = ozoneManager.getPerfMetrics();
    String volumeName = deleteKeyArgs.getVolumeName();
    String bucketName = deleteKeyArgs.getBucketName();
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(VOLUME, volumeName);
    auditMap.put(BUCKET, bucketName);
    List<OmKeyInfo> omKeyInfoList = new ArrayList<>();
    // dirList is applicable for FSO implementation
    List<OmKeyInfo> dirList = new ArrayList<>();

    AuditLogger auditLogger = ozoneManager.getAuditLogger();
    OzoneManagerProtocolProtos.UserInfo userInfo = getOmRequest().getUserInfo();

    OMMetadataManager omMetadataManager = ozoneManager.getMetadataManager();

    boolean acquiredLock = false;

    int indexFailed = 0;
    boolean useEntries = deleteKeyArgs.getEntriesCount() > 0;
    boolean conditional = deleteKeyArgs.getEntriesList().stream().anyMatch(KeyEntry::hasExpectedETag);
    int length = useEntries ? deleteKeyArgs.getEntriesCount() : deleteKeyArgs.getKeysCount();
    OzoneManagerProtocolProtos.DeleteKeyArgs.Builder unDeletedKeys =
        OzoneManagerProtocolProtos.DeleteKeyArgs.newBuilder()
            .setVolumeName(volumeName).setBucketName(bucketName);

    for (DeleteKeyError error : deleteKeyRequest.getAclCheckErrorsList()) {
      if (useEntries) {
        errors.put(error.getIndex(), new ErrorInfo(error.getErrorCode(), error.getErrorMsg()));
      } else {
        unDeletedKeys.addKeys(error.getKey());
        legacyErrors.put(error.getKey(), error);
      }
    }

    long startNanos = Time.monotonicNowNanos();
    try {
      validateDeleteKeyArgs(deleteKeyArgs);
      boolean hasUpdateIDs = deleteKeyArgs.getUpdateIDsCount() > 0;

      mergeOmLockDetails(omMetadataManager.getLock()
          .acquireWriteLock(BUCKET_LOCK, volumeName, bucketName));
      acquiredLock = getOmLockDetails().isLockAcquired();
      // Validate bucket and volume exists or not.
      validateBucketAndVolume(omMetadataManager, volumeName, bucketName);
      final long volumeId = omMetadataManager.getVolumeId(volumeName);
      final long bucketId = omMetadataManager.getBucketId(volumeName, bucketName);
      Set<String> resolvedKeys = new HashSet<>();
      Set<OmKeyInfo> nonEmptyDirs = new HashSet<>();
      boolean s3Markers = isS3DirectoryMarkerEnabled(ozoneManager);
      OzoneFileStatus[] statuses = null;
      Map<Long, Set<Long>> cachedChildren = null;
      if (conditional && getBucketLayout().isFileSystemOptimized()) {
        statuses = resolveEntries(ozoneManager, omMetadataManager, deleteKeyArgs, errors.keySet());
        cachedChildren = getCachedChildrenForRepeatedChecks(omMetadataManager, deleteKeyArgs, statuses);
      }

      for (indexFailed = 0; indexFailed < length; indexFailed++) {
        KeyEntry entry = useEntries ? deleteKeyArgs.getEntries(indexFailed) : null;
        String keyName = entry == null ? deleteKeyArgs.getKeys(indexFailed) : entry.getKey();
        if (useEntries && errors.containsKey(indexFailed)) {
          unDeletedKeys.addKeys(keyName);
          continue;
        }
        String objectKey =
            omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);
        OzoneFileStatus fileStatus = null;
        OmKeyInfo omKeyInfo;
        if (getBucketLayout().isFileSystemOptimized()) {
          fileStatus = statuses != null ? statuses[indexFailed]
              : getOzoneKeyStatus(ozoneManager, omMetadataManager, volumeName, bucketName, keyName);
          omKeyInfo = fileStatus == null ? null : fileStatus.getKeyInfo();
        } else {
          omKeyInfo = getOmKeyInfo(ozoneManager, omMetadataManager, volumeName, bucketName, keyName);
        }
        boolean isDirectory = fileStatus != null && fileStatus.isDirectory();

        // The cache is updated after the loop. A prior successful delete already removed this entry for later ETags.
        String resolvedKey = omKeyInfo != null && getBucketLayout().isFileSystemOptimized()
            ? omKeyInfo.getPath() : objectKey;
        boolean duplicate = resolvedKeys.contains(resolvedKey) || (isDirectory && nonEmptyDirs.contains(omKeyInfo));
        boolean hasExpectedETag = entry != null && entry.hasExpectedETag();
        if (omKeyInfo == null || (duplicate && hasExpectedETag)
            || (s3Markers && isDirectory && isMissingS3Marker(keyName, omKeyInfo, hasExpectedETag))) {
          LOG.debug("Key {} does not exist", objectKey);
          unDeletedKeys.addKeys(keyName);
          errors.put(indexFailed, new ErrorInfo(KEY_NOT_FOUND.name(), "Key does not exist"));
          continue;
        }
        if (hasUpdateIDs && deleteKeyArgs.getUpdateIDs(indexFailed) != omKeyInfo.getUpdateID()) {
          LOG.warn("Received a request to delete a Key {} whose updateID not match or null", objectKey);
          unDeletedKeys.addKeys(keyName);
          errors.put(indexFailed, new ErrorInfo(ResultCodes.UPDATE_ID_NOT_MATCH.name(), "UpdateID not match or null"));
          continue;
        }

        // Different FSO path spellings can resolve to the same entry. Release its quota only once.
        if (duplicate) {
          continue;
        }

        try {
          if (hasExpectedETag
              && !matchesWildcardWithoutETag(entry.getExpectedETag(), omKeyInfo, keyName, isDirectory)) {
            validateIfMatchETag(entry.getExpectedETag(), omKeyInfo);
          }
          // Preserve non-recursive DeleteObject behavior even for entries without an ETag in a mixed batch.
          if (conditional && isDirectory) {
            boolean hasChildren = cachedChildren == null
                ? OMFileRequest.hasChildren(omKeyInfo, omMetadataManager, resolvedKeys)
                : OMFileRequest.hasChildren(omKeyInfo, omMetadataManager, volumeId, bucketId, cachedChildren,
                    resolvedKeys);
            if (hasChildren) {
              if (s3Markers && omKeyInfo.hasEtag()) {
                // The marker is gone for later conditions, but its directory is still a child of its parent.
                nonEmptyDirs.add(omKeyInfo);
                continue;
              }
              throw new OMException("Directory is not empty", ResultCodes.DIRECTORY_NOT_EMPTY);
            }
          }
          resolvedKeys.add(resolvedKey);
          if (cachedChildren != null) {
            removeFromCachedChildren(cachedChildren, omKeyInfo);
          }
          addKeyToAppropriateList(omKeyInfoList, omKeyInfo, dirList,
              fileStatus);
          deleteKeysInfo.add(omKeyInfo);
        } catch (OMException ex) {
          if (!conditional || !CONDITIONAL_DELETE_ERRORS.contains(ex.getResult())) {
            throw ex;
          }
          errors.put(indexFailed, getDeleteError(ex));
          unDeletedKeys.addKeys(keyName);
        }
      }

      OmBucketInfo omBucketInfo =
          getBucketInfoForUpdate(omMetadataManager, volumeName, bucketName);

      Map<String, OmKeyInfo> openKeyInfoMap = new HashMap<>();
      DeletedKeysQuota deletedKeysQuota = markKeysAsDeletedInCache(conditional, trxnLogIndex, omKeyInfoList, dirList,
          nonEmptyDirs, omMetadataManager, openKeyInfoMap);
      Map<String, OmDirectoryInfo> retainedDirs = new HashMap<>();
      if (!nonEmptyDirs.isEmpty()) {
        dirList.removeAll(nonEmptyDirs);
        deleteKeysInfo.removeAll(nonEmptyDirs);
        for (OmKeyInfo dir : nonEmptyDirs) {
          if (s3Markers && dir.hasEtag()) {
            String dbKey = omMetadataManager.getOzonePathKey(volumeId, bucketId, dir.getParentObjectID(),
                dir.getFileName());
            OmDirectoryInfo updated = clearS3Marker(dir, trxnLogIndex);
            omMetadataManager.getDirectoryTable().addCacheEntry(dbKey, updated, trxnLogIndex);
            retainedDirs.put(dbKey, updated);
          }
        }
      }
      omBucketInfo.decrUsedBytes(deletedKeysQuota.quotaReleased(), true);
      // For empty keyInfos the quota should be released and not added to namespace.
      omBucketInfo.decrUsedNamespace(omKeyInfoList.size() + dirList.size() -
              deletedKeysQuota.emptyKeys(), true);
      omBucketInfo.decrUsedNamespace(deletedKeysQuota.emptyKeys(), false);

      OmLifecycleScanState state = null;
      if (sourceType == RequestSource.LIFECYCLE && deleteKeyRequest.hasScanState()) {
        state = OmLifecycleScanState.getFromProtobuf(deleteKeyRequest.getScanState());
        if (isScanStateValid(omMetadataManager, state)) {
          // Update cache
          omMetadataManager.getLifecycleScanStateTable()
              .addCacheEntry(new CacheKey<>(state.getBucketKey()), CacheValue.get(trxnLogIndex, state));
        } else {
          LOG.debug("Skip saving scan state {} as its bucket or lifecycle configuration no longer exists", state);
          state = null;
        }
      }

      // A partial delete still persists the accepted keys and the bucket row, so publish here
      // rather than only when every key was deleted.
      omMetadataManager.getBucketTable().addCacheEntry(
          omMetadataManager.getBucketKey(volumeName, bucketName), omBucketInfo, trxnLogIndex);

      boolean success = errors.isEmpty() && legacyErrors.isEmpty();
      DeleteKeysResponse.Builder response = DeleteKeysResponse.newBuilder().setStatus(success)
          .setUnDeletedKeys(unDeletedKeys);
      errors.forEach((index, error) -> {
        String key = useEntries ? deleteKeyArgs.getEntries(index).getKey() : deleteKeyArgs.getKeys(index);
        DeleteKeyError.Builder failure = DeleteKeyError.newBuilder().setKey(key)
            .setErrorCode(error.getCode()).setErrorMsg(error.getMessage());
        if (useEntries) {
          response.addErrors(failure.setIndex(index));
        } else {
          legacyErrors.put(key, failure.build());
        }
      });
      response.addAllErrors(legacyErrors.values());
      omResponse.setDeleteKeysResponse(response).setStatus(success ? OK : PARTIAL_DELETE).setSuccess(success);
      omClientResponse = getOmClientResponse(omKeyInfoList, dirList, omResponse.build(), omBucketInfo, volumeId,
          openKeyInfoMap, state, retainedDirs);

      result = Result.SUCCESS;
      long endNanosDeleteKeySuccessLatencyNs = Time.monotonicNowNanos();
      perfMetrics.setDeleteKeySuccessLatencyNs(endNanosDeleteKeySuccessLatencyNs - startNanos);
    } catch (IOException | InvalidPathException ex) {
      result = Result.FAILURE;
      exception = ex;
      createErrorOMResponse(omResponse, exception);

      // reset deleteKeys as request failed.
      deleteKeysInfo.clear();
      // Add all keys which are failed due to any other exception .
      for (int i = indexFailed; i < length; i++) {
        String key = useEntries ? deleteKeyArgs.getEntries(i).getKey() : deleteKeyArgs.getKeys(i);
        unDeletedKeys.addKeys(key);
      }

      omResponse.setDeleteKeysResponse(
          DeleteKeysResponse.newBuilder().setStatus(false)
              .setUnDeletedKeys(unDeletedKeys).build());
      omClientResponse =
          new OMKeysDeleteResponse(omResponse.build(), getBucketLayout());
      long endNanosDeleteKeyFailureLatencyNs = Time.monotonicNowNanos();
      perfMetrics.setDeleteKeyFailureLatencyNs(endNanosDeleteKeyFailureLatencyNs - startNanos);
    } finally {
      if (acquiredLock) {
        mergeOmLockDetails(omMetadataManager.getLock()
            .releaseWriteLock(BUCKET_LOCK, volumeName, bucketName));
      }
      if (omClientResponse != null) {
        omClientResponse.setOmLockDetails(getOmLockDetails());
      }
    }

    addDeletedKeys(auditMap, deleteKeysInfo, unDeletedKeys.getKeysList(), sourceType);

    markForAudit(auditLogger,
        buildAuditMessage(DELETE_KEYS, auditMap, exception, userInfo));

    switch (result) {
    case SUCCESS:
      switch (sourceType) {
      case LIFECYCLE:
        omMetrics.incNumKeyLifecycleDeletes(deleteKeysInfo.size());
        omMetrics.incNumKeyLifecycleDeleteFails(unDeletedKeys.getKeysList().size());
        break;
      case TRASH:
        omMetrics.incNumKeyTrashDeletes(deleteKeysInfo.size());
        omMetrics.incNumKeyTrashDeleteFails(unDeletedKeys.getKeysList().size());
        break;
      default:
        break;
      }
      omMetrics.incNumKeyDeletes(deleteKeysInfo.size());
      omMetrics.incNumKeyDeleteFails(unDeletedKeys.getKeysList().size());
      omMetrics.decNumKeys(deleteKeysInfo.size());
      if (LOG.isDebugEnabled()) {
        LOG.debug("Keys delete success. Volume:{}, Bucket:{}, Keys:{}, sourceType:{}",
            volumeName, bucketName, auditMap.get(DELETED_KEYS_LIST), sourceType);
      }
      break;
    case FAILURE:
      switch (sourceType) {
      case LIFECYCLE:
        omMetrics.incNumKeyLifecycleDeleteFails(unDeletedKeys.getKeysList().size());
        break;
      case TRASH:
        omMetrics.incNumKeyTrashDeleteFails(unDeletedKeys.getKeysList().size());
        break;
      default:
        break;
      }
      omMetrics.incNumKeyDeleteFails(unDeletedKeys.getKeysList().size());
      if (LOG.isDebugEnabled()) {
        LOG.debug("Keys delete failed. Volume:{}, Bucket:{}, sourceType:{}, DeletedKeys:{}, " +
                "UnDeletedKeys:{}", volumeName, bucketName, sourceType,
            auditMap.get(DELETED_KEYS_LIST), auditMap.get(UNDELETED_KEYS_LIST),
            exception);
      }
      break;
    default:
      LOG.error("Unrecognized Result for OMKeysDeleteRequest: {}",
          deleteKeyRequest);
    }

    return omClientResponse;
  }

  /** Resolves each entry's path once. The status is null if the key does not exist or the entry is already rejected. */
  private OzoneFileStatus[] resolveEntries(OzoneManager ozoneManager, OMMetadataManager omMetadataManager,
      DeleteKeyArgs deleteKeyArgs, Set<Integer> rejectedEntries) throws IOException {
    OzoneFileStatus[] statuses = new OzoneFileStatus[deleteKeyArgs.getEntriesCount()];
    for (int i = 0; i < statuses.length; i++) {
      if (!rejectedEntries.contains(i)) {
        statuses[i] = getOzoneKeyStatus(ozoneManager, omMetadataManager, deleteKeyArgs.getVolumeName(),
            deleteKeyArgs.getBucketName(), deleteKeyArgs.getEntries(i).getKey());
      }
    }
    return statuses;
  }

  /**
   * Scans the table caches once if more than one entry needs a directory emptiness check.
   * Returns null otherwise, because a single check can stop at the first child it finds in the caches.
   */
  private static Map<Long, Set<Long>> getCachedChildrenForRepeatedChecks(OMMetadataManager omMetadataManager,
      DeleteKeyArgs deleteKeyArgs, OzoneFileStatus[] statuses) {
    // Count entries rather than distinct directories, since a non-empty directory is checked each time it is listed.
    int checks = 0;
    Set<Long> dirIds = new HashSet<>();
    for (int i = 0; i < statuses.length; i++) {
      OzoneFileStatus status = statuses[i];
      // A directory without an ETag fails its If-Match condition before the emptiness check.
      if (status != null && status.isDirectory()
          && (!deleteKeyArgs.getEntries(i).hasExpectedETag() || status.getKeyInfo().hasEtag())) {
        checks++;
        dirIds.add(status.getKeyInfo().getObjectID());
      }
    }
    return checks > 1 ? omMetadataManager.getCachedChildren(dirIds) : null;
  }

  /** Later directory checks see this delete through the snapshot, which cache eviction cannot change. */
  protected static void removeFromCachedChildren(Map<Long, Set<Long>> cachedChildren, OmKeyInfo deleted) {
    Set<Long> siblings = cachedChildren.get(deleted.getParentObjectID());
    if (siblings != null) {
      siblings.remove(deleted.getObjectID());
    }
  }

  protected OzoneFileStatus getOzoneKeyStatus(
      OzoneManager ozoneManager, OMMetadataManager omMetadataManager,
      String volumeName, String bucketName, String keyName) throws IOException {
    // implemented in child class
    return null;
  }

  @Nonnull
  @SuppressWarnings("parameternumber")
  protected OMClientResponse getOmClientResponse(List<OmKeyInfo> omKeyInfoList, List<OmKeyInfo> dirList,
      OMResponse omResponse, OmBucketInfo omBucketInfo, long volumeId, Map<String, OmKeyInfo> openKeyInfoMap,
      OmLifecycleScanState scanState, Map<String, OmDirectoryInfo> retainedDirs) {
    return new OMKeysDeleteResponse(omResponse, omKeyInfoList, omBucketInfo.copyObject(), openKeyInfoMap, scanState);
  }

  /**
   * Marks the keys to delete as deleted in the table cache.
   * Records directories that an S3 request leaves non-empty in nonEmptyDirs.
   */
  protected DeletedKeysQuota markKeysAsDeletedInCache(boolean conditional, long trxnLogIndex,
      List<OmKeyInfo> omKeyInfoList, List<OmKeyInfo> dirList, Set<OmKeyInfo> nonEmptyDirs,
      OMMetadataManager omMetadataManager, Map<String, OmKeyInfo> openKeyInfoMap) throws IOException {
    int emptyKeys = 0;
    long quotaReleased = 0;
    for (OmKeyInfo omKeyInfo : omKeyInfoList) {
      String volumeName = omKeyInfo.getVolumeName();
      String bucketName = omKeyInfo.getBucketName();
      String keyName = omKeyInfo.getKeyName();
      omMetadataManager.getKeyTable(getBucketLayout()).addCacheEntry(
          new CacheKey<>(omMetadataManager.getOzoneKey(volumeName, bucketName, keyName)),
          CacheValue.get(trxnLogIndex));

      omKeyInfo = omKeyInfo.toBuilder()
          .setUpdateID(trxnLogIndex)
          .build();
      quotaReleased += sumBlockLengths(omKeyInfo);
      emptyKeys += OmKeyInfo.isKeyEmpty(omKeyInfo) ? 1 : 0;

      // If omKeyInfo has hsync metadata, delete its corresponding open key as well
      String hsyncClientId = omKeyInfo.getMetadata().get(OzoneConsts.HSYNC_CLIENT_ID);
      if (hsyncClientId != null) {
        Table<String, OmKeyInfo> openKeyTable = omMetadataManager.getOpenKeyTable(getBucketLayout());
        String dbOpenKey = omMetadataManager.getOpenKey(volumeName, bucketName, keyName, hsyncClientId);
        OmKeyInfo openKeyInfo = openKeyTable.get(dbOpenKey);
        if (openKeyInfo != null) {
          openKeyInfo = openKeyInfo.withMetadataMutations(
              metadata -> metadata.put(DELETED_HSYNC_KEY, "true"));
          openKeyTable.addCacheEntry(dbOpenKey, openKeyInfo, trxnLogIndex);
          // Add to the map of open keys to be deleted.
          openKeyInfoMap.put(dbOpenKey, openKeyInfo);
        } else {
          LOG.warn("Potentially inconsistent DB state: open key not found with dbOpenKey '{}'", dbOpenKey);
        }
      }
    }
    return new DeletedKeysQuota(quotaReleased, emptyKeys);
  }

  protected void addKeyToAppropriateList(List<OmKeyInfo> omKeyInfoList,
      OmKeyInfo omKeyInfo, List<OmKeyInfo> dirList, OzoneFileStatus keyStatus) {
    omKeyInfoList.add(omKeyInfo);
  }

  protected OmKeyInfo getOmKeyInfo(
      OzoneManager ozoneManager, OMMetadataManager omMetadataManager,
      String volume, String bucket, String key) throws IOException {
    String objectKey = omMetadataManager.getOzoneKey(volume, bucket, key);
    return omMetadataManager.getKeyTable(getBucketLayout()).get(objectKey);
  }

  /**
   * Add key info to audit map for DeleteKeys request.
   */
  protected static void addDeletedKeys(Map<String, String> auditMap,
      List<OmKeyInfo> deletedKeyInfos, List<String> unDeletedKeys, RequestSource sourceType) {
    StringBuilder keys = new StringBuilder();
    for (int i = 0; i < deletedKeyInfos.size(); i++) {
      OmKeyInfo key = deletedKeyInfos.get(i);
      keys.append('{').append(KEY).append('=').append(key.getKeyName()).append(", ")
          .append(DATA_SIZE).append('=').append(key.getDataSize()).append(", ")
          .append(REPLICATION_CONFIG).append('=').append(key.getReplicationConfig()).append('}');
      if (i < deletedKeyInfos.size() - 1) {
        keys.append(", ");
      }
    }
    auditMap.put(DELETED_KEYS_LIST, keys.toString());
    auditMap.put(UNDELETED_KEYS_LIST, String.join(",", unDeletedKeys));
    auditMap.put(DELETED_KEY_SOURCE_TYPE, String.valueOf(sourceType));
  }

  /**
   * Validates delete key requests.
   * We do not want to allow older clients to delete keys in buckets which use
   * non LEGACY layouts.
   *
   * @param req - the request to validate
   * @param ctx - the validation context
   * @return the validated request
   * @throws OMException if the request is invalid
   */
  @RequestFeatureValidator(
      conditions = ValidationCondition.OLDER_CLIENT_REQUESTS,
      processingPhase = RequestProcessingPhase.PRE_PROCESS,
      requestType = Type.DeleteKeys
  )
  public static OMRequest blockDeleteKeysWithBucketLayoutFromOldClient(
      OMRequest req, ValidationContext ctx) throws IOException {
    if (req.getDeleteKeysRequest().hasDeleteKeys()) {
      DeleteKeyArgs keyArgs = req.getDeleteKeysRequest().getDeleteKeys();

      if (keyArgs.hasVolumeName() && keyArgs.hasBucketName()) {
        BucketLayout bucketLayout = ctx.getBucketLayout(
            keyArgs.getVolumeName(), keyArgs.getBucketName());
        bucketLayout.validateSupportedOperation();
      }
    }
    return req;
  }

  /**
   * The quota released by the deleted keys paired with the number of empty keys among them
   * used as the result of markKeysAsDeletedInCache.
   */
  protected record DeletedKeysQuota(long quotaReleased, int emptyKeys) {
  }
}
