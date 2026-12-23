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
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.BUCKET_LOCK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.PARTIAL_DELETE;

import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.InvalidPathException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.commons.lang3.tuple.Pair;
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
import org.apache.hadoop.ozone.om.execution.flowcontrol.ExecutionContext;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleScanState;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.request.validation.RequestFeatureValidator;
import org.apache.hadoop.ozone.om.request.validation.ValidationCondition;
import org.apache.hadoop.ozone.om.request.validation.ValidationContext;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.key.OMKeysDeleteMarkerResponse;
import org.apache.hadoop.ozone.om.response.key.OMKeysDeleteResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RequestSource;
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

    // A delete on a versioned bucket creates a marker per key, and a marker is
    // a version, so it needs an id proposed here on the OM that received the
    // request. One covers the batch: versionIds only have to increase within a
    // key, and each key's own current version raises it if needed.
    return omRequest.toBuilder()
        .setDeleteKeysRequest(deleteKeysRequest.toBuilder()
            .setDeleteKeys(deleteKeysRequest.getDeleteKeys().toBuilder()
                .setProposedVersionId(
                    ozoneManager.getVersionIdAllocator().propose())
                .setModificationTime(Time.now())))
        .build();
  }

  @Override @SuppressWarnings("methodlength")
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager, ExecutionContext context) {
    final long trxnLogIndex = context.getIndex();
    DeleteKeysRequest deleteKeyRequest = getOmRequest().getDeleteKeysRequest();

    OzoneManagerProtocolProtos.DeleteKeyArgs deleteKeyArgs =
        deleteKeyRequest.getDeleteKeys();
    OMResponse.Builder omResponse =
        OmResponseUtil.getOMResponseBuilder(getOmRequest());

    List<String> deleteKeys = new ArrayList<>(deleteKeyArgs.getKeysList());
    RequestSource sourceType = deleteKeyRequest.getSourceType();
    List<OmKeyInfo> deleteKeysInfo = new ArrayList<>();

    Exception exception = null;
    OMClientResponse omClientResponse = null;
    Result result = null;
    Map<String, ErrorInfo> keyToError = new HashMap<>();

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

    int length = deleteKeys.size();
    OzoneManagerProtocolProtos.DeleteKeyArgs.Builder unDeletedKeys =
        OzoneManagerProtocolProtos.DeleteKeyArgs.newBuilder()
            .setVolumeName(volumeName).setBucketName(bucketName);

    boolean deleteStatus = true;
    // Keys that stopped being visible to a plain read. A marker written
    // over a key that was already a marker, or over one the bucket held no
    // record of, hides nothing that was not hidden already.
    int visibleKeysRemoved = 0;
    long startNanos = Time.monotonicNowNanos();
    try {
      long startNanosDeleteKeysResolveBucketLatency = Time.monotonicNowNanos();

      List<Long> deleteKeyUpdateIDs = null;
      if (deleteKeyArgs.getUpdateIDsCount() > 0) {
        deleteKeyUpdateIDs = new ArrayList<>(deleteKeyArgs.getUpdateIDsList());
        if (deleteKeyUpdateIDs.size() != deleteKeys.size()) {
          throw new OMException("updateIDs count doesn't match the keys count",
              INVALID_REQUEST);
        }
      }

      ResolvedBucket bucket = ozoneManager.resolveBucketLink(Pair.of(volumeName, bucketName), this);
      perfMetrics.setDeleteKeysResolveBucketLatencyNs(
              Time.monotonicNowNanos() - startNanosDeleteKeysResolveBucketLatency);
      bucket.audit(auditMap);
      volumeName = bucket.realVolume();
      bucketName = bucket.realBucket();

      mergeOmLockDetails(omMetadataManager.getLock()
          .acquireWriteLock(BUCKET_LOCK, volumeName, bucketName));
      acquiredLock = getOmLockDetails().isLockAcquired();
      // Validate bucket and volume exists or not.
      validateBucketAndVolume(omMetadataManager, volumeName, bucketName);
      String volumeOwner = getVolumeOwner(omMetadataManager, volumeName);
      OmBucketInfo omBucketInfo =
          getBucketInfoForUpdate(omMetadataManager, volumeName, bucketName);
      // Keys the bucket holds no record of. On a versioned bucket they still
      // get a delete marker, so they are named rather than skipped.
      List<String> markerOnlyKeys = new ArrayList<>();
      Set<String> resolvedKeys = new HashSet<>();

      for (int i = 0; i < length; i++) {
        String keyName = deleteKeyArgs.getKeys(i);
        String objectKey =
            omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);
        OmKeyInfo omKeyInfo = getOmKeyInfo(ozoneManager, omMetadataManager,
            volumeName, bucketName, keyName);

        if (omBucketInfo.isS3VersioningEnabled() && keyName.isEmpty()) {
          // The marker would land outside the bucket's key prefix.
          deleteStatus = false;
          deleteKeys.remove(keyName);
          unDeletedKeys.addKeys(keyName);
          keyToError.put(keyName, new ErrorInfo(OMException.ResultCodes.INVALID_KEY_NAME.name(), "Key name is empty"));
          continue;
        }

        // A delete marker has no updateID a request could mean to match, so then it counts as a missing key.
        if (omKeyInfo == null || (deleteKeyUpdateIDs != null && omKeyInfo.isDeleteMarker())) {
          // S3 records the delete whether or not the key was there, so a key
          // with no record takes a delete marker of its own rather than
          // failing the batch. The single-key delete does the same. A request
          // that asserts an updateID is excluded: a key with no record has no
          // updateID that could match.
          if (omBucketInfo.isS3VersioningEnabled()
              && deleteKeyUpdateIDs == null) {
            // A key named twice takes one marker.
            if (resolvedKeys.contains(objectKey)) {
              deleteKeys.remove(keyName);
              continue;
            }
            // The marker is a write, so a missing key without DELETE permission is refused rather than recorded as
            // deleted.
            if (!checkDeleteAcl(ozoneManager, volumeName, bucketName, keyName, volumeOwner, perfMetrics)) {
              deleteStatus = false;
              deleteKeys.remove(keyName);
              unDeletedKeys.addKeys(keyName);
              keyToError.put(keyName, new ErrorInfo(OMException.ResultCodes.ACCESS_DENIED.name(), "ACL check failed"));
              continue;
            }
            resolvedKeys.add(objectKey);
            markerOnlyKeys.add(keyName);
            continue;
          }
          deleteStatus = false;
          LOG.error("Received a request to delete a Key does not exist {}",
              objectKey);
          deleteKeys.remove(keyName);
          unDeletedKeys.addKeys(keyName);
          keyToError.put(keyName, new ErrorInfo(OMException.ResultCodes.KEY_NOT_FOUND.name(), "Key does not exist"));
          continue;
        } else {
          if (deleteKeyUpdateIDs != null) {
            Long updateID = deleteKeyUpdateIDs.get(i);
            if (updateID == null || updateID != omKeyInfo.getUpdateID()) {
              deleteStatus = false;
              LOG.warn("Received a request to delete a Key {} whose updateID not match or null", objectKey);
              deleteKeys.remove(keyName);
              unDeletedKeys.addKeys(keyName);
              keyToError.put(keyName,
                  new ErrorInfo(OMException.ResultCodes.UPDATE_ID_NOT_MATCH.name(), "UpdateID not match or null"));
              continue;
            }
          }
        }

        if (!checkDeleteAcl(ozoneManager, volumeName, bucketName, keyName, volumeOwner, perfMetrics)) {
          deleteStatus = false;
          deleteKeys.remove(keyName);
          unDeletedKeys.addKeys(keyName);
          keyToError.put(keyName, new ErrorInfo(OMException.ResultCodes.ACCESS_DENIED.name(), "ACL check failed"));
          continue;
        }

        try {
          OzoneFileStatus fileStatus = getOzoneKeyStatus(
              ozoneManager, omMetadataManager, volumeName, bucketName, keyName);
          // Different FSO path spellings can resolve to the same entry. Release its quota only once.
          if (!resolvedKeys.add(getBucketLayout().isFileSystemOptimized() ? omKeyInfo.getPath() : objectKey)) {
            deleteKeys.remove(keyName);
            continue;
          }
          addKeyToAppropriateList(omKeyInfoList, omKeyInfo, dirList,
              fileStatus);
          deleteKeysInfo.add(omKeyInfo);
        } catch (Exception ex) {
          deleteStatus = false;
          LOG.error("Failed to prepare Key for deletion: {}", objectKey, ex);
          deleteKeys.remove(keyName);
          unDeletedKeys.addKeys(keyName);
          keyToError.put(keyName, new ErrorInfo(
              OMException.ResultCodes.INTERNAL_ERROR.name(), ex.getMessage()));
        }
      }

      Map<String, OmKeyInfo> openKeyInfoMap = new HashMap<>();
      // On a versioned bucket a delete removes no data: each key gets a delete
      // marker as its current version, exactly as a single-key delete does.
      List<DeleteMarkerInsertion> markerInsertions = null;
      if (omBucketInfo.isS3VersioningEnabled()) {
        markerInsertions = insertDeleteMarkers(ozoneManager, omMetadataManager,
            omBucketInfo, omKeyInfoList, markerOnlyKeys,
            deleteKeyArgs.getProposedVersionId(), deleteKeyArgs.getModificationTime(), trxnLogIndex);
        visibleKeysRemoved = (int) omKeyInfoList.stream()
            .filter(keyInfo -> !keyInfo.isDeleteMarker()).count();
      } else {
        // Mark all keys which can be deleted, in cache as deleted.
        Pair<Long, Integer> quotaReleasedEmptyKeys =
            markKeysAsDeletedInCache(ozoneManager, trxnLogIndex, omKeyInfoList,
                dirList, omMetadataManager, openKeyInfoMap);
        omBucketInfo.decrUsedBytes(quotaReleasedEmptyKeys.getKey(), true);
        // For empty keyInfos the quota should be released and not added to namespace.
        omBucketInfo.decrUsedNamespace(omKeyInfoList.size() + dirList.size() -
                quotaReleasedEmptyKeys.getValue(), true);
        omBucketInfo.decrUsedNamespace(quotaReleasedEmptyKeys.getValue(), false);
        visibleKeysRemoved = deleteKeys.size();
      }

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

      final long volumeId = omMetadataManager.getVolumeId(volumeName);

      // A partial delete still persists the accepted keys and the bucket row, so publish here
      // rather than only when every key was deleted.
      omMetadataManager.getBucketTable().addCacheEntry(
          omMetadataManager.getBucketKey(volumeName, bucketName), omBucketInfo, trxnLogIndex);

      if (markerInsertions != null) {
        omResponse.setDeleteKeysResponse(DeleteKeysResponse.newBuilder()
            .setStatus(deleteStatus).setUnDeletedKeys(unDeletedKeys).addAllErrors(toDeleteKeyErrors(keyToError)))
            .setStatus(deleteStatus ? OK : PARTIAL_DELETE).setSuccess(deleteStatus);
        omClientResponse = new OMKeysDeleteMarkerResponse(omResponse.build(),
            markerInsertions, omBucketInfo.copyObject(), state);
      } else {
        omClientResponse =
            getOmClientResponse(ozoneManager, omKeyInfoList, dirList, omResponse,
                unDeletedKeys, keyToError, deleteStatus, omBucketInfo, volumeId, openKeyInfoMap, state);
      }

      result = Result.SUCCESS;
      long endNanosDeleteKeySuccessLatencyNs = Time.monotonicNowNanos();
      perfMetrics.setDeleteKeySuccessLatencyNs(endNanosDeleteKeySuccessLatencyNs - startNanos);
    } catch (IOException | InvalidPathException ex) {
      result = Result.FAILURE;
      exception = ex;
      createErrorOMResponse(omResponse, exception);

      // reset deleteKeys as request failed.
      deleteKeys = new ArrayList<>();
      deleteKeysInfo.clear();
      // Nothing was deleted, so add every key that did not already fail on its own.
      for (String key : deleteKeyArgs.getKeysList()) {
        if (keyToError.putIfAbsent(key, new ErrorInfo(OMException.ResultCodes.INTERNAL_ERROR.name(),
            ex.getMessage())) == null) {
          unDeletedKeys.addKeys(key);
        }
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
        omMetrics.incNumKeyLifecycleDeletes(deleteKeys.size());
        omMetrics.incNumKeyLifecycleDeleteFails(unDeletedKeys.getKeysList().size());
        break;
      case TRASH:
        omMetrics.incNumKeyTrashDeletes(deleteKeys.size());
        omMetrics.incNumKeyTrashDeleteFails(unDeletedKeys.getKeysList().size());
        break;
      default:
        break;
      }
      omMetrics.incNumKeyDeletes(deleteKeys.size());
      omMetrics.incNumKeyDeleteFails(unDeletedKeys.getKeysList().size());
      omMetrics.decNumKeys(visibleKeysRemoved);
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

  /** Checks DELETE permission on the key, logging a refusal. */
  private boolean checkDeleteAcl(OzoneManager ozoneManager, String volumeName, String bucketName, String keyName,
      String volumeOwner, OMPerformanceMetrics perfMetrics) {
    try {
      long startNanos = Time.monotonicNowNanos();
      try {
        checkKeyAcls(ozoneManager, volumeName, bucketName, keyName,
            IAccessAuthorizer.ACLType.DELETE, OzoneObj.ResourceType.KEY, volumeOwner);
      } catch (OMException ex) {
        if (!needsCreateCheckForMarker(ex, ozoneManager.getMetadataManager(), volumeName, bucketName)) {
          throw ex;
        }
        checkKeyAcls(ozoneManager, volumeName, bucketName, keyName,
            IAccessAuthorizer.ACLType.CREATE, OzoneObj.ResourceType.KEY, volumeOwner);
      }
      perfMetrics.setDeleteKeysAclCheckLatencyNs(Time.monotonicNowNanos() - startNanos);
      return true;
    } catch (Exception ex) {
      LOG.error("Acl check failed for Key: {}/{}/{}", volumeName, bucketName, keyName, ex);
      return false;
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
  protected OMClientResponse getOmClientResponse(OzoneManager ozoneManager,
      List<OmKeyInfo> omKeyInfoList, List<OmKeyInfo> dirList,
      OMResponse.Builder omResponse,
      OzoneManagerProtocolProtos.DeleteKeyArgs.Builder unDeletedKeys,
      Map<String, ErrorInfo> keyToErrors,
      boolean deleteStatus, OmBucketInfo omBucketInfo, long volumeId, Map<String, OmKeyInfo> openKeyInfoMap,
      OmLifecycleScanState scanState) {
    OMClientResponse omClientResponse;
    omClientResponse = new OMKeysDeleteResponse(omResponse
        .setDeleteKeysResponse(
            DeleteKeysResponse.newBuilder().setStatus(deleteStatus)
                .setUnDeletedKeys(unDeletedKeys).addAllErrors(toDeleteKeyErrors(keyToErrors)))
        .setStatus(deleteStatus ? OK : PARTIAL_DELETE).setSuccess(deleteStatus)
        .build(), omKeyInfoList,
        omBucketInfo.copyObject(), openKeyInfoMap, scanState);
    return omClientResponse;
  }

  private static List<OzoneManagerProtocolProtos.DeleteKeyError> toDeleteKeyErrors(
      Map<String, ErrorInfo> keyToErrors) {
    List<OzoneManagerProtocolProtos.DeleteKeyError> deleteKeyErrors = new ArrayList<>();
    for (Map.Entry<String, ErrorInfo>  key : keyToErrors.entrySet()) {
      deleteKeyErrors.add(OzoneManagerProtocolProtos.DeleteKeyError.newBuilder().setKey(key.getKey())
          .setErrorCode(key.getValue().getCode()).setErrorMsg(key.getValue().getMessage()).build());
    }
    return deleteKeyErrors;
  }

  /**
   * Inserts a delete marker for every key that survived validation, reusing
   * the implementation a single-key delete uses so the two cannot drift.
   *
   * @return what each insertion changed, for the response to write out
   */
  @SuppressWarnings("parameternumber")
  private List<DeleteMarkerInsertion> insertDeleteMarkers(
      OzoneManager ozoneManager, OMMetadataManager omMetadataManager,
      OmBucketInfo omBucketInfo, List<OmKeyInfo> omKeyInfoList,
      List<String> markerOnlyKeys, long proposedVersionId, long modificationTime, long trxnLogIndex)
      throws IOException {

    // Each marker is one record. Check the whole batch before any marker is cached: a marker left in the cache by a
    // batch that failed on a later key would be read by the next request on that key before the cache is cleaned up.
    int markers = omKeyInfoList.size() + markerOnlyKeys.size();
    if (markers > 0) {
      checkBucketQuotaInNamespace(omBucketInfo, markers);
    }

    List<DeleteMarkerInsertion> insertions = new ArrayList<>();
    // Applied to the bucket only once every marker is in.
    long pendingNamespace = 0;
    for (OmKeyInfo currentVersion : omKeyInfoList) {
      String objectKey = omMetadataManager.getOzoneKey(
          currentVersion.getVolumeName(), currentVersion.getBucketName(),
          currentVersion.getKeyName());
      DeleteMarkerInsertion insertion = insertDeleteMarker(ozoneManager,
          omMetadataManager, omBucketInfo, currentVersion, objectKey,
          currentVersion.getKeyName(), proposedVersionId,
          modificationTime, trxnLogIndex, pendingNamespace);
      pendingNamespace += insertion.getAddedNamespace();
      insertions.add(insertion);
    }
    // A key the bucket holds no record of supersedes nothing, so the marker
    // is built without a current version to inherit from.
    for (String keyName : markerOnlyKeys) {
      String objectKey = omMetadataManager.getOzoneKey(
          omBucketInfo.getVolumeName(), omBucketInfo.getBucketName(), keyName);
      DeleteMarkerInsertion insertion = insertDeleteMarker(ozoneManager,
          omMetadataManager, omBucketInfo, null, objectKey, keyName,
          proposedVersionId, modificationTime, trxnLogIndex, pendingNamespace);
      pendingNamespace += insertion.getAddedNamespace();
      insertions.add(insertion);
    }
    omBucketInfo.incrUsedNamespace(pendingNamespace);
    return insertions;
  }

  protected Pair<Long, Integer> markKeysAsDeletedInCache(OzoneManager ozoneManager,
      long trxnLogIndex, List<OmKeyInfo> omKeyInfoList, List<OmKeyInfo> dirList,
      OMMetadataManager omMetadataManager, Map<String, OmKeyInfo> openKeyInfoMap)
          throws IOException {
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
    return Pair.of(quotaReleased, emptyKeys);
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
}
