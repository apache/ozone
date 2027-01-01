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

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.ATOMIC_WRITE_CONFLICT;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_KEY_NAME;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.KEY_ALREADY_EXISTS;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.KEY_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_A_FILE;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.RENAME_OPEN_FILE;
import static org.apache.hadoop.ozone.om.request.file.OMFileRequest.OMDirectoryResult.DIRECTORY_EXISTS;
import static org.apache.hadoop.ozone.om.request.file.OMFileRequest.OMDirectoryResult.FILE_EXISTS;
import static org.apache.hadoop.ozone.om.request.file.OMFileRequest.OMDirectoryResult.FILE_EXISTS_IN_GIVENPATH;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.request.file.OMFileRequest;
import org.apache.hadoop.ozone.om.request.validation.RequestFeatureValidator;
import org.apache.hadoop.ozone.om.request.validation.ValidationCondition;
import org.apache.hadoop.ozone.om.request.validation.ValidationContext;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.key.OMObjectRenameResponseWithFSO;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RenameKeyRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RenameKeyResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.request.validation.RequestProcessingPhase;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.ratis.util.function.CheckedSupplier;

/**
 * Handles S3 RenameObject, a rename key request with {@code objectRename} set, in a FILE_SYSTEM_OPTIMIZED bucket.
 * <p>
 * It moves a file by the rules that S3 PutObject and DeleteObject follow in such a bucket, without moving data: the
 * source must be a file; a directory at the destination, or a file in its path, is an error; an existing destination
 * file is replaced; missing parent directories of the destination are created. Unlike the file system rename, it
 * leaves the modification times of the parent directories alone, as key create and key delete do.
 */
public class OMObjectRenameRequestWithFSO extends OMKeyRenameRequestWithFSO {

  /** The S3 action that removing the source stands for. Creating the destination is the action of the request. */
  private static final String DELETE_OBJECT_S3_ACTION = "DeleteObject";

  public OMObjectRenameRequestWithFSO(OMRequest omRequest, BucketLayout bucketLayout) {
    super(omRequest, bucketLayout);
  }

  @Override
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    // Keeps the request out of the Ratis log until every OM handles it in this class.
    if (!ozoneManager.getVersionManager().isAllowed(OzoneManagerVersion.S3_RENAME_OBJECT)) {
      throw new OMException("Object rename is not supported until OM is finalized to "
          + OzoneManagerVersion.S3_RENAME_OBJECT + ".", NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION);
    }
    return super.preExecute(ozoneManager);
  }

  /**
   * Rejects S3 object rename requests before OM is finalized to {@link OzoneManagerVersion#S3_RENAME_OBJECT},
   * before S3 volume lookup, bucket layout checks, or ACL evaluation run.
   */
  @RequestFeatureValidator(
      conditions = ValidationCondition.CLUSTER_NEEDS_FINALIZATION,
      processingPhase = RequestProcessingPhase.PRE_PROCESS,
      requestType = Type.RenameKey
  )
  public static OMRequest disallowObjectRenamePriorFinalization(
      OMRequest req, ValidationContext ctx) throws OMException {
    if (!ctx.versionManager().isAllowed(OzoneManagerVersion.S3_RENAME_OBJECT)
        && req.getRenameKeyRequest().getObjectRename()) {
      throw new OMException("Object rename is not supported until OM is finalized to "
          + OzoneManagerVersion.S3_RENAME_OBJECT + ".", NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION);
    }
    return req;
  }

  @Override
  protected String extractSrcKey(KeyArgs keyArgs) throws OMException {
    rejectTrailingSlash(keyArgs.getKeyName());
    String srcKey = super.extractSrcKey(keyArgs);
    OmUtils.verifyKeyNameWithSnapshotReservedWordForDeletion(srcKey);
    return srcKey;
  }

  @Override
  protected String extractDstKey(RenameKeyRequest request) throws OMException {
    rejectTrailingSlash(request.getToKeyName());
    String dstKey = super.extractDstKey(request);
    // The file system rename takes an empty destination for the bucket itself; object rename requires file names.
    if (dstKey.isEmpty()) {
      throw new OMException("Object rename requires non-empty file names.", INVALID_KEY_NAME);
    }
    OmUtils.verifyKeyNameWithSnapshotReservedWord(dstKey);
    return dstKey;
  }

  private static void rejectTrailingSlash(String rawKeyName) throws OMException {
    // Check raw name before normalization drops a trailing slash, which would rename the file of that name instead.
    if (rawKeyName.endsWith(OzoneConsts.OM_KEY_PREFIX)) {
      throw new OMException("Object rename requires file names, but got: " + rawKeyName, INVALID_KEY_NAME);
    }
  }

  /**
   * Checks the same access as the file system rename, DELETE on the source and CREATE on the destination, without
   * looking at the sub-paths of the source, as only a file is renamed.
   */
  @Override
  protected KeyArgs resolveBucketAndCheckAcls(KeyArgs keyArgs, OzoneManager ozoneManager, String fromKeyName,
      String toKeyName) throws IOException {
    KeyArgs resolvedArgs = resolveBucketLink(ozoneManager, keyArgs);
    String volumeName = resolvedArgs.getVolumeName();
    String bucketName = resolvedArgs.getBucketName();

    // An ACL check carries the single S3 action of the request, which stands for only one of the two checks here.
    S3Authentication s3Auth = OzoneManager.getS3Auth();
    if (s3Auth != null && s3Auth.hasS3Action()) {
      OzoneManager.setS3Auth(s3Auth.toBuilder().setS3Action(DELETE_OBJECT_S3_ACTION).build());
    }
    try {
      checkKeyAcls(ozoneManager, volumeName, bucketName, fromKeyName, IAccessAuthorizer.ACLType.DELETE,
          OzoneObj.ResourceType.KEY);
    } finally {
      OzoneManager.setS3Auth(s3Auth);
    }
    checkKeyAcls(ozoneManager, volumeName, bucketName, toKeyName, IAccessAuthorizer.ACLType.CREATE,
        OzoneObj.ResourceType.KEY);
    return resolvedArgs;
  }

  /**
   * Phase 1 (no bucket lock) of the object rename. It reads committed state only, which is safe for the reason given
   * at {@link OMKeyRenameRequestWithFSO}'s Phase 1. Everything that depends on the size of the keys is done here, so
   * that Phase 2 only publishes the result.
   */
  @Override
  protected CheckedSupplier<OMClientResponse, IOException> prepare(OzoneManager ozoneManager,
      RenameKeyRequest renameKeyRequest, OMResponse.Builder omResponse, long trxnLogIndex) throws IOException {
    OMMetadataManager omMetadataManager = ozoneManager.getMetadataManager();
    KeyArgs keyArgs = renameKeyRequest.getKeyArgs();
    String volumeName = keyArgs.getVolumeName();
    String bucketName = keyArgs.getBucketName();
    String fromKeyName = keyArgs.getKeyName();
    String toKeyName = renameKeyRequest.getToKeyName();

    validateBucketAndVolume(omMetadataManager, volumeName, bucketName);
    OmBucketInfo bucketInfo = getBucketInfo(omMetadataManager, volumeName, bucketName);
    if (bucketInfo.getIsVersionEnabled()) {
      throw new OMException("Object rename is not supported in versioned bucket " + bucketName,
          NOT_SUPPORTED_OPERATION);
    }

    OzoneFileStatus fromKeyFileStatus = OMFileRequest.getOMKeyInfoIfExists(
        omMetadataManager, volumeName, bucketName, fromKeyName, 0, ozoneManager.getDefaultReplicationConfig());
    if (fromKeyFileStatus == null || fromKeyFileStatus.isDirectory()) {
      throw new OMException("Key not found " + fromKeyName, KEY_NOT_FOUND);
    }
    OmKeyInfo fromKeyValue = fromKeyFileStatus.getKeyInfo();
    validateRenameSource(renameKeyRequest, fromKeyValue);
    validateIfMatchETag(keyArgs, fromKeyValue);

    if (fromKeyName.equals(toKeyName)) {
      // The destination is the source: nothing to apply, so the caller skips the write lock entirely.
      validateExpectedToKeyGeneration(renameKeyRequest, fromKeyValue);
      return null;
    }

    OMFileRequest.OMPathInfoWithFSO pathInfo = OMFileRequest.verifyDirectoryKeysInPath(omMetadataManager,
        volumeName, bucketName, toKeyName, Paths.get(toKeyName));
    if (pathInfo.getDirectoryResult() == DIRECTORY_EXISTS) {
      throw new OMException("Cannot rename to directory " + toKeyName, NOT_A_FILE);
    } else if (pathInfo.getDirectoryResult() == FILE_EXISTS_IN_GIVENPATH) {
      throw new OMException("Cannot rename to " + toKeyName + " as there is already a file in the given path",
          NOT_A_FILE);
    }

    final long volumeId = omMetadataManager.getVolumeId(volumeName);
    final long bucketId = bucketInfo.getObjectID();
    OmKeyInfo replacedKey = null;
    if (pathInfo.getDirectoryResult() == FILE_EXISTS) {
      replacedKey = OMFileRequest.getOmKeyInfoFromFileTable(false, omMetadataManager, omMetadataManager
          .getOzonePathKey(volumeId, bucketId, pathInfo.getLastKnownParentId(), pathInfo.getLeafNodeName()), toKeyName);
    }
    validateExpectedToKeyGeneration(renameKeyRequest, replacedKey);
    if (replacedKey != null && replacedKey.isHsync()) {
      throw new OMException("Open file cannot be replaced since it is hsync'ed: volumeName=" + volumeName
          + ", bucketName=" + bucketName + ", key=" + toKeyName, RENAME_OPEN_FILE);
    }

    List<OmDirectoryInfo> missingParentInfos = pathInfo.getMissingParents().isEmpty() ? Collections.emptyList()
        : getAllMissingParentDirInfo(ozoneManager, keyArgs.toBuilder().setKeyName(toKeyName).build(), bucketInfo,
            pathInfo, trxnLogIndex);
    // The parent of the destination, which is the last one of the directories to create, if any.
    final long toParentObjectId = pathInfo.getLastKnownParentId();

    PreparedObjectRename prepared = new PreparedObjectRename(volumeId, bucketId,
        omMetadataManager.getOzonePathKey(volumeId, bucketId, fromKeyValue.getParentObjectID(),
            fromKeyValue.getFileName()),
        omMetadataManager.getOzonePathKey(volumeId, bucketId, toParentObjectId, pathInfo.getLeafNodeName()),
        fromKeyValue.toBuilder()
            .setKeyName(pathInfo.getLeafNodeName())
            .setParentObjectID(toParentObjectId)
            .setUpdateID(trxnLogIndex)
            .build(),
        missingParentInfos, replacedKey, replacedKey == null ? 0 : sumBlockLengths(replacedKey));
    return () -> renameObject(prepared, fromKeyName, ozoneManager, omResponse, trxnLogIndex);
  }

  /**
   * Checks the generation that the request expects of the destination, where
   * {@link OzoneConsts#EXPECTED_GEN_CREATE_IF_ABSENT} stands for a destination that does not exist.
   */
  private static void validateExpectedToKeyGeneration(RenameKeyRequest renameKeyRequest, OmKeyInfo toKeyValue)
      throws OMException {
    if (!renameKeyRequest.hasExpectedToKeyGeneration()) {
      return;
    }
    long expectedGeneration = renameKeyRequest.getExpectedToKeyGeneration();
    if (expectedGeneration == OzoneConsts.EXPECTED_GEN_CREATE_IF_ABSENT) {
      if (toKeyValue != null) {
        throw new OMException("Key already exists " + renameKeyRequest.getToKeyName(), KEY_ALREADY_EXISTS);
      }
    } else if (toKeyValue == null || toKeyValue.getUpdateID() != expectedGeneration) {
      throw new OMException("Destination " + renameKeyRequest.getToKeyName() + " does not have the expected"
          + " generation " + expectedGeneration, ATOMIC_WRITE_CONFLICT);
    }
  }

  /**
   * Phase 2 (under the bucket write lock): re-checks the source resolved in Phase 1, then publishes the bucket quota,
   * when directories are created or a file is replaced, and the directory and file table cache entries.
   */
  private OMClientResponse renameObject(PreparedObjectRename prepared, String fromKeyName, OzoneManager ozoneManager,
      OMResponse.Builder omResponse, long trxnLogIndex) throws IOException {
    final OMMetadataManager omMetadataManager = ozoneManager.getMetadataManager();
    final Table<String, OmKeyInfo> keyTable = omMetadataManager.getKeyTable(getBucketLayout());
    final String volumeName = prepared.toKeyValue.getVolumeName();
    final String bucketName = prepared.toKeyValue.getBucketName();

    // Same re-check as in the file system rename: unreachable under serial apply, kept as a cheap point lookup.
    if (!keyTable.isExist(prepared.dbFromKey)) {
      throw new OMException("Key not found " + fromKeyName, KEY_NOT_FOUND);
    }

    final int numMissingParents = prepared.missingParentInfos.size();
    OmBucketInfo omBucketInfo = null;
    if (numMissingParents > 0 || prepared.replacedKey != null) {
      omBucketInfo = getBucketInfoForUpdate(omMetadataManager, volumeName, bucketName);
      if (numMissingParents > 0) {
        checkBucketQuotaInNamespace(omBucketInfo, numMissingParents);
        omBucketInfo.incrUsedNamespace(numMissingParents);
      }
      if (prepared.replacedKey != null) {
        // Releases quota as key delete does: an empty key has no blocks to reclaim.
        boolean isKeyNonEmpty = !OmKeyInfo.isKeyEmpty(prepared.replacedKey);
        omBucketInfo.decrUsedBytes(prepared.quotaReleased, isKeyNonEmpty);
        omBucketInfo.decrUsedNamespace(1L, isKeyNonEmpty);
      }
      omMetadataManager.getBucketTable().addCacheEntry(
          omMetadataManager.getBucketKey(volumeName, bucketName), omBucketInfo, trxnLogIndex);
    }

    OMFileRequest.addDirectoryTableCacheEntries(omMetadataManager, prepared.volumeId, prepared.bucketId,
        trxnLogIndex, prepared.missingParentInfos, null);
    keyTable.addCacheEntry(new CacheKey<>(prepared.dbFromKey), CacheValue.get(trxnLogIndex));
    keyTable.addCacheEntry(new CacheKey<>(prepared.dbToKey), CacheValue.get(trxnLogIndex, prepared.toKeyValue));

    // As key create counts the directories it creates, and key delete the file it removes.
    ozoneManager.getMetrics().incNumKeys(numMissingParents);
    if (prepared.replacedKey != null) {
      ozoneManager.getMetrics().decNumKeys();
    }

    return new OMObjectRenameResponseWithFSO(
        omResponse.setRenameKeyResponse(RenameKeyResponse.newBuilder()).build(), prepared.dbFromKey,
        prepared.dbToKey, prepared.toKeyValue, prepared.volumeId, prepared.bucketId, prepared.missingParentInfos,
        prepared.replacedKey, omBucketInfo == null ? null : omBucketInfo.copyObject(), getBucketLayout());
  }

  /**
   * Phase 1 output, consumed by {@link #renameObject} under the bucket write lock: the file table keys of the
   * source and the destination, the file as it is stored at the destination, the parent directories to create, and
   * the destination file that is replaced, if any, with the quota that it releases.
   */
  private static final class PreparedObjectRename {
    private final long volumeId;
    private final long bucketId;
    private final String dbFromKey;
    private final String dbToKey;
    private final OmKeyInfo toKeyValue;
    private final List<OmDirectoryInfo> missingParentInfos;
    private final OmKeyInfo replacedKey;
    private final long quotaReleased;

    @SuppressWarnings("checkstyle:ParameterNumber")
    PreparedObjectRename(long volumeId, long bucketId, String dbFromKey, String dbToKey, OmKeyInfo toKeyValue,
        List<OmDirectoryInfo> missingParentInfos, OmKeyInfo replacedKey, long quotaReleased) {
      this.volumeId = volumeId;
      this.bucketId = bucketId;
      this.dbFromKey = dbFromKey;
      this.dbToKey = dbToKey;
      this.toKeyValue = toKeyValue;
      this.missingParentInfos = missingParentInfos;
      this.replacedKey = replacedKey;
      this.quotaReleased = quotaReleased;
    }
  }
}
