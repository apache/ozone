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

import static org.apache.hadoop.ozone.OzoneConsts.DELETED_HSYNC_KEY;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.PARTIAL_DELETE;

import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleScanState;
import org.apache.hadoop.ozone.om.helpers.OzoneFSUtils;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.request.file.OMFileRequest;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.key.OMKeysDeleteResponseWithFSO;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles DeleteKeys request for FSO buckets.
 */
public class OmKeysDeleteRequestWithFSO extends OMKeysDeleteRequest {

  private static final Logger LOG = LoggerFactory.getLogger(OmKeysDeleteRequestWithFSO.class);

  public OmKeysDeleteRequestWithFSO(
      OzoneManagerProtocolProtos.OMRequest omRequest,
      BucketLayout bucketLayout) {
    super(omRequest, bucketLayout);
  }

  @Override
  protected OmKeyInfo getOmKeyInfo(
      OzoneManager ozoneManager, OMMetadataManager omMetadataManager,
      String volumeName, String bucketName, String keyName)
      throws IOException {
    OzoneFileStatus keyStatus = getOzoneKeyStatus(
        ozoneManager, omMetadataManager, volumeName, bucketName, keyName);
    return keyStatus != null ? keyStatus.getKeyInfo() : null;
  }

  @Override
  protected void addKeyToAppropriateList(List<OmKeyInfo> omKeyInfoList,
      OmKeyInfo omKeyInfo, List<OmKeyInfo> dirList, OzoneFileStatus keyStatus) {
    if (keyStatus.isDirectory()) {
      dirList.add(omKeyInfo);
    } else {
      omKeyInfoList.add(omKeyInfo);
    }
  }

  @Override
  protected OzoneFileStatus getOzoneKeyStatus(
      OzoneManager ozoneManager, OMMetadataManager omMetadataManager,
      String volumeName, String bucketName, String keyName) throws IOException {
    return OMFileRequest.getOMKeyInfoIfExists(omMetadataManager,
        volumeName, bucketName, keyName, 0,
        ozoneManager.getDefaultReplicationConfig());
  }

  @Override
  protected Pair<Long, Integer> markKeysAsDeletedInCache(
      OzoneManager ozoneManager, long trxnLogIndex, List<OmKeyInfo> omKeyInfoList, List<OmKeyInfo> dirList,
      List<OmKeyInfo> nonEmptyDirs, OMMetadataManager omMetadataManager, Map<String, OmKeyInfo> openKeyInfoMap)
      throws IOException {
    long quotaReleased = 0L;
    int emptyKeys = 0;
    // Mark all keys which can be deleted, in cache as deleted.
    for (int i = 0; i < omKeyInfoList.size(); i++) {
      final OmKeyInfo omKeyInfo = omKeyInfoList.get(i);

      final long volumeId = omMetadataManager.getVolumeId(
              omKeyInfo.getVolumeName());
      final long bucketId = omMetadataManager.getBucketId(
              omKeyInfo.getVolumeName(), omKeyInfo.getBucketName());
      final long parentId = omKeyInfo.getParentObjectID();
      final String fileName = omKeyInfo.getFileName();
      final String dbKey = omMetadataManager.getOzonePathKey(
          volumeId, bucketId, parentId, fileName);
      omMetadataManager.getKeyTable(getBucketLayout())
          .addCacheEntry(new CacheKey<>(dbKey),
              CacheValue.get(trxnLogIndex));
      emptyKeys += OmKeyInfo.isKeyEmpty(omKeyInfo) ? 1 : 0;
      final OmKeyInfo updatedOmKeyInfo = omKeyInfo.toBuilder()
          .setUpdateID(trxnLogIndex)
          .build();
      quotaReleased += sumBlockLengths(updatedOmKeyInfo);
      omKeyInfoList.set(i, updatedOmKeyInfo);

      // If omKeyInfo has hsync metadata, delete its corresponding open key as well
      final String hsyncClientId = updatedOmKeyInfo.getMetadata().get(OzoneConsts.HSYNC_CLIENT_ID);
      if (hsyncClientId != null) {
        final Table<String, OmKeyInfo> openKeyTable = omMetadataManager.getOpenKeyTable(getBucketLayout());
        final String dbOpenKey = omMetadataManager.getOpenFileName(
            volumeId, bucketId, parentId, fileName, hsyncClientId);
        final OmKeyInfo openKeyInfo = openKeyTable.get(dbOpenKey);
        if (openKeyInfo != null) {
          final OmKeyInfo updatedOpenKeyInfo = openKeyInfo.withMetadataMutations(
              metadata -> metadata.put(DELETED_HSYNC_KEY, "true"));
          openKeyTable.addCacheEntry(dbOpenKey, updatedOpenKeyInfo, trxnLogIndex);
          // Add to the map of open keys to be deleted.
          openKeyInfoMap.put(dbOpenKey, updatedOpenKeyInfo);
        } else {
          LOG.warn("Potentially inconsistent DB state: open key not found with dbOpenKey '{}'", dbOpenKey);
        }
      }
    }

    if (dirList.isEmpty()) {
      return Pair.of(quotaReleased, emptyKeys);
    }

    // S3 has no directories, so a request of S3 Gateway, which is the one that carries S3 authentication, deletes a
    // directory only if the rest of the request leaves it empty. The files are marked above; check each subdirectory
    // before its parent, so that the parent sees it deleted as well.
    // An older OM deletes recursively, so do the same until finalization, as every OM has to apply a request alike.
    final boolean recursive = !getOmRequest().hasS3Authentication()
        || !ozoneManager.getVersionManager().isAllowed(OzoneManagerVersion.NON_RECURSIVE_DELETE_KEYS);
    if (!recursive) {
      dirList.sort(Comparator.comparingInt((OmKeyInfo dir) -> OzoneFSUtils.getFileCount(dir.getKeyName())).reversed());
    }
    // All directories are in the bucket of the request. Look it up and scan the table caches once for the whole
    // request, not once for each directory.
    final OmKeyInfo anyDir = dirList.get(0);
    final long volumeId = omMetadataManager.getVolumeId(anyDir.getVolumeName());
    final long bucketId = omMetadataManager.getBucketId(anyDir.getVolumeName(), anyDir.getBucketName());
    final Map<Long, Integer> cachedChildren = recursive ? null : OMFileRequest.countCachedChildren(omMetadataManager);
    // Mark directory keys.
    for (ListIterator<OmKeyInfo> dirs = dirList.listIterator(); dirs.hasNext();) {
      final OmKeyInfo dirInfo = dirs.next();
      if (!recursive && OMFileRequest.hasChildren(dirInfo, omMetadataManager, volumeId, bucketId, cachedChildren)) {
        dirs.remove();
        nonEmptyDirs.add(dirInfo);
        continue;
      }
      final long parentId = dirInfo.getParentObjectID();
      final String dirName = dirInfo.getFileName();

      final String dbDirKey = omMetadataManager.getOzonePathKey(
          volumeId, bucketId, parentId, dirName);
      if (!recursive) {
        // Once deleted, a directory that is in the cache no longer counts as a child of its parent.
        final CacheValue<OmDirectoryInfo> cached =
            omMetadataManager.getDirectoryTable().getCacheValue(new CacheKey<>(dbDirKey));
        if (cached != null && cached.getCacheValue() != null) {
          cachedChildren.merge(parentId, -1, Integer::sum);
        }
      }
      omMetadataManager.getDirectoryTable()
          .addCacheEntry(new CacheKey<>(dbDirKey),
            CacheValue.get(trxnLogIndex));

      final OmKeyInfo updatedDirInfo = dirInfo.toBuilder()
          .setUpdateID(trxnLogIndex)
          .build();
      quotaReleased += sumBlockLengths(updatedDirInfo);
      dirs.set(updatedDirInfo);
    }
    return Pair.of(quotaReleased, emptyKeys);
  }

  @Nonnull @Override
  protected OMClientResponse getOmClientResponse(OzoneManager ozoneManager,
      List<OmKeyInfo> omKeyInfoList, List<OmKeyInfo> dirList,
      OzoneManagerProtocolProtos.OMResponse.Builder omResponse,
      OzoneManagerProtocolProtos.DeleteKeyArgs.Builder unDeletedKeys,
      Map<String, ErrorInfo> keyToErrors,
      boolean deleteStatus, OmBucketInfo omBucketInfo, long volumeId, Map<String,
      OmKeyInfo> openKeyInfoMap, OmLifecycleScanState state) {
    OMClientResponse omClientResponse;
    List<OzoneManagerProtocolProtos.DeleteKeyError> deleteKeyErrors = new ArrayList<>();
    for (Map.Entry<String, ErrorInfo>  key : keyToErrors.entrySet()) {
      deleteKeyErrors.add(OzoneManagerProtocolProtos.DeleteKeyError.newBuilder()
          .setKey(key.getKey()).setErrorCode(key.getValue().getCode())
          .setErrorMsg(key.getValue().getMessage()).build());
    }
    omClientResponse = new OMKeysDeleteResponseWithFSO(omResponse
        .setDeleteKeysResponse(
            OzoneManagerProtocolProtos.DeleteKeysResponse.newBuilder()
                .setStatus(deleteStatus).setUnDeletedKeys(unDeletedKeys).addAllErrors(deleteKeyErrors))
        .setStatus(deleteStatus ? OK : PARTIAL_DELETE).setSuccess(deleteStatus)
        .build(), omKeyInfoList, dirList,
        omBucketInfo.copyObject(), volumeId, openKeyInfoMap, state);
    return omClientResponse;
  }
}
