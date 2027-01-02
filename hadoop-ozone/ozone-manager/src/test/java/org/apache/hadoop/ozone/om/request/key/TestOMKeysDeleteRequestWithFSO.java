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

import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type.DeleteKeys;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.file.OMFileRequest;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyError;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyEntry;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RequestSource;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.rocksdb.RocksDBException;

/**
 * Class tests OMKeysDeleteRequestWithFSO.
 */
public class TestOMKeysDeleteRequestWithFSO extends TestOMKeysDeleteRequest {

  private static final int KEY_COUNT = 3;

  @Override
  @ParameterizedTest
  @MethodSource("requestSourceType")
  public void testKeysDeleteRequest(RequestSource sourceType) throws Exception {

    createPreRequisites(sourceType);
    OmKeysDeleteRequestWithFSO omKeysDeleteRequest =
        new OmKeysDeleteRequestWithFSO(getOmRequest(),
            getBucketLayout());
    checkDeleteKeysResponse(omKeysDeleteRequest, sourceType);

  }

  @Override
  @ParameterizedTest
  @MethodSource("requestSourceType")
  public void testKeysDeleteRequestFail(RequestSource sourceType) throws Exception {
    createPreRequisites(sourceType);
    setOmRequest(getOmRequest().toBuilder().setDeleteKeysRequest(
        OzoneManagerProtocolProtos.DeleteKeysRequest.newBuilder()
            .setSourceType(sourceType)
            .setDeleteKeys(OzoneManagerProtocolProtos.DeleteKeyArgs
                .newBuilder()
                .setBucketName(bucketName)
                .setVolumeName(volumeName)
                .addAllKeys(getDeleteKeyList())
                .addKeys("dummy")))
        .build());

    OmKeysDeleteRequestWithFSO omKeysDeleteRequest =
        new OmKeysDeleteRequestWithFSO(getOmRequest(),
            getBucketLayout());
    checkDeleteKeysResponseForFailure(omKeysDeleteRequest, Status.PARTIAL_DELETE, sourceType);
  }

  @Test
  @Override
  public void testUpdateIDCountMatchKeyCount() throws Exception {

    createPreRequisites();

    // Add a key which not exist, which causes batch delete to fail.
    // updateID of every deleteKeyList is same 1L.
    List<Long> updateIDList = new ArrayList<>(KEY_COUNT);
    updateIDList.forEach(id -> id = 1L);
    OMRequest omRequest = getOmRequest().toBuilder()
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder()
            .setDeleteKeys(DeleteKeyArgs.newBuilder()
                .setBucketName(bucketName).setVolumeName(volumeName)
                .addAllKeys(getDeleteKeyList()).addAllUpdateIDs(updateIDList))).build();

    OmKeysDeleteRequestWithFSO omKeysDeleteRequest =
        new OmKeysDeleteRequestWithFSO(omRequest, getBucketLayout());
    checkDeleteKeysResponse(omKeysDeleteRequest);
  }

  @Test
  void testDirectoryReadFailureAbortsBatch() throws Exception {
    createPreRequisites();
    Table<String, OmDirectoryInfo> directories = spy(omMetadataManager.getDirectoryTable());
    when(omMetadataManager.getDirectoryTable()).thenReturn(directories);
    doThrow(new RocksDatabaseException("Directory scan failed", new RocksDBException("Read failed")))
        .when(directories).iterator(anyString());
    OMRequest.Builder request = getOmRequest().toBuilder();
    request.getDeleteKeysRequestBuilder().getDeleteKeysBuilder().clearKeys()
        .addEntries(KeyEntry.newBuilder().setKey("dir0/file0"))
        .addEntries(KeyEntry.newBuilder().setKey("dir1/"))
        .addEntries(KeyEntry.newBuilder().setKey("dir2/file2").setExpectedETag("*"));
    OMKeysDeleteRequest delete = getOmKeysDeleteRequest(request.build());

    OzoneManagerProtocolProtos.OMResponse response = delete.validateAndUpdateCache(ozoneManager, 100L).getOMResponse();

    assertEquals(Status.METADATA_ERROR, response.getStatus());
    assertEquals(0, response.getDeleteKeysResponse().getErrorsCount());
    assertNotNull(delete.getOmKeyInfo(ozoneManager, omMetadataManager, volumeName, bucketName, "dir0/file0"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testMixedDeletePreservesNonEmptyDirectory(boolean denyConditionalKey) throws Exception {
    createPreRequisites();
    if (denyConditionalKey) {
      OMException denied = new OMException("Denied", OMException.ResultCodes.PERMISSION_DENIED);
      failAclChecks(Collections.singletonMap("dir1/file1", denied));
    }
    OMRequest.Builder request = getOmRequest().toBuilder();
    request.getDeleteKeysRequestBuilder().getDeleteKeysBuilder().clearKeys()
        .addEntries(KeyEntry.newBuilder().setKey("dir0/"))
        .addEntries(KeyEntry.newBuilder().setKey("dir1/file1").setExpectedETag("expected"));
    OMRequest checked = preExecute(getOmKeysDeleteRequest(request.build()));
    OMKeysDeleteRequest delete = getOmKeysDeleteRequest(checked);

    OzoneManagerProtocolProtos.OMResponse response = delete.validateAndUpdateCache(ozoneManager, 100L).getOMResponse();

    assertEquals(Status.PARTIAL_DELETE, response.getStatus());
    assertEquals(2, response.getDeleteKeysResponse().getErrorsCount());
    assertEquals("DIRECTORY_NOT_EMPTY", response.getDeleteKeysResponse().getErrors(0).getErrorCode());
    if (denyConditionalKey) {
      assertEquals("ACCESS_DENIED", response.getDeleteKeysResponse().getErrors(1).getErrorCode());
    }
    assertNotNull(delete.getOmKeyInfo(ozoneManager, omMetadataManager, volumeName, bucketName, "dir0/file0"));
  }

  @ParameterizedTest
  @CsvSource({"child, false, current, OK", "child, true, current, OK", "child, false, stale, PARTIAL_DELETE",
      "' ', false, current, OK", "' ', true, current, OK"})
  void testMixedDeleteChildBeforeParent(String leaf, boolean unflushed, String eTag, Status expectedStatus)
      throws Exception {
    long dirId = addParents("parent/dir");
    String childPath = "parent/dir/" + leaf;
    OmKeyInfo child = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, leaf, replicationConfig)
        .setParentObjectID(dirId).setObjectID(dirId + 1).addMetadata(OzoneConsts.ETAG, "current").build();
    String fileKey = OMRequestTestUtils.addFileToKeyTable(false, unflushed, leaf, child, -1, 50L, omMetadataManager);
    if (unflushed) {
      // addFileToKeyTable always writes to RocksDB. Keep only the cached entry.
      omMetadataManager.getFileTable().delete(fileKey);
    }
    DeleteKeyArgs.Builder keys = DeleteKeyArgs.newBuilder().setVolumeName(volumeName).setBucketName(bucketName)
        .addEntries(KeyEntry.newBuilder().setKey(childPath).setExpectedETag(eTag))
        .addEntries(KeyEntry.newBuilder().setKey("parent/dir/"))
        .addEntries(KeyEntry.newBuilder().setKey("parent/"));
    OMRequest request = OMRequest.newBuilder().setClientId(UUID.randomUUID().toString()).setCmdType(DeleteKeys)
        .setS3Authentication(S3Authentication.getDefaultInstance())
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder().setDeleteKeys(keys)).build();
    OMKeysDeleteRequest delete = getOmKeysDeleteRequest(request);

    OzoneManagerProtocolProtos.OMResponse response = delete.validateAndUpdateCache(ozoneManager, 100L).getOMResponse();

    assertEquals(expectedStatus, response.getStatus());
    verify(omMetadataManager, times(1)).getCachedChildren(anySet());
    if (expectedStatus == Status.OK) {
      assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(fileKey));
      assertNull(delete.getOmKeyInfo(ozoneManager, omMetadataManager, volumeName, bucketName, "parent/"));
      assertEquals(3, ozoneManager.getMetrics().getNumKeyDeletes());
    } else {
      assertEquals(3, response.getDeleteKeysResponse().getErrorsCount());
      assertNotNull(delete.getOmKeyInfo(ozoneManager, omMetadataManager, volumeName, bucketName, childPath));
    }
  }

  /** A wildcard asks whether a file exists. A directory is not a file, so neither it nor its children are deleted. */
  @Test
  void testWildcardETagDoesNotDeleteDirectory() throws Exception {
    createPreRequisites();
    OMRequest.Builder request = getOmRequest().toBuilder();
    request.getDeleteKeysRequestBuilder().getDeleteKeysBuilder().clearKeys()
        .addEntries(KeyEntry.newBuilder().setKey("dir0").setExpectedETag("*"))
        .addEntries(KeyEntry.newBuilder().setKey("dir1/").setExpectedETag("*"));
    OMKeysDeleteRequest delete = getOmKeysDeleteRequest(request.build());

    OzoneManagerProtocolProtos.OMResponse response = delete.validateAndUpdateCache(ozoneManager, 100L).getOMResponse();

    assertEquals(Status.PARTIAL_DELETE, response.getStatus());
    assertThat(response.getDeleteKeysResponse().getErrorsList())
        .extracting(DeleteKeyError::getKey, DeleteKeyError::getErrorCode)
        .containsExactlyInAnyOrder(tuple("dir0", "ETAG_NOT_AVAILABLE"), tuple("dir1/", "ETAG_NOT_AVAILABLE"));
    verify(omMetadataManager, times(0)).getCachedChildren(anySet());
    for (String key : Arrays.asList("dir0/", "dir0/file0", "dir1/", "dir1/file1")) {
      assertNotNull(delete.getOmKeyInfo(ozoneManager, omMetadataManager, volumeName, bucketName, key), key);
    }
  }

  @ParameterizedTest
  @CsvSource({"ZDU, ETAG_NOT_AVAILABLE", "S3_DIRECTORY_MARKER, KEY_NOT_FOUND"})
  void testReplayS3BatchDeleteOfImplicitDirectory(OzoneManagerVersion loggedVersion, String expectedError)
      throws Exception {
    createPreRequisites();
    OMRequest.Builder request = getOmRequest().toBuilder().setS3Authentication(S3Authentication.getDefaultInstance());
    request.getLayoutVersionBuilder().setVersion(loggedVersion.serialize());
    request.getDeleteKeysRequestBuilder().getDeleteKeysBuilder().clearKeys()
        .addEntries(KeyEntry.newBuilder().setKey("dir0/").setExpectedETag("*"));

    OMResponse response = getOmKeysDeleteRequest(request.build()).validateAndUpdateCache(ozoneManager, 100L)
        .getOMResponse();
    assertThat(response.getDeleteKeysResponse().getErrorsList()).extracting(DeleteKeyError::getErrorCode)
        .containsExactly(expectedError);
    assertNotNull(getFileStatus("dir0/file0"));
  }

  @Test
  void testConditionalDeleteScansCachesOnce() throws Exception {
    addChild(addParents("a/b/c"), false, 50L);
    Table<String, OmDirectoryInfo> directories = spy(omMetadataManager.getDirectoryTable());
    when(omMetadataManager.getDirectoryTable()).thenReturn(directories);

    // Checks run in request order, so a/ is checked while a/b/ still exists.
    OMResponse response = deleteEntries(KeyEntry.newBuilder().setKey("a/"),
        KeyEntry.newBuilder().setKey("a/b/c/child").setExpectedETag("current"),
        KeyEntry.newBuilder().setKey("a/b/c/"), KeyEntry.newBuilder().setKey("a/b/"));

    verify(directories, times(1)).cacheIterator();
    assertEquals(Status.PARTIAL_DELETE, response.getStatus());
    assertThat(response.getDeleteKeysResponse().getErrorsList())
        .extracting(DeleteKeyError::getIndex, DeleteKeyError::getErrorCode)
        .containsExactly(tuple(0, "DIRECTORY_NOT_EMPTY"));
    assertNotNull(getFileStatus("a/"));
    for (String key : Arrays.asList("a/b/", "a/b/c/", "a/b/c/child")) {
      assertNull(getFileStatus(key), key);
    }
  }

  /** The caches are scanned up front only if the request checks more than one directory. */
  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void testDirectoryBeforeItsOnlyChildIsNotEmpty(boolean unflushed, boolean deleteParent) throws Exception {
    String childKey = addChild(addParents("parent/dir"), unflushed, 50L);
    if (unflushed) {
      // A child that is not flushed yet exists only in the table cache.
      omMetadataManager.getFileTable().delete(childKey);
    }
    List<KeyEntry.Builder> entries = new ArrayList<>();
    entries.add(KeyEntry.newBuilder().setKey("parent/dir/"));
    entries.add(KeyEntry.newBuilder().setKey("parent/dir/child").setExpectedETag("current"));
    if (deleteParent) {
      entries.add(KeyEntry.newBuilder().setKey("parent/"));
    }

    OMResponse response = deleteEntries(entries.toArray(new KeyEntry.Builder[0]));

    verify(omMetadataManager, times(deleteParent ? 1 : 0)).getCachedChildren(anySet());
    assertEquals(Status.PARTIAL_DELETE, response.getStatus());
    assertThat(response.getDeleteKeysResponse().getErrorsList())
        .extracting(DeleteKeyError::getKey, DeleteKeyError::getErrorCode)
        .containsExactlyElementsOf(deleteParent
            ? List.of(tuple("parent/dir/", "DIRECTORY_NOT_EMPTY"), tuple("parent/", "DIRECTORY_NOT_EMPTY"))
            : List.of(tuple("parent/dir/", "DIRECTORY_NOT_EMPTY")));
    assertNotNull(getFileStatus("parent/dir/"));
    assertNull(getFileStatus("parent/dir/child"));
  }

  @Test
  void testUnflushedChildWithStaleETagKeepsParents() throws Exception {
    String childKey = addChild(addParents("parent/dir"), true, 50L);
    // Only the table cache has the child, so the DB cannot hide a wrong removal from the cached children.
    omMetadataManager.getFileTable().delete(childKey);

    OMResponse response = deleteEntries(KeyEntry.newBuilder().setKey("parent/dir/child").setExpectedETag("stale"),
        KeyEntry.newBuilder().setKey("parent/dir/"), KeyEntry.newBuilder().setKey("parent/"));

    assertEquals(Status.PARTIAL_DELETE, response.getStatus());
    assertThat(response.getDeleteKeysResponse().getErrorsList())
        .extracting(DeleteKeyError::getKey, DeleteKeyError::getErrorCode)
        .containsExactly(tuple("parent/dir/child", "ETAG_MISMATCH"), tuple("parent/dir/", "DIRECTORY_NOT_EMPTY"),
            tuple("parent/", "DIRECTORY_NOT_EMPTY"));
    assertNotNull(getFileStatus("parent/dir/child"));
  }

  @Test
  void testRepeatedDirectoryScansCachesOnce() throws Exception {
    addChild(addParents("dir"), false, 50L);

    OMResponse response = deleteEntries(KeyEntry.newBuilder().setKey("dir/"), KeyEntry.newBuilder().setKey("dir/"),
        KeyEntry.newBuilder().setKey("dir/child").setExpectedETag("current"));

    verify(omMetadataManager, times(1)).getCachedChildren(anySet());
    assertThat(response.getDeleteKeysResponse().getErrorsList())
        .extracting(DeleteKeyError::getIndex, DeleteKeyError::getErrorCode)
        .containsExactly(tuple(0, "DIRECTORY_NOT_EMPTY"), tuple(1, "DIRECTORY_NOT_EMPTY"));
  }

  @Test
  void testConditionalDeleteOfChildEvictedFromCache() throws Exception {
    String childKey = addChild(addParents("parent/dir"), true, 1L);
    Table<String, OmKeyInfo> files = omMetadataManager.getFileTable();
    // Simulate double buffer eviction after the scan but before the request deletes parent/dir/child.
    doAnswer(invocation -> {
      Object children = invocation.callRealMethod();
      files.cleanupCache(Collections.singletonList(1L));
      GenericTestUtils.waitFor(() -> files.getCacheValue(new CacheKey<>(childKey)) == null, 10, 10_000);
      return children;
    }).when(omMetadataManager).getCachedChildren(anySet());

    OMResponse response = deleteEntries(
        KeyEntry.newBuilder().setKey("parent/dir/child").setExpectedETag("current"),
        KeyEntry.newBuilder().setKey("parent/dir/"), KeyEntry.newBuilder().setKey("parent/"));

    // Without the scan, the eviction above would never happen.
    verify(omMetadataManager, times(1)).getCachedChildren(anySet());
    assertEquals(Status.OK, response.getStatus());
    for (String key : Arrays.asList("parent/dir/child", "parent/dir/", "parent/")) {
      assertNull(getFileStatus(key), key);
    }
  }

  @Test
  public void testDuplicatePathsReleaseQuotaOnce() throws Exception {
    createPreRequisites();
    DeleteKeyArgs keys = getOmRequest().getDeleteKeysRequest().getDeleteKeys();
    OMRequest request = getOmRequest().toBuilder()
        .setDeleteKeysRequest(getOmRequest().getDeleteKeysRequest().toBuilder()
            .setDeleteKeys(keys.toBuilder().clearKeys()
                .addKeys("dir0/file0").addKeys("dir0//file0").addKeys("/dir0/file0")
                .addKeys("dir1/").addKeys("/dir1"))).build();
    checkDuplicateKeysReleaseQuotaOnce(request, 2);
  }

  @Test
  public void testS3RequestKeepsNonEmptyDirectories() throws Exception {
    addFile("a/b", "file");

    OMResponse response = deleteKeys(true, "a/", "a/b/");

    assertEquals(Status.OK, response.getStatus());
    DeleteKeysResponse deleteKeysResponse = response.getDeleteKeysResponse();
    assertThat(deleteKeysResponse.getUnDeletedKeys().getKeysList()).isEmpty();
    assertThat(deleteKeysResponse.getErrorsList()).isEmpty();
    for (String key : Arrays.asList("a/", "a/b/", "a/b/file")) {
      assertNotNull(getFileStatus(key), key);
    }
  }

  @Test
  public void testS3BatchRetainsMarkedChildDirectory() throws Exception {
    addFile("a/b", "file");
    OmDirectoryInfo dir = getFileStatus("a/b/").getKeyInfo().toDirectoryInfoBuilder().setOwner("owner").build();
    OmDirectoryInfo marker = dir.toBuilder().addAllMetadata(Map.of(OzoneConsts.ETAG, OzoneConsts.EMPTY_OBJECT_ETAG))
        .build();
    String dbKey = OMRequestTestUtils.addDirKeyToDirTable(true, marker, volumeName, bucketName, 60L, omMetadataManager);
    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    long namespace = omMetadataManager.getBucketTable().get(bucketKey).getUsedNamespace();

    assertEquals(Status.OK, deleteKeys(true, "a/", "a/b/").getStatus());

    OmDirectoryInfo expected = dir.toBuilder().setUpdateID(100L).build();
    assertEquals(expected, omMetadataManager.getDirectoryTable().get(dbKey));
    assertEquals(expected, omMetadataManager.getDirectoryTable().getSkipCache(dbKey));
    assertEquals(namespace, omMetadataManager.getBucketTable().get(bucketKey).getUsedNamespace());
    assertEquals(0, omMetrics.getNumKeys());
    assertNotNull(getFileStatus("a/b/file"));
  }

  @Test
  public void testNonS3RequestDeletesDirectoryRecursively() throws Exception {
    addFile("a/b", "file");

    OMResponse response = deleteKeys(false, "a/");

    assertEquals(Status.OK, response.getStatus());
    for (String key : Arrays.asList("a/", "a/b/", "a/b/file")) {
      assertNull(getFileStatus(key), key);
    }
  }

  @Test
  public void testS3RequestDeletesDirectoriesEmptiedByTheRequest() throws Exception {
    addFile("a/b", "file");

    // Use S3 listing order to verify that OM deletes a/b/ before checking whether a/ is empty.
    OMResponse response = deleteKeys(true, "a/", "a/b/", "a/b/file");

    assertEquals(Status.OK, response.getStatus());
    for (String key : Arrays.asList("a/", "a/b/", "a/b/file")) {
      assertNull(getFileStatus(key), key);
    }
  }

  @Test
  public void testS3RequestDeletesFileWithoutDirectories() throws Exception {
    addFile("a/b", "file");

    OMResponse response = deleteKeys(true, "a/b/file");

    assertEquals(Status.OK, response.getStatus());
    assertNull(getFileStatus("a/b/file"));
    assertNotNull(getFileStatus("a/b/"));
  }

  @Test
  public void testS3RequestKeepsDirectoryWithUnflushedChild() throws Exception {
    long parentId = addParents("p");
    OmDirectoryInfo subDir = OMRequestTestUtils.createOmDirectoryInfo("d", parentId + 1, parentId);
    String subDirKey =
        OMRequestTestUtils.addDirKeyToDirTable(false, subDir, volumeName, bucketName, 1L, omMetadataManager);
    OmKeyInfo file = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, "file", replicationConfig)
        .setObjectID(parentId + 2).setParentObjectID(parentId).build();
    long volumeId = omMetadataManager.getVolumeId(volumeName);
    long bucketId = omMetadataManager.getBucketId(volumeName, bucketName);
    String fileKey = omMetadataManager.getOzonePathKey(volumeId, bucketId, parentId, "file");
    omMetadataManager.getFileTable().addCacheEntry(fileKey, file, 1L);
    assertEquals(Map.of(parentId, Set.of(file.getObjectID())), omMetadataManager.getCachedChildren(Set.of(parentId)));

    OMResponse response = deleteKeys(true, "p/", "p/d/");

    assertEquals(Status.OK, response.getStatus());
    assertEquals(1, ozoneManager.getMetrics().getNumKeyDeletes());
    String parentKey = omMetadataManager.getOzonePathKey(volumeId, bucketId, bucketId, "p");
    assertNotNull(omMetadataManager.getDirectoryTable().getSkipCache(parentKey));
    assertNull(omMetadataManager.getDirectoryTable().getSkipCache(subDirKey));
    assertNotNull(getFileStatus("p/"));
    assertNotNull(getFileStatus("p/file"));
    assertNull(getFileStatus("p/d/"));
  }

  @Test
  public void testS3RequestDeletesParentOfSubdirectoryEvictedFromCache() throws Exception {
    long parentId = addParents("p");
    OmDirectoryInfo subDir = OMRequestTestUtils.createOmDirectoryInfo("d", parentId + 1, parentId);
    String subDirKey =
        OMRequestTestUtils.addDirKeyToDirTable(true, subDir, volumeName, bucketName, 1L, omMetadataManager);
    Table<String, OmDirectoryInfo> dirTable = omMetadataManager.getDirectoryTable();
    // Simulate double buffer eviction after the scan but before the request deletes p/d/.
    doAnswer(invocation -> {
      Object children = invocation.callRealMethod();
      dirTable.cleanupCache(Collections.singletonList(1L));
      GenericTestUtils.waitFor(() -> dirTable.getCacheValue(new CacheKey<>(subDirKey)) == null, 10, 10_000);
      return children;
    }).when(omMetadataManager).getCachedChildren(anySet());

    OMResponse response = deleteKeys(true, "p/", "p/d/");

    assertEquals(Status.OK, response.getStatus());
    assertNull(getFileStatus("p/d/"));
    assertNull(getFileStatus("p/"));
  }

  private long addParents(String path) throws Exception {
    when(ozoneManager.getDefaultReplicationConfig()).thenReturn(replicationConfig);
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    return OMRequestTestUtils.addParentsToDirTable(volumeName, bucketName, path, omMetadataManager);
  }

  private void addFile(String parentDir, String fileName) throws Exception {
    long parentId = addParents(parentDir);
    OmKeyInfo file = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, fileName, replicationConfig)
        .setObjectID(parentId + 1).setParentObjectID(parentId).build();
    OMRequestTestUtils.addFileToKeyTable(false, false, fileName, file, -1, 50, omMetadataManager);
  }

  private String addChild(long parentId, boolean addToCache, long trxnLogIndex) throws Exception {
    OmKeyInfo child = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, "child", replicationConfig)
        .setParentObjectID(parentId).setObjectID(parentId + 1).addMetadata(OzoneConsts.ETAG, "current").build();
    return OMRequestTestUtils.addFileToKeyTable(false, addToCache, "child", child, -1, trxnLogIndex, omMetadataManager);
  }

  private OMResponse deleteEntries(KeyEntry.Builder... entries) {
    DeleteKeyArgs.Builder keys = DeleteKeyArgs.newBuilder().setVolumeName(volumeName).setBucketName(bucketName);
    for (KeyEntry.Builder entry : entries) {
      keys.addEntries(entry);
    }
    OMRequest request = OMRequest.newBuilder().setClientId(UUID.randomUUID().toString()).setCmdType(DeleteKeys)
        .setS3Authentication(S3Authentication.getDefaultInstance())
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder().setDeleteKeys(keys)).build();
    return getOmKeysDeleteRequest(request).validateAndUpdateCache(ozoneManager, 100L).getOMResponse();
  }

  private OMResponse deleteKeys(boolean s3, String... keys) throws Exception {
    OMRequest.Builder request = OMRequest.newBuilder().setClientId(UUID.randomUUID().toString()).setCmdType(DeleteKeys)
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder()
            .setDeleteKeys(DeleteKeyArgs.newBuilder()
                .setVolumeName(volumeName).setBucketName(bucketName).addAllKeys(Arrays.asList(keys))));
    if (s3) {
      request.setS3Authentication(S3Authentication.getDefaultInstance());
      request.getLayoutVersionBuilder().setVersion(OzoneManagerVersion.S3_DIRECTORY_MARKER.serialize());
    }
    OMClientResponse response = getOmKeysDeleteRequest(request.build()).validateAndUpdateCache(ozoneManager, 100L);
    try (BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation()) {
      response.checkAndUpdateDB(omMetadataManager, batchOperation);
      omMetadataManager.getStore().commitBatchOperation(batchOperation);
    }
    return response.getOMResponse();
  }

  private OzoneFileStatus getFileStatus(String keyName) throws IOException {
    return OMFileRequest.getOMKeyInfoIfExists(omMetadataManager, volumeName, bucketName, keyName, 0, replicationConfig);
  }

  @Override
  protected void createPreRequisites() throws Exception {
    createPreRequisites(RequestSource.USER);
  }

  @Override
  protected OMKeysDeleteRequest getOmKeysDeleteRequest(OMRequest request) {
    return new OmKeysDeleteRequestWithFSO(request, getBucketLayout());
  }

  @Override
  protected long expectedNamespaceReleasedOnPartialDelete() {
    // Only the leaf files sit under the shared parent directory created by createPreRequisites.
    return 3L;
  }

  @Override
  protected void createPreRequisites(RequestSource sourceType) throws Exception {
    // Directories are read back through getOMKeyInfoIfExists, which stamps them with the OM
    // default; without it they cannot be written to the deleted directory table.
    when(ozoneManager.getDefaultReplicationConfig()).thenReturn(replicationConfig);
    setDeleteKeyList(new ArrayList<>());
    // Add volume, bucket and key entries to OM DB.
    OMRequestTestUtils
        .addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager,
            getBucketLayout());

    OzoneManagerProtocolProtos.DeleteKeyArgs.Builder deleteKeyArgs =
        OzoneManagerProtocolProtos.DeleteKeyArgs.newBuilder()
            .setBucketName(bucketName).setVolumeName(volumeName);

    // 3 dirs with files inside each dir

    for (int i = 0; i < KEY_COUNT; i++) {
      String dir = "dir" + i;
      String file = "file" + i;
      long parentId = OMRequestTestUtils
          .addParentsToDirTable(volumeName, bucketName, dir, omMetadataManager);

      OmKeyInfo omKeyInfo =
          OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, dir + "/" + file, replicationConfig)
              .setObjectID(parentId + 1L)
              .setParentObjectID(parentId)
              .setUpdateID(100L)
              .build();
      omKeyInfo.setKeyName(file);
      OMRequestTestUtils
          .addFileToKeyTable(false, false, file, omKeyInfo, -1, 50,
              omMetadataManager);

      // adding only top level dirs is enough.
      deleteKeyArgs.addKeys(dir + "/");
      getDeleteKeyList().add(dir + "/");
    }

    setOmRequest(OzoneManagerProtocolProtos.OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString()).setCmdType(DeleteKeys)
        .setDeleteKeysRequest(
            OzoneManagerProtocolProtos.DeleteKeysRequest
                .newBuilder()
                .setSourceType(sourceType)
                .setDeleteKeys(deleteKeyArgs)
                .build())
        .build());
  }

  @Override
  public BucketLayout getBucketLayout() {
    return BucketLayout.FILE_SYSTEM_OPTIMIZED;
  }
}
