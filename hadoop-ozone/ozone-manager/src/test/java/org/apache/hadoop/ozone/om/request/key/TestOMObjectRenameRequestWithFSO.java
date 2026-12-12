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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.RepeatedOmKeyInfo;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.file.OMFileRequest;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RenameKeyRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests S3 RenameObject in a FILE_SYSTEM_OPTIMIZED bucket.
 */
public class TestOMObjectRenameRequestWithFSO extends OMKeyRequestTests {
  private String fromKeyName;
  private String toKeyName;
  private String dbFromKey;
  private String dbToKey;
  private OmKeyInfo fromKeyInfo;
  private OmKeyInfo fromKeyParentInfo;
  private OmKeyInfo toKeyParentInfo;

  /** Creates the directories of the source and the destination, and the source file. */
  @BeforeEach
  public void createSource() throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());
    long bucketId = omMetadataManager.getBucketId(volumeName, bucketName);
    String fromKeyParentName = UUID.randomUUID().toString();
    String toKeyParentName = UUID.randomUUID().toString();
    fromKeyName = new Path(fromKeyParentName, "fromKey").toString();
    toKeyName = new Path(toKeyParentName, "toKey").toString();
    fromKeyParentInfo = getOmKeyInfo(fromKeyParentName).setParentObjectID(bucketId).build();
    toKeyParentInfo = getOmKeyInfo(toKeyParentName).setParentObjectID(bucketId).build();
    fromKeyInfo = getOmKeyInfo(fromKeyName).setParentObjectID(fromKeyParentInfo.getObjectID())
        .addMetadata(OzoneConsts.ETAG, "etag").build();
    OMRequestTestUtils.addDirKeyToDirTable(false, OMFileRequest.getDirectoryInfo(fromKeyParentInfo), volumeName,
        bucketName, txnLogId, omMetadataManager);
    OMRequestTestUtils.addDirKeyToDirTable(false, OMFileRequest.getDirectoryInfo(toKeyParentInfo), volumeName,
        bucketName, txnLogId, omMetadataManager);
    dbFromKey = getDbPathKey(fromKeyParentInfo.getObjectID(), "fromKey");
    dbToKey = getDbPathKey(toKeyParentInfo.getObjectID(), "toKey");
    addKeyToTable(fromKeyInfo);
  }

  @Test
  public void testReplacesExistingFile() throws Exception {
    OmKeyInfo toKeyInfo = getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).build();
    OMRequestTestUtils.addKeyLocationInfo(toKeyInfo, 0, 100);
    addKeyToTable(toKeyInfo);
    OmBucketInfo bucketBefore = getBucketInfo();
    long numKeysBefore = omMetrics.getNumKeys();

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(dbFromKey));
    OmKeyInfo renamed = omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey);
    assertEquals(fromKeyInfo.getObjectID(), renamed.getObjectID());
    assertEquals("toKey", renamed.getKeyName());
    assertEquals(toKeyParentInfo.getObjectID(), renamed.getParentObjectID());
    assertEquals(100L, renamed.getUpdateID());
    // S3 RenameObject keeps the last modified time of the object, and is not a change of the parent directories.
    assertEquals(fromKeyInfo.getModificationTime(), renamed.getModificationTime());
    assertParentModificationTimesUnchanged();

    // The replaced file is reclaimed and its quota is released, as when it is deleted.
    flush(response);
    RepeatedOmKeyInfo deleted = omMetadataManager.getDeletedTable().get(omMetadataManager.getOzoneDeletePathKey(
        OmUtils.getObjectIdFromTxId(omMetadataManager.getOmEpoch(), 100L),
        omMetadataManager.getOzoneKey(volumeName, bucketName, toKeyName)));
    assertThat(deleted.getOmKeyInfoList()).hasSize(1);
    assertEquals(toKeyInfo.getObjectID(), deleted.getOmKeyInfoList().get(0).getObjectID());
    assertTrue(deleted.getOmKeyInfoList().get(0).isDeletedKeyCommitted());
    OmBucketInfo bucketAfter = getBucketInfo();
    assertEquals(bucketBefore.getUsedBytes() - 100, bucketAfter.getUsedBytes());
    assertEquals(bucketBefore.getSnapshotUsedBytes() + 100, bucketAfter.getSnapshotUsedBytes());
    assertEquals(bucketBefore.getUsedNamespace() - 1, bucketAfter.getUsedNamespace());
    assertEquals(bucketBefore.getSnapshotUsedNamespace() + 1, bucketAfter.getSnapshotUsedNamespace());
    assertEquals(numKeysBefore - 1, omMetrics.getNumKeys());
  }

  @Test
  public void testReplacesEmptyFile() throws Exception {
    addKeyToTable(getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).build());
    OmBucketInfo bucketBefore = getBucketInfo();

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertEquals(fromKeyInfo.getObjectID(),
        omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey).getObjectID());
    // An empty file has no blocks to reclaim.
    flush(response);
    assertTrue(omMetadataManager.getDeletedTable().isEmpty());
    OmBucketInfo bucketAfter = getBucketInfo();
    assertEquals(bucketBefore.getUsedNamespace() - 1, bucketAfter.getUsedNamespace());
    assertEquals(bucketBefore.getSnapshotUsedNamespace(), bucketAfter.getSnapshotUsedNamespace());
  }

  /** Replacing a file does not need namespace, so it must not fail in a bucket that is over its quota. */
  @Test
  public void testReplacesFileInBucketOverNamespaceQuota() throws Exception {
    addKeyToTable(getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).build());
    updateBucket(bucket -> bucket.setQuotaInNamespace(1).setUsedNamespace(5));

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertEquals(4, getBucketInfo().getUsedNamespace());
  }

  @Test
  public void testCreatesMissingParentDirectories() throws Exception {
    String toKey = toKeyParentInfo.getKeyName() + "/a/b/toKey";
    OmBucketInfo bucketBefore = getBucketInfo();
    long numKeysBefore = omMetrics.getNumKeys();

    OMClientResponse response = rename(createRequest(fromKeyName, toKey), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    OmDirectoryInfo dirA = omMetadataManager.getDirectoryTable().get(getDbPathKey(toKeyParentInfo.getObjectID(), "a"));
    OmDirectoryInfo dirB = omMetadataManager.getDirectoryTable().get(getDbPathKey(dirA.getObjectID(), "b"));
    String dbRenamedKey = getDbPathKey(dirB.getObjectID(), "toKey");
    assertEquals(fromKeyInfo.getObjectID(),
        omMetadataManager.getKeyTable(getBucketLayout()).get(dbRenamedKey).getObjectID());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(dbFromKey));
    assertEquals(bucketBefore.getUsedNamespace() + 2, getBucketInfo().getUsedNamespace());
    assertEquals(numKeysBefore + 2, omMetrics.getNumKeys());
    assertParentModificationTimesUnchanged();

    // The response persists what the request applied to the table caches.
    flush(response);
    assertNotNull(omMetadataManager.getDirectoryTable()
        .getSkipCache(getDbPathKey(toKeyParentInfo.getObjectID(), "a")));
    assertNotNull(omMetadataManager.getDirectoryTable().getSkipCache(getDbPathKey(dirA.getObjectID(), "b")));
    assertNotNull(omMetadataManager.getKeyTable(getBucketLayout()).getSkipCache(dbRenamedKey));
    assertEquals(bucketBefore.getUsedNamespace() + 2, omMetadataManager.getBucketTable()
        .getSkipCache(omMetadataManager.getBucketKey(volumeName, bucketName)).getUsedNamespace());
  }

  @Test
  public void testFailsWhenNamespaceQuotaExceeded() throws Exception {
    updateBucket(bucket -> bucket.setQuotaInNamespace(1));

    OMClientResponse response = rename(
        createRequest(fromKeyName, toKeyParentInfo.getKeyName() + "/a/b/toKey"), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.QUOTA_EXCEEDED, response.getOMResponse().getStatus());
    assertUnchangedOnFailure();
    assertNull(omMetadataManager.getDirectoryTable().get(getDbPathKey(toKeyParentInfo.getObjectID(), "a")));
  }

  @Test
  public void testDestinationIsDirectory() throws Exception {
    OMRequestTestUtils.addDirKeyToDirTable(false, OMFileRequest.getDirectoryInfo(
        getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).build()), volumeName, bucketName,
        txnLogId, omMetadataManager);

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.NOT_A_FILE, response.getOMResponse().getStatus());
    assertUnchangedOnFailure();
  }

  @Test
  public void testFileInDestinationPath() throws Exception {
    addKeyToTable(getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).build());

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName + "/child"), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.NOT_A_FILE, response.getOMResponse().getStatus());
    assertUnchangedOnFailure();
  }

  /** Renamed to itself, so only the directory check can reject it. */
  @Test
  public void testSourceIsDirectory() throws Exception {
    String directory = fromKeyParentInfo.getKeyName();
    OMClientResponse response = rename(createRequest(directory, directory), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND, response.getOMResponse().getStatus());
    assertNotNull(omMetadataManager.getDirectoryTable().get(getDbPathKey(
        fromKeyParentInfo.getParentObjectID(), fromKeyParentInfo.getKeyName())));
  }

  /** Renaming a key to itself changes nothing, but the conditions on it as the destination still apply. */
  @Test
  public void testRenameToItself() throws Exception {
    OMRequest request = createRequest(fromKeyName, fromKeyName);

    OMClientResponse response = rename(expectToKeyGeneration(request, OzoneConsts.EXPECTED_GEN_CREATE_IF_ABSENT), 100L);
    assertEquals(OzoneManagerProtocolProtos.Status.KEY_ALREADY_EXISTS, response.getOMResponse().getStatus());

    response = rename(request, 101L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    flush(response);
    assertEquals(fromKeyInfo.getUpdateID(),
        omMetadataManager.getKeyTable(getBucketLayout()).get(dbFromKey).getUpdateID());
  }

  /**
   * A key that is overwritten keeps its object ID, so a writer that commits at the old name after the rename leaves
   * two keys with one object ID. They are still two keys, and renaming one to the other replaces it.
   */
  @Test
  public void testRenameToKeyWithSameObjectId() throws Exception {
    addKeyToTable(getOmKeyInfo(toKeyName).setObjectID(fromKeyInfo.getObjectID())
        .setParentObjectID(toKeyParentInfo.getObjectID()).setUpdateID(7L).build());

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(dbFromKey));
    assertEquals(100L, omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey).getUpdateID());
  }

  @Test
  public void testDestinationMustNotExist() throws Exception {
    OMRequest request = expectToKeyGeneration(createRequest(fromKeyName, toKeyName),
        OzoneConsts.EXPECTED_GEN_CREATE_IF_ABSENT);
    addKeyToTable(getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).build());

    OMClientResponse response = rename(request, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.KEY_ALREADY_EXISTS, response.getOMResponse().getStatus());
    assertUnchangedOnFailure();

    omMetadataManager.getKeyTable(getBucketLayout()).delete(dbToKey);
    response = rename(request, 101L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertEquals(fromKeyInfo.getObjectID(),
        omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey).getObjectID());
  }

  @Test
  public void testExpectedDestinationGeneration() throws Exception {
    OMRequest request = createRequest(fromKeyName, toKeyName);

    OMClientResponse response = rename(expectToKeyGeneration(request, 7L), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.ATOMIC_WRITE_CONFLICT, response.getOMResponse().getStatus());
    assertUnchangedOnFailure();

    addKeyToTable(getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).setUpdateID(7L).build());
    response = rename(expectToKeyGeneration(request, 8L), 101L);

    assertEquals(OzoneManagerProtocolProtos.Status.ATOMIC_WRITE_CONFLICT, response.getOMResponse().getStatus());
    assertUnchangedOnFailure();

    response = rename(expectToKeyGeneration(request, 7L), 102L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertEquals(fromKeyInfo.getObjectID(),
        omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey).getObjectID());
  }

  @Test
  public void testExpectedSourceETag() throws Exception {
    OMRequest request = createRequest(fromKeyName, toKeyName);

    OMClientResponse response = rename(expectETag(request, "other"), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.ETAG_MISMATCH, response.getOMResponse().getStatus());
    assertUnchangedOnFailure();

    response = rename(expectETag(request, "etag"), 101L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertNotNull(omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey));
  }

  @Test
  public void testDestinationIsHsyncedFile() throws Exception {
    addKeyToTable(getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).build()
        .withMetadataMutations(metadata -> metadata.put(OzoneConsts.HSYNC_CLIENT_ID, String.valueOf(1234))));

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.RENAME_OPEN_FILE, response.getOMResponse().getStatus());
    assertUnchangedOnFailure();
  }

  @Test
  public void testVersionedBucket() throws Exception {
    updateBucket(bucket -> bucket.setIsVersionEnabled(true));

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.NOT_SUPPORTED_OPERATION, response.getOMResponse().getStatus());
    assertUnchangedOnFailure();
  }

  /**
   * Normalization would drop a trailing slash and rename the file of that name, and would turn "." into the bucket.
   * Neither name can be under the path reserved for snapshots, which is checked on the normalized names.
   */
  @ParameterizedTest
  @CsvSource({"dir/fromKey/,dir/toKey", "dir/fromKey,dir/toKey/", "dir/fromKey,.", "dir/fromKey,/.snapshot/toKey",
      ".snapshot/snap/fromKey,dir/toKey"})
  public void testPreExecuteRejectsInvalidNames(String fromKey, String toKey) {
    OMRequest request = createRequest(fromKey, toKey);

    OMException e = assertThrows(OMException.class,
        () -> new OMObjectRenameRequestWithFSO(request, getBucketLayout()).preExecute(ozoneManager));

    assertEquals(OMException.ResultCodes.INVALID_KEY_NAME, e.getResult());
  }

  @Test
  public void testPreExecuteBeforeFinalization() {
    OMVersionManager versionManager = OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager();
    when(ozoneManager.getVersionManager()).thenReturn(versionManager);
    OMRequest request = createRequest(fromKeyName, toKeyName);

    OMException e = assertThrows(OMException.class,
        () -> new OMObjectRenameRequestWithFSO(request, getBucketLayout()).preExecute(ozoneManager));

    assertEquals(OMException.ResultCodes.NOT_SUPPORTED_OPERATION, e.getResult());
  }

  /**
   * S3 Gateway sends one S3 action with the request. It is the one of creating the destination; removing the source
   * is checked as DeleteObject.
   */
  @Test
  public void testPreExecuteChecksSourceAsDeleteObject() throws Exception {
    List<String> checks = new ArrayList<>();
    OMObjectRenameRequestWithFSO request = new OMObjectRenameRequestWithFSO(
        createRequest(fromKeyName, toKeyName), getBucketLayout()) {
      @Override
      protected void checkKeyAcls(OzoneManager om, String volume, String bucket, String key,
          IAccessAuthorizer.ACLType aclType, OzoneObj.ResourceType type) {
        checks.add(key + " " + aclType + " " + OzoneManager.getS3Auth().getS3Action());
      }
    };
    S3Authentication s3Auth = S3Authentication.newBuilder().setAccessId("user").setS3Action("PutObject").build();
    OzoneManager.setS3Auth(s3Auth);
    try {
      request.preExecute(ozoneManager);

      assertThat(checks).containsExactly(fromKeyName + " DELETE DeleteObject", toKeyName + " CREATE PutObject");
      assertEquals(s3Auth, OzoneManager.getS3Auth());
    } finally {
      OzoneManager.setS3Auth(null);
    }
  }

  private OMRequest createRequest(String fromKey, String toKey) {
    KeyArgs keyArgs = KeyArgs.newBuilder().setKeyName(fromKey).setVolumeName(volumeName).setBucketName(bucketName)
        .build();
    return OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setRenameKeyRequest(RenameKeyRequest.newBuilder().setKeyArgs(keyArgs).setToKeyName(toKey)
            .setObjectRename(true))
        .setCmdType(OzoneManagerProtocolProtos.Type.RenameKey).build();
  }

  private static OMRequest expectToKeyGeneration(OMRequest request, long generation) {
    return request.toBuilder().setRenameKeyRequest(
        request.getRenameKeyRequest().toBuilder().setExpectedToKeyGeneration(generation)).build();
  }

  private static OMRequest expectETag(OMRequest request, String eTag) {
    RenameKeyRequest renameKeyRequest = request.getRenameKeyRequest();
    return request.toBuilder().setRenameKeyRequest(renameKeyRequest.toBuilder()
        .setKeyArgs(renameKeyRequest.getKeyArgs().toBuilder().setExpectedETag(eTag))).build();
  }

  private OMClientResponse rename(OMRequest request, long trxnLogIndex) throws Exception {
    OMRequest preExecuted = new OMObjectRenameRequestWithFSO(request, getBucketLayout()).preExecute(ozoneManager);
    OMObjectRenameRequestWithFSO renameRequest = new OMObjectRenameRequestWithFSO(preExecuted, getBucketLayout());
    // Creating the missing parent directories needs the user of the request for their default ACLs.
    renameRequest.setUGI(UserGroupInformation.getCurrentUser());
    return renameRequest.validateAndUpdateCache(ozoneManager, trxnLogIndex);
  }

  private void flush(OMClientResponse response) throws IOException {
    try (BatchOperation batchOperation = omMetadataManager.getStore().initBatchOperation()) {
      response.checkAndUpdateDB(omMetadataManager, batchOperation);
      omMetadataManager.getStore().commitBatchOperation(batchOperation);
    }
  }

  private OmBucketInfo getBucketInfo() throws IOException {
    return omMetadataManager.getBucketTable().get(omMetadataManager.getBucketKey(volumeName, bucketName));
  }

  private void updateBucket(UnaryOperator<OmBucketInfo.Builder> update) throws IOException {
    omMetadataManager.getBucketTable().addCacheEntry(
        new CacheKey<>(omMetadataManager.getBucketKey(volumeName, bucketName)),
        CacheValue.get(2L, update.apply(getBucketInfo().toBuilder()).build()));
  }

  /** A rejected rename must leave the source in place and the parent directories untouched. */
  private void assertUnchangedOnFailure() throws IOException {
    assertNotNull(omMetadataManager.getKeyTable(getBucketLayout()).get(dbFromKey));
    assertParentModificationTimesUnchanged();
  }

  private void assertParentModificationTimesUnchanged() throws IOException {
    assertEquals(fromKeyParentInfo.getModificationTime(), omMetadataManager.getDirectoryTable().get(getDbPathKey(
        fromKeyParentInfo.getParentObjectID(), fromKeyParentInfo.getKeyName())).getModificationTime());
    assertEquals(toKeyParentInfo.getModificationTime(), omMetadataManager.getDirectoryTable().get(getDbPathKey(
        toKeyParentInfo.getParentObjectID(), toKeyParentInfo.getKeyName())).getModificationTime());
  }

  private String getDbPathKey(long parentObjectId, String fileName) throws IOException {
    return omMetadataManager.getOzonePathKey(omMetadataManager.getVolumeId(volumeName),
        omMetadataManager.getBucketId(volumeName, bucketName), parentObjectId, fileName);
  }

  private OmKeyInfo.Builder getOmKeyInfo(String keyName) {
    return OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName, RatisReplicationConfig.getInstance(ONE))
        .setObjectID(random.nextLong());
  }

  private void addKeyToTable(OmKeyInfo keyInfo) throws Exception {
    OMRequestTestUtils.addFileToKeyTable(false, false, keyInfo.getFileName(), keyInfo, clientID, txnLogId,
        omMetadataManager);
  }

  @Override
  public BucketLayout getBucketLayout() {
    return BucketLayout.FILE_SYSTEM_OPTIMIZED;
  }
}
