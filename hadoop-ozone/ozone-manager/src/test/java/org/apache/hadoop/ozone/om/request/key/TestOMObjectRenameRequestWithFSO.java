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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.BucketManager;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.SnapshotChainManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.helpers.OzoneAclUtil;
import org.apache.hadoop.ozone.om.helpers.RepeatedOmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.file.OMFileRequest;
import org.apache.hadoop.ozone.om.request.validation.RequestValidations;
import org.apache.hadoop.ozone.om.request.validation.ValidationContext;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.snapshot.filter.ReclaimableKeyFilter;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LayoutVersion;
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
import org.junit.jupiter.params.provider.ValueSource;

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
    when(ozoneManager.getOmRpcServerAddr()).thenReturn(new InetSocketAddress("127.0.0.1", 9862));
    when(ozoneManager.getDefaultReplicationConfig()).thenReturn(replicationConfig);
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
    assertEquals(bucketBefore.getObjectID(), deleted.getBucketId());
    assertEquals(toKeyInfo.getObjectID(), deleted.getOmKeyInfoList().get(0).getObjectID());
    assertTrue(deleted.getOmKeyInfoList().get(0).isDeletedKeyCommitted());
    OmBucketInfo bucketAfter = getBucketInfo();
    assertEquals(bucketBefore.getUsedBytes() - 100, bucketAfter.getUsedBytes());
    assertEquals(bucketBefore.getSnapshotUsedBytes() + 100, bucketAfter.getSnapshotUsedBytes());
    assertEquals(bucketBefore.getUsedNamespace() - 1, bucketAfter.getUsedNamespace());
    assertEquals(bucketBefore.getSnapshotUsedNamespace() + 1, bucketAfter.getSnapshotUsedNamespace());
    assertEquals(numKeysBefore - 1, omMetrics.getNumKeys());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).getSkipCache(dbFromKey));
    assertEquals(fromKeyInfo.getObjectID(),
        omMetadataManager.getKeyTable(getBucketLayout()).getSkipCache(dbToKey).getObjectID());
    OmBucketInfo persistedBucket = omMetadataManager.getBucketTable()
        .getSkipCache(omMetadataManager.getBucketKey(volumeName, bucketName));
    assertEquals(bucketAfter.getUsedBytes(), persistedBucket.getUsedBytes());
    assertEquals(bucketAfter.getUsedNamespace(), persistedBucket.getUsedNamespace());
    assertEquals(bucketAfter.getSnapshotUsedBytes(), persistedBucket.getSnapshotUsedBytes());
    assertEquals(bucketAfter.getSnapshotUsedNamespace(), persistedBucket.getSnapshotUsedNamespace());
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
    OzoneAcl inheritedDefaultAcl = OzoneAcl.of(IAccessAuthorizer.ACLIdentityType.USER, "inherited-user",
        OzoneAcl.AclScope.DEFAULT, IAccessAuthorizer.ACLType.READ);
    OmDirectoryInfo parentWithDefaultAcl = OMFileRequest.getDirectoryInfo(toKeyParentInfo).toBuilder()
        .setAcls(Collections.singletonList(inheritedDefaultAcl)).build();
    OMRequestTestUtils.addDirKeyToDirTable(false, parentWithDefaultAcl, volumeName, bucketName,
        txnLogId, omMetadataManager);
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

    // The response persists what the request applied to the table caches, including caller default and inherited ACLs.
    flush(response);
    OmDirectoryInfo persistedA = omMetadataManager.getDirectoryTable()
        .getSkipCache(getDbPathKey(toKeyParentInfo.getObjectID(), "a"));
    OmDirectoryInfo persistedB = omMetadataManager.getDirectoryTable()
        .getSkipCache(getDbPathKey(dirA.getObjectID(), "b"));
    assertNotNull(persistedA);
    assertNotNull(persistedB);
    UserGroupInformation expectedUgi = UserGroupInformation.createRemoteUser(
        UserGroupInformation.getCurrentUser().getUserName());
    List<OzoneAcl> expectedAcls = new ArrayList<>(
        OzoneAclUtil.getDefaultAclList(expectedUgi, ozoneManager.getConfig()));
    expectedAcls.add(inheritedDefaultAcl);
    assertThat(persistedA.getAcls()).containsExactlyInAnyOrderElementsOf(expectedAcls);
    assertThat(persistedB.getAcls()).containsExactlyInAnyOrderElementsOf(expectedAcls);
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

  /** Renamed to itself, so only the directory check can reject it, even when a source generation is supplied. */
  @Test
  public void testSourceIsDirectory() throws Exception {
    String directory = fromKeyParentInfo.getKeyName();
    OMClientResponse response = rename(createRequest(directory, directory), 100L);
    assertEquals(OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND, response.getOMResponse().getStatus());

    OMRequest withMismatchedGen = createRequest(directory, toKeyName);
    withMismatchedGen = withMismatchedGen.toBuilder().setRenameKeyRequest(
        withMismatchedGen.getRenameKeyRequest().toBuilder().setUpdateID(fromKeyParentInfo.getUpdateID() + 1)).build();
    response = rename(withMismatchedGen, 101L);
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
   * two keys with one object ID. Renaming one over the other replaces it cleanly and snapshot reclamation still
   * preserves the replaced key's blocks referenced by a prior snapshot.
   */
  @Test
  public void testRenameToKeyWithSameObjectIdPreservesSnapshotBlocks() throws Exception {
    OmKeyInfo sourceWithBlocks = fromKeyInfo.toBuilder().setDataSize(100L).build();
    addBlockLocation(sourceWithBlocks, 100L, 1001L, 100L);
    addKeyToTable(sourceWithBlocks);
    OmKeyInfo toKeyInfo = getOmKeyInfo(toKeyName).setObjectID(fromKeyInfo.getObjectID())
        .setParentObjectID(toKeyParentInfo.getObjectID()).setUpdateID(7L).setDataSize(200L).build();
    addBlockLocation(toKeyInfo, 100L, 1002L, 200L);
    addKeyToTable(toKeyInfo);
    SnapshotInfo snapInfo = createSnapshot("snap-direct");

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(dbFromKey));
    assertEquals(100L, omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey).getUpdateID());
    flush(response);

    String renameDbKey = omMetadataManager.getRenameKey(volumeName, bucketName, fromKeyInfo.getObjectID());
    assertEquals(dbFromKey, omMetadataManager.getSnapshotRenamedTable().get(renameDbKey));

    String dbDeletedKey = omMetadataManager.getOzoneDeletePathKey(
        OmUtils.getObjectIdFromTxId(omMetadataManager.getOmEpoch(), 100L),
        omMetadataManager.getOzoneKey(volumeName, bucketName, toKeyName));
    RepeatedOmKeyInfo deleted = omMetadataManager.getDeletedTable().get(dbDeletedKey);
    assertThat(deleted.getOmKeyInfoList()).hasSize(1);
    OmKeyInfo deletedToKey = deleted.getOmKeyInfoList().get(0);

    try (ReclaimableKeyFilter filter = newReclaimableKeyFilter()) {
      // Replaced key's blocks live at toKey in snap-direct even though snapshotRenamedTable[objectID] points to
      // fromKey, so reclamation must fall back to toKey's path and preserve them.
      assertFalse(filter.apply(Table.newKeyValue(dbDeletedKey, deletedToKey)));
      assertEquals(200L, filter.getExclusiveSizeMap().get(snapInfo.getSnapshotId()));

      // Deleting the renamed destination (which now holds fromKey's blocks) must also preserve fromKey's blocks.
      OmKeyInfo renamedAtToKey = omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey);
      assertFalse(filter.apply(Table.newKeyValue(dbDeletedKey + "-src", renamedAtToKey)));

      // A new overwrite at toKey with blocks absent from snap-direct remains reclaimable.
      OmKeyInfo newOverwrite = getOmKeyInfo(toKeyName).setObjectID(fromKeyInfo.getObjectID())
          .setParentObjectID(toKeyParentInfo.getObjectID()).setDataSize(300L).build();
      addBlockLocation(newOverwrite, 100L, 1099L, 300L);
      assertTrue(filter.apply(Table.newKeyValue(dbDeletedKey + "-new", newOverwrite)));
    }
  }

  /**
   * When two files share an object ID in a snapshot and one is renamed separately before an object rename replaces
   * the other with a third file of a different object ID, snapshot reclamation must still preserve the replaced
   * file's blocks instead of stopping at the sibling's rename entry.
   */
  @Test
  public void testSeparateRenameAndObjectRenamePreservesSnapshotBlocks() throws Exception {
    long sharedObjectId = fromKeyInfo.getObjectID();
    OmKeyInfo keyA = fromKeyInfo.toBuilder().setDataSize(100L).build();
    addBlockLocation(keyA, 100L, 2001L, 100L);
    addKeyToTable(keyA);

    OmKeyInfo keyB = getOmKeyInfo(toKeyName).setObjectID(sharedObjectId)
        .setParentObjectID(toKeyParentInfo.getObjectID()).setUpdateID(7L).setDataSize(200L).build();
    addBlockLocation(keyB, 100L, 2002L, 200L);
    addKeyToTable(keyB);

    String keyDName = new Path(fromKeyParentInfo.getKeyName(), "keyD").toString();
    OmKeyInfo keyD = getOmKeyInfo(keyDName).setParentObjectID(fromKeyParentInfo.getObjectID())
        .setDataSize(300L).build();
    addBlockLocation(keyD, 100L, 2003L, 300L);
    addKeyToTable(keyD);

    SnapshotInfo snapInfo = createSnapshot("snap-separate");

    String keyCName = new Path(fromKeyParentInfo.getKeyName(), "keyC").toString();
    OMClientResponse renameAC = rename(createRequest(fromKeyName, keyCName), 100L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, renameAC.getOMResponse().getStatus());
    flush(renameAC);

    OMClientResponse replaceB = rename(createRequest(keyDName, toKeyName), 101L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, replaceB.getOMResponse().getStatus());
    flush(replaceB);

    String dbDeletedKey = omMetadataManager.getOzoneDeletePathKey(
        OmUtils.getObjectIdFromTxId(omMetadataManager.getOmEpoch(), 101L),
        omMetadataManager.getOzoneKey(volumeName, bucketName, toKeyName));
    OmKeyInfo deletedB = omMetadataManager.getDeletedTable().get(dbDeletedKey).getOmKeyInfoList().get(0);

    try (ReclaimableKeyFilter filter = newReclaimableKeyFilter()) {
      assertFalse(filter.apply(Table.newKeyValue(dbDeletedKey, deletedB)));
      assertEquals(200L, filter.getExclusiveSizeMap().get(snapInfo.getSnapshotId()));
    }
  }

  /**
   * Applying a same-object-ID replacement must not depend on whether a purged snapshot has been flushed from RocksDB,
   * so Ratis replicas never diverge across purge flush timing.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRenameToKeyWithSameObjectIdIndependentOfSnapshotPurgeFlush(boolean purgeFlushedToDb)
      throws Exception {
    OmKeyInfo toKeyInfo = getOmKeyInfo(toKeyName).setObjectID(fromKeyInfo.getObjectID())
        .setParentObjectID(toKeyParentInfo.getObjectID()).setUpdateID(7L).build();
    addBlockLocation(toKeyInfo, 100L, 3001L, 200L);
    addKeyToTable(toKeyInfo);
    SnapshotInfo purged = OMRequestTestUtils.addSnapshotToTable(volumeName, bucketName, "purged", omMetadataManager);
    // Simulate an applied snapshot purge: either tombstoned in cache with the on-disk row still present, or flushed.
    omMetadataManager.getSnapshotInfoTable().addCacheEntry(
        new CacheKey<>(purged.getTableKey()), CacheValue.get(99L));
    if (purgeFlushedToDb) {
      omMetadataManager.getSnapshotInfoTable().delete(purged.getTableKey());
    }
    OmBucketInfo bucketBefore = getBucketInfo();

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(dbFromKey));
    OmKeyInfo renamed = omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey);
    assertEquals(fromKeyInfo.getObjectID(), renamed.getObjectID());
    assertEquals(100L, renamed.getUpdateID());
    assertEquals(bucketBefore.getUsedBytes() - 200L, getBucketInfo().getUsedBytes());
    assertEquals(bucketBefore.getUsedNamespace() - 1, getBucketInfo().getUsedNamespace());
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
  public void testSourceIsHsyncedFile() throws Exception {
    addKeyToTable(fromKeyInfo.withMetadataMutations(
        metadata -> metadata.put(OzoneConsts.HSYNC_CLIENT_ID, String.valueOf(1234))));
    OmBucketInfo bucketBefore = getBucketInfo();

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.RENAME_OPEN_FILE, response.getOMResponse().getStatus());
    assertUnchangedOnFailure(bucketBefore);
  }

  @Test
  public void testDestinationIsHsyncedFile() throws Exception {
    addKeyToTable(getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).build()
        .withMetadataMutations(metadata -> metadata.put(OzoneConsts.HSYNC_CLIENT_ID, String.valueOf(1234))));
    OmBucketInfo bucketBefore = getBucketInfo();

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.RENAME_OPEN_FILE, response.getOMResponse().getStatus());
    assertUnchangedOnFailure(bucketBefore);
  }

  @Test
  public void testVersionedBucket() throws Exception {
    updateBucket(bucket -> bucket.setIsVersionEnabled(true));
    OmBucketInfo bucketBefore = getBucketInfo();

    OMClientResponse response = rename(createRequest(fromKeyName, toKeyName), 100L);
    assertEquals(OzoneManagerProtocolProtos.Status.NOT_SUPPORTED_OPERATION, response.getOMResponse().getStatus());
    assertUnchangedOnFailure(bucketBefore);

    // Unsupported versioned-bucket check must precede missing-source lookup.
    response = rename(createRequest("missing/source", toKeyName), 101L);
    assertEquals(OzoneManagerProtocolProtos.Status.NOT_SUPPORTED_OPERATION, response.getOMResponse().getStatus());
    assertUnchangedOnFailure(bucketBefore);
  }

  /**
   * Normalization would drop a trailing slash and rename the file of that name, and would turn "." into the bucket.
   * Neither name can be under the path reserved for snapshots, which is checked on the normalized names before ACLs.
   */
  @ParameterizedTest
  @CsvSource({"dir/fromKey/,dir/toKey", "dir/fromKey,dir/toKey/", "dir/fromKey,.", "dir/fromKey,/.snapshot/toKey",
      ".snapshot/snap/fromKey,dir/toKey"})
  public void testPreExecuteRejectsInvalidNames(String fromKey, String toKey) {
    OMRequest request = createRequest(fromKey, toKey);
    OMObjectRenameRequestWithFSO renameRequest = new OMObjectRenameRequestWithFSO(request, getBucketLayout()) {
      @Override
      protected void checkKeyAcls(OzoneManager om, String volume, String bucket, String key,
          IAccessAuthorizer.ACLType aclType, OzoneObj.ResourceType type) {
        fail("ACL check must not run for invalid key names");
      }
    };

    OMException e = assertThrows(OMException.class, () -> renameRequest.preExecute(ozoneManager));

    assertEquals(OMException.ResultCodes.INVALID_KEY_NAME, e.getResult());
  }

  @Test
  public void testPreExecuteBeforeFinalization() {
    OMVersionManager versionManager = OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager();
    when(ozoneManager.getVersionManager()).thenReturn(versionManager);
    OMRequest request = createRequest(fromKeyName, toKeyName);
    OMObjectRenameRequestWithFSO renameRequest = new OMObjectRenameRequestWithFSO(request, getBucketLayout()) {
      @Override
      protected void checkKeyAcls(OzoneManager om, String volume, String bucket, String key,
          IAccessAuthorizer.ACLType aclType, OzoneObj.ResourceType type) {
        fail("ACL check must not run before finalization");
      }
    };

    OMException e = assertThrows(OMException.class, () -> renameRequest.preExecute(ozoneManager));

    assertEquals(OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION, e.getResult());
  }

  @Test
  public void testPreProcessValidatorBeforeFinalization() throws Exception {
    OMVersionManager preFinalized = OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager();
    OMMetadataManager mockMetadata = mock(OMMetadataManager.class);
    RequestValidations validations = new RequestValidations()
        .fromPackage("org.apache.hadoop.ozone.om.request.key")
        .withinContext(ValidationContext.of(preFinalized, mockMetadata))
        .load();

    OMRequest objectRenameReq = createRequest(fromKeyName, toKeyName).toBuilder()
        .setVersion(ClientVersion.CURRENT.serialize())
        .setAssumeS3Context(true)
        .build();
    OMException e = assertThrows(OMException.class, () -> validations.validateRequest(objectRenameReq));
    assertEquals(OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION, e.getResult());
    verifyNoInteractions(mockMetadata);

    OMRequest fsRenameReq = objectRenameReq.toBuilder()
        .setRenameKeyRequest(objectRenameReq.getRenameKeyRequest().toBuilder().setObjectRename(false))
        .build();
    assertSame(fsRenameReq, validations.validateRequest(fsRenameReq));
    verifyNoInteractions(mockMetadata);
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

  @Test
  public void testPreExecuteRestoresS3AuthOnAclFailure() {
    OMObjectRenameRequestWithFSO request = new OMObjectRenameRequestWithFSO(
        createRequest(fromKeyName, toKeyName), getBucketLayout()) {
      @Override
      protected void checkKeyAcls(OzoneManager om, String volume, String bucket, String key,
          IAccessAuthorizer.ACLType aclType, OzoneObj.ResourceType type) throws OMException {
        throw new OMException("denied", OMException.ResultCodes.PERMISSION_DENIED);
      }
    };
    S3Authentication s3Auth = S3Authentication.newBuilder().setAccessId("user").setS3Action("PutObject").build();
    OzoneManager.setS3Auth(s3Auth);
    try {
      OMException e = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
      assertEquals(OMException.ResultCodes.PERMISSION_DENIED, e.getResult());
      assertEquals(s3Auth, OzoneManager.getS3Auth());
    } finally {
      OzoneManager.setS3Auth(null);
    }
  }

  /**
   * Applying a serialized request with {@code objectRename=true} must follow the leader-stamped layoutVersion rather
   * than the local OM's finalized version so upgraded followers and replays never diverge from an older leader.
   */
  @Test
  public void testMixedVersionApplyFollowsLeaderLayoutVersion() throws Exception {
    OmKeyInfo toKeyInfo = getOmKeyInfo(toKeyName).setParentObjectID(toKeyParentInfo.getObjectID()).build();
    OMRequestTestUtils.addKeyLocationInfo(toKeyInfo, 0, 100);
    addKeyToTable(toKeyInfo);
    OmBucketInfo bucketBefore = getBucketInfo();

    OMRequest preExecuted = new OMObjectRenameRequestWithFSO(
        createRequest(fromKeyName, toKeyName), getBucketLayout()).preExecute(ozoneManager);

    // Same request stamped by an older leader (106) must execute as ordinary FS rename and fail with
    // KEY_ALREADY_EXISTS, even though this OM is finalized to S3_RENAME_OBJECT.
    OMRequest olderLeaderReq = preExecuted.toBuilder()
        .setLayoutVersion(LayoutVersion.newBuilder()
            .setVersion(OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO.serialize()))
        .build();
    OMClientRequest oldApply = OzoneManagerRatisUtils.createClientRequestForApply(olderLeaderReq, ozoneManager);
    assertEquals(OMKeyRenameRequestWithFSO.class, oldApply.getClass());
    OMClientResponse oldResponse = oldApply.validateAndUpdateCache(ozoneManager, 100L);
    assertEquals(OzoneManagerProtocolProtos.Status.KEY_ALREADY_EXISTS, oldResponse.getOMResponse().getStatus());
    assertUnchangedOnFailure(bucketBefore);
    assertEquals(toKeyInfo.getObjectID(),
        omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey).getObjectID());

    // Stamped by a leader finalized to S3_RENAME_OBJECT (107), it executes as object rename and replaces toKey.
    OMRequest newLeaderReq = preExecuted.toBuilder()
        .setLayoutVersion(LayoutVersion.newBuilder()
            .setVersion(OzoneManagerVersion.S3_RENAME_OBJECT.serialize()))
        .build();
    OMClientRequest newApply = OzoneManagerRatisUtils.createClientRequestForApply(newLeaderReq, ozoneManager);
    assertEquals(OMObjectRenameRequestWithFSO.class, newApply.getClass());
    OMClientResponse newResponse = newApply.validateAndUpdateCache(ozoneManager, 101L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, newResponse.getOMResponse().getStatus());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(dbFromKey));
    assertEquals(fromKeyInfo.getObjectID(),
        omMetadataManager.getKeyTable(getBucketLayout()).get(dbToKey).getObjectID());
    assertParentModificationTimesUnchanged();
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

  /** A rejected rename must leave the source in place, parent directories untouched, and deletedTable empty. */
  private void assertUnchangedOnFailure() throws IOException {
    assertNotNull(omMetadataManager.getKeyTable(getBucketLayout()).get(dbFromKey));
    assertParentModificationTimesUnchanged();
    assertTrue(omMetadataManager.getDeletedTable().isEmpty());
  }

  private void assertUnchangedOnFailure(OmBucketInfo bucketBefore) throws IOException {
    assertUnchangedOnFailure();
    OmBucketInfo bucketAfter = getBucketInfo();
    assertEquals(bucketBefore.getUsedBytes(), bucketAfter.getUsedBytes());
    assertEquals(bucketBefore.getUsedNamespace(), bucketAfter.getUsedNamespace());
    assertEquals(bucketBefore.getSnapshotUsedBytes(), bucketAfter.getSnapshotUsedBytes());
    assertEquals(bucketBefore.getSnapshotUsedNamespace(), bucketAfter.getSnapshotUsedNamespace());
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

  private static void addBlockLocation(OmKeyInfo keyInfo, long containerId, long localId, long length) {
    Pipeline pipeline = Pipeline.newBuilder()
        .setState(Pipeline.PipelineState.OPEN)
        .setId(PipelineID.randomId())
        .setReplicationConfig(keyInfo.getReplicationConfig())
        .setNodes(new ArrayList<>())
        .build();
    OmKeyLocationInfo locationInfo = new OmKeyLocationInfo.Builder()
        .setBlockID(new BlockID(containerId, localId))
        .setOffset(0L)
        .setLength(length)
        .setPipeline(pipeline)
        .build();
    keyInfo.appendNewBlocks(Collections.singletonList(locationInfo), false);
  }

  private ReclaimableKeyFilter newReclaimableKeyFilter() throws IOException {
    OmBucketInfo bucketInfo = getBucketInfo();
    BucketManager bucketManager = mock(BucketManager.class);
    when(bucketManager.getBucketInfo(volumeName, bucketName)).thenReturn(bucketInfo);
    when(ozoneManager.getBucketManager()).thenReturn(bucketManager);
    SnapshotChainManager chainManager = ((OmMetadataManagerImpl) omMetadataManager).getSnapshotChainManager();
    return new ReclaimableKeyFilter(ozoneManager, ozoneManager.getOmSnapshotManager(), chainManager, null,
        keyManager, omMetadataManager.getLock());
  }

  @Override
  public BucketLayout getBucketLayout() {
    return BucketLayout.FILE_SYSTEM_OPTIMIZED;
  }
}
