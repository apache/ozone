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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.BucketVersioningStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfoGroup;
import org.apache.hadoop.ozone.om.helpers.QuotaUtil;
import org.apache.hadoop.ozone.om.helpers.VersionIdGenerator;
import org.apache.hadoop.ozone.om.lock.OzoneLockProvider;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.key.OMKeysDeleteMarkerResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CommitKeyRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateKeyRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RenameKeyRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RenameKeysArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RenameKeysMap;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RenameKeysRequest;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.ozone.security.acl.OzoneObjInfo;
import org.apache.hadoop.ozone.security.acl.RequestContext;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Tests the S3-compatible versioning behaviour of key writes on a
 * versioning-enabled OBJECT_STORE bucket: a commit freezes a versionId on the
 * new current version and keeps the version it overwrote as a noncurrent
 * version in the versionedKeyTable instead of reclaiming it.
 */
public class TestOMKeyVersioningRequests extends OMKeyRequestTests {

  /**
   * versionIds a request proposes, deliberately unrelated to the transaction
   * index it is applied at: the id no longer comes from the replication log.
   */
  private static final long PROPOSED = 4_000_000L;
  private static final long LATER_PROPOSED = 5_000_000L;
  private static final long BATCH_TIME = 1_700_000_000_000L;

  @Override
  public BucketLayout getBucketLayout() {
    return BucketLayout.OBJECT_STORE;
  }

  private void setupVersionedBucket() throws Exception {
    setupVersionedBucket(OzoneConsts.QUOTA_RESET, OzoneConsts.QUOTA_RESET);
  }

  private void setupVersionedBucket(long quotaInBytes, long quotaInNamespace)
      throws Exception {
    setupVersionedBucket(quotaInBytes, quotaInNamespace, 0L);
  }

  private void setupVersionedBucket(long quotaInBytes, long quotaInNamespace,
      long usedNamespace) throws Exception {
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    OmBucketInfo bucketInfo = OmBucketInfo.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setBucketLayout(BucketLayout.OBJECT_STORE)
        .setVersioningStatus(BucketVersioningStatus.ENABLED)
        .setQuotaInBytes(quotaInBytes)
        .setQuotaInNamespace(quotaInNamespace)
        .setUsedNamespace(usedNamespace)
        .setCreationTime(Time.now())
        .build();
    omMetadataManager.getBucketTable().addCacheEntry(
        new CacheKey<>(omMetadataManager.getBucketKey(volumeName, bucketName)),
        CacheValue.get(1L, bucketInfo));
  }

  /** Puts a current version into keyTable, as an earlier write would have. */
  private String seedCurrentVersion(Long versionId) throws Exception {
    return seedCurrentVersion(versionId, false);
  }

  /** Puts a current version of another key, to batch alongside the first. */
  private void seedCurrentVersion(String otherKey, Long versionId)
      throws Exception {
    seedCurrentVersion(otherKey, versionId, false);
  }

  private void seedCurrentVersion(String otherKey, Long versionId,
      boolean deleteMarker) throws Exception {
    OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo(
            volumeName, bucketName, otherKey, replicationConfig)
        .setVersionId(versionId)
        .setDeleteMarker(deleteMarker)
        .build();
    omMetadataManager.getKeyTable(getBucketLayout()).put(
        omMetadataManager.getOzoneKey(volumeName, bucketName, otherKey),
        keyInfo);
  }

  private String seedCurrentVersion(Long versionId, boolean deleteMarker)
      throws Exception {
    OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo(
            volumeName, bucketName, keyName, replicationConfig)
        .setVersionId(versionId)
        .setDeleteMarker(deleteMarker)
        .build();
    String ozoneKey = omMetadataManager.getOzoneKey(
        volumeName, bucketName, keyName);
    omMetadataManager.getKeyTable(getBucketLayout()).put(ozoneKey, keyInfo);
    return ozoneKey;
  }

  private OMRequest deleteRequest(long proposedVersionId) {
    KeyArgs keyArgs = KeyArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setKeyName(keyName)
        .setModificationTime(Time.now())
        .setProposedVersionId(proposedVersionId)
        .build();
    return OMRequest.newBuilder()
        .setDeleteKeyRequest(DeleteKeyRequest.newBuilder().setKeyArgs(keyArgs))
        .setCmdType(OzoneManagerProtocolProtos.Type.DeleteKey)
        .setClientId(UUID.randomUUID().toString()).build();
  }

  private OMClientResponse deleteAt(long trxnLogIndex, long proposedVersionId)
      throws Exception {
    OMClientResponse response =
        new OMKeyDeleteRequest(deleteRequest(proposedVersionId),
            getBucketLayout()).validateAndUpdateCache(ozoneManager,
                trxnLogIndex);
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        response.getOMResponse().getStatus());
    return response;
  }

  private OmKeyInfo currentVersion() throws Exception {
    return omMetadataManager.getKeyTable(getBucketLayout()).get(
        omMetadataManager.getOzoneKey(volumeName, bucketName, keyName));
  }

  private OMRequest commitRequest(boolean isHsync, long proposedVersionId,
      long dataSize, long writerClientId) {
    KeyArgs keyArgs = KeyArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setKeyName(keyName)
        .setModificationTime(Time.now())
        .setDataSize(dataSize)
        .setProposedVersionId(proposedVersionId)
        .build();
    return OMRequest.newBuilder()
        .setCommitKeyRequest(CommitKeyRequest.newBuilder()
            .setKeyArgs(keyArgs)
            .setClientID(writerClientId)
            .setHsync(isHsync))
        .setCmdType(OzoneManagerProtocolProtos.Type.CommitKey)
        .setClientId(UUID.randomUUID().toString()).build();
  }

  private OMClientResponse commitAt(long trxnLogIndex, long proposedVersionId)
      throws Exception {
    return commitAt(trxnLogIndex, proposedVersionId, false);
  }

  private OMClientResponse commitAt(long trxnLogIndex, long proposedVersionId,
      boolean isHsync) throws Exception {
    OMClientResponse response =
        commitAt(trxnLogIndex, proposedVersionId, isHsync, 0L, clientID);
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        response.getOMResponse().getStatus());
    return response;
  }

  /**
   * Commits the key as the writer identified by {@code writerClientId}. A
   * non-hsync commit tombstones its own open key, so a second write of the
   * same key comes from a different client, as it would in practice.
   */
  private OMClientResponse commitAt(long trxnLogIndex, long proposedVersionId,
      boolean isHsync, long dataSize, long writerClientId) throws Exception {
    OMRequestTestUtils.addKeyToTable(true, volumeName, bucketName, keyName,
        writerClientId, replicationConfig, omMetadataManager);
    return new OMKeyCommitRequest(
        commitRequest(isHsync, proposedVersionId, dataSize, writerClientId),
        getBucketLayout()).validateAndUpdateCache(ozoneManager, trxnLogIndex);
  }

  private OmKeyInfo noncurrentVersion(long versionId) throws Exception {
    return omMetadataManager.getVersionedKeyTable().get(
        omMetadataManager.getVersionedOzoneKey(
            volumeName, bucketName, keyName, versionId));
  }

  @Test
  public void testCommitOfNewKeyAssignsVersionIdAndHasNoNoncurrentVersion()
      throws Exception {
    setupVersionedBucket();

    commitAt(500L, PROPOSED);

    OmKeyInfo current = omMetadataManager.getKeyTable(getBucketLayout()).get(
        omMetadataManager.getOzoneKey(volumeName, bucketName, keyName));
    assertNotNull(current);
    assertEquals(PROPOSED, current.getVersionId());
    assertFalse(current.isDeleteMarker());
    assertFalse(current.isNullVersion());
    assertNull(noncurrentVersion(PROPOSED));
  }

  /**
   * The id is proposed on the OM that received the request, so it travels in
   * the replicated request rather than being generated during apply.
   */
  @Test
  public void testPreExecuteProposesAVersionId() throws Exception {
    setupVersionedBucket();

    OMRequest processed = new OMKeyCommitRequest(
        commitRequest(false, VersionIdGenerator.UNSET_VERSION_ID, 0L,
            clientID),
        getBucketLayout()).preExecute(ozoneManager);

    assertTrue(processed.getCommitKeyRequest().getKeyArgs()
        .getProposedVersionId() > VersionIdGenerator.UNSET_VERSION_ID);
  }

  /**
   * A proposal is only a floor. A current version numbered above it - which a
   * clock regression or a change of generator can produce - still has to be
   * superseded by a larger id, or the versionedKeyTable would order the key's
   * versions wrongly.
   */
  @Test
  public void testCommitRaisesAProposalBelowTheCurrentVersion()
      throws Exception {
    setupVersionedBucket();
    String ozoneKey = seedCurrentVersion(PROPOSED + 10);

    commitAt(500L, PROPOSED);

    assertEquals(PROPOSED + 11,
        omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey)
            .getVersionId());
  }

  @Test
  public void testOverwriteKeepsPreviousVersionAsNoncurrent()
      throws Exception {
    setupVersionedBucket();
    String ozoneKey = seedCurrentVersion(100L);

    commitAt(500L, PROPOSED);

    OmKeyInfo current =
        omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    assertEquals(PROPOSED, current.getVersionId());

    OmKeyInfo noncurrent = noncurrentVersion(100L);
    assertNotNull(noncurrent);
    assertEquals(100L, noncurrent.getVersionId());
    assertFalse(noncurrent.isNullVersion());
  }

  /**
   * Both tables are updated in one WriteBatch, so what the table cache shows
   * during apply is what the DB holds once the batch is committed: a reader
   * that missed the cache finds the new current version and the version it
   * superseded, never one without the other.
   */
  @Test
  public void testBothTablesAreWrittenInOneBatch() throws Exception {
    setupVersionedBucket();
    String ozoneKey = seedCurrentVersion(100L);

    OMClientResponse response = commitAt(500L, PROPOSED);
    try (BatchOperation batch =
             omMetadataManager.getStore().initBatchOperation()) {
      response.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }

    assertEquals(PROPOSED, omMetadataManager.getKeyTable(getBucketLayout())
        .getSkipCache(ozoneKey).getVersionId());
    assertNotNull(omMetadataManager.getVersionedKeyTable().getSkipCache(
        omMetadataManager.getVersionedOzoneKey(
            volumeName, bucketName, keyName, 100L)));
  }

  /**
   * A record written before versioning was enabled carries no versionId, so on
   * the first overwrite it becomes the key's single null version.
   */
  @Test
  public void testPreVersioningRecordBecomesNullVersion() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(null);

    commitAt(500L, PROPOSED);

    OmKeyInfo noncurrent =
        noncurrentVersion(VersionIdGenerator.UNSET_VERSION_ID);
    assertNotNull(noncurrent);
    assertTrue(noncurrent.isNullVersion());
    assertEquals(VersionIdGenerator.UNSET_VERSION_ID,
        noncurrent.getVersionId());
  }

  /**
   * The overwritten version keeps its blocks in the versionedKeyTable: they
   * must not be queued for reclamation, and they must not be carried into the
   * new current version's in-record block version list either.
   */
  @Test
  public void testOverwriteDoesNotReclaimOrInheritPreviousBlocks()
      throws Exception {
    setupVersionedBucket();
    String ozoneKey = seedCurrentVersion(100L);

    commitAt(500L, PROPOSED);

    assertNull(omMetadataManager.getDeletedTable().get(ozoneKey));
    OmKeyInfo current =
        omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    assertEquals(1, current.getKeyLocationVersions().size());
    assertNotNull(noncurrentVersion(100L));
  }

  /**
   * An hsync re-commit keeps updating the version it opened rather than
   * creating a new one, so its versionId stays frozen and nothing moves to the
   * versionedKeyTable.
   */
  @Test
  public void testHsyncRecommitKeepsVersionIdFrozen() throws Exception {
    setupVersionedBucket();

    commitAt(500L, PROPOSED, true);
    OmKeyInfo firstCommit = omMetadataManager.getKeyTable(getBucketLayout())
        .get(omMetadataManager.getOzoneKey(volumeName, bucketName, keyName));
    assertEquals(PROPOSED, firstCommit.getVersionId());

    commitAt(600L, LATER_PROPOSED, true);
    OmKeyInfo recommitted = omMetadataManager.getKeyTable(getBucketLayout())
        .get(omMetadataManager.getOzoneKey(volumeName, bucketName, keyName));
    assertEquals(PROPOSED, recommitted.getVersionId());
    assertNull(noncurrentVersion(PROPOSED));
  }

  @Test
  public void testDeleteInsertsMarkerAndKeepsPreviousVersion()
      throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);

    deleteAt(200L, PROPOSED);

    OmKeyInfo current = currentVersion();
    assertNotNull(current);
    assertTrue(current.isDeleteMarker());
    assertEquals(PROPOSED, current.getVersionId());
    assertEquals(0L, current.getDataSize());
    assertTrue(current.getLatestVersionLocations().getBlocksLatestVersionOnly().isEmpty());

    OmKeyInfo noncurrent = noncurrentVersion(100L);
    assertNotNull(noncurrent);
    assertFalse(noncurrent.isDeleteMarker());
  }

  /** A marker is a version, so a delete proposes an id in preExecute too. */
  @Test
  public void testDeletePreExecuteProposesAVersionId() throws Exception {
    setupVersionedBucket();

    OMRequest processed = new OMKeyDeleteRequest(
        deleteRequest(VersionIdGenerator.UNSET_VERSION_ID), getBucketLayout())
        .preExecute(ozoneManager);

    assertTrue(processed.getDeleteKeyRequest().getKeyArgs()
        .getProposedVersionId() > VersionIdGenerator.UNSET_VERSION_ID);
  }

  /**
   * A batch delete is the same operation over more keys, so it has to leave
   * the bucket in the same shape a single delete would: a marker per key, the
   * version each one superseded kept. Hard-deleting instead would destroy the
   * current version and strand the versions under it.
   */
  @Test
  public void testBatchDeleteInsertsAMarkerPerKey() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);
    String otherKey = keyName + "-other";
    seedCurrentVersion(otherKey, 150L);

    OMClientResponse response = new OMKeysDeleteRequest(
        batchDeleteRequest(PROPOSED, keyName, otherKey), getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        response.getOMResponse().getStatus());

    // both keys are now markers, and neither superseded version was reclaimed
    assertTrue(currentVersion().isDeleteMarker());
    assertEquals(PROPOSED, currentVersion().getVersionId());
    assertNotNull(noncurrentVersion(100L));

    OmKeyInfo otherCurrent = omMetadataManager.getKeyTable(getBucketLayout())
        .get(omMetadataManager.getOzoneKey(volumeName, bucketName, otherKey));
    assertTrue(otherCurrent.isDeleteMarker());
    // one proposal covers the batch: ids only have to increase within a key
    assertEquals(PROPOSED, otherCurrent.getVersionId());
    assertNotNull(omMetadataManager.getVersionedKeyTable().get(
        omMetadataManager.getVersionedOzoneKey(volumeName, bucketName,
            otherKey, 150L)));

    assertInstanceOf(OMKeysDeleteMarkerResponse.class, response);
  }

  /**
   * A batch that does not fit the namespace quota fails before any marker is
   * cached: a marker left in the cache would be read by the next request on
   * that key, which would then lose the version under it.
   */
  @Test
  public void testAFailedBatchDeleteLeavesNothingBehind()
      throws Exception {
    // namespace for one more record, so the second marker cannot be written
    setupVersionedBucket(OzoneConsts.QUOTA_RESET, 3L, 2L);
    seedCurrentVersion(100L);
    String otherKey = keyName + "-other";
    seedCurrentVersion(otherKey, 150L);
    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);

    OMClientResponse response = new OMKeysDeleteRequest(
        batchDeleteRequest(PROPOSED, keyName, otherKey), getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(OzoneManagerProtocolProtos.Status.QUOTA_EXCEEDED,
        response.getOMResponse().getStatus());
    assertEquals(2L, omMetadataManager.getBucketTable().get(bucketKey)
        .getUsedNamespace());
    assertFalse(currentVersion().isDeleteMarker());
    assertNull(noncurrentVersion(100L));
  }

  /**
   * S3 records the delete whether or not the key was there, so a key the
   * bucket holds no record of takes a delete marker of its own instead of
   * failing the batch. The single-key delete already does this.
   */
  @Test
  public void testBatchDeleteMarksAKeyThatDoesNotExist() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);
    String absentKey = keyName + "-absent";

    OMClientResponse response = new OMKeysDeleteRequest(
        batchDeleteRequest(PROPOSED, keyName, absentKey), getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);

    // the whole batch succeeds: a missing key is not a partial failure
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        response.getOMResponse().getStatus());

    OmKeyInfo marker = omMetadataManager.getKeyTable(getBucketLayout())
        .get(omMetadataManager.getOzoneKey(volumeName, bucketName, absentKey));
    assertNotNull(marker);
    assertTrue(marker.isDeleteMarker());
    // nothing was superseded, so the marker stands alone
    assertNull(omMetadataManager.getVersionedKeyTable().get(
        omMetadataManager.getVersionedOzoneKey(volumeName, bucketName,
            absentKey, PROPOSED)));
  }

  /**
   * Only a key that stopped being visible to a plain read comes off the key
   * count. A marker written over a key that was already a marker, or over one
   * the bucket held no record of, hides nothing that was not hidden already.
   */
  @Test
  public void testBatchDeleteCountsOnlyTheKeysItHides() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);
    String markedKey = keyName + "-marked";
    seedCurrentVersion(markedKey, 150L, true);
    String absentKey = keyName + "-absent";

    long before = omMetrics.getNumKeys();
    new OMKeysDeleteRequest(
        batchDeleteRequest(PROPOSED, keyName, markedKey, absentKey),
        getBucketLayout()).validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(before - 1, omMetrics.getNumKeys());
  }

  /** The proposal is a floor for each key independently. */
  @Test
  public void testBatchDeleteRaisesTheProposalPerKey() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(PROPOSED + 10);

    new OMKeysDeleteRequest(batchDeleteRequest(PROPOSED, keyName),
        getBucketLayout()).validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(PROPOSED + 11, currentVersion().getVersionId());
  }

  /** A bucket without versioning keeps the old hard-delete behaviour. */
  @Test
  public void testBatchDeleteOnAnUnversionedBucketStillDeletes()
      throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());
    seedCurrentVersion(null);

    OMClientResponse response = new OMKeysDeleteRequest(
        batchDeleteRequest(PROPOSED, keyName), getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        response.getOMResponse().getStatus());
    assertNull(currentVersion());
  }

  /** A create over an existing key builds the open key from its current record, which can be a delete marker. */
  @Test
  public void testDataCommittedOverADeleteMarkerIsNotAMarker() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L, true);
    omMetadataManager.getOpenKeyTable(getBucketLayout()).put(
        omMetadataManager.getOpenKey(volumeName, bucketName, keyName, clientID), currentVersion());

    OMClientResponse response = new OMKeyCommitRequest(
        commitRequest(false, PROPOSED, 0L, clientID), getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 500L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertFalse(currentVersion().isDeleteMarker());
    assertTrue(noncurrentVersion(100L).isDeleteMarker());
  }

  /** A key first hsynced before versioning was enabled has no versionId, and its re-commit keeps none. */
  @Test
  public void testHsyncRecommitOfAKeyFromBeforeVersioningKeepsNoVersionId() throws Exception {
    setupVersionedBucket();
    OmKeyInfo legacy = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName, replicationConfig)
        .addMetadata(OzoneConsts.HSYNC_CLIENT_ID, String.valueOf(clientID))
        .build();
    omMetadataManager.getKeyTable(getBucketLayout()).put(
        omMetadataManager.getOzoneKey(volumeName, bucketName, keyName), legacy);

    commitAt(600L, PROPOSED, true);

    assertNull(currentVersion().getVersionId());
  }

  @Test
  public void testDeleteWithAStaleETagKeepsTheCurrentVersion() throws Exception {
    setupVersionedBucket();
    OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName, replicationConfig)
        .setVersionId(100L)
        .addMetadata(OzoneConsts.ETAG, "current")
        .build();
    omMetadataManager.getKeyTable(getBucketLayout()).put(
        omMetadataManager.getOzoneKey(volumeName, bucketName, keyName), keyInfo);
    OMRequest request = deleteRequest(PROPOSED);
    request = request.toBuilder().setDeleteKeyRequest(request.getDeleteKeyRequest().toBuilder()
        .setKeyArgs(request.getDeleteKeyRequest().getKeyArgs().toBuilder().setExpectedETag("stale"))).build();

    OMClientResponse response = new OMKeyDeleteRequest(request, getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(OzoneManagerProtocolProtos.Status.ETAG_MISMATCH, response.getOMResponse().getStatus());
    assertFalse(currentVersion().isDeleteMarker());
    assertNull(noncurrentVersion(100L));
  }

  @Test
  public void testDeleteWithAStaleUpdateIDKeepsTheCurrentVersion() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);
    OMRequest request = deleteRequest(PROPOSED);
    request = request.toBuilder().setDeleteKeyRequest(request.getDeleteKeyRequest().toBuilder()
        .setUpdateID(currentVersion().getUpdateID() + 1)).build();

    OMClientResponse response = new OMKeyDeleteRequest(request, getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(OzoneManagerProtocolProtos.Status.UPDATE_ID_NOT_MATCH, response.getOMResponse().getStatus());
    assertFalse(currentVersion().isDeleteMarker());
  }

  /** A key the batch left alone is reported with its error, so S3 does not list it as deleted. */
  @Test
  public void testBatchDeleteReportsTheKeysItLeft() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);
    String otherKey = keyName + "-other";
    seedCurrentVersion(otherKey, 150L);
    long otherUpdateID = omMetadataManager.getKeyTable(getBucketLayout())
        .get(omMetadataManager.getOzoneKey(volumeName, bucketName, otherKey)).getUpdateID();
    OMRequest request = batchDeleteRequest(PROPOSED, keyName, otherKey);
    request = request.toBuilder().setDeleteKeysRequest(request.getDeleteKeysRequest().toBuilder()
        .setDeleteKeys(request.getDeleteKeysRequest().getDeleteKeys().toBuilder()
            .addUpdateIDs(currentVersion().getUpdateID())
            .addUpdateIDs(otherUpdateID + 1))).build();

    OMClientResponse response = new OMKeysDeleteRequest(request, getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(OzoneManagerProtocolProtos.Status.PARTIAL_DELETE, response.getOMResponse().getStatus());
    OzoneManagerProtocolProtos.DeleteKeysResponse deleteKeysResponse =
        response.getOMResponse().getDeleteKeysResponse();
    assertEquals(1, deleteKeysResponse.getErrorsCount());
    assertEquals(otherKey, deleteKeysResponse.getErrors(0).getKey());
    assertEquals(OzoneManagerProtocolProtos.Status.UPDATE_ID_NOT_MATCH.name(),
        deleteKeysResponse.getErrors(0).getErrorCode());
    assertTrue(currentVersion().isDeleteMarker());
  }

  /** The marker time is stamped once in preExecute, so every OM writes the same one. */
  @Test
  public void testBatchDeleteStampsTheTimeSetInPreExecute() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);
    OMRequest request = batchDeleteRequest(VersionIdGenerator.UNSET_VERSION_ID, keyName);
    request = request.toBuilder().setDeleteKeysRequest(request.getDeleteKeysRequest().toBuilder()
        .setDeleteKeys(request.getDeleteKeysRequest().getDeleteKeys().toBuilder()
            .clearModificationTime())).build();

    OMRequest processed = new OMKeysDeleteRequest(request, getBucketLayout()).preExecute(ozoneManager);
    long stamped = processed.getDeleteKeysRequest().getDeleteKeys().getModificationTime();
    assertTrue(stamped > 0);

    new OMKeysDeleteRequest(processed, getBucketLayout()).validateAndUpdateCache(ozoneManager, 200L);
    assertEquals(stamped, currentVersion().getModificationTime());
  }

  private OMRequest batchDeleteRequest(long proposedVersionId, String... keys) {
    return OMRequest.newBuilder()
        .setDeleteKeysRequest(DeleteKeysRequest.newBuilder()
            .setDeleteKeys(DeleteKeyArgs.newBuilder()
                .setVolumeName(volumeName)
                .setBucketName(bucketName)
                .addAllKeys(java.util.Arrays.asList(keys))
                .setProposedVersionId(proposedVersionId)
                .setModificationTime(BATCH_TIME)))
        .setCmdType(OzoneManagerProtocolProtos.Type.DeleteKeys)
        .setClientId(UUID.randomUUID().toString()).build();
  }

  /** S3 inserts a delete marker even for a key that does not exist. */
  @Test
  public void testDeleteOfMissingKeyStillInsertsMarker() throws Exception {
    setupVersionedBucket();

    deleteAt(200L, PROPOSED);

    OmKeyInfo current = currentVersion();
    assertNotNull(current);
    assertTrue(current.isDeleteMarker());
    assertEquals(PROPOSED, current.getVersionId());
    assertNull(noncurrentVersion(VersionIdGenerator.UNSET_VERSION_ID));
  }

  /** Deleting a key whose current version is already a marker stacks another. */
  @Test
  public void testDeleteStacksAnotherMarker() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L, true);

    deleteAt(200L, PROPOSED);

    OmKeyInfo current = currentVersion();
    assertTrue(current.isDeleteMarker());
    assertEquals(PROPOSED, current.getVersionId());

    OmKeyInfo stacked = noncurrentVersion(100L);
    assertNotNull(stacked);
    assertTrue(stacked.isDeleteMarker());
  }

  @Test
  public void testDeleteOfPreVersioningRecordMovesItToNullVersion()
      throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(null);

    deleteAt(200L, PROPOSED);

    OmKeyInfo noncurrent =
        noncurrentVersion(VersionIdGenerator.UNSET_VERSION_ID);
    assertNotNull(noncurrent);
    assertTrue(noncurrent.isNullVersion());
    assertFalse(noncurrent.isDeleteMarker());
  }

  /**
   * Every version counts against the bucket's space quota: an overwrite adds
   * the new version's usage without releasing the version it supersedes.
   */
  @Test
  public void testEachVersionCountsAgainstUsedBytes() throws Exception {
    setupVersionedBucket();
    String bucketKey =
        omMetadataManager.getBucketKey(volumeName, bucketName);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        commitAt(500L, PROPOSED, false, 100L, clientID).getOMResponse().getStatus());
    long afterFirst = omMetadataManager.getBucketTable().get(bucketKey)
        .getUsedBytes();
    assertEquals(QuotaUtil.getReplicatedSize(100L, replicationConfig),
        afterFirst);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        commitAt(600L, LATER_PROPOSED, false, 300L, clientID + 1).getOMResponse().getStatus());
    long afterSecond = omMetadataManager.getBucketTable().get(bucketKey)
        .getUsedBytes();
    assertEquals(afterFirst
            + QuotaUtil.getReplicatedSize(300L, replicationConfig),
        afterSecond);
    assertEquals(2, omMetadataManager.getBucketTable().get(bucketKey)
        .getUsedNamespace());
  }

  @Test
  public void testVersionedWriteRejectedWhenSpaceQuotaExceeded()
      throws Exception {
    long quota = QuotaUtil.getReplicatedSize(150L, replicationConfig);
    setupVersionedBucket(quota, OzoneConsts.QUOTA_RESET);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        commitAt(500L, PROPOSED, false, 100L, clientID).getOMResponse().getStatus());
    // the first version is not released, so the second one no longer fits
    assertEquals(OzoneManagerProtocolProtos.Status.QUOTA_EXCEEDED,
        commitAt(600L, LATER_PROPOSED, false, 100L, clientID + 1)
            .getOMResponse().getStatus());

    OmKeyInfo current = currentVersion();
    assertEquals(PROPOSED, current.getVersionId());
    assertNull(noncurrentVersion(PROPOSED));
  }

  @Test
  public void testVersionedWriteRejectedWhenNamespaceQuotaExceeded()
      throws Exception {
    setupVersionedBucket(OzoneConsts.QUOTA_RESET, 1L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        commitAt(500L, PROPOSED, false, 0L, clientID).getOMResponse().getStatus());
    // each version is a record of its own, so the second one needs namespace
    assertEquals(OzoneManagerProtocolProtos.Status.QUOTA_EXCEEDED,
        commitAt(600L, LATER_PROPOSED, false, 0L, clientID + 1).getOMResponse().getStatus());
  }

  /** A delete marker is a record too, so it needs namespace quota. */
  @Test
  public void testDeleteMarkerRejectedWhenNamespaceQuotaExceeded()
      throws Exception {
    // the bucket already holds the one key its namespace quota allows
    setupVersionedBucket(OzoneConsts.QUOTA_RESET, 1L, 1L);
    seedCurrentVersion(100L);

    OMClientResponse response =
        new OMKeyDeleteRequest(deleteRequest(PROPOSED), getBucketLayout())
            .validateAndUpdateCache(ozoneManager, 200L);
    assertEquals(OzoneManagerProtocolProtos.Status.QUOTA_EXCEEDED,
        response.getOMResponse().getStatus());
    assertFalse(currentVersion().isDeleteMarker());
    // a rejected request must not leave the superseded version behind in the
    // versionedKeyTable cache
    assertNull(noncurrentVersion(100L));
  }

  /**
   * A delete marker holds no blocks, so it consumes namespace but no space,
   * and the superseded version keeps its own usage.
   */
  @Test
  public void testDeleteMarkerConsumesNamespaceButNoSpace() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);
    String bucketKey =
        omMetadataManager.getBucketKey(volumeName, bucketName);
    OmBucketInfo before = omMetadataManager.getBucketTable().get(bucketKey);
    long usedBytes = before.getUsedBytes();
    long usedNamespace = before.getUsedNamespace();

    deleteAt(200L, PROPOSED);

    OmBucketInfo after = omMetadataManager.getBucketTable().get(bucketKey);
    assertEquals(usedBytes, after.getUsedBytes());
    assertEquals(usedNamespace + 1, after.getUsedNamespace());
  }

  private static OmKeyLocationInfo block(long localId) {
    return new OmKeyLocationInfo.Builder().setBlockID(new BlockID(1L, localId)).setLength(100L).build();
  }

  private static Set<Long> localIds(OmKeyInfo keyInfo) {
    return keyInfo.getKeyLocationVersions().stream()
        .flatMap(group -> group.getLocationLists().stream())
        .flatMap(List::stream)
        .map(OmKeyLocationInfo::getLocalID)
        .collect(Collectors.toSet());
  }

  /**
   * Seeds a current version hsynced by {@code writerClientId} with one block, and that writer's open key, which also
   * holds a block allocated after the hsync.
   */
  private String seedHsyncedCurrentVersion(long writerClientId) throws Exception {
    OmKeyInfo committed = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName, replicationConfig)
        .setVersionId(100L)
        .addMetadata(OzoneConsts.HSYNC_CLIENT_ID, String.valueOf(writerClientId))
        .build();
    committed.setKeyLocationVersions(Collections.singletonList(
        new OmKeyLocationInfoGroup(0, Collections.singletonList(block(1L)))));
    omMetadataManager.getKeyTable(getBucketLayout()).put(
        omMetadataManager.getOzoneKey(volumeName, bucketName, keyName), committed);

    OmKeyInfo openKey = committed.toBuilder().build();
    openKey.setKeyLocationVersions(Collections.singletonList(
        new OmKeyLocationInfoGroup(0, Arrays.asList(block(1L), block(2L)))));
    String dbOpenKey = omMetadataManager.getOpenKey(volumeName, bucketName, keyName, writerClientId);
    omMetadataManager.getOpenKeyTable(getBucketLayout()).put(dbOpenKey, openKey);
    return dbOpenKey;
  }

  /**
   * A delete keeps the hsynced version, so its open key is fenced for cleanup to reclaim rather than commit, and keeps
   * only the block the kept version does not reference.
   */
  @Test
  public void testDeleteFencesTheHsyncOpenKeyWithoutTheKeptBlocks() throws Exception {
    setupVersionedBucket();
    String dbOpenKey = seedHsyncedCurrentVersion(clientID);

    deleteAt(200L, PROPOSED);

    OmKeyInfo openKey = omMetadataManager.getOpenKeyTable(getBucketLayout()).get(dbOpenKey);
    assertTrue(openKey.getMetadata().containsKey(OzoneConsts.DELETED_HSYNC_KEY));
    assertEquals(Collections.singleton(2L), localIds(openKey));
    assertEquals(Collections.singleton(1L), localIds(noncurrentVersion(100L)));
  }

  @Test
  public void testBatchDeleteFencesTheHsyncOpenKeyWithoutTheKeptBlocks() throws Exception {
    setupVersionedBucket();
    String dbOpenKey = seedHsyncedCurrentVersion(clientID);

    OMClientResponse response = new OMKeysDeleteRequest(batchDeleteRequest(PROPOSED, keyName), getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      response.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    omMetadataManager.getOpenKeyTable(getBucketLayout()).cleanupCache(Collections.singletonList(200L));

    OmKeyInfo openKey = omMetadataManager.getOpenKeyTable(getBucketLayout()).getSkipCache(dbOpenKey);
    assertTrue(openKey.getMetadata().containsKey(OzoneConsts.DELETED_HSYNC_KEY));
    assertEquals(Collections.singleton(2L), localIds(openKey));
  }

  /** Another writer's commit keeps the hsynced version, so the overwritten open key keeps only the other block. */
  @Test
  public void testOverwriteOfAnHsyncKeyKeepsTheBlocksOfTheKeptVersion() throws Exception {
    setupVersionedBucket();
    long hsyncClientId = clientID + 1;
    String dbOpenKey = seedHsyncedCurrentVersion(hsyncClientId);

    OMClientResponse response = commitAt(600L, PROPOSED, false, 0L, clientID);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());

    OmKeyInfo openKey = omMetadataManager.getOpenKeyTable(getBucketLayout()).get(dbOpenKey);
    assertTrue(openKey.getMetadata().containsKey(OzoneConsts.OVERWRITTEN_HSYNC_KEY));
    assertEquals(Collections.singleton(2L), localIds(openKey));
    assertEquals(Collections.singleton(1L), localIds(noncurrentVersion(100L)));
  }

  /** A missing key named twice in a batch takes one marker and one unit of namespace. */
  @Test
  public void testBatchDeleteOfAMissingKeyNamedTwiceInsertsOneMarker() throws Exception {
    setupVersionedBucket();
    String absentKey = keyName + "-absent";

    OMClientResponse response = new OMKeysDeleteRequest(
        batchDeleteRequest(PROPOSED, absentKey, absentKey), getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertEquals(1L, omMetadataManager.getBucketTable()
        .get(omMetadataManager.getBucketKey(volumeName, bucketName)).getUsedNamespace());
  }

  private OMKeysDeleteRequest deniedBatchDeleteRequest(String... keys) {
    return new OMKeysDeleteRequest(batchDeleteRequest(PROPOSED, keys), getBucketLayout()) {
      @Override
      @SuppressWarnings("parameternumber")
      protected void checkKeyAcls(OzoneManager ozoneManager, String volume, String bucket, String key,
          IAccessAuthorizer.ACLType aclType, OzoneObj.ResourceType resourceType, String volumeOwner)
          throws IOException {
        throw new OMException("denied", OMException.ResultCodes.PERMISSION_DENIED);
      }
    };
  }

  /** Existence is checked before permission, so a missing key on an unversioned bucket is reported as not found. */
  @Test
  public void testBatchDeleteOfAMissingKeyOnAnUnversionedBucketIsNotFound() throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());

    OMClientResponse response = deniedBatchDeleteRequest(keyName).validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(OzoneManagerProtocolProtos.Status.PARTIAL_DELETE, response.getOMResponse().getStatus());
    assertEquals(OMException.ResultCodes.KEY_NOT_FOUND.name(),
        response.getOMResponse().getDeleteKeysResponse().getErrors(0).getErrorCode());
  }

  /** A marker is a write, so a missing key without DELETE permission takes none. */
  @Test
  public void testBatchDeleteOfAMissingKeyWithoutPermissionInsertsNoMarker() throws Exception {
    setupVersionedBucket();

    OMClientResponse response = deniedBatchDeleteRequest(keyName).validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(OzoneManagerProtocolProtos.Status.PARTIAL_DELETE, response.getOMResponse().getStatus());
    assertEquals(OMException.ResultCodes.ACCESS_DENIED.name(),
        response.getOMResponse().getDeleteKeysResponse().getErrors(0).getErrorCode());
    assertNull(currentVersion());
  }

  private OMClientResponse createAt(long trxnLogIndex, KeyArgs.Builder conditions) throws Exception {
    KeyArgs keyArgs = conditions
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setKeyName(keyName)
        .setOwnerName("new-owner")
        .setModificationTime(BATCH_TIME)
        .setDataSize(0L)
        .setType(replicationConfig.getReplicationType())
        .setFactor(((RatisReplicationConfig) replicationConfig).getReplicationFactor())
        .addAcls(OzoneAcl.toProtobuf(OzoneAcl.parseAcl("user:reader:r")))
        .build();
    OMRequest request = OMRequest.newBuilder()
        .setCreateKeyRequest(CreateKeyRequest.newBuilder().setKeyArgs(keyArgs).setClientID(clientID))
        .setCmdType(OzoneManagerProtocolProtos.Type.CreateKey)
        .setUserInfo(OzoneManagerProtocolProtos.UserInfo.newBuilder().setUserName("new-owner"))
        .setClientId(UUID.randomUUID().toString()).build();
    when(ozoneManager.getOzoneLockProvider()).thenReturn(new OzoneLockProvider(false, false));
    when(ozoneManager.getObjectIdFromTxId(trxnLogIndex)).thenReturn(trxnLogIndex);
    return new OMKeyCreateRequest(request, getBucketLayout()).validateAndUpdateCache(ozoneManager, trxnLogIndex);
  }

  /** A key created over a delete marker is a new key, so it inherits nothing from the marker. */
  @Test
  public void testCreateOverADeleteMarkerInheritsNothingFromIt() throws Exception {
    setupVersionedBucket();
    deleteAt(200L, PROPOSED);
    OmKeyInfo marker = currentVersion();
    assertTrue(marker.isDeleteMarker());

    OMClientResponse response = createAt(300L, KeyArgs.newBuilder());

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    OmKeyInfo openKey = omMetadataManager.getOpenKeyTable(getBucketLayout())
        .get(omMetadataManager.getOpenKey(volumeName, bucketName, keyName, clientID));
    assertEquals("new-owner", openKey.getOwnerName());
    assertEquals(BATCH_TIME, openKey.getCreationTime());
    assertNotEquals(marker.getObjectID(), openKey.getObjectID());
    assertTrue(openKey.getAcls().contains(OzoneAcl.parseAcl("user:reader:r")));
  }

  /** If-None-Match:* succeeds on a deleted key, both when the key is created and when it is committed. */
  @Test
  public void testCreateIfAbsentSucceedsOverADeleteMarker() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);
    deleteAt(200L, PROPOSED);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        createAt(300L, KeyArgs.newBuilder().setExpectedDataGeneration(OzoneConsts.EXPECTED_GEN_CREATE_IF_ABSENT))
            .getOMResponse().getStatus());
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        new OMKeyCommitRequest(commitRequest(false, LATER_PROPOSED, 0L, clientID), getBucketLayout())
            .validateAndUpdateCache(ozoneManager, 400L).getOMResponse().getStatus());
    assertFalse(currentVersion().isDeleteMarker());
    assertTrue(noncurrentVersion(PROPOSED).isDeleteMarker());
  }

  @Test
  public void testIfMatchOverADeleteMarkerIsKeyNotFound() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L);
    deleteAt(200L, PROPOSED);

    assertEquals(OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND,
        createAt(300L, KeyArgs.newBuilder().setExpectedETag("etag")).getOMResponse().getStatus());

    OMRequest delete = deleteRequest(LATER_PROPOSED);
    OMRequest conditionalDelete = delete.toBuilder().setDeleteKeyRequest(delete.getDeleteKeyRequest().toBuilder()
        .setKeyArgs(delete.getDeleteKeyRequest().getKeyArgs().toBuilder().setExpectedETag("etag"))).build();
    assertEquals(OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND,
        new OMKeyDeleteRequest(conditionalDelete, getBucketLayout())
            .validateAndUpdateCache(ozoneManager, 400L).getOMResponse().getStatus());
  }

  /** A batch that fails as a whole deleted nothing, so it reports every key once. */
  @Test
  public void testAFailedBatchDeleteReportsEveryKey() throws Exception {
    setupVersionedBucket(OzoneConsts.QUOTA_RESET, 3L, 2L);
    seedCurrentVersion(100L);
    String otherKey = keyName + "-other";
    seedCurrentVersion(otherKey, 150L);

    OMClientResponse response = new OMKeysDeleteRequest(
        batchDeleteRequest(PROPOSED, keyName, "", otherKey), getBucketLayout())
        .validateAndUpdateCache(ozoneManager, 200L);

    assertEquals(OzoneManagerProtocolProtos.Status.QUOTA_EXCEEDED, response.getOMResponse().getStatus());
    List<String> undeleted = response.getOMResponse().getDeleteKeysResponse().getUnDeletedKeys().getKeysList();
    assertEquals(3, undeleted.size());
    assertTrue(undeleted.containsAll(Arrays.asList(keyName, "", otherKey)));
  }

  /** A batch that inserts no marker needs no quota, even if the bucket is already over it. */
  @Test
  public void testBatchDeleteWithoutMarkersIgnoresTheNamespaceQuota() throws Exception {
    setupVersionedBucket(OzoneConsts.QUOTA_RESET, 1L, 2L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        new OMKeysDeleteRequest(batchDeleteRequest(PROPOSED), getBucketLayout())
            .validateAndUpdateCache(ozoneManager, 200L).getOMResponse().getStatus());
  }

  /** An empty name would put the marker at the bucket's own path, outside the bucket's key prefix. */
  @Test
  public void testDeleteOfAnEmptyKeyNameInsertsNoMarker() throws Exception {
    setupVersionedBucket();
    keyName = "";

    assertEquals(OzoneManagerProtocolProtos.Status.INVALID_KEY_NAME,
        new OMKeyDeleteRequest(deleteRequest(PROPOSED), getBucketLayout())
            .validateAndUpdateCache(ozoneManager, 200L).getOMResponse().getStatus());
    assertNull(currentVersion());

    OMClientResponse response = new OMKeysDeleteRequest(
        batchDeleteRequest(PROPOSED, "", "absent"), getBucketLayout()).validateAndUpdateCache(ozoneManager, 300L);
    assertEquals(OzoneManagerProtocolProtos.Status.PARTIAL_DELETE, response.getOMResponse().getStatus());
    assertEquals(OMException.ResultCodes.INVALID_KEY_NAME.name(),
        response.getOMResponse().getDeleteKeysResponse().getErrors(0).getErrorCode());
    assertNull(currentVersion());
    keyName = "absent";
    assertTrue(currentVersion().isDeleteMarker());
  }

  /** A batch that asserts updateIDs does not match a delete marker, like the single-key delete. */
  @Test
  public void testDeleteWithAnUpdateIDDoesNotMatchADeleteMarker() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L, true);
    long updateID = currentVersion().getUpdateID();

    OMRequest delete = deleteRequest(PROPOSED);
    assertEquals(OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND,
        new OMKeyDeleteRequest(delete.toBuilder().setDeleteKeyRequest(
            delete.getDeleteKeyRequest().toBuilder().setUpdateID(updateID)).build(), getBucketLayout())
            .validateAndUpdateCache(ozoneManager, 200L).getOMResponse().getStatus());

    OMRequest batch = batchDeleteRequest(PROPOSED, keyName);
    OMClientResponse response = new OMKeysDeleteRequest(batch.toBuilder().setDeleteKeysRequest(
        batch.getDeleteKeysRequest().toBuilder().setDeleteKeys(
            batch.getDeleteKeysRequest().getDeleteKeys().toBuilder().addUpdateIDs(updateID))).build(),
        getBucketLayout()).validateAndUpdateCache(ozoneManager, 300L);
    assertEquals(OMException.ResultCodes.KEY_NOT_FOUND.name(),
        response.getOMResponse().getDeleteKeysResponse().getErrors(0).getErrorCode());
  }

  /** A commit rejected by quota must not leave the other writer's open key fenced in the cache. */
  @Test
  public void testRejectedOverwriteOfAnHsyncKeyLeavesItsOpenKey() throws Exception {
    setupVersionedBucket(OzoneConsts.QUOTA_RESET, 1L, 1L);
    String dbOpenKey = seedHsyncedCurrentVersion(clientID + 1);

    assertEquals(OzoneManagerProtocolProtos.Status.QUOTA_EXCEEDED,
        commitAt(600L, PROPOSED, false, 0L, clientID).getOMResponse().getStatus());

    OmKeyInfo openKey = omMetadataManager.getOpenKeyTable(getBucketLayout()).get(dbOpenKey);
    assertFalse(openKey.getMetadata().containsKey(OzoneConsts.OVERWRITTEN_HSYNC_KEY));
    assertEquals(2, localIds(openKey).size());
  }

  @Test
  public void testOverwriteOfAnHsyncKeyWithoutItsOpenKey() throws Exception {
    setupVersionedBucket();
    omMetadataManager.getOpenKeyTable(getBucketLayout()).delete(seedHsyncedCurrentVersion(clientID + 1));

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        commitAt(600L, PROPOSED, false, 0L, clientID).getOMResponse().getStatus());
    assertNotNull(noncurrentVersion(100L));
  }

  /** A noncurrent version is no longer being written, whether an overwrite or a delete superseded it. */
  @Test
  public void testNoncurrentVersionDropsTheHsyncClientId() throws Exception {
    setupVersionedBucket();
    seedHsyncedCurrentVersion(clientID + 1);
    commitAt(600L, PROPOSED, false, 0L, clientID);
    assertFalse(noncurrentVersion(100L).getMetadata().containsKey(OzoneConsts.HSYNC_CLIENT_ID));

    keyName = keyName + "-deleted";
    seedHsyncedCurrentVersion(clientID + 1);
    deleteAt(700L, PROPOSED);
    assertFalse(noncurrentVersion(100L).getMetadata().containsKey(OzoneConsts.HSYNC_CLIENT_ID));
  }

  /** Mimics the native authorizer, which cannot check DELETE on a key that does not exist. */
  private static void checkAclsOfMissingKey(IAccessAuthorizer.ACLType aclType, boolean canCreate) throws OMException {
    if (aclType == IAccessAuthorizer.ACLType.DELETE) {
      throw new OMException("Key not found, checkAccess failed", OMException.ResultCodes.KEY_NOT_FOUND);
    }
    assertEquals(IAccessAuthorizer.ACLType.CREATE, aclType);
    if (!canCreate) {
      throw new OMException("denied", OMException.ResultCodes.PERMISSION_DENIED);
    }
  }

  private OMKeyDeleteRequest nativeAclDeleteRequest(boolean canCreate) {
    return new OMKeyDeleteRequest(deleteRequest(PROPOSED), getBucketLayout()) {
      @Override
      protected void checkKeyAcls(OzoneManager om, String volume, String bucket, String key,
          IAccessAuthorizer.ACLType aclType, OzoneObj.ResourceType resourceType) throws IOException {
        checkAclsOfMissingKey(aclType, canCreate);
      }
    };
  }

  private OMClientResponse nativeAclBatchDelete(boolean canCreate) throws Exception {
    return new OMKeysDeleteRequest(batchDeleteRequest(PROPOSED, keyName), getBucketLayout()) {
      @Override
      @SuppressWarnings("parameternumber")
      protected void checkKeyAcls(OzoneManager om, String volume, String bucket, String key,
          IAccessAuthorizer.ACLType aclType, OzoneObj.ResourceType resourceType, String volumeOwner)
          throws IOException {
        checkAclsOfMissingKey(aclType, canCreate);
      }
    }.validateAndUpdateCache(ozoneManager, 200L);
  }

  /** With native ACLs a missing key has no ACL to check, so its marker needs the permission to create a key. */
  @Test
  public void testNativeAclDeleteOfAMissingKeyNeedsCreatePermission() throws Exception {
    setupVersionedBucket();

    assertNotNull(nativeAclDeleteRequest(true).preExecute(ozoneManager));
    OMException denied = assertThrows(OMException.class,
        () -> nativeAclDeleteRequest(false).preExecute(ozoneManager));
    assertEquals(OMException.ResultCodes.PERMISSION_DENIED, denied.getResult());

    assertEquals(OzoneManagerProtocolProtos.Status.PARTIAL_DELETE,
        nativeAclBatchDelete(false).getOMResponse().getStatus());
    assertNull(currentVersion());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, nativeAclBatchDelete(true).getOMResponse().getStatus());
    assertTrue(currentVersion().isDeleteMarker());
  }

  @Test
  public void testNativeAclDeleteOfAMissingKeyOnAnUnversionedBucketIsNotFound() throws Exception {
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, getBucketLayout());

    OMException notFound = assertThrows(OMException.class,
        () -> nativeAclDeleteRequest(true).preExecute(ozoneManager));
    assertEquals(OMException.ResultCodes.KEY_NOT_FOUND, notFound.getResult());
  }

  /** The native DELETE check sees a delete marker as a missing key rather than checking the ACLs it carries. */
  @Test
  public void testNativeAclDeleteCheckTreatsADeleteMarkerAsMissing() throws Exception {
    setupVersionedBucket();
    seedCurrentVersion(100L, true);
    OzoneObj key = OzoneObjInfo.Builder.newBuilder()
        .setVolumeName(volumeName).setBucketName(bucketName).setKeyName(keyName)
        .setResType(OzoneObj.ResourceType.KEY).setStoreType(OzoneObj.StoreType.OZONE).build();
    RequestContext context = RequestContext.newBuilder()
        .setClientUgi(UserGroupInformation.createRemoteUser("other"))
        .setAclType(IAccessAuthorizer.ACLIdentityType.USER)
        .setAclRights(IAccessAuthorizer.ACLType.DELETE).build();

    OMException notFound = assertThrows(OMException.class, () -> keyManager.checkAccess(key, context));
    assertEquals(OMException.ResultCodes.KEY_NOT_FOUND, notFound.getResult());
  }

  /**
   * Completing a multipart upload does not fence the hsync open key, so a cleanup commit that was already queued is
   * applied over the completed key.
   */
  @Test
  public void testQueuedCleanupCommitOfASupersededHsyncKeyIsRejected() throws Exception {
    setupVersionedBucket();
    String dbOpenKey = seedHsyncedCurrentVersion(clientID);
    CommitKeyRequest.Builder queued = omMetadataManager
        .getExpiredOpenKeys(Duration.ofDays(1), 10, getBucketLayout(), Duration.ZERO).getHsyncKeys().get(0);
    seedCurrentVersion(200L);

    OMRequest cleanup = OMRequest.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.CommitKey)
        .setCommitKeyRequest(queued)
        .setClientId(UUID.randomUUID().toString())
        .build();
    OMClientResponse response =
        new OMKeyCommitRequest(cleanup, getBucketLayout()).validateAndUpdateCache(ozoneManager, 600L);

    assertEquals(OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND, response.getOMResponse().getStatus());
    assertEquals(200L, currentVersion().getVersionId());
    assertNull(noncurrentVersion(200L));
    assertNotNull(omMetadataManager.getOpenKeyTable(getBucketLayout()).get(dbOpenKey));
  }

  /** Cleanup can still close the version the client hsynced. */
  @Test
  public void testCleanupCommitOfTheCurrentHsyncKeyKeepsItsVersionId() throws Exception {
    setupVersionedBucket();
    seedHsyncedCurrentVersion(clientID);
    CommitKeyRequest.Builder queued = omMetadataManager
        .getExpiredOpenKeys(Duration.ofDays(1), 10, getBucketLayout(), Duration.ZERO).getHsyncKeys().get(0);

    OMRequest cleanup = OMRequest.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.CommitKey)
        .setCommitKeyRequest(queued)
        .setClientId(UUID.randomUUID().toString())
        .build();
    OMClientResponse response =
        new OMKeyCommitRequest(cleanup, getBucketLayout()).validateAndUpdateCache(ozoneManager, 600L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertEquals(100L, currentVersion().getVersionId());
  }

  @Test
  public void testNumKeysCountsAKeyOnceHoweverManyVersionsItHas() throws Exception {
    setupVersionedBucket();
    long before = omMetrics.getNumKeys();

    commitAt(500L, PROPOSED);
    commitAt(501L, PROPOSED + 1, false, 0L, clientID + 1);
    assertEquals(before + 1, omMetrics.getNumKeys());

    deleteAt(502L, PROPOSED + 2);
    assertEquals(before, omMetrics.getNumKeys());

    // Writing over the delete marker makes the key visible again.
    commitAt(503L, PROPOSED + 3, false, 0L, clientID + 2);
    assertEquals(before + 1, omMetrics.getNumKeys());

    // The commit that closes an hsynced key counts it, as its hsyncs do not.
    deleteAt(504L, PROPOSED + 4);
    commitAt(505L, PROPOSED + 5, true, 0L, clientID + 3);
    assertEquals(before, omMetrics.getNumKeys());
    commitAt(506L, PROPOSED + 6, false, 0L, clientID + 3);
    assertEquals(before + 1, omMetrics.getNumKeys());
  }

  private int expiredHsyncKeys() throws Exception {
    return omMetadataManager.getExpiredOpenKeys(Duration.ofDays(1), 10, getBucketLayout(), Duration.ZERO)
        .getHsyncKeys().size();
  }

  /**
   * An hsync open key stays under the old name when its key is renamed, which can happen before versioning is enabled.
   * Cleanup must not commit it over whatever the old name holds now.
   */
  @Test
  public void testCleanupSkipsTheOpenKeyOfARenamedHsyncKey() throws Exception {
    setupVersionedBucket();
    String dbOpenKey = seedHsyncedCurrentVersion(clientID);
    assertEquals(1, expiredHsyncKeys());

    String ozoneKey = omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);
    OmKeyInfo renamed = currentVersion();
    omMetadataManager.getKeyTable(getBucketLayout()).delete(ozoneKey);
    omMetadataManager.getKeyTable(getBucketLayout()).put(
        omMetadataManager.getOzoneKey(volumeName, bucketName, keyName + "-renamed"), renamed);
    assertEquals(0, expiredHsyncKeys());

    deleteAt(200L, PROPOSED);
    assertTrue(currentVersion().isDeleteMarker());
    assertEquals(0, expiredHsyncKeys());
    // Its blocks are still referenced by the renamed key, so the open key is not reclaimed either.
    OmKeyInfo openKey = omMetadataManager.getOpenKeyTable(getBucketLayout()).get(dbOpenKey);
    assertFalse(openKey.getMetadata().containsKey(OzoneConsts.DELETED_HSYNC_KEY));
  }

  @ParameterizedTest
  @EnumSource(value = BucketVersioningStatus.class, names = {"ENABLED", "SUSPENDED"})
  public void testRenameIsRejectedOnAVersionedBucket(BucketVersioningStatus status) throws Exception {
    setupVersionedBucket();
    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    omMetadataManager.getBucketTable().addCacheEntry(new CacheKey<>(bucketKey), CacheValue.get(2L,
        omMetadataManager.getBucketTable().get(bucketKey).toBuilder().setVersioningStatus(status).build()));
    seedCurrentVersion(100L);
    String toKeyName = keyName + "-renamed";

    OMRequest rename = OMRequest.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.RenameKey)
        .setClientId(UUID.randomUUID().toString())
        .setRenameKeyRequest(RenameKeyRequest.newBuilder()
            .setKeyArgs(KeyArgs.newBuilder()
                .setVolumeName(volumeName).setBucketName(bucketName).setKeyName(keyName))
            .setToKeyName(toKeyName))
        .build();
    assertEquals(OzoneManagerProtocolProtos.Status.NOT_SUPPORTED_OPERATION,
        new OMKeyRenameRequest(rename, getBucketLayout()).validateAndUpdateCache(ozoneManager, 200L)
            .getOMResponse().getStatus());

    OMRequest batchRename = OMRequest.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.RenameKeys)
        .setClientId(UUID.randomUUID().toString())
        .setRenameKeysRequest(RenameKeysRequest.newBuilder()
            .setRenameKeysArgs(RenameKeysArgs.newBuilder()
                .setVolumeName(volumeName).setBucketName(bucketName)
                .addRenameKeysMap(RenameKeysMap.newBuilder().setFromKeyName(keyName).setToKeyName(toKeyName))))
        .build();
    assertEquals(OzoneManagerProtocolProtos.Status.NOT_SUPPORTED_OPERATION,
        new OMKeysRenameRequest(batchRename, getBucketLayout()).validateAndUpdateCache(ozoneManager, 300L)
            .getOMResponse().getStatus());

    assertNotNull(currentVersion());
    assertNull(omMetadataManager.getKeyTable(getBucketLayout()).get(
        omMetadataManager.getOzoneKey(volumeName, bucketName, toKeyName)));
  }
}
