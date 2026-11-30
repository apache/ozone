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

package org.apache.hadoop.ozone.om;

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.ozone.OzoneConsts.TRANSACTION_INFO_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_DB_DIRS;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_MPU_EXPIRE_THRESHOLD;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_MPU_EXPIRE_THRESHOLD_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_OPEN_KEY_EXPIRE_THRESHOLD;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_OPEN_KEY_EXPIRE_THRESHOLD_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DB_MAX_OPEN_FILES_DEFAULT;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.BUCKET_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.COMPACTION_LOG_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.DELEGATION_TOKEN_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.DELETED_DIR_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.DELETED_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.DIRECTORY_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.FILE_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.KEY_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.LIFECYCLE_CONFIGURATION_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.LIFECYCLE_SCAN_STATE_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.META_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.MULTIPART_INFO_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.MULTIPART_PARTS_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.OPEN_FILE_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.OPEN_KEY_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.PREFIX_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.PRINCIPAL_TO_ACCESS_IDS_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.S3_REVOKED_STS_TOKEN_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.S3_SECRET_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.SNAPSHOT_INFO_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.SNAPSHOT_RENAMED_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.TENANT_ACCESS_ID_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.TENANT_STATE_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.TRANSACTION_INFO_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.USER_TABLE;
import static org.apache.hadoop.ozone.om.codec.OMDBDefinition.VOLUME_TABLE;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.BUCKET_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.VOLUME_NOT_FOUND;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.StorageType;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.hdds.utils.db.DBCheckpoint;
import org.apache.hadoop.hdds.utils.db.RDBStore;
import org.apache.hadoop.hdds.utils.db.TypedTable;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.om.codec.OMDBDefinition;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.ListOpenFilesResult;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfoGroup;
import org.apache.hadoop.ozone.om.helpers.OmMultipartKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartPartInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartPartKey;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUpload;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.OpenKeySession;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.util.OMMultipartUploadUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ExpiredMultipartUploadInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ExpiredMultipartUploadsBucket;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OpenKey;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OpenKeyBucket;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.PartKeyInfo;
import org.apache.hadoop.ozone.snapshot.ListSnapshotResponse;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.MockClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests OzoneManager MetadataManager.
 */
public class TestOmMetadataManager {

  static final String[] ALL_TABLES = new String[] {
      USER_TABLE,
      VOLUME_TABLE,
      BUCKET_TABLE,
      KEY_TABLE,
      DELETED_TABLE,
      OPEN_KEY_TABLE,
      MULTIPART_INFO_TABLE,
      MULTIPART_PARTS_TABLE,
      S3_SECRET_TABLE,
      DELEGATION_TOKEN_TABLE,
      PREFIX_TABLE,
      TRANSACTION_INFO_TABLE,
      DIRECTORY_TABLE,
      FILE_TABLE,
      DELETED_DIR_TABLE,
      OPEN_FILE_TABLE,
      META_TABLE,
      TENANT_ACCESS_ID_TABLE,
      PRINCIPAL_TO_ACCESS_IDS_TABLE,
      TENANT_STATE_TABLE,
      SNAPSHOT_INFO_TABLE,
      SNAPSHOT_RENAMED_TABLE,
      COMPACTION_LOG_TABLE,
      S3_REVOKED_STS_TOKEN_TABLE,
      LIFECYCLE_CONFIGURATION_TABLE,
      LIFECYCLE_SCAN_STATE_TABLE
  };

  private OMMetadataManager omMetadataManager;
  private OzoneConfiguration ozoneConfiguration;
  @TempDir
  private File folder;

  @BeforeEach
  public void setup() throws Exception {
    ozoneConfiguration = new OzoneConfiguration();
    ozoneConfiguration.set(OZONE_OM_DB_DIRS,
        folder.getAbsolutePath());
    omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration, null);
  }

  @Test
  public void testTransactionTable() throws Exception {
    omMetadataManager.getTransactionInfoTable().put(TRANSACTION_INFO_KEY,
        TransactionInfo.valueOf(1, 100));

    omMetadataManager.getTransactionInfoTable().put(TRANSACTION_INFO_KEY,
        TransactionInfo.valueOf(2, 200));

    omMetadataManager.getTransactionInfoTable().put(TRANSACTION_INFO_KEY,
        TransactionInfo.valueOf(3, 250));

    TransactionInfo transactionInfo =
        omMetadataManager.getTransactionInfoTable().get(TRANSACTION_INFO_KEY);

    assertEquals(3, transactionInfo.getTerm());
    assertEquals(250, transactionInfo.getTransactionIndex());
  }

  @Test
  public void testListVolumes() throws Exception {
    String ownerName = "owner";
    OmVolumeArgs.Builder argsBuilder = OmVolumeArgs.newBuilder()
        .setAdminName("admin")
        .setOwnerName(ownerName);

    String volName;
    OmVolumeArgs omVolumeArgs;
    for (int i = 0; i < 50; i++) {
      volName = "vol" + i;
      omVolumeArgs = argsBuilder
          .setVolume(volName)
          .build();

      OMRequestTestUtils.addVolumeToOM(omMetadataManager, omVolumeArgs);
      OMRequestTestUtils.addUserToDB(volName, ownerName, omMetadataManager);
    }

    // Test list volumes with setting startVolume that
    // was not part of the result.
    String prefix = "";
    int totalVol = omMetadataManager
        .listVolumes(ownerName, prefix, null, 100)
        .size();
    int startOrder = 10;
    String startVolume = "vol" + startOrder;
    List<OmVolumeArgs> volumeList = omMetadataManager.listVolumes(ownerName,
        prefix, startVolume, 100);
    assertEquals(volumeList.size(), totalVol - startOrder - 1);
  }

  @Test
  public void testListAllVolumes() throws Exception {
    OmVolumeArgs.Builder argsBuilder =
        OmVolumeArgs.newBuilder().setAdminName("admin");
    String volName;
    String ownerName;
    for (int i = 0; i < 50; i++) {
      ownerName = "owner" + i;
      volName = "vola" + i;
      OmVolumeArgs omVolumeArgs = argsBuilder.
          setOwnerName(ownerName).setVolume(volName).build();
      OMRequestTestUtils.addVolumeToOM(omMetadataManager, omVolumeArgs);
      OMRequestTestUtils.addUserToDB(volName, ownerName, omMetadataManager);
    }
    for (int i = 0; i < 50; i++) {
      ownerName = "owner" + i;
      volName = "volb" + i;
      OmVolumeArgs omVolumeArgs = argsBuilder.
          setOwnerName(ownerName).setVolume(volName).build();
      OMRequestTestUtils.addVolumeToOM(omMetadataManager, omVolumeArgs);
      OMRequestTestUtils.addUserToDB(volName, ownerName, omMetadataManager);
    }

    String prefix = "";
    String startKey = "";

    // Test list all volumes
    List<OmVolumeArgs> volListA = omMetadataManager.listVolumes(null,
        prefix, startKey, 1000);
    assertEquals(volListA.size(), 100);

    // Test list all volumes with prefix
    prefix = "volb";
    List<OmVolumeArgs> volListB = omMetadataManager.listVolumes(null,
        prefix, startKey, 1000);
    assertEquals(volListB.size(), 50);

    // Test list all volumes with setting startVolume
    // that was not part of result.
    prefix = "";
    int totalVol = volListB.size();
    int startOrder = 0;
    startKey = "volb" + startOrder;
    List<OmVolumeArgs> volListC = omMetadataManager.listVolumes(null,
        prefix, startKey, 1000);
    assertEquals(volListC.size(), totalVol - startOrder - 1);
  }

  @Test
  public void testListBuckets() throws Exception {
    String volumeName1 = "volumeA";
    String prefixBucketNameWithOzoneOwner = "ozoneBucket";
    String prefixBucketNameWithHadoopOwner = "hadoopBucket";

    OMRequestTestUtils.addVolumeToDB(volumeName1, omMetadataManager);

    TreeSet<String> volumeABucketsPrefixWithOzoneOwner = new TreeSet<>();

    // Add exact name in prefixBucketNameWithOzoneOwner without postfix.
    volumeABucketsPrefixWithOzoneOwner.add(prefixBucketNameWithOzoneOwner);
    addBucketsToCache(volumeName1, prefixBucketNameWithOzoneOwner);
    for (int i = 1; i < 100; i++) {
      if (i % 2 == 0) { // This part adds 49 buckets.
        volumeABucketsPrefixWithOzoneOwner.add(
            prefixBucketNameWithOzoneOwner + i);
        addBucketsToCache(volumeName1, prefixBucketNameWithOzoneOwner + i);
      } else {
        addBucketsToCache(volumeName1, prefixBucketNameWithHadoopOwner + i);
      }
    }

    String volumeName2 = "volumeB";
    TreeSet<String> volumeBBucketsPrefixWithHadoopOwner = new TreeSet<>();
    OMRequestTestUtils.addVolumeToDB(volumeName2, omMetadataManager);

    // Add exact name in prefixBucketNameWithOzoneOwner without postfix.
    addBucketsToCache(volumeName2, prefixBucketNameWithOzoneOwner);
    for (int i = 1; i < 100; i++) {
      if (i % 2 == 0) { // This part adds 49 buckets.
        addBucketsToCache(volumeName2, prefixBucketNameWithOzoneOwner + i);
      } else {
        volumeBBucketsPrefixWithHadoopOwner.add(
            prefixBucketNameWithHadoopOwner + i);
        addBucketsToCache(volumeName2, prefixBucketNameWithHadoopOwner + i);
      }
    }

    // VOLUME A

    // List all buckets which have prefix ozoneBucket
    List<OmBucketInfo> omBucketInfoList =
        omMetadataManager.listBuckets(volumeName1,
            null, prefixBucketNameWithOzoneOwner, 100, false);

    // Cause adding a exact name in prefixBucketNameWithOzoneOwner
    // and another 49 buckets, so if we list buckets with --prefix
    // prefixBucketNameWithOzoneOwner, we should get 50 buckets.
    assertEquals(omBucketInfoList.size(), 50);

    for (OmBucketInfo omBucketInfo : omBucketInfoList) {
      assertTrue(omBucketInfo.getBucketName().startsWith(
          prefixBucketNameWithOzoneOwner));
    }


    String startBucket = prefixBucketNameWithOzoneOwner + 10;
    omBucketInfoList =
        omMetadataManager.listBuckets(volumeName1,
            startBucket, prefixBucketNameWithOzoneOwner,
            100, false);

    assertEquals(volumeABucketsPrefixWithOzoneOwner.tailSet(
        startBucket).size() - 1, omBucketInfoList.size());

    startBucket = prefixBucketNameWithOzoneOwner + 38;
    omBucketInfoList =
        omMetadataManager.listBuckets(volumeName1,
            startBucket, prefixBucketNameWithOzoneOwner,
            100, false);

    assertEquals(volumeABucketsPrefixWithOzoneOwner.tailSet(
        startBucket).size() - 1, omBucketInfoList.size());

    for (OmBucketInfo omBucketInfo : omBucketInfoList) {
      assertTrue(omBucketInfo.getBucketName().startsWith(
          prefixBucketNameWithOzoneOwner));
      assertNotEquals(prefixBucketNameWithOzoneOwner + 10, omBucketInfo.getBucketName());
    }

    // VOLUME B

    omBucketInfoList = omMetadataManager.listBuckets(volumeName2,
        null, prefixBucketNameWithHadoopOwner, 100, false);

    // Cause adding a exact name in prefixBucketNameWithOzoneOwner
    // and another 49 buckets, so if we list buckets with --prefix
    // prefixBucketNameWithOzoneOwner, we should get 50 buckets.
    assertEquals(omBucketInfoList.size(), 50);

    for (OmBucketInfo omBucketInfo : omBucketInfoList) {
      assertTrue(omBucketInfo.getBucketName().startsWith(
          prefixBucketNameWithHadoopOwner));
    }

    // Try to get buckets by count 10, like that get all buckets in the
    // volumeB with prefixBucketNameWithHadoopOwner.
    startBucket = null;
    TreeSet<String> expectedBuckets = new TreeSet<>();
    for (int i = 0; i < 5; i++) {

      omBucketInfoList = omMetadataManager.listBuckets(volumeName2,
          startBucket, prefixBucketNameWithHadoopOwner, 10, false);

      assertEquals(omBucketInfoList.size(), 10);

      for (OmBucketInfo omBucketInfo : omBucketInfoList) {
        expectedBuckets.add(omBucketInfo.getBucketName());
        assertTrue(omBucketInfo.getBucketName().startsWith(
            prefixBucketNameWithHadoopOwner));
        startBucket =  omBucketInfo.getBucketName();
      }
    }


    assertEquals(volumeBBucketsPrefixWithHadoopOwner, expectedBuckets);
    // As now we have iterated all 50 buckets, calling next time should
    // return empty list.
    omBucketInfoList = omMetadataManager.listBuckets(volumeName2,
        startBucket, prefixBucketNameWithHadoopOwner, 10, false);

    assertEquals(omBucketInfoList.size(), 0);

  }

  private void addBucketsToCache(String volumeName, String bucketName) {

    OmBucketInfo omBucketInfo = OmBucketInfo.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setStorageType(StorageType.DISK)
        .setIsVersionEnabled(false)
        .build();

    omMetadataManager.getBucketTable().addCacheEntry(
        new CacheKey<>(omMetadataManager.getBucketKey(volumeName, bucketName)),
        CacheValue.get(1, omBucketInfo));
  }

  @Test
  public void testListKeys() throws Exception {

    String volumeNameA = "volumeA";
    String volumeNameB = "volumeB";
    String ozoneBucket = "ozoneBucket";
    String hadoopBucket = "hadoopBucket";
    String ozoneTestBucket = "ozoneBucket-Test";

    // Create volumes and buckets.
    OMRequestTestUtils.addVolumeToDB(volumeNameA, omMetadataManager);
    OMRequestTestUtils.addVolumeToDB(volumeNameB, omMetadataManager);
    addBucketsToCache(volumeNameA, ozoneBucket);
    addBucketsToCache(volumeNameB, hadoopBucket);
    addBucketsToCache(volumeNameA, ozoneTestBucket);

    String prefixKeyA = "key-a";
    String prefixKeyB = "key-b";
    String prefixKeyC = "key-c";
    TreeSet<String> keysASet = new TreeSet<>();
    for (int i = 1; i <= 100; i++) {
      if (i % 2 == 0) {
        keysASet.add(prefixKeyA + i);
        addKeysToOM(volumeNameA, ozoneBucket, prefixKeyA + i, i);
      } else {
        addKeysToOM(volumeNameA, hadoopBucket, prefixKeyB + i, i);
      }
    }
    addKeysToOM(volumeNameA, ozoneTestBucket, prefixKeyC + 0, 0);

    TreeSet<String> keysBVolumeBSet = new TreeSet<>();
    for (int i = 1; i <= 100; i++) {
      if (i % 2 == 0) {
        addKeysToOM(volumeNameB, ozoneBucket, prefixKeyA + i, i);
      } else {
        keysBVolumeBSet.add(
            prefixKeyB + i);
        addKeysToOM(volumeNameB, hadoopBucket, prefixKeyB + i, i);
      }
    }


    // List all keys which have prefix "key-a"
    List<OmKeyInfo> omKeyInfoList =
        omMetadataManager.listKeys(volumeNameA, ozoneBucket,
            null, prefixKeyA, 100).getKeys();

    assertEquals(omKeyInfoList.size(),  50);

    for (OmKeyInfo omKeyInfo : omKeyInfoList) {
      assertTrue(omKeyInfo.getKeyName().startsWith(
          prefixKeyA));
    }


    String startKey = prefixKeyA + 10;
    omKeyInfoList =
        omMetadataManager.listKeys(volumeNameA, ozoneBucket,
            startKey, prefixKeyA, 100).getKeys();

    assertEquals(keysASet.tailSet(
        startKey).size() - 1, omKeyInfoList.size());

    startKey = prefixKeyA + 38;
    omKeyInfoList =
        omMetadataManager.listKeys(volumeNameA, ozoneBucket,
            startKey, prefixKeyA, 100).getKeys();

    assertEquals(keysASet.tailSet(
        startKey).size() - 1, omKeyInfoList.size());

    for (OmKeyInfo omKeyInfo : omKeyInfoList) {
      assertTrue(omKeyInfo.getKeyName().startsWith(
          prefixKeyA));
      assertNotEquals(prefixKeyA + 38, omKeyInfo.getBucketName());
    }



    omKeyInfoList = omMetadataManager.listKeys(volumeNameB, hadoopBucket,
        null, prefixKeyB, 100).getKeys();

    assertEquals(omKeyInfoList.size(),  50);

    for (OmKeyInfo omKeyInfo : omKeyInfoList) {
      assertTrue(omKeyInfo.getKeyName().startsWith(
          prefixKeyB));
    }

    // Try to get keys by count 10, like that get all keys in the
    // volumeB/ozoneBucket with "key-a".
    startKey = null;
    TreeSet<String> expectedKeys = new TreeSet<>();
    for (int i = 0; i < 5; i++) {

      omKeyInfoList = omMetadataManager.listKeys(volumeNameB, hadoopBucket,
          startKey, prefixKeyB, 10).getKeys();

      assertEquals(10, omKeyInfoList.size());

      for (OmKeyInfo omKeyInfo : omKeyInfoList) {
        expectedKeys.add(omKeyInfo.getKeyName());
        assertTrue(omKeyInfo.getKeyName().startsWith(
            prefixKeyB));
        startKey =  omKeyInfo.getKeyName();
      }
    }

    assertEquals(expectedKeys, keysBVolumeBSet);


    // As now we have iterated all 50 buckets, calling next time should
    // return empty list.
    omKeyInfoList = omMetadataManager.listKeys(volumeNameB, hadoopBucket,
        startKey, prefixKeyB, 10).getKeys();

    assertEquals(omKeyInfoList.size(), 0);

    // List all keys with empty prefix
    omKeyInfoList = omMetadataManager.listKeys(volumeNameA, ozoneBucket,
        null, null, 100).getKeys();
    assertEquals(50, omKeyInfoList.size());
    for (OmKeyInfo omKeyInfo : omKeyInfoList) {
      assertTrue(omKeyInfo.getKeyName().startsWith(
          prefixKeyA));
    }
  }

  @Test
  public void testListKeysWithStartKeyBeforePrefix() throws Exception {
    String volumeName = "volumeA";
    String bucketName = "startKeyBeforePrefix";
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    // Even index keys go to the DB and odd index keys to the cache.
    addKeysToOM(volumeName, bucketName, "dir1/dir2/file1", 0);
    addKeysToOM(volumeName, bucketName, "dir1/file2", 2);
    addKeysToOM(volumeName, bucketName, "dir1bh/file1", 4);
    addKeysToOM(volumeName, bucketName, "dir1bha/file1", 6);
    addKeysToOM(volumeName, bucketName, "dir1bhb/file1", 1);
    addKeysToOM(volumeName, bucketName, "dir2/file1", 8);

    List<String> expected = Arrays.asList("dir1bh/file1", "dir1bha/file1", "dir1bhb/file1");

    // startKey exists and sorts before keyPrefix, with non-matching keys in between.
    assertEquals(expected, listKeyNames(volumeName, bucketName, "dir1/dir2/file1", "dir1bh", 100));
    // startKey does not exist and sorts before keyPrefix.
    assertEquals(expected, listKeyNames(volumeName, bucketName, "a", "dir1bh", 100));
    assertEquals(expected, listKeyNames(volumeName, bucketName, null, "dir1bh", 100));

    // Pagination continues from the last returned key.
    assertEquals(expected.subList(0, 2), listKeyNames(volumeName, bucketName, "dir1/dir2/file1", "dir1bh", 2));
    assertEquals(expected.subList(2, 3), listKeyNames(volumeName, bucketName, "dir1bha/file1", "dir1bh", 2));

    // startKey sorts after every key matching keyPrefix.
    assertEquals(Collections.emptyList(), listKeyNames(volumeName, bucketName, "dir1bi", "dir1bh", 100));
  }

  /**
   * keyPrefix "/" maps to the DB prefix of the bucket, so it also matches keys that sort before "/",
   * and pagination must not restart from the first key.
   */
  @Test
  public void testListKeysWithSlashPrefixAndStartKeyBeforeSlash() throws Exception {
    String volumeName = "volumeA";
    String bucketName = "slashPrefix";
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    // Even index keys go to the DB and odd index keys to the cache.
    addKeysToOM(volumeName, bucketName, ".cache/0", 0);
    addKeysToOM(volumeName, bucketName, ".cache/1", 1);
    addKeysToOM(volumeName, bucketName, ".cache/2", 2);
    addKeysToOM(volumeName, bucketName, "/keep", 3);

    List<String> expected = Arrays.asList(".cache/0", ".cache/1", ".cache/2", "/keep");

    assertEquals(expected.subList(0, 2), listKeyNames(volumeName, bucketName, null, "/", 2));
    assertEquals(expected.subList(2, 4), listKeyNames(volumeName, bucketName, ".cache/1", "/", 2));
    assertEquals(Collections.emptyList(), listKeyNames(volumeName, bucketName, "/keep", "/", 2));
  }

  /**
   * A whitespace-only key is a valid startKey, so pagination must not restart from the first key.
   */
  @Test
  public void testListKeysWithWhitespaceStartKey() throws Exception {
    String volumeName = "volumeA";
    String bucketName = "whitespaceStartKey";
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    // Even index keys go to the DB and odd index keys to the cache.
    addKeysToOM(volumeName, bucketName, " ", 0);
    addKeysToOM(volumeName, bucketName, "  x", 1);
    addKeysToOM(volumeName, bucketName, "k", 2);

    List<String> expected = Arrays.asList(" ", "  x", "k");

    assertEquals(expected.subList(0, 1), listKeyNames(volumeName, bucketName, null, null, 1));
    assertEquals(expected.subList(1, 3), listKeyNames(volumeName, bucketName, " ", null, 2));
  }

  private List<String> listKeyNames(String volumeName, String bucketName, String startKey, String keyPrefix,
      int maxKeys) throws IOException {
    return omMetadataManager.listKeys(volumeName, bucketName, startKey, keyPrefix, maxKeys).getKeys().stream()
        .map(OmKeyInfo::getKeyName)
        .collect(Collectors.toList());
  }

  @Test
  public void testListKeysWithFewDeleteEntriesInCache() throws Exception {
    String volumeNameA = "volumeA";
    String ozoneBucket = "ozoneBucket";

    // Create volumes and bucket.
    OMRequestTestUtils.addVolumeToDB(volumeNameA, omMetadataManager);

    addBucketsToCache(volumeNameA, ozoneBucket);

    String prefixKeyA = "key-a";
    TreeSet<String> keysASet = new TreeSet<>();
    TreeSet<String> deleteKeySet = new TreeSet<>();


    for (int i = 1; i <= 100; i++) {
      if (i % 2 == 0) {
        keysASet.add(
            prefixKeyA + i);
        addKeysToOM(volumeNameA, ozoneBucket, prefixKeyA + i, i);
      } else {
        addKeysToOM(volumeNameA, ozoneBucket, prefixKeyA + i, i);
        String key = omMetadataManager.getOzoneKey(volumeNameA,
            ozoneBucket, prefixKeyA + i);
        // Mark as deleted in cache.
        omMetadataManager.getKeyTable(getDefaultBucketLayout()).addCacheEntry(
            new CacheKey<>(key),
            CacheValue.get(100L));
        deleteKeySet.add(key);
      }
    }

    // Now list keys which match with prefixKeyA.
    List<OmKeyInfo> omKeyInfoList =
        omMetadataManager.listKeys(volumeNameA, ozoneBucket,
            null, prefixKeyA, 100).getKeys();

    // As in total 100, 50 are marked for delete. It should list only 50 keys.
    assertEquals(50, omKeyInfoList.size());
    assertEquals(50, deleteKeySet.size());

    TreeSet<String> expectedKeys = new TreeSet<>();

    for (OmKeyInfo omKeyInfo : omKeyInfoList) {
      expectedKeys.add(omKeyInfo.getKeyName());
      assertTrue(omKeyInfo.getKeyName().startsWith(prefixKeyA));
    }

    assertEquals(expectedKeys, keysASet);


    // Now get key count by 10.
    String startKey = null;
    expectedKeys = new TreeSet<>();
    for (int i = 0; i < 5; i++) {

      omKeyInfoList = omMetadataManager.listKeys(volumeNameA, ozoneBucket,
          startKey, prefixKeyA, 10).getKeys();

      System.out.println(i);
      assertEquals(10, omKeyInfoList.size());

      for (OmKeyInfo omKeyInfo : omKeyInfoList) {
        expectedKeys.add(omKeyInfo.getKeyName());
        assertTrue(omKeyInfo.getKeyName().startsWith(
            prefixKeyA));
        startKey =  omKeyInfo.getKeyName();
      }
    }

    assertEquals(keysASet, expectedKeys);


    // As now we have iterated all 50 buckets, calling next time should
    // return empty list.
    omKeyInfoList = omMetadataManager.listKeys(volumeNameA, ozoneBucket,
        startKey, prefixKeyA, 10).getKeys();

    assertEquals(omKeyInfoList.size(), 0);



  }

  @Test
  public void testListKeysWithEntriesInCacheAndDB() throws Exception {
    String volumeNameA = "volumeA";
    String ozoneBucket = "ozoneBucket";

    // Create volumes and bucket.
    OMRequestTestUtils.addVolumeToDB(volumeNameA, omMetadataManager);

    addBucketsToCache(volumeNameA, ozoneBucket);

    String prefixKeyA = "key-a";
    TreeMap<String, OmKeyInfo> keyAMap = new TreeMap<>();

    for (int i = 1; i <= 100; i++) {
      if (i % 2 == 0) {
        // Add to DB
        addKeysToOM(volumeNameA, ozoneBucket, prefixKeyA + i, i);

        String key = omMetadataManager.getOzoneKey(volumeNameA,
            ozoneBucket, prefixKeyA + i);
        // Key is overwritten in cache (with higher updateID),
        // but the cache has not been flushed to the DB
        OmKeyInfo overwriteKey = OMRequestTestUtils.createOmKeyInfo(volumeNameA, ozoneBucket, prefixKeyA + i,
            RatisReplicationConfig.getInstance(ONE)).setUpdateID(100L).build();
        omMetadataManager.getKeyTable(getDefaultBucketLayout()).addCacheEntry(
            new CacheKey<>(key),
            CacheValue.get(100L, overwriteKey));
        keyAMap.put(prefixKeyA + i, overwriteKey);
      } else {
        // Add to cache
        OmKeyInfo omKeyInfo = addKeysToOM(volumeNameA, ozoneBucket, prefixKeyA + i, i);
        keyAMap.put(prefixKeyA + i, omKeyInfo);
      }
    }

    // Now list keys which match with prefixKeyA.
    List<OmKeyInfo> omKeyInfoList =
        omMetadataManager.listKeys(volumeNameA, ozoneBucket,
            null, prefixKeyA, 1000).getKeys();

    assertEquals(100, omKeyInfoList.size());

    TreeMap<String, OmKeyInfo> currentKeys = new TreeMap<>();

    for (OmKeyInfo omKeyInfo : omKeyInfoList) {
      currentKeys.put(omKeyInfo.getKeyName(), omKeyInfo);
      assertTrue(omKeyInfo.getKeyName().startsWith(prefixKeyA));
    }

    assertEquals(keyAMap, currentKeys);

    omKeyInfoList =
        omMetadataManager.listKeys(volumeNameA, ozoneBucket,
            null, prefixKeyA, 100).getKeys();
    assertEquals(100, omKeyInfoList.size());

    omKeyInfoList =
        omMetadataManager.listKeys(volumeNameA, ozoneBucket,
            null, prefixKeyA, 98).getKeys();
    assertEquals(98, omKeyInfoList.size());

    omKeyInfoList =
        omMetadataManager.listKeys(volumeNameA, ozoneBucket,
            null, prefixKeyA, 1).getKeys();
    assertEquals(1, omKeyInfoList.size());
  }

  /**
   * Tests inner impl of listOpenFiles with different bucket types with and
   * without pagination. NOTE: This UT does NOT test hsync here since the hsync
   * status check is done purely on the client side.
   * @param bucketLayout BucketLayout
   */
  @ParameterizedTest
  @EnumSource
  public void testListOpenFiles(BucketLayout bucketLayout) throws Exception {
    final long clientID = 1000L;

    String volumeName = "volume-lof";
    String bucketName = "bucket-" + bucketLayout.name().toLowerCase();
    String keyPrefix = "key";

    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, bucketLayout);

    long volumeId = -1L, bucketId = -1L;
    if (bucketLayout.isFileSystemOptimized()) {
      volumeId = omMetadataManager.getVolumeId(volumeName);
      bucketId = omMetadataManager.getBucketId(volumeName, bucketName);
    }

    int numOpenKeys = 3;
    for (int i = 0; i < numOpenKeys; i++) {
      OmKeyInfo.Builder keyInfoBuilder = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyPrefix + i,
          RatisReplicationConfig.getInstance(ONE));
      if (bucketLayout.isFileSystemOptimized()) {
        keyInfoBuilder.setParentObjectID(i);
      }
      final OmKeyInfo keyInfo = keyInfoBuilder.build();

      final String dbOpenKeyName;
      if (bucketLayout.isFileSystemOptimized()) {
        OMRequestTestUtils.addFileToKeyTable(true, false,
            keyInfo.getFileName(), keyInfo, clientID, 0L, omMetadataManager);
        dbOpenKeyName = omMetadataManager.getOpenFileName(volumeId, bucketId,
            keyInfo.getParentObjectID(), keyInfo.getFileName(), clientID);
      } else {
        OMRequestTestUtils.addKeyToTable(true, false,
            keyInfo, clientID, 0L, omMetadataManager);
        dbOpenKeyName = omMetadataManager.getOpenKey(volumeName, bucketName,
            keyInfo.getKeyName(), clientID);
      }
    }

    String dbPrefix;
    if (bucketLayout.isFileSystemOptimized()) {
      dbPrefix = omMetadataManager.getOzoneKeyFSO(volumeName, bucketName, "");
    } else {
      dbPrefix = omMetadataManager.getOzoneKey(volumeName, bucketName, "");
    }

    // Without pagination
    ListOpenFilesResult res = omMetadataManager.listOpenFiles(
        bucketLayout, 100, dbPrefix, false, dbPrefix);

    assertEquals(numOpenKeys, res.getTotalOpenKeyCount());
    assertFalse(res.hasMore());
    List<OpenKeySession> keySessionList = res.getOpenKeys();
    assertEquals(numOpenKeys, keySessionList.size());
    // Verify that every single open key shows up in the result, and in order
    for (int i = 0; i < numOpenKeys; i++) {
      OpenKeySession keySession = keySessionList.get(i);
      assertEquals(keyPrefix + i, keySession.getKeyInfo().getKeyName());
      assertEquals(clientID, keySession.getId());
      assertEquals(0, keySession.getOpenVersion());
    }

    // With pagination
    int pageSize = 2;
    int numExpectedKeys = pageSize;
    res = omMetadataManager.listOpenFiles(
        bucketLayout, pageSize, dbPrefix, false, dbPrefix);
    // total open key count should still be 3
    assertEquals(numOpenKeys, res.getTotalOpenKeyCount());
    // hasMore should have been set
    assertTrue(res.hasMore());
    keySessionList = res.getOpenKeys();
    assertEquals(numExpectedKeys, keySessionList.size());
    for (int i = 0; i < numExpectedKeys; i++) {
      OpenKeySession keySession = keySessionList.get(i);
      assertEquals(keyPrefix + i, keySession.getKeyInfo().getKeyName());
      assertEquals(clientID, keySession.getId());
      assertEquals(0, keySession.getOpenVersion());
    }

    // Get the second page
    res = omMetadataManager.listOpenFiles(
        bucketLayout, pageSize, dbPrefix, true, res.getContinuationToken());
    numExpectedKeys = numOpenKeys - pageSize;
    // total open key count should still be 3
    assertEquals(numOpenKeys, res.getTotalOpenKeyCount());
    assertFalse(res.hasMore());
    keySessionList = res.getOpenKeys();
    assertEquals(numExpectedKeys, keySessionList.size());
    for (int i = 0; i < numExpectedKeys; i++) {
      OpenKeySession keySession = keySessionList.get(i);
      assertEquals(keyPrefix + (pageSize + i),
          keySession.getKeyInfo().getKeyName());
      assertEquals(clientID, keySession.getId());
      assertEquals(0, keySession.getOpenVersion());
    }
  }

  /**
   * The open key of a multipart upload ends with the upload ID, not a client ID.
   * listOpenFiles lists it with client ID 0 next to the other open keys, whether or not it carries the
   * isMultipartKey flag (rows written before HDDS-9017 do not), while the open key of a part being written,
   * which has the flag, keeps its client ID.
   */
  @ParameterizedTest
  @EnumSource
  public void testListOpenFilesWithMultipartUpload(BucketLayout bucketLayout) throws Exception {
    final long clientID = 1000L;
    final long partClientID = 2000L;
    String volumeName = "volume-lof-mpu";
    String bucketName = "bucket-" + bucketLayout.name().toLowerCase();
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager, bucketLayout);

    OmKeyInfo openKey = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, "key0",
        RatisReplicationConfig.getInstance(ONE)).build();
    OmKeyInfo uploadKey = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, "key1",
        RatisReplicationConfig.getInstance(ONE)).build();
    OmKeyInfo partKey = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, "key1",
        RatisReplicationConfig.getInstance(ONE), new OmKeyLocationInfoGroup(0L, new ArrayList<>(), true)).build();
    String uploadId = OMMultipartUploadUtils.getMultipartUploadId();
    String dbPrefix;
    if (bucketLayout.isFileSystemOptimized()) {
      OMRequestTestUtils.addFileToKeyTable(true, false, openKey.getFileName(), openKey, clientID, 0L,
          omMetadataManager);
      OMRequestTestUtils.addMultipartKeyToOpenFileTable(false, uploadKey.getFileName(), uploadKey, uploadId, 0L,
          omMetadataManager);
      OMRequestTestUtils.addFileToKeyTable(true, false, partKey.getFileName(), partKey, partClientID, 0L,
          omMetadataManager);
      dbPrefix = omMetadataManager.getOzoneKeyFSO(volumeName, bucketName, "");
    } else {
      OMRequestTestUtils.addKeyToTable(true, false, openKey, clientID, 0L, omMetadataManager);
      OMRequestTestUtils.addMultipartKeyToOpenKeyTable(false, uploadKey, uploadId, 0L, omMetadataManager);
      OMRequestTestUtils.addKeyToTable(true, false, partKey, partClientID, 0L, omMetadataManager);
      dbPrefix = omMetadataManager.getOzoneKey(volumeName, bucketName, "");
    }

    ListOpenFilesResult res = omMetadataManager.listOpenFiles(bucketLayout, 100, dbPrefix, false, dbPrefix);
    assertThat(res.getTotalOpenKeyCount()).isEqualTo(3);
    assertThat(res.hasMore()).isFalse();
    assertThat(res.getOpenKeys())
        .extracting(s -> s.getKeyInfo().getKeyName(), OpenKeySession::getId)
        .containsExactlyInAnyOrder(tuple("key0", clientID), tuple("key1", partClientID), tuple("key1", 0L));

    // Page through it: the continuation token of the first page is the open key before the upload
    res = omMetadataManager.listOpenFiles(bucketLayout, 1, dbPrefix, false, dbPrefix);
    assertThat(res.hasMore()).isTrue();
    res = omMetadataManager.listOpenFiles(bucketLayout, 2, dbPrefix, true, res.getContinuationToken());
    assertThat(res.hasMore()).isFalse();
    assertThat(res.getOpenKeys())
        .extracting(s -> s.getKeyInfo().getKeyName(), OpenKeySession::getId)
        .containsExactlyInAnyOrder(tuple("key1", partClientID), tuple("key1", 0L));
  }

  private static BucketLayout getDefaultBucketLayout() {
    return BucketLayout.DEFAULT;
  }

  @ParameterizedTest
  @EnumSource
  public void testGetExpiredOpenKeys(BucketLayout bucketLayout)
      throws Exception {
    final String bucketName = UUID.randomUUID().toString();
    final String volumeName = UUID.randomUUID().toString();
    // Add volume, bucket, key entries to DB.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
            omMetadataManager, BucketLayout.FILE_SYSTEM_OPTIMIZED);
    final long volumeId = omMetadataManager.getVolumeId(volumeName);
    final long bucketId = omMetadataManager.getBucketId(volumeName,
            bucketName);
    final int numExpiredOpenKeys = 4;
    final int numUnexpiredOpenKeys = 1;
    final long clientID = 1000L;
    // To create expired keys, they will be assigned a creation time as
    // old as the minimum expiration time.
    final long expireThresholdMillis = ozoneConfiguration.getTimeDuration(
        OZONE_OM_OPEN_KEY_EXPIRE_THRESHOLD,
        OZONE_OM_OPEN_KEY_EXPIRE_THRESHOLD_DEFAULT,
        TimeUnit.MILLISECONDS);

    final Duration expireThreshold = Duration.ofMillis(expireThresholdMillis);

    final long expiredOpenKeyCreationTime =
        expireThreshold.negated().plusMillis(Time.now()).toMillis();

    // Add expired keys to open key table.
    // The method under test does not check for expired open keys in the
    // cache, since they will be picked up once the cache is flushed.
    Set<String> expiredKeys = new HashSet<>();
    for (int i = 0; i < numExpiredOpenKeys + numUnexpiredOpenKeys; i++) {
      final long creationTime = i < numExpiredOpenKeys ?
          expiredOpenKeyCreationTime : Time.now();
      final OmKeyInfo.Builder keyInfoBuilder = OMRequestTestUtils.createOmKeyInfo(
              volumeName, bucketName, "expired" + i, RatisReplicationConfig.getInstance(ONE))
          .setCreationTime(creationTime)
          .setModificationTime(creationTime);
      if (bucketLayout.isFileSystemOptimized()) {
        keyInfoBuilder.setParentObjectID(i);
      }
      final OmKeyInfo keyInfo = keyInfoBuilder.build();

      final String dbOpenKeyName;
      if (bucketLayout.isFileSystemOptimized()) {
        OMRequestTestUtils.addFileToKeyTable(true, false,
            keyInfo.getFileName(), keyInfo, clientID, 0L, omMetadataManager);
        dbOpenKeyName = omMetadataManager.getOpenFileName(volumeId, bucketId,
            keyInfo.getParentObjectID(), keyInfo.getFileName(), clientID);
      } else {
        OMRequestTestUtils.addKeyToTable(true, false,
            keyInfo, clientID, 0L, omMetadataManager);
        dbOpenKeyName = omMetadataManager.getOpenKey(volumeName, bucketName,
            keyInfo.getKeyName(), clientID);
      }
      expiredKeys.add(dbOpenKeyName);
    }

    // Test retrieving fewer expired keys than actually exist.
    final Collection<OpenKeyBucket.Builder> someExpiredKeys =
        omMetadataManager.getExpiredOpenKeys(expireThreshold,
            numExpiredOpenKeys - 1, bucketLayout, expireThreshold).getOpenKeyBuckets();
    List<String> names = getOpenKeyNames(someExpiredKeys);
    assertEquals(numExpiredOpenKeys - 1, names.size());
    assertThat(expiredKeys).containsAll(names);

    // Test attempting to retrieving more expired keys than actually exist.
    Collection<OpenKeyBucket.Builder> allExpiredKeys =
        omMetadataManager.getExpiredOpenKeys(expireThreshold,
            numExpiredOpenKeys + 1, bucketLayout, expireThreshold).getOpenKeyBuckets();
    names = getOpenKeyNames(allExpiredKeys);
    assertEquals(numExpiredOpenKeys, names.size());
    assertThat(expiredKeys).containsAll(names);

    // Test retrieving exact amount of expired keys that exist.
    allExpiredKeys =
        omMetadataManager.getExpiredOpenKeys(expireThreshold,
            numExpiredOpenKeys, bucketLayout, expireThreshold).getOpenKeyBuckets();
    names = getOpenKeyNames(allExpiredKeys);
    assertEquals(numExpiredOpenKeys, names.size());
    assertThat(expiredKeys).containsAll(names);
  }

  @ParameterizedTest
  @EnumSource
  public void testGetExpiredOpenKeysForOverwrite(BucketLayout bucketLayout) throws Exception {
    final String bucketName = UUID.randomUUID().toString();
    final String volumeName = UUID.randomUUID().toString();
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager,
        BucketLayout.FILE_SYSTEM_OPTIMIZED);
    final long clientID = 1000L;
    final Duration expireThreshold = Duration.ofMillis(ozoneConfiguration.getTimeDuration(
        OZONE_OM_OPEN_KEY_EXPIRE_THRESHOLD, OZONE_OM_OPEN_KEY_EXPIRE_THRESHOLD_DEFAULT, TimeUnit.MILLISECONDS));
    final long expiredTime = expireThreshold.negated().plusMillis(Time.now()).toMillis();
    final long now = Time.now();

    // An overwrite inherits the creation time of the existing key, although it was opened recently.
    final String recentOverwrite = addOpenKey(bucketLayout, OMRequestTestUtils.createOmKeyInfo(volumeName,
            bucketName, "recentOverwrite", RatisReplicationConfig.getInstance(ONE))
        .setCreationTime(expiredTime).setModificationTime(now).setParentObjectID(1).build(), clientID);
    // An overwrite that was opened longer ago than the threshold.
    final String expiredOverwrite = addOpenKey(bucketLayout, OMRequestTestUtils.createOmKeyInfo(volumeName,
            bucketName, "expiredOverwrite", RatisReplicationConfig.getInstance(ONE))
        .setCreationTime(expiredTime).setModificationTime(expiredTime).setParentObjectID(2).build(), clientID);
    // A hsync key overwritten in the key table should still expire based on its creation time.
    final String overwrittenHsync = addOpenKey(bucketLayout, OMRequestTestUtils.createOmKeyInfo(volumeName,
            bucketName, "overwrittenHsync", RatisReplicationConfig.getInstance(ONE))
        .setCreationTime(expiredTime).setModificationTime(now).setParentObjectID(3)
        .addMetadata(OzoneConsts.HSYNC_CLIENT_ID, String.valueOf(clientID))
        .addMetadata(OzoneConsts.OVERWRITTEN_HSYNC_KEY, "true").build(), clientID);

    final List<String> names = getOpenKeyNames(omMetadataManager.getExpiredOpenKeys(expireThreshold, 100,
        bucketLayout, expireThreshold).getOpenKeyBuckets());
    assertThat(names).containsExactlyInAnyOrder(expiredOverwrite, overwrittenHsync);
    assertThat(names).doesNotContain(recentOverwrite);
  }

  private String addOpenKey(BucketLayout bucketLayout, OmKeyInfo keyInfo, long clientID) throws Exception {
    if (bucketLayout.isFileSystemOptimized()) {
      OMRequestTestUtils.addFileToKeyTable(true, false, keyInfo.getFileName(), keyInfo, clientID, 0L,
          omMetadataManager);
      return omMetadataManager.getOpenFileName(omMetadataManager.getVolumeId(keyInfo.getVolumeName()),
          omMetadataManager.getBucketId(keyInfo.getVolumeName(), keyInfo.getBucketName()),
          keyInfo.getParentObjectID(), keyInfo.getFileName(), clientID);
    }
    OMRequestTestUtils.addKeyToTable(true, false, keyInfo, clientID, 0L, omMetadataManager);
    return omMetadataManager.getOpenKey(keyInfo.getVolumeName(), keyInfo.getBucketName(), keyInfo.getKeyName(),
        clientID);
  }

  @ParameterizedTest
  @EnumSource
  public void testGetExpiredOpenKeysExcludeMPUKeys(
      BucketLayout bucketLayout) throws Exception {
    final String bucketName = UUID.randomUUID().toString();
    final String volumeName = UUID.randomUUID().toString();
    // Add volume, bucket, key entries to DB.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, BucketLayout.FILE_SYSTEM_OPTIMIZED);
    final int numExpiredMPUOpenKeys = 4;
    final long clientID = 1000L;
    // To create expired keys, they will be assigned a creation time as
    // old as the minimum expiration time.
    final long expireThresholdMillis = ozoneConfiguration.getTimeDuration(
        OZONE_OM_OPEN_KEY_EXPIRE_THRESHOLD,
        OZONE_OM_OPEN_KEY_EXPIRE_THRESHOLD_DEFAULT,
        TimeUnit.MILLISECONDS);

    final Duration expireThreshold = Duration.ofMillis(expireThresholdMillis);

    final long expiredOpenKeyCreationTime =
        expireThreshold.negated().plusMillis(Time.now()).toMillis();

    // Ensure that "expired" MPU-related open keys are not fetched.
    // MPU-related open keys, identified by isMultipartKey = false
    for (int i = 0; i < numExpiredMPUOpenKeys; i++) {
      final OmKeyInfo.Builder keyInfoBuilder = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, "expired" + i,
              RatisReplicationConfig.getInstance(ONE), new OmKeyLocationInfoGroup(0L, new ArrayList<>(), true))
          .setCreationTime(expiredOpenKeyCreationTime);
      if (bucketLayout.isFileSystemOptimized()) {
        keyInfoBuilder.setParentObjectID(i);
      }
      final OmKeyInfo keyInfo = keyInfoBuilder.build();
      assertThat(keyInfo.getModificationTime()).isPositive();

      final String uploadId = OMMultipartUploadUtils.getMultipartUploadId();
      final OmMultipartKeyInfo multipartKeyInfo = OMRequestTestUtils.
          createOmMultipartKeyInfo(uploadId, expiredOpenKeyCreationTime,
              HddsProtos.ReplicationType.RATIS,
              HddsProtos.ReplicationFactor.ONE, 0L);

      if (bucketLayout.isFileSystemOptimized()) {
        OMRequestTestUtils.addMultipartKeyToOpenFileTable(false,
            keyInfo.getFileName(), keyInfo, uploadId, 0L, omMetadataManager);
      } else {
        OMRequestTestUtils.addMultipartKeyToOpenKeyTable(false,
            keyInfo, uploadId, 0L, omMetadataManager);
      }
      OMRequestTestUtils.addMultipartInfoToTable(false, keyInfo,
          multipartKeyInfo, 0L, omMetadataManager);
    }

    // Return empty since only MPU-related open keys exist.
    assertTrue(omMetadataManager.getExpiredOpenKeys(expireThreshold,
        numExpiredMPUOpenKeys, bucketLayout, expireThreshold).getOpenKeyBuckets().isEmpty());


    // This is for MPU-related open keys prior to isMultipartKey fix in
    // HDDS-9017. Although these open keys are MPU-related,
    // the isMultipartKey flags are set to false
    for (int i = numExpiredMPUOpenKeys; i < 2 * numExpiredMPUOpenKeys; i++) {
      final OmKeyInfo.Builder keyInfoBuilder = OMRequestTestUtils.createOmKeyInfo(
              volumeName, bucketName, "expired" + i, RatisReplicationConfig.getInstance(ONE))
          .setCreationTime(expiredOpenKeyCreationTime);
      if (bucketLayout.isFileSystemOptimized()) {
        keyInfoBuilder.setParentObjectID(i);
      }
      final OmKeyInfo keyInfo = keyInfoBuilder.build();

      final String uploadId = OMMultipartUploadUtils.getMultipartUploadId();
      final OmMultipartKeyInfo multipartKeyInfo = OMRequestTestUtils.
          createOmMultipartKeyInfo(uploadId, expiredOpenKeyCreationTime,
              HddsProtos.ReplicationType.RATIS,
              HddsProtos.ReplicationFactor.ONE, 0L);

      if (bucketLayout.isFileSystemOptimized()) {
        OMRequestTestUtils.addMultipartKeyToOpenFileTable(false,
            keyInfo.getFileName(), keyInfo, uploadId, 0L, omMetadataManager);
      } else {
        OMRequestTestUtils.addMultipartKeyToOpenKeyTable(false,
            keyInfo, uploadId, 0L, omMetadataManager);
      }
      OMRequestTestUtils.addMultipartInfoToTable(false, keyInfo,
          multipartKeyInfo, 0L, omMetadataManager);
    }

    // MPU-related open keys should not be fetched regardless of isMultipartKey
    // flag if has the multipart upload characteristics
    assertTrue(omMetadataManager.getExpiredOpenKeys(expireThreshold,
            numExpiredMPUOpenKeys, bucketLayout, expireThreshold).getOpenKeyBuckets()
        .isEmpty());
  }

  @Test
  public void testGetExpiredMPUs() throws Exception {
    final String bucketName = UUID.randomUUID().toString();
    final String volumeName = UUID.randomUUID().toString();
    final int numExpiredMPUs = 4;
    final int numUnexpiredMPUs = 1;
    final int numPartsPerMPU = 5;
    // To create expired keys, they will be assigned a creation time as
    // old as the minimum expiration time.
    final long expireThresholdMillis = ozoneConfiguration.getTimeDuration(
        OZONE_OM_MPU_EXPIRE_THRESHOLD,
        OZONE_OM_MPU_EXPIRE_THRESHOLD_DEFAULT,
        TimeUnit.MILLISECONDS);

    final Duration expireThreshold = Duration.ofMillis(expireThresholdMillis);

    final long expiredMPUCreationTime =
        expireThreshold.negated().plusMillis(Time.now()).toMillis();

    // Add expired MPUs to multipartInfoTable.
    // The method under test does not check for expired open keys in the
    // cache, since they will be picked up once the cache is flushed.
    Set<String> expiredMPUs = new HashSet<>();
    for (int i = 0; i < numExpiredMPUs + numUnexpiredMPUs; i++) {
      final long creationTime = i < numExpiredMPUs ?
          expiredMPUCreationTime : Time.now();

      String uploadId = OMMultipartUploadUtils.getMultipartUploadId();
      final OmMultipartKeyInfo mpuKeyInfo = OMRequestTestUtils
          .createOmMultipartKeyInfo(uploadId, creationTime,
              HddsProtos.ReplicationType.RATIS,
              HddsProtos.ReplicationFactor.ONE, 0L);

      String keyName = "expired" + i;
      // Key info to construct the MPU DB key
      final OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo(volumeName,
              bucketName, keyName, RatisReplicationConfig.getInstance(ONE))
          .setCreationTime(creationTime)
          .build();


      for (int j = 1; j <= numPartsPerMPU; j++) {
        PartKeyInfo partKeyInfo = OMRequestTestUtils
            .createPartKeyInfo(volumeName, bucketName, keyName, uploadId, j);
        OMRequestTestUtils.addPart(partKeyInfo, mpuKeyInfo);
      }

      final String mpuDbKey = OMRequestTestUtils.addMultipartInfoToTable(
          false, keyInfo, mpuKeyInfo, 0L, omMetadataManager);

      expiredMPUs.add(mpuDbKey);
    }

    // Test retrieving fewer expire MPU parts than actually exist (exact).
    List<ExpiredMultipartUploadsBucket>
        someExpiredMPUs = omMetadataManager.getExpiredMultipartUploads(
        expireThreshold,
        (numExpiredMPUs * numPartsPerMPU) - (numPartsPerMPU));
    List<String> names = getMultipartKeyNames(someExpiredMPUs);
    assertEquals(numExpiredMPUs - 1, names.size());
    assertThat(expiredMPUs).containsAll(names);

    // Test retrieving fewer expire MPU parts than actually exist (round up).
    someExpiredMPUs = omMetadataManager.getExpiredMultipartUploads(
        expireThreshold,
        (numExpiredMPUs * numPartsPerMPU) - (numPartsPerMPU + 1));
    names = getMultipartKeyNames(someExpiredMPUs);
    assertEquals(numExpiredMPUs - 1, names.size());
    assertThat(expiredMPUs).containsAll(names);

    // Test attempting to retrieving more expire MPU parts than actually exist.
    List<ExpiredMultipartUploadsBucket> allExpiredMPUs =
        omMetadataManager.getExpiredMultipartUploads(expireThreshold,
            (numExpiredMPUs * numPartsPerMPU) + numPartsPerMPU);
    names = getMultipartKeyNames(allExpiredMPUs);
    assertEquals(numExpiredMPUs, names.size());
    assertThat(expiredMPUs).containsAll(names);

    // Test retrieving exact amount of MPU parts than actually exist.
    allExpiredMPUs =
        omMetadataManager.getExpiredMultipartUploads(expireThreshold,
            (numExpiredMPUs * numPartsPerMPU));
    names = getMultipartKeyNames(allExpiredMPUs);
    assertEquals(numExpiredMPUs, names.size());
    assertThat(expiredMPUs).containsAll(names);
  }

  @Test
  public void testGetExpiredMPUsSplitSchema() throws Exception {
    final String bucketName = UUID.randomUUID().toString();
    final String volumeName = UUID.randomUUID().toString();
    final int numExpiredMPUs = 4;
    final int numUnexpiredMPUs = 1;
    final int numPartsPerMPU = 5;
    final long expireThresholdMillis = ozoneConfiguration.getTimeDuration(
        OZONE_OM_MPU_EXPIRE_THRESHOLD,
        OZONE_OM_MPU_EXPIRE_THRESHOLD_DEFAULT,
        TimeUnit.MILLISECONDS);

    final Duration expireThreshold = Duration.ofMillis(expireThresholdMillis);

    final long expiredMPUCreationTime =
        expireThreshold.negated().plusMillis(Time.now()).toMillis();

    Set<String> expiredMPUs = new HashSet<>();
    for (int i = 0; i < numExpiredMPUs + numUnexpiredMPUs; i++) {
      final long creationTime = i < numExpiredMPUs ?
          expiredMPUCreationTime : Time.now();

      String uploadId = OMMultipartUploadUtils.getMultipartUploadId();
      final OmMultipartKeyInfo mpuKeyInfo = new OmMultipartKeyInfo.Builder(
          OMRequestTestUtils.createOmMultipartKeyInfo(uploadId, creationTime,
              HddsProtos.ReplicationType.RATIS,
              HddsProtos.ReplicationFactor.ONE, 0L))
          .setSchemaVersion(OmMultipartKeyInfo.SPLIT_PARTS_TABLE_SCHEMA_VERSION)
          .build();

      String keyName = "expired-split" + i;
      final OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo(volumeName,
              bucketName, keyName, RatisReplicationConfig.getInstance(ONE))
          .setCreationTime(creationTime)
          .build();

      for (int j = 1; j <= numPartsPerMPU; j++) {
        addSplitSchemaPart(uploadId, j);
      }

      final String mpuDbKey = OMRequestTestUtils.addMultipartInfoToTable(
          false, keyInfo, mpuKeyInfo, 0L, omMetadataManager);

      expiredMPUs.add(mpuDbKey);
    }

    List<ExpiredMultipartUploadsBucket> someExpiredMPUs =
        omMetadataManager.getExpiredMultipartUploads(
            expireThreshold,
            (numExpiredMPUs * numPartsPerMPU) - (numPartsPerMPU));
    List<String> names = getMultipartKeyNames(someExpiredMPUs);
    assertEquals(numExpiredMPUs - 1, names.size());
    assertThat(expiredMPUs).containsAll(names);

    List<ExpiredMultipartUploadsBucket> allExpiredMPUs =
        omMetadataManager.getExpiredMultipartUploads(expireThreshold,
            (numExpiredMPUs * numPartsPerMPU));
    names = getMultipartKeyNames(allExpiredMPUs);
    assertEquals(numExpiredMPUs, names.size());
    assertThat(expiredMPUs).containsAll(names);
  }

  @Test
  public void testGetExpiredMPUsMixedSchema() throws Exception {
    final String bucketName = UUID.randomUUID().toString();
    final String volumeName = UUID.randomUUID().toString();
    final int numPartsPerMPU = 3;
    final long expireThresholdMillis = ozoneConfiguration.getTimeDuration(
        OZONE_OM_MPU_EXPIRE_THRESHOLD,
        OZONE_OM_MPU_EXPIRE_THRESHOLD_DEFAULT,
        TimeUnit.MILLISECONDS);
    final Duration expireThreshold = Duration.ofMillis(expireThresholdMillis);
    final long expiredCreationTime =
        expireThreshold.negated().plusMillis(Time.now()).toMillis();

    Set<String> expiredLegacyKeys = new HashSet<>();
    Set<String> expiredSplitKeys = new HashSet<>();

    // Create 2 legacy-schema expired MPUs with embedded parts
    for (int i = 0; i < 2; i++) {
      String uploadId = OMMultipartUploadUtils.getMultipartUploadId();
      OmMultipartKeyInfo mpuKeyInfo = OMRequestTestUtils
          .createOmMultipartKeyInfo(uploadId, expiredCreationTime,
              HddsProtos.ReplicationType.RATIS,
              HddsProtos.ReplicationFactor.ONE, 0L);
      String keyName = "legacy" + i;
      OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo(volumeName,
              bucketName, keyName, RatisReplicationConfig.getInstance(ONE))
          .setCreationTime(expiredCreationTime)
          .build();
      for (int j = 1; j <= numPartsPerMPU; j++) {
        PartKeyInfo partKeyInfo = OMRequestTestUtils
            .createPartKeyInfo(volumeName, bucketName, keyName, uploadId, j);
        OMRequestTestUtils.addPart(partKeyInfo, mpuKeyInfo);
      }
      String mpuDbKey = OMRequestTestUtils.addMultipartInfoToTable(
          false, keyInfo, mpuKeyInfo, 0L, omMetadataManager);
      expiredLegacyKeys.add(mpuDbKey);
    }

    // Create 2 split-schema expired MPUs with parts in multipartPartsTable
    for (int i = 0; i < 2; i++) {
      String uploadId = OMMultipartUploadUtils.getMultipartUploadId();
      OmMultipartKeyInfo mpuKeyInfo = new OmMultipartKeyInfo.Builder(
          OMRequestTestUtils.createOmMultipartKeyInfo(uploadId, expiredCreationTime,
              HddsProtos.ReplicationType.RATIS,
              HddsProtos.ReplicationFactor.ONE, 0L))
          .setSchemaVersion(OmMultipartKeyInfo.SPLIT_PARTS_TABLE_SCHEMA_VERSION)
          .build();
      String keyName = "split" + i;
      OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo(volumeName,
              bucketName, keyName, RatisReplicationConfig.getInstance(ONE))
          .setCreationTime(expiredCreationTime)
          .build();
      for (int j = 1; j <= numPartsPerMPU; j++) {
        addSplitSchemaPart(uploadId, j);
      }
      String mpuDbKey = OMRequestTestUtils.addMultipartInfoToTable(
          false, keyInfo, mpuKeyInfo, 0L, omMetadataManager);
      expiredSplitKeys.add(mpuDbKey);
    }

    // Budget of 9 parts fits exactly 3 MPUs (3 parts each)
    List<ExpiredMultipartUploadsBucket> someExpiredMPUs =
        omMetadataManager.getExpiredMultipartUploads(expireThreshold,
            numPartsPerMPU * 3);
    List<String> names = getMultipartKeyNames(someExpiredMPUs);
    assertEquals(3, names.size());

    // Budget of 12 parts fits all 4 expired MPUs
    List<ExpiredMultipartUploadsBucket> allExpiredMPUs =
        omMetadataManager.getExpiredMultipartUploads(expireThreshold,
            numPartsPerMPU * 4);
    names = getMultipartKeyNames(allExpiredMPUs);
    assertEquals(4, names.size());
    assertThat(names).containsAll(expiredLegacyKeys);
    assertThat(names).containsAll(expiredSplitKeys);
  }

  @Test
  public void testGetExpiredMPUsZeroPartsSplitSchema() throws Exception {
    final String bucketName = UUID.randomUUID().toString();
    final String volumeName = UUID.randomUUID().toString();
    final long expireThresholdMillis = ozoneConfiguration.getTimeDuration(
        OZONE_OM_MPU_EXPIRE_THRESHOLD,
        OZONE_OM_MPU_EXPIRE_THRESHOLD_DEFAULT,
        TimeUnit.MILLISECONDS);
    final Duration expireThreshold = Duration.ofMillis(expireThresholdMillis);
    final long expiredCreationTime =
        expireThreshold.negated().plusMillis(Time.now()).toMillis();

    // Zero-parts split-schema MPU (freshly initiated, no parts uploaded)
    String uploadIdZero = OMMultipartUploadUtils.getMultipartUploadId();
    OmMultipartKeyInfo mpuZero = new OmMultipartKeyInfo.Builder(
        OMRequestTestUtils.createOmMultipartKeyInfo(uploadIdZero, expiredCreationTime,
            HddsProtos.ReplicationType.RATIS,
            HddsProtos.ReplicationFactor.ONE, 0L))
        .setSchemaVersion(OmMultipartKeyInfo.SPLIT_PARTS_TABLE_SCHEMA_VERSION)
        .build();
    OmKeyInfo keyInfoZero = OMRequestTestUtils.createOmKeyInfo(volumeName,
            bucketName, "aaa-zero-parts", RatisReplicationConfig.getInstance(ONE))
        .setCreationTime(expiredCreationTime)
        .build();
    String zeroKey = OMRequestTestUtils.addMultipartInfoToTable(
        false, keyInfoZero, mpuZero, 0L, omMetadataManager);

    // Split-schema MPU with 3 parts
    String uploadIdThree = OMMultipartUploadUtils.getMultipartUploadId();
    OmMultipartKeyInfo mpuThree = new OmMultipartKeyInfo.Builder(
        OMRequestTestUtils.createOmMultipartKeyInfo(uploadIdThree, expiredCreationTime,
            HddsProtos.ReplicationType.RATIS,
            HddsProtos.ReplicationFactor.ONE, 0L))
        .setSchemaVersion(OmMultipartKeyInfo.SPLIT_PARTS_TABLE_SCHEMA_VERSION)
        .build();
    OmKeyInfo keyInfoThree = OMRequestTestUtils.createOmKeyInfo(volumeName,
            bucketName, "zzz-three-parts", RatisReplicationConfig.getInstance(ONE))
        .setCreationTime(expiredCreationTime)
        .build();
    for (int j = 1; j <= 3; j++) {
      addSplitSchemaPart(uploadIdThree, j);
    }
    String threeKey = OMRequestTestUtils.addMultipartInfoToTable(
        false, keyInfoThree, mpuThree, 0L, omMetadataManager);

    // maxParts=0 returns nothing (loop pre-check 0 < 0 is false)
    List<ExpiredMultipartUploadsBucket> noneExpired =
        omMetadataManager.getExpiredMultipartUploads(expireThreshold, 0);
    assertTrue(getMultipartKeyNames(noneExpired).isEmpty());

    // maxParts=3 should return both: zero-parts contributes 0, three-parts
    // contributes 3, total = 3 which satisfies the loop exit condition
    List<ExpiredMultipartUploadsBucket> allExpired =
        omMetadataManager.getExpiredMultipartUploads(expireThreshold, 3);
    List<String> names = getMultipartKeyNames(allExpired);
    assertEquals(2, names.size());
    assertThat(names).contains(zeroKey);
    assertThat(names).contains(threeKey);
  }

  private void addSplitSchemaPart(String uploadId, int partNumber) throws IOException {
    OmKeyLocationInfo locationInfo = new OmKeyLocationInfo.Builder()
        .setBlockID(new BlockID(1L, partNumber))
        .setLength(100)
        .build();
    OmKeyLocationInfoGroup locationGroup = new OmKeyLocationInfoGroup(0,
        Collections.singletonList(locationInfo));
    String partName = "part-" + partNumber;
    OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo("vol", "bucket", "key",
            RatisReplicationConfig.getInstance(ONE))
        .setDataSize(100L)
        .setObjectID(partNumber)
        .setUpdateID(partNumber)
        .addOmKeyLocationInfoGroup(locationGroup)
        .addMetadata(org.apache.hadoop.ozone.OzoneConsts.ETAG, "etag-" + partNumber)
        .build();
    OmMultipartPartInfo partInfo = OmMultipartPartInfo.from(partName, partNumber, keyInfo);
    omMetadataManager.getMultipartPartsTable().put(
        OmMultipartPartKey.of(uploadId, partNumber), partInfo);
  }

  private List<String> getOpenKeyNames(
      Collection<OpenKeyBucket.Builder> openKeyBuckets) {
    return openKeyBuckets.stream()
        .map(OpenKeyBucket.Builder::getKeysList)
        .flatMap(List::stream)
        .map(OpenKey::getName)
        .collect(Collectors.toList());
  }

  private List<String> getMultipartKeyNames(
      List<ExpiredMultipartUploadsBucket> expiredMultipartUploadsBuckets) {
    return expiredMultipartUploadsBuckets.stream()
        .map(ExpiredMultipartUploadsBucket::getMultipartUploadsList)
        .flatMap(List::stream)
        .map(ExpiredMultipartUploadInfo::getName)
        .collect(Collectors.toList());
  }

  private OmKeyInfo addKeysToOM(String volumeName, String bucketName,
      String keyName, int i) throws Exception {

    if (i % 2 == 0) {
      return OMRequestTestUtils.addKeyToTable(false, volumeName, bucketName, keyName,
          1000L, RatisReplicationConfig.getInstance(ONE), omMetadataManager);
    } else {
      return OMRequestTestUtils.addKeyToTableCache(volumeName, bucketName, keyName,
          RatisReplicationConfig.getInstance(ONE),
          omMetadataManager);
    }
  }

  @Test
  public void testAllTablesAreProperInOMMetadataManagerImpl() {
    final Set<String> expected = new HashSet<>(Arrays.asList(ALL_TABLES));
    final Set<String> tablesByDefinition = new HashSet<>(OMDBDefinition.get().getColumnFamilyNames());
    assertEquals(expected, tablesByDefinition);

    final Set<String> tablesInManager = omMetadataManager.listTableNames();
    assertEquals(tablesByDefinition, tablesInManager);
  }

  /**
   * Snapshot and checkpoint DBs are opened and closed repeatedly, so opening one must not create a FULL_CACHE table,
   * and opening and closing one must not leave any thread behind.
   */
  @Test
  public void testSnapshotDbOpenLeaksNoThread() throws Exception {
    final String snapshotDirName = SnapshotInfo.getCheckpointDirName(UUID.randomUUID(), 0);
    ((RDBStore) omMetadataManager.getStore()).getSnapshot(snapshotDirName);
    final DBCheckpoint checkpoint = omMetadataManager.getStore().getCheckpoint(true);
    final int iterations = 10;
    // The active DB has FULL_CACHE tables, so the thread name used below is right.
    assertThat(countFullTableCacheThreads()).isPositive();

    // Warm up, so that threads started once on first use are not counted.
    openAndCloseSnapshotDbs(snapshotDirName, checkpoint);
    final Set<Thread> before = Thread.getAllStackTraces().keySet();
    for (int i = 0; i < iterations; i++) {
      openAndCloseSnapshotDbs(snapshotDirName, checkpoint);
    }

    final Set<Thread> leaked = new HashSet<>(Thread.getAllStackTraces().keySet());
    leaked.removeAll(before);
    // Tolerate a few transient threads; a per-open leak adds at least one per iteration.
    assertThat(leaked).hasSizeLessThan(iterations);
  }

  private void openAndCloseSnapshotDbs(String snapshotDirName, DBCheckpoint checkpoint) throws Exception {
    final long fullTableCacheThreads = countFullTableCacheThreads();
    try (OmMetadataManagerImpl snapshotManager = new OmMetadataManagerImpl(ozoneConfiguration, snapshotDirName,
            OZONE_OM_SNAPSHOT_DB_MAX_OPEN_FILES_DEFAULT);
        OmMetadataManagerImpl checkpointManager =
            OmMetadataManagerImpl.createCheckpointMetadataManager(ozoneConfiguration, checkpoint)) {
      assertEquals(fullTableCacheThreads, countFullTableCacheThreads());
    }
  }

  private static long countFullTableCacheThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().contains("FullTableCache-Cleanup"))
        .count();
  }

  @Test
  public void testListSnapshot() throws Exception {
    String vol1 = "vol1";
    String bucket1 = "bucket1";

    OMRequestTestUtils.addVolumeToDB(vol1, omMetadataManager);
    addBucketsToCache(vol1, bucket1);
    String prefixA = "snapshotA";
    String prefixB = "snapshotB";
    TreeMap<String, SnapshotInfo> snapshotsASnapshotIDMap = new TreeMap<>();

    for (int i = 1; i <= 100; i++) {
      if (i % 2 == 0) {
        snapshotsASnapshotIDMap.put(prefixA + i,
            OMRequestTestUtils.addSnapshotToTable(vol1, bucket1, prefixA + i, omMetadataManager));
        if (i % 4 == 0) {
          snapshotsASnapshotIDMap.put(prefixA + i,
              OMRequestTestUtils.addSnapshotToTableCache(vol1, bucket1, prefixA + i, omMetadataManager));
        }
      } else {
        OMRequestTestUtils.addSnapshotToTableCache(vol1, bucket1, prefixB + i, omMetadataManager);
      }
    }

    //Test listing all snapshots.
    List<SnapshotInfo> snapshotInfos = omMetadataManager.listSnapshot(vol1, bucket1, null, null, 100)
        .getSnapshotInfos();
    assertEquals(100, snapshotInfos.size());

    snapshotInfos = omMetadataManager.listSnapshot(vol1, bucket1, prefixA, null, 50)
        .getSnapshotInfos();
    assertEquals(50, snapshotInfos.size());
    for (SnapshotInfo snapshotInfo : snapshotInfos) {
      assertTrue(snapshotInfo.getName().startsWith(prefixA));
    }

    String startSnapshot = prefixA + 38;
    snapshotInfos = omMetadataManager.listSnapshot(vol1, bucket1, prefixA, startSnapshot, 50)
        .getSnapshotInfos();
    System.out.println(snapshotInfos.stream().map(SnapshotInfo::getName).collect(Collectors.joining(",")));
    assertEquals(snapshotsASnapshotIDMap.tailMap(startSnapshot).size() - 1, snapshotInfos.size());
    for (SnapshotInfo snapshotInfo : snapshotInfos) {
      assertTrue(snapshotInfo.getName().startsWith(prefixA));
      assertEquals(snapshotInfo, snapshotsASnapshotIDMap.get(snapshotInfo.getName()));
      assertThat(snapshotInfo.getName().compareTo(startSnapshot)).isGreaterThanOrEqualTo(0);
    }

    String lastSnapshot = null;
    TreeSet<String> expectedSnapshot = new TreeSet<>();
    for (int i = 1; i <= 5; i++) {
      ListSnapshotResponse listSnapshotResponse =
          omMetadataManager.listSnapshot(vol1, bucket1, prefixA, lastSnapshot, 10);
      snapshotInfos = listSnapshotResponse.getSnapshotInfos();
      lastSnapshot = listSnapshotResponse.getLastSnapshot();
      assertEquals(10, snapshotInfos.size());

      for (SnapshotInfo snapshotInfo : snapshotInfos) {
        expectedSnapshot.add(snapshotInfo.getName());
        assertEquals(snapshotInfo, snapshotsASnapshotIDMap.get(snapshotInfo.getName()));
        assertTrue(snapshotInfo.getName().startsWith(prefixA));
      }
    }
    assertEquals(snapshotsASnapshotIDMap.keySet(), expectedSnapshot);
    assertNull(lastSnapshot);
  }

  @ParameterizedTest
  @MethodSource("listSnapshotWithInvalidPathCases")
  public void testListSnapshotWithInvalidPath(String volume,
                                              String bucket,
                                              ResultCodes expectedResultCode)
      throws Exception {
    String vol1 = "vol1";
    String bucket1 = "bucket1";

    OMRequestTestUtils.addVolumeToDB(vol1, omMetadataManager);
    addBucketsToCache(vol1, bucket1);

    OMException oe = assertThrows(OMException.class,
        () -> omMetadataManager.listSnapshot(volume, bucket, null, null, 100));
    assertEquals(expectedResultCode, oe.getResult());
  }

  private static Stream<Arguments> listSnapshotWithInvalidPathCases() {
    return Stream.of(
        arguments(null, null, VOLUME_NOT_FOUND),
        arguments("vol1", null, BUCKET_NOT_FOUND),
        arguments("vol1", "nonexistentBucket", BUCKET_NOT_FOUND)
    );
  }

  @Test
  public void testListSnapshotDoesNotListOtherBucketSnapshots()
          throws Exception {
    String vol1 = "vol1";
    String bucket1 = "bucket1";
    String bucket2 = "bucket2";

    OMRequestTestUtils.addVolumeToDB(vol1, omMetadataManager);
    addBucketsToCache(vol1, bucket1);
    addBucketsToCache(vol1, bucket2);
    String snapshotName1 = "snapshot1-";
    String snapshotName2 = "snapshot2-";

    for (int i = 1; i <= 2; i++) {
      OMRequestTestUtils.addSnapshotToTable(vol1, bucket1,
              snapshotName1 + i, omMetadataManager);
    }

    for (int i = 1; i <= 5; i++) {
      OMRequestTestUtils.addSnapshotToTable(vol1, bucket2,
              snapshotName2 + i, omMetadataManager);
    }

    //Test listing snapshots only lists snapshots of specified bucket
    List<SnapshotInfo> snapshotInfos1 = omMetadataManager.listSnapshot(vol1, bucket1, null, null, Integer.MAX_VALUE)
        .getSnapshotInfos();
    assertEquals(2, snapshotInfos1.size());
    for (SnapshotInfo snapshotInfo : snapshotInfos1) {
      assertTrue(snapshotInfo.getName().startsWith(snapshotName1));
    }

    List<SnapshotInfo> snapshotInfos2 = omMetadataManager.listSnapshot(vol1, bucket2, null, null, Integer.MAX_VALUE)
        .getSnapshotInfos();
    assertEquals(5, snapshotInfos2.size());
    for (SnapshotInfo snapshotInfo : snapshotInfos2) {
      assertTrue(snapshotInfo.getName().startsWith(snapshotName2));
    }
  }

  @Test
  public void testGetMultipartUploadKeys() throws Exception {
    String volumeName = "vol1";
    String bucketName = "bucket1";
    String prefix = "dir/";
    int maxUploads = 10;

    // Create volume and bucket
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    List<String> expectedKeys = new ArrayList<>();
    for (int i = 0; i < 25; i++) {
      String key = prefix + "key" + i;
      String uploadId = OMMultipartUploadUtils.getMultipartUploadId();

      // Create multipart key info
      OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo(
          volumeName, bucketName, key,
          RatisReplicationConfig.getInstance(ONE))
          .build();

      OmMultipartKeyInfo multipartKeyInfo = OMRequestTestUtils
          .createOmMultipartKeyInfo(uploadId, Time.now(),
              HddsProtos.ReplicationType.RATIS,
              HddsProtos.ReplicationFactor.ONE, 0L);

      if (i % 2 == 0) {
        OMRequestTestUtils.addMultipartInfoToTable(false, keyInfo,
            multipartKeyInfo, 0L, omMetadataManager);
      } else {
        OMRequestTestUtils.addMultipartInfoToTableCache(keyInfo,
            multipartKeyInfo, 0L, omMetadataManager);
      }

      expectedKeys.add(key);
    }
    Collections.sort(expectedKeys);

    // List first page without markers
    List<OmMultipartUpload> result = omMetadataManager.getMultipartUploadKeys(
        volumeName, bucketName, prefix, null, null, maxUploads, false);

    assertEquals(maxUploads + 1, result.size());

    // List next page using markers from first page
    List<OmMultipartUpload> nextPage = omMetadataManager.getMultipartUploadKeys(
        volumeName, bucketName, prefix,
        result.get(result.size() - 1).getKeyName(),
        result.get(result.size() - 1).getUploadId(),
        maxUploads, false);

    assertEquals(maxUploads + 1, nextPage.size());

    // List with different prefix
    List<OmMultipartUpload> differentPrefix = omMetadataManager.getMultipartUploadKeys(
        volumeName, bucketName, "different/", null, null, maxUploads, false);

    assertEquals(0, differentPrefix.size());

    // List all entries with large maxUploads
    List<OmMultipartUpload> allEntries = omMetadataManager.getMultipartUploadKeys(
        volumeName, bucketName, prefix, null, null, 100, false);

    assertEquals(25, allEntries.size());

    // Verify all keys are present
    List<String> actualKeys = new ArrayList<>();
    for (OmMultipartUpload mpu : allEntries) {
      actualKeys.add(mpu.getKeyName());
    }
    Collections.sort(actualKeys);
    assertEquals(expectedKeys, actualKeys);

    // Test with no pagination
    List<OmMultipartUpload> noPagination = omMetadataManager.getMultipartUploadKeys(
        volumeName, bucketName, prefix, null, null, 10, true);

    assertEquals(25, noPagination.size());
  }

  @Test
  public void testGetMultipartUploadKeysWithKeyMarkerBeforePrefix() throws Exception {
    String volumeName = "vol1";
    String bucketName = "bucket1";
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    // "c-key" sorts between key-marker "a" and prefix "dir/".
    addMultipartUpload(volumeName, bucketName, "c-key", "upload1", false);
    addMultipartUpload(volumeName, bucketName, "dir/key1", "upload2", false);
    addMultipartUpload(volumeName, bucketName, "dir/key2", "upload3", false);

    // key-marker sorts before the prefix, so all uploads under the prefix are after the marker.
    List<String> keys = omMetadataManager.getMultipartUploadKeys(volumeName, bucketName, "dir/", "a", null, 10, false)
        .stream()
        .map(OmMultipartUpload::getKeyName)
        .collect(Collectors.toList());
    assertEquals(Arrays.asList("dir/key1", "dir/key2"), keys);

    keys = omMetadataManager.getMultipartUploadKeys(volumeName, bucketName, "dir/", "a", "upload0", 10, false)
        .stream()
        .map(OmMultipartUpload::getKeyName)
        .collect(Collectors.toList());
    assertEquals(Arrays.asList("dir/key1", "dir/key2"), keys);
  }

  @Test
  public void testGetMultipartUploadKeysWithOnlyKeyMarker() throws Exception {
    String volumeName = "vol1";
    String bucketName = "bucket1";
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    addMultipartUpload(volumeName, bucketName, "a", "upload1", false);
    addMultipartUpload(volumeName, bucketName, "a/x", "upload2", false);
    addMultipartUpload(volumeName, bucketName, "ab", "upload3", false);
    addMultipartUpload(volumeName, bucketName, "b", "upload4", false);
    // The cache has to skip the uploads of key-marker itself but not the keys starting with "key-marker/" either.
    addMultipartUpload(volumeName, bucketName, "a", "upload5", true);
    addMultipartUpload(volumeName, bucketName, "a/y", "upload6", true);
    addMultipartUpload(volumeName, bucketName, "a.txt", "upload7", false);

    // Uploads are listed in DB key order, where "a.txt" sorts before "a" since "." < "/".
    List<String> keys = omMetadataManager.getMultipartUploadKeys(volumeName, bucketName, "", null, null, 10, false)
        .stream()
        .map(OmMultipartUpload::getKeyName)
        .collect(Collectors.toList());
    assertEquals(Arrays.asList("a.txt", "a", "a", "a/x", "a/y", "ab", "b"), keys);

    // Without upload-id-marker, only uploads of key-marker itself are skipped, not keys starting with it.
    // "a.txt" is not listed as it sorts before key-marker "a", unlike S3.
    keys = omMetadataManager.getMultipartUploadKeys(volumeName, bucketName, "", "a", null, 10, false)
        .stream()
        .map(OmMultipartUpload::getKeyName)
        .collect(Collectors.toList());
    assertEquals(Arrays.asList("a/x", "a/y", "ab", "b"), keys);

    // "a" is listed as it sorts after key-marker "a.txt", unlike S3.
    keys = omMetadataManager.getMultipartUploadKeys(volumeName, bucketName, "", "a.txt", null, 10, false)
        .stream()
        .map(OmMultipartUpload::getKeyName)
        .collect(Collectors.toList());
    assertEquals(Arrays.asList("a", "a", "a/x", "a/y", "ab", "b"), keys);
  }

  @Test
  public void testGetMultipartUploadKeysWithUploadIdMarker() throws Exception {
    String volumeName = "vol1";
    String bucketName = "bucket1";
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    addMultipartUpload(volumeName, bucketName, "a", "upload1", false);
    addMultipartUpload(volumeName, bucketName, "a", "upload12", true);
    addMultipartUpload(volumeName, bucketName, "a", "upload2", false);
    addMultipartUpload(volumeName, bucketName, "b", "upload3", true);

    // Only the marker itself is skipped, not upload IDs starting with it.
    List<String> afterDbMarker = omMetadataManager.getMultipartUploadKeys(volumeName, bucketName, "", "a", "upload1",
        10, false).stream()
        .map(OmMultipartUpload::getUploadId)
        .collect(Collectors.toList());
    assertEquals(Arrays.asList("upload12", "upload2", "upload3"), afterDbMarker);

    List<String> afterCacheMarker = omMetadataManager.getMultipartUploadKeys(volumeName, bucketName, "", "a",
        "upload12", 10, false).stream()
        .map(OmMultipartUpload::getUploadId)
        .collect(Collectors.toList());
    assertEquals(Arrays.asList("upload2", "upload3"), afterCacheMarker);
  }

  @Test
  public void testGetMultipartUploadKeysPaginationListsEachUploadOnce() throws Exception {
    String volumeName = "vol1";
    String bucketName = "bucket1";
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    addMultipartUpload(volumeName, bucketName, "a.txt", "upload1", false);
    addMultipartUpload(volumeName, bucketName, "a", "upload2", true);
    addMultipartUpload(volumeName, bucketName, "a", "upload3", false);
    addMultipartUpload(volumeName, bucketName, "a/x", "upload4", true);
    addMultipartUpload(volumeName, bucketName, "ab", "upload5", false);
    addMultipartUpload(volumeName, bucketName, "b", "upload6", true);

    // Page through one upload at a time with both markers taken from the last upload of the previous page,
    // as KeyManagerImpl does. "a" sorts after "a.txt" in DB key order, so its uploads must still be listed
    // after key-marker "a.txt" even though "a" < "a.txt".
    List<String> listed = new ArrayList<>();
    String keyMarker = null;
    String uploadIdMarker = null;
    // Bounded in case a broken marker keeps returning the same upload.
    for (int i = 0; i < 10; i++) {
      List<OmMultipartUpload> page = omMetadataManager.getMultipartUploadKeys(volumeName, bucketName, "", keyMarker,
          uploadIdMarker, 1, false);
      if (page.isEmpty()) {
        break;
      }
      OmMultipartUpload lastReturned = page.get(0);
      listed.add(lastReturned.getKeyName() + "/" + lastReturned.getUploadId());
      if (page.size() == 1) {
        break;
      }
      keyMarker = lastReturned.getKeyName();
      uploadIdMarker = lastReturned.getUploadId();
    }
    assertEquals(Arrays.asList("a.txt/upload1", "a/upload2", "a/upload3", "a/x/upload4", "ab/upload5", "b/upload6"),
        listed);
  }

  private void addMultipartUpload(String volumeName, String bucketName, String keyName, String uploadId,
      boolean cacheOnly) throws Exception {
    OmKeyInfo keyInfo = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName,
        RatisReplicationConfig.getInstance(ONE)).build();
    OmMultipartKeyInfo multipartKeyInfo = OMRequestTestUtils.createOmMultipartKeyInfo(uploadId, Time.now(),
        HddsProtos.ReplicationType.RATIS, HddsProtos.ReplicationFactor.ONE, 0L);
    if (cacheOnly) {
      OMRequestTestUtils.addMultipartInfoToTableCache(keyInfo, multipartKeyInfo, 0L, omMetadataManager);
    } else {
      OMRequestTestUtils.addMultipartInfoToTable(false, keyInfo, multipartKeyInfo, 0L, omMetadataManager);
    }
  }

  @Test
  public void testS3RevokedStsTokenTablePutAndGet() throws Exception {
    // Ensure the table is initialized
    assertNotNull(omMetadataManager.getS3RevokedStsTokenTable(), "s3RevokedStsTokenTable should be initialized");

    final MockClock clock = MockClock.newInstance();
    final String originalAccessKeyId1 = "orig-1";
    final long insertionTime1 = clock.millis();
    final String originalAccessKeyId2 = "orig-2";
    final long insertionTime2 = insertionTime1 + 1234L;

    // This table is configured as FULL_CACHE in OmMetadataManagerImpl.
    // A put() writes to RocksDB but does not update the table cache, so get() and getIfExist() will return null unless
    // the cache is updated with addCacheEntry().  getSkipCache() will read the DB instead of the cache.
    final TypedTable<String, Long> revokedTable =
        (TypedTable<String, Long>) omMetadataManager.getS3RevokedStsTokenTable();

    revokedTable.put(originalAccessKeyId1, insertionTime1);
    revokedTable.put(originalAccessKeyId2, insertionTime2);

    // Verify the values are persisted in RocksDB.
    assertEquals(insertionTime1, revokedTable.getSkipCache(originalAccessKeyId1));
    assertEquals(insertionTime2, revokedTable.getSkipCache(originalAccessKeyId2));

    // Update cache to make get/getIfExist reflect the write for FULL_CACHE tables.
    revokedTable.addCacheEntry(originalAccessKeyId1, insertionTime1, 1L);
    revokedTable.addCacheEntry(originalAccessKeyId2, insertionTime2, 1L);

    // Verify get and getIfExist return the stored value
    assertEquals(insertionTime1, revokedTable.get(originalAccessKeyId1));
    assertEquals(insertionTime1, revokedTable.getIfExist(originalAccessKeyId1));
    assertEquals(insertionTime2, revokedTable.get(originalAccessKeyId2));
    assertEquals(insertionTime2, revokedTable.getIfExist(originalAccessKeyId2));

    // Invalid originalAccessKeyId should return null for getIfExist.
    assertNull(revokedTable.getIfExist("INVALID_ORIGINAL_ACCESS_KEY_ID"));
  }

  @Test
  public void testListKeysSpecialKeyNames() throws Exception {
    List<String> keyNames = Arrays.asList(" ", "\"",
        "$", "%", "&", "'", "<", ">", "_", "_ ", "_ _", "__");

    String volumeName = "volumeA";
    String bucketName = "bucketA";
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    assertEquals("/volumeA/bucketA/ ",
        omMetadataManager.getOzoneKey(volumeName, bucketName, " "));

    for (int i = 0; i < keyNames.size(); i++) {
      addKeysToOM(volumeName, bucketName, keyNames.get(i), i);
    }

    List<String> listedKeys = omMetadataManager.listKeys(volumeName, bucketName,
        null, null, 100).getKeys().stream()
        .map(OmKeyInfo::getKeyName)
        .collect(Collectors.toList());

    assertEquals(keyNames, listedKeys);
  }

  @Test
  public void testListKeysWithWhitespaceAndNewlinePrefix() throws Exception {
    String volumeName = "volumeA";
    String bucketName = "bucketA";
    OMRequestTestUtils.addVolumeToDB(volumeName, omMetadataManager);
    addBucketsToCache(volumeName, bucketName);

    String spaceOnly = " ";
    String spacePrefixed = " x";
    String doubleSpacePrefixed = "  y";
    String newlinePrefixed = "\nbar";
    String normalKey = "normal";

    List<String> allKeys = Arrays.asList(
        spaceOnly, spacePrefixed, doubleSpacePrefixed, newlinePrefixed, normalKey);
    for (int i = 0; i < allKeys.size(); i++) {
      addKeysToOM(volumeName, bucketName, allKeys.get(i), i);
    }

    List<String> spacePrefixMatches = omMetadataManager.listKeys(volumeName, bucketName,
        null, spaceOnly, 100).getKeys().stream()
        .map(OmKeyInfo::getKeyName)
        .collect(Collectors.toList());
    assertEquals(Arrays.asList(spaceOnly, doubleSpacePrefixed, spacePrefixed),
        spacePrefixMatches);

    List<String> newlinePrefixMatches = omMetadataManager.listKeys(volumeName, bucketName,
        null, "\n", 100).getKeys().stream()
        .map(OmKeyInfo::getKeyName)
        .collect(Collectors.toList());
    assertEquals(Collections.singletonList(newlinePrefixed), newlinePrefixMatches);
  }

  @Test
  public void testStopShutsDownTableCacheThreads() throws Exception {
    omMetadataManager.stop();
    Set<Thread> otherThreads = tableCacheThreads();
    omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration, null);
    // A cleanup starts the thread of a partial table cache, full table caches start theirs when created.
    omMetadataManager.getKeyTable(BucketLayout.DEFAULT).cleanupCache(Collections.singletonList(1L));
    Set<Thread> threads = tableCacheThreads();
    threads.removeAll(otherThreads);
    assertThat(threads).extracting(Thread::getName)
        .anyMatch(name -> name.contains("FullTableCache-Cleanup"))
        .anyMatch(name -> name.contains("PartialTableCache-Cleanup"));

    omMetadataManager.stop();
    GenericTestUtils.waitFor(() -> threads.stream().noneMatch(Thread::isAlive), 100, 10_000);
  }

  private static Set<Thread> tableCacheThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().contains("TableCache-Cleanup"))
        .collect(Collectors.toSet());
  }
}
