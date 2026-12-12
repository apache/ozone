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

package org.apache.hadoop.ozone.om.snapshot;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ENABLE_FILESYSTEM_PATHS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.InputStream;
import org.apache.commons.io.IOUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A key with ':' in its name, created before such names were rejected, can be read from a snapshot, while the
 * active namespace rejects reading it (HDDS-18116).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestOmSnapshotReadKeyWithColon {

  private static final byte[] DATA = "data".getBytes(UTF_8);

  private MiniOzoneCluster cluster;
  private OzoneClient client;

  @BeforeAll
  void init() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_OM_ENABLE_FILESYSTEM_PATHS, true);
    cluster = MiniOzoneCluster.newBuilder(conf).setNumDatanodes(3).build();
    cluster.waitForClusterToBeReady();
    client = cluster.newClient();
  }

  @AfterAll
  void teardown() {
    IOUtils.closeQuietly(client);
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"FILE_SYSTEM_OPTIMIZED", "LEGACY"})
  void readKeyWithColonFromSnapshot(BucketLayout layout) throws Exception {
    String volumeName = "vol-" + layout.name().toLowerCase().replace('_', '-');
    String bucketName = "bucket";
    ObjectStore store = client.getObjectStore();
    store.createVolume(volumeName);
    store.getVolume(volumeName).createBucket(bucketName, BucketArgs.newBuilder().setBucketLayout(layout).build());
    OzoneBucket bucket = store.getVolume(volumeName).getBucket(bucketName);
    try (OzoneOutputStream out = bucket.createKey("dir/ab", DATA.length)) {
      out.write(DATA);
    }
    cluster.getOzoneManager().awaitDoubleBufferFlush();
    renameInDB(layout, volumeName, bucketName);
    store.createSnapshot(volumeName, bucketName, "snap1");

    String snapshotKey = ".snapshot/snap1/dir/a:b";
    try (InputStream in = bucket.readKey(snapshotKey)) {
      assertArrayEquals(DATA, IOUtils.toByteArray(in));
    }
    try (InputStream in = bucket.readFile(snapshotKey)) {
      assertArrayEquals(DATA, IOUtils.toByteArray(in));
    }
    assertThat(bucket.getObjectTagging(snapshotKey)).isEmpty();

    OMException e = assertThrows(OMException.class, () -> bucket.readKey("dir/a:b"));
    assertEquals(OMException.ResultCodes.INVALID_KEY_NAME, e.getResult());
  }

  /** Renames dir/ab to dir/a:b in the OM DB, as a key with this name could be created before it was rejected. */
  private void renameInDB(BucketLayout layout, String volumeName, String bucketName) throws IOException {
    OMMetadataManager metadataManager = cluster.getOzoneManager().getMetadataManager();
    Table<String, OmKeyInfo> keyTable = metadataManager.getKeyTable(layout);
    String fromKey;
    String toKey;
    String toName;
    if (layout.isFileSystemOptimized()) {
      long volumeId = metadataManager.getVolumeId(volumeName);
      long bucketId = metadataManager.getBucketId(volumeName, bucketName);
      long dirId = metadataManager.getDirectoryTable()
          .get(metadataManager.getOzonePathKey(volumeId, bucketId, bucketId, "dir")).getObjectID();
      fromKey = metadataManager.getOzonePathKey(volumeId, bucketId, dirId, "ab");
      toKey = metadataManager.getOzonePathKey(volumeId, bucketId, dirId, "a:b");
      toName = "a:b";
    } else {
      fromKey = metadataManager.getOzoneKey(volumeName, bucketName, "dir/ab");
      toKey = metadataManager.getOzoneKey(volumeName, bucketName, "dir/a:b");
      toName = "dir/a:b";
    }
    OmKeyInfo keyInfo = keyTable.get(fromKey);
    keyInfo.setKeyName(toName);
    keyTable.put(toKey, keyInfo);
    keyTable.delete(fromKey);
  }
}
