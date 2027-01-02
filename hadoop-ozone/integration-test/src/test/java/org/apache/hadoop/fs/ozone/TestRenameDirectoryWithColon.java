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

package org.apache.hadoop.fs.ozone;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ENABLE_FILESYSTEM_PATHS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A directory rename in a LEGACY bucket renames each key, so it stops at a key that would keep ':' in its new name.
 * The error tells how to continue (HDDS-18117).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestRenameDirectoryWithColon {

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
  @ValueSource(booleans = {true, false})
  void renameStopsAtKeyWithColon(boolean rooted) throws Exception {
    String volumeName = "vol-" + UUID.randomUUID();
    OzoneBucket bucket = createBucket(volumeName, "x/a/f", "x/bc/g");
    renameInDB(volumeName, "x/bc/", "x/b:c/");
    renameInDB(volumeName, "x/bc/g", "x/b:c/g");

    String prefix = rooted ? "/" + volumeName + "/bucket" : "";
    try (FileSystem fs = newFileSystem(rooted, volumeName)) {
      Path src = new Path(prefix + "/x");
      Path dst = new Path(prefix + "/y");

      IOException e = assertThrows(IOException.class, () -> fs.rename(src, dst));
      assertThat(e.getMessage()).contains(
          "Failed to rename " + prefix + "/x to " + prefix + "/y: " + prefix + "/x/b:c has ':' in its name",
          "'ozone repair om fix-colon-paths'",
          "the deepest first: 'ozone fs -mv " + prefix + "/x/* " + prefix + "/y/'.");
      assertTrue(fs.exists(new Path(dst, "a/f")));

      // Continue as the error says: rename the path with ':', then move the remaining entries.
      bucket.renameKey("x/b:c/", "x/bc/");
      bucket.renameKey("x/b:c/g", "x/bc/g");
      moveEntries(fs, src, dst);
      assertKeys(bucket, "y/a/f", "y/bc/g");
    }
  }

  /** The path with ':' is deeper, so the directories above it up to the source are partly renamed. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void renameStopsAtNestedKeyWithColon(boolean rooted) throws Exception {
    String volumeName = "vol-" + UUID.randomUUID();
    OzoneBucket bucket = createBucket(volumeName, "x/c/1", "x/c/2z/f", "x/c/3", "x/d");
    renameInDB(volumeName, "x/c/2z/", "x/c/2:z/");
    renameInDB(volumeName, "x/c/2z/f", "x/c/2:z/f");

    String prefix = rooted ? "/" + volumeName + "/bucket" : "";
    try (FileSystem fs = newFileSystem(rooted, volumeName)) {
      Path src = new Path(prefix + "/x");
      Path dst = new Path(prefix + "/y");

      IOException e = assertThrows(IOException.class, () -> fs.rename(src, dst));
      assertThat(e.getMessage()).contains(prefix + "/x/c/2:z has ':' in its name",
          "the deepest first: 'ozone fs -mv " + prefix + "/x/c/* " + prefix + "/y/c/', then 'ozone fs -mv "
              + prefix + "/x/* " + prefix + "/y/'.");
      assertTrue(fs.exists(new Path(dst, "c/1")));

      // Continue as the error says: rename the path with ':', then move the remaining entries, the deepest first.
      bucket.renameKey("x/c/2:z/", "x/c/2z/");
      bucket.renameKey("x/c/2:z/f", "x/c/2z/f");
      moveEntries(fs, new Path(src, "c"), new Path(dst, "c"));
      moveEntries(fs, src, dst);
      assertKeys(bucket, "y/c/1", "y/c/2z/f", "y/c/3", "y/d");
    }
  }

  private OzoneBucket createBucket(String volumeName, String... keys) throws Exception {
    ObjectStore store = client.getObjectStore();
    store.createVolume(volumeName);
    store.getVolume(volumeName).createBucket("bucket",
        BucketArgs.newBuilder().setBucketLayout(BucketLayout.LEGACY).build());
    OzoneBucket bucket = store.getVolume(volumeName).getBucket("bucket");
    for (String key : keys) {
      try (OzoneOutputStream out = bucket.createKey(key, DATA.length)) {
        out.write(DATA);
      }
    }
    cluster.getOzoneManager().awaitDoubleBufferFlush();
    return bucket;
  }

  private FileSystem newFileSystem(boolean rooted, String volumeName) throws IOException {
    OzoneConfiguration conf = new OzoneConfiguration(cluster.getConf());
    String root = rooted
        ? String.format("%s://%s/%s/bucket", OzoneConsts.OZONE_OFS_URI_SCHEME, conf.get(OZONE_OM_ADDRESS_KEY),
            volumeName)
        : String.format("%s://bucket.%s/", OzoneConsts.OZONE_URI_SCHEME, volumeName);
    return FileSystem.newInstance(URI.create(root), conf);
  }

  /** Same as {@code ozone fs -mv <src>/* <dst>/}. */
  private static void moveEntries(FileSystem fs, Path src, Path dst) throws IOException {
    for (FileStatus status : fs.listStatus(src)) {
      assertTrue(fs.rename(status.getPath(), new Path(dst, status.getPath().getName())));
    }
  }

  /** All files of the bucket are the given keys. */
  private static void assertKeys(OzoneBucket bucket, String... keys) throws IOException {
    List<String> files = new ArrayList<>();
    bucket.listKeys("").forEachRemaining(k -> {
      if (!k.getName().endsWith("/")) {
        files.add(k.getName());
      }
    });
    assertThat(files).containsExactlyInAnyOrder(keys);
  }

  private void renameInDB(String volumeName, String from, String to) throws IOException {
    OMMetadataManager metadataManager = cluster.getOzoneManager().getMetadataManager();
    Table<String, OmKeyInfo> keyTable = metadataManager.getKeyTable(BucketLayout.LEGACY);
    String fromKey = metadataManager.getOzoneKey(volumeName, "bucket", from);
    OmKeyInfo keyInfo = keyTable.get(fromKey);
    keyInfo.setKeyName(to);
    keyTable.put(metadataManager.getOzoneKey(volumeName, "bucket", to), keyInfo);
    keyTable.delete(fromKey);
  }
}
