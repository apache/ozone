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

package org.apache.hadoop.ozone.shell;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ENABLE_FILESYSTEM_PATHS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.debug.OzoneDebug;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmDirectoryInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.repair.OzoneRepair;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Tests {@code ozone debug find-colon-paths} and {@code ozone repair om fix-colon-paths} (HDDS-18119).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestColonPathTools {

  private static final byte[] DATA = "data".getBytes(UTF_8);
  private static final List<String> KEYS = Arrays.asList("x/ab/f", "x/ab/cd/g", "x/ef", "y/ab", "y/a_b");
  /** Names changed in the OM DB, as such names could be created before ':' was rejected. */
  private static final Map<String, String> COLON_NAMES = new HashMap<>();

  static {
    COLON_NAMES.put("ab", "a:b");
    COLON_NAMES.put("cd", "c:d");
    COLON_NAMES.put("ef", "e:f");
  }

  private MiniOzoneCluster cluster;
  private OzoneClient client;
  private String omAddress;
  private String volumeName;
  private GenericTestUtils.PrintStreamCapturer out;
  private GenericTestUtils.PrintStreamCapturer err;

  @BeforeAll
  void init() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_OM_ENABLE_FILESYSTEM_PATHS, true);
    cluster = MiniOzoneCluster.newBuilder(conf).setNumDatanodes(3).build();
    cluster.waitForClusterToBeReady();
    client = cluster.newClient();
    omAddress = "--set=" + OZONE_OM_ADDRESS_KEY + "=" + cluster.getConf().get(OZONE_OM_ADDRESS_KEY);
  }

  @AfterAll
  void teardown() {
    IOUtils.closeQuietly(client);
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  @BeforeEach
  void setup() throws Exception {
    volumeName = "vol-" + UUID.randomUUID();
    ObjectStore store = client.getObjectStore();
    store.createVolume(volumeName);
    OzoneVolume volume = store.getVolume(volumeName);
    for (BucketLayout layout : BucketLayout.values()) {
      volume.createBucket(bucketName(layout), BucketArgs.newBuilder().setBucketLayout(layout).build());
      OzoneBucket bucket = volume.getBucket(bucketName(layout));
      for (String key : KEYS) {
        try (OzoneOutputStream stream = bucket.createKey(key, DATA.length)) {
          stream.write(DATA);
        }
      }
    }
    // ':' is allowed in OBS buckets, so these keys are never changed.
    volume.getBucket(bucketName(BucketLayout.OBJECT_STORE)).renameKey("x/ef", "x/e:f");
    cluster.getOzoneManager().awaitDoubleBufferFlush();
    addColonInFsoBucket();
    addColonInLegacyBucket();
    out = GenericTestUtils.captureOut();
    err = GenericTestUtils.captureErr();
  }

  @AfterEach
  void reset() {
    IOUtils.closeQuietly(out, err);
  }

  @Test
  void listsColonPaths() {
    assertEquals(0, findColonPaths(), err::get);
    assertThat(outputLines()).containsExactlyInAnyOrderElementsOf(expectedPaths(BucketLayout.FILE_SYSTEM_OPTIMIZED));
    assertThat(err.get()).contains("Skipping LEGACY bucket /" + volumeName + "/legacy: use --include-legacy");
  }

  @Test
  void listsColonPathsIncludingLegacy() {
    assertEquals(0, findColonPaths("--include-legacy"), err::get);
    List<String> expected = new ArrayList<>(expectedPaths(BucketLayout.FILE_SYSTEM_OPTIMIZED));
    expected.addAll(expectedPaths(BucketLayout.LEGACY));
    assertThat(outputLines()).containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  void listsColonPathsUnderPrefix() {
    assertEquals(0, findColonPaths("/" + volumeName + "/fso/x/a:b/"), err::get);
    assertThat(outputLines()).containsExactlyInAnyOrder(
        "/" + volumeName + "/fso/x/a:b/", "/" + volumeName + "/fso/x/a:b/c:d/");
  }

  @Test
  void dryRunRenamesNothing() {
    assertEquals(0, fixColonPaths('-', "--include-legacy", "--dry-run"), err::get);
    assertThat(out.get()).contains(
        "[dry run] Renaming /" + volumeName + "/fso/x/a:b/ to /" + volumeName + "/fso/x/a-b/",
        "[dry run] Renaming /" + volumeName + "/legacy/x/a-b/c:d/ to /" + volumeName + "/legacy/x/a-b/c-d/");

    out.reset();
    assertEquals(0, findColonPaths("--include-legacy"), err::get);
    assertThat(outputLines()).hasSize(8);
  }

  @Test
  void renamesColonPaths() throws Exception {
    assertEquals(0, fixColonPaths('-', "--include-legacy"), err::get);

    out.reset();
    assertEquals(0, findColonPaths("--include-legacy"), err::get);
    assertThat(outputLines()).isEmpty();
    for (BucketLayout layout : BucketLayout.values()) {
      OzoneBucket bucket = client.getObjectStore().getVolume(volumeName).getBucket(bucketName(layout));
      String prefix = layout == BucketLayout.OBJECT_STORE ? "x/ab/" : "x/a-b/";
      assertData(bucket, prefix + "f");
      assertData(bucket, layout == BucketLayout.OBJECT_STORE ? "x/ab/cd/g" : "x/a-b/c-d/g");
      assertData(bucket, layout == BucketLayout.OBJECT_STORE ? "x/e:f" : "x/e-f");
    }
  }

  @Test
  void skipsPathWhoseNewNameExists() throws Exception {
    assertNotEquals(0, fixColonPaths('_', "--include-legacy"));
    assertThat(err.get()).contains(
        "Skipped /" + volumeName + "/fso/y/a:b: /" + volumeName + "/fso/y/a_b already exists",
        "Skipped /" + volumeName + "/legacy/y/a:b: /" + volumeName + "/legacy/y/a_b already exists");

    out.reset();
    assertEquals(0, findColonPaths("--include-legacy"), err::get);
    assertThat(outputLines()).containsExactlyInAnyOrder(
        "/" + volumeName + "/fso/y/a:b", "/" + volumeName + "/legacy/y/a:b");
    assertData(client.getObjectStore().getVolume(volumeName).getBucket("fso"), "x/a_b/c_d/g");
  }

  @Test
  void renamesOnlyBelowPrefix() throws Exception {
    for (String bucketName : new String[] {"fso", "legacy"}) {
      String bucketPath = "/" + volumeName + "/" + bucketName;
      // x/a:b has more than the keys under the prefix, so it is not renamed, and the paths below it are skipped.
      assertNotEquals(0, fixColonPaths('-', "--include-legacy", bucketPath + "/x/a:b/c:d/"));
      assertThat(err.get()).contains(
          "Skipped " + bucketPath + "/x/a:b/: it is above the key prefix " + bucketPath + "/x/a:b/c:d/",
          "Skipped " + bucketPath + "/x/a:b/c:d/: " + bucketPath + "/x/a:b/ was not renamed");

      assertEquals(0, fixColonPaths('-', "--include-legacy", bucketPath + "/x/a:b/"), err::get);
      OzoneBucket bucket = client.getObjectStore().getVolume(volumeName).getBucket(bucketName);
      assertData(bucket, "x/a-b/f");
      assertData(bucket, "x/a-b/c-d/g");
    }

    out.reset();
    assertEquals(0, findColonPaths("--include-legacy"), err::get);
    String volumePath = "/" + volumeName;
    assertThat(outputLines()).containsExactlyInAnyOrder(volumePath + "/fso/x/e:f", volumePath + "/fso/y/a:b",
        volumePath + "/legacy/x/e:f", volumePath + "/legacy/y/a:b");
  }

  @Test
  void rejectsSlashAsReplacement() {
    assertNotEquals(0, fixColonPaths('/'));
    assertThat(err.get()).contains("--replace-with cannot be '/'");
  }

  private int findColonPaths(String... args) {
    List<String> command = new ArrayList<>(Arrays.asList(omAddress, "find-colon-paths"));
    command.addAll(Arrays.asList(args));
    if (Arrays.stream(args).noneMatch(a -> a.startsWith("/"))) {
      command.add("/" + volumeName);
    }
    return new OzoneDebug().getCmd().execute(command.toArray(new String[0]));
  }

  private int fixColonPaths(char replacement, String... args) {
    List<String> command = new ArrayList<>(Arrays.asList(omAddress, "om", "fix-colon-paths",
        "--replace-with", String.valueOf(replacement)));
    command.addAll(Arrays.asList(args));
    if (Arrays.stream(args).noneMatch(a -> a.startsWith("/"))) {
      command.add("/" + volumeName);
    }
    return new OzoneRepair().getCmd().execute(command.toArray(new String[0]));
  }

  private List<String> outputLines() {
    return Arrays.stream(out.get().split("\n")).filter(l -> !l.isEmpty()).collect(Collectors.toList());
  }

  private List<String> expectedPaths(BucketLayout layout) {
    String prefix = "/" + volumeName + "/" + bucketName(layout) + "/";
    return Arrays.asList(prefix + "x/a:b/", prefix + "x/a:b/c:d/", prefix + "x/e:f", prefix + "y/a:b");
  }

  private static void assertData(OzoneBucket bucket, String key) throws IOException {
    try (InputStream in = bucket.readKey(key)) {
      assertArrayEquals(DATA, in.readAllBytes());
    }
  }

  private static String bucketName(BucketLayout layout) {
    return layout == BucketLayout.FILE_SYSTEM_OPTIMIZED ? "fso" : layout == BucketLayout.LEGACY ? "legacy" : "obs";
  }

  private void addColonInFsoBucket() throws IOException {
    OMMetadataManager metadataManager = cluster.getOzoneManager().getMetadataManager();
    String prefix = "/" + metadataManager.getVolumeId(volumeName) + "/" + metadataManager.getBucketId(volumeName, "fso")
        + "/";
    Table<String, OmDirectoryInfo> dirTable = metadataManager.getDirectoryTable();
    for (Map.Entry<String, OmDirectoryInfo> e : entriesToRename(dirTable, prefix).entrySet()) {
      OmDirectoryInfo dir = e.getValue();
      dirTable.put(renamedFsoKey(e.getKey()), dir.toBuilder().setName(COLON_NAMES.get(dir.getName())).build());
      dirTable.delete(e.getKey());
    }
    Table<String, OmKeyInfo> fileTable = metadataManager.getFileTable();
    for (Map.Entry<String, OmKeyInfo> e : entriesToRename(fileTable, prefix).entrySet()) {
      OmKeyInfo file = e.getValue();
      file.setKeyName(COLON_NAMES.get(file.getFileName()));
      fileTable.put(renamedFsoKey(e.getKey()), file);
      fileTable.delete(e.getKey());
    }
  }

  private static <V> Map<String, V> entriesToRename(Table<String, V> table, String prefix) throws IOException {
    Map<String, V> result = new HashMap<>();
    try (Table.KeyValueIterator<String, V> it = table.iterator(prefix)) {
      while (it.hasNext()) {
        Table.KeyValue<String, V> kv = it.next();
        if (COLON_NAMES.containsKey(kv.getKey().substring(kv.getKey().lastIndexOf('/') + 1))) {
          result.put(kv.getKey(), kv.getValue());
        }
      }
    }
    return result;
  }

  private static String renamedFsoKey(String key) {
    int i = key.lastIndexOf('/') + 1;
    return key.substring(0, i) + COLON_NAMES.get(key.substring(i));
  }

  private void addColonInLegacyBucket() throws IOException {
    OMMetadataManager metadataManager = cluster.getOzoneManager().getMetadataManager();
    Table<String, OmKeyInfo> keyTable = metadataManager.getKeyTable(BucketLayout.LEGACY);
    String prefix = metadataManager.getOzoneKey(volumeName, "legacy", "");
    List<Table.KeyValue<String, OmKeyInfo>> keys = new ArrayList<>();
    try (Table.KeyValueIterator<String, OmKeyInfo> it = keyTable.iterator(prefix)) {
      it.forEachRemaining(keys::add);
    }
    for (Table.KeyValue<String, OmKeyInfo> kv : keys) {
      String keyName = kv.getValue().getKeyName();
      String newName = Arrays.stream(keyName.split("/", -1)).map(n -> COLON_NAMES.getOrDefault(n, n))
          .collect(Collectors.joining("/"));
      if (!newName.equals(keyName)) {
        OmKeyInfo keyInfo = kv.getValue();
        keyInfo.setKeyName(newName);
        keyTable.put(metadataManager.getOzoneKey(volumeName, "legacy", newName), keyInfo);
        keyTable.delete(kv.getKey());
      }
    }
  }
}
