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

import static java.util.Arrays.asList;
import static java.util.Collections.singletonList;
import static org.apache.hadoop.hdds.StringUtils.string2Bytes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.Writer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.fs.FileSystemTestHelper;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.hdds.StringUtils;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.om.OmSnapshotLocalData.VersionMeta;
import org.apache.hadoop.ozone.util.ObjectSerializer;
import org.apache.hadoop.ozone.util.YamlSerializer;
import org.apache.ozone.rocksdb.util.SstFileInfo;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.rocksdb.LiveFileMetaData;
import org.yaml.snakeyaml.Yaml;

/**
 * This class tests creating and reading snapshot data YAML files.
 */
public class TestOmSnapshotLocalDataYaml {

  private static final long LAST_DEFRAG_TIME = 123456789L;

  private static String testRoot = new FileSystemTestHelper().getTestRootDir();
  private static final OmSnapshotLocalDataYaml.YamlFactory YAML_FACTORY = new OmSnapshotLocalDataYaml.YamlFactory();
  private static ObjectSerializer<OmSnapshotLocalData> omSnapshotLocalDataSerializer;

  @BeforeAll
  public static void setupSerializer() throws IOException {
    omSnapshotLocalDataSerializer = new YamlSerializer<OmSnapshotLocalData>(YAML_FACTORY) {
      @Override
      public void computeAndSetChecksum(Yaml yaml, OmSnapshotLocalData data) throws IOException {
        data.computeAndSetChecksum(yaml);
      }

      @Override
      protected InputStream newInputStream(File yamlFile) throws IOException {
        return OmSnapshotLocalDataYaml.newInputStream(yamlFile);
      }
    };
  }

  @AfterAll
  public static void cleanupSerializer() throws IOException {
    if (omSnapshotLocalDataSerializer != null) {
      omSnapshotLocalDataSerializer.close();
    }
  }

  @BeforeEach
  public void setUp() {
    assertTrue(new File(testRoot).mkdirs());
  }

  @AfterEach
  public void cleanup() {
    FileUtil.fullyDelete(new File(testRoot));
  }

  private LiveFileMetaData createLiveFileMetaData(String fileName, String table, String smallestKey,
      String largestKey) {
    LiveFileMetaData lfm = mock(LiveFileMetaData.class);
    when(lfm.columnFamilyName()).thenReturn(string2Bytes(table));
    when(lfm.fileName()).thenReturn(fileName);
    when(lfm.smallestKey()).thenReturn(StringUtils.string2Bytes(smallestKey));
    when(lfm.largestKey()).thenReturn(StringUtils.string2Bytes(largestKey));
    return lfm;
  }

  /**
   * Creates a snapshot local data YAML file.
   */
  private YamlWriteResult writeToYaml(UUID snapshotId, String snapshotName, TransactionInfo transactionInfo)
      throws IOException {
    String yamlFilePath = snapshotName + ".yaml";
    UUID previousSnapshotId = UUID.randomUUID();
    // Create snapshot data with not defragged SST files
    List<LiveFileMetaData> notDefraggedSSTFileList = asList(
        createLiveFileMetaData("sst1", "table1", "k1", "k2"),
        createLiveFileMetaData("sst2", "table1", "k3", "k4"),
        createLiveFileMetaData("sst3", "table2", "k4", "k5"));
    OmSnapshotLocalData dataYaml = new OmSnapshotLocalData(snapshotId, notDefraggedSSTFileList,
        previousSnapshotId, transactionInfo, 10);

    // Set version
    dataYaml.setVersion(42);
    // Set SST filtered flag
    dataYaml.setSstFiltered(true);

    // Set last defrag time
    dataYaml.setLastDefragTime(LAST_DEFRAG_TIME);

    // Set needs defrag flag
    dataYaml.setNeedsDefrag(true);

    // Add some defragged SST files
    dataYaml.addVersionSSTFileInfos(ImmutableList.of(
        createLiveFileMetaData("defragged-sst1", "table1", "k1", "k2"),
        createLiveFileMetaData("defragged-sst2", "table2", "k3", "k4")),
        1);
    dataYaml.addVersionSSTFileInfos(Collections.singletonList(
        createLiveFileMetaData("defragged-sst3", "table1", "k4", "k5")), 3);

    File yamlFile = new File(testRoot, yamlFilePath);

    // Create YAML file with SnapshotData
    omSnapshotLocalDataSerializer.save(yamlFile, dataYaml);

    // Check YAML file exists
    assertTrue(yamlFile.exists());

    return new YamlWriteResult(yamlFile, previousSnapshotId);
  }

  @Test
  public void testWriteToYaml() throws IOException {
    UUID snapshotId = UUID.randomUUID();
    TransactionInfo transactionInfo = TransactionInfo.valueOf(ThreadLocalRandom.current().nextLong(),
        ThreadLocalRandom.current().nextLong());
    YamlWriteResult writeResult = writeToYaml(snapshotId, "snapshot1", transactionInfo);
    File yamlFile = writeResult.yamlFile();
    UUID prevSnapId = writeResult.previousSnapshotId();

    // Read from YAML file
    OmSnapshotLocalData snapshotData = omSnapshotLocalDataSerializer.load(yamlFile);

    // Verify fields
    assertEquals(44, snapshotData.getVersion());
    assertEquals(10, snapshotData.getDbTxSequenceNumber());
    assertTrue(snapshotData.getSstFiltered());
    assertEquals(transactionInfo, snapshotData.getTransactionInfo());

    VersionMeta notDefraggedSSTFiles = snapshotData.getVersionSstFileInfos().get(0);
    assertEquals(new VersionMeta(0,
        ImmutableList.of(new SstFileInfo("sst1", "k1", "k2", "table1"),
            new SstFileInfo("sst2", "k3", "k4", "table1"),
            new SstFileInfo("sst3", "k4", "k5", "table2"))), notDefraggedSSTFiles);
    assertEquals(LAST_DEFRAG_TIME, snapshotData.getLastDefragTime());
    assertTrue(snapshotData.getNeedsDefrag());

    Map<Integer, VersionMeta> defraggedSSTFiles = snapshotData.getVersionSstFileInfos();
    assertEquals(3, defraggedSSTFiles.size());
    assertTrue(defraggedSSTFiles.containsKey(43));
    assertTrue(defraggedSSTFiles.containsKey(44));
    assertEquals(2, defraggedSSTFiles.get(43).getSstFiles().size());
    assertEquals(1, defraggedSSTFiles.get(44).getSstFiles().size());
    assertEquals(prevSnapId, snapshotData.getPreviousSnapshotId());
    assertEquals(snapshotId, snapshotData.getSnapshotId());
    assertEquals(ImmutableMap.of(
        0, new VersionMeta(0,
            ImmutableList.of(new SstFileInfo("sst1", "k1", "k2", "table1"),
                new SstFileInfo("sst2", "k3", "k4", "table1"),
                new SstFileInfo("sst3", "k4", "k5", "table2"))),
        43, new VersionMeta(1,
            ImmutableList.of(new SstFileInfo("defragged-sst1", "k1", "k2", "table1"),
                new SstFileInfo("defragged-sst2", "k3", "k4", "table2"))),
        44, new VersionMeta(3,
            ImmutableList.of(new SstFileInfo("defragged-sst3", "k4", "k5", "table1")))), defraggedSSTFiles);
  }

  @Test
  public void testUpdateSnapshotDataFile() throws IOException {
    UUID snapshotId = UUID.randomUUID();
    YamlWriteResult writeResult = writeToYaml(snapshotId, "snapshot2", null);
    File yamlFile = writeResult.yamlFile();
    // Read from YAML file
    OmSnapshotLocalData dataYaml =
        omSnapshotLocalDataSerializer.load(yamlFile);
    TransactionInfo transactionInfo = TransactionInfo.valueOf(ThreadLocalRandom.current().nextLong(),
        ThreadLocalRandom.current().nextLong());
    // Update snapshot data
    dataYaml.setSstFiltered(false);
    dataYaml.setNeedsDefrag(false);
    dataYaml.addVersionSSTFileInfos(
        singletonList(createLiveFileMetaData("defragged-sst4", "table3", "k5", "k6")), 5);
    dataYaml.setTransactionInfo(transactionInfo);

    // Write updated data back to file
    omSnapshotLocalDataSerializer.save(yamlFile, dataYaml);

    // Read back the updated data
    dataYaml = omSnapshotLocalDataSerializer.load(yamlFile);

    // Verify updated data
    assertThat(dataYaml.getSstFiltered()).isFalse();
    assertThat(dataYaml.getNeedsDefrag()).isFalse();
    assertEquals(transactionInfo, dataYaml.getTransactionInfo());

    Map<Integer, VersionMeta> defraggedFiles = dataYaml.getVersionSstFileInfos();
    assertEquals(4, defraggedFiles.size());
    assertTrue(defraggedFiles.containsKey(45));
    assertEquals(new VersionMeta(5, ImmutableList.of(new SstFileInfo("defragged-sst4", "k5", "k6", "table3"))),
        defraggedFiles.get(45));
  }

  /**
   * Writes a copy of the YAML without previousSnapshotVersions, as written before it was added.
   */
  private File writeWithoutPreviousSnapshotVersions(File yamlFile) throws IOException {
    File oldLayout = new File(testRoot, "old-" + yamlFile.getName());
    String content = FileUtils.readFileToString(yamlFile, StandardCharsets.UTF_8);
    String oldContent = content.replaceFirst("(?m)^" + OzoneConsts.OM_SLD_PREV_SNAP_VERSIONS + ":.*\\n(  .*\\n)*", "");
    assertThat(oldContent).isNotEqualTo(content).doesNotContain(OzoneConsts.OM_SLD_PREV_SNAP_VERSIONS);
    FileUtils.writeStringToFile(oldLayout, oldContent, StandardCharsets.UTF_8);
    return oldLayout;
  }

  /**
   * Writes a copy of the YAML cut at versionSstFileInfos, followed by an unterminated mapping.
   */
  private File writeTruncatedAtSstFiles(File yamlFile) throws IOException {
    File truncated = new File(testRoot, "truncated-" + yamlFile.getName());
    String content = FileUtils.readFileToString(yamlFile, StandardCharsets.UTF_8);
    String key = OzoneConsts.OM_SLD_VERSION_SST_FILE_INFO + ":";
    FileUtils.writeStringToFile(truncated, content.substring(0, content.indexOf(key)) + key + " {\n",
        StandardCharsets.UTF_8);
    return truncated;
  }

  @Test
  public void testPreviousSnapshotVersionsWrittenBeforeSstFiles() throws IOException {
    File yamlFile = writeToYaml(UUID.randomUUID(), "snapshot8", TransactionInfo.valueOf(1, 2)).yamlFile();
    String content = FileUtils.readFileToString(yamlFile, StandardCharsets.UTF_8);
    int sstFilesIndex = content.indexOf("\n" + OzoneConsts.OM_SLD_VERSION_SST_FILE_INFO + ":");
    assertThat(sstFilesIndex).isPositive();
    for (String key : asList(OzoneConsts.OM_SLD_SNAP_ID, OzoneConsts.OM_SLD_PREV_SNAP_ID, OzoneConsts.OM_SLD_VERSION,
        OzoneConsts.OM_SLD_PREV_SNAP_VERSIONS)) {
      assertThat(content.indexOf("\n" + key + ":")).as(key).isPositive().isLessThan(sstFilesIndex);
    }

    // Loading only the part before the SST file lists gives the same result as loading the whole file.
    File oldLayout = writeWithoutPreviousSnapshotVersions(yamlFile);
    OmSnapshotLocalData expected = OmSnapshotLocalDataYaml.loadWithoutSstFiles(oldLayout);
    OmSnapshotLocalData loaded = OmSnapshotLocalDataYaml.loadWithoutSstFiles(writeTruncatedAtSstFiles(yamlFile));
    assertEquals(expected.getSnapshotId(), loaded.getSnapshotId());
    assertEquals(expected.getPreviousSnapshotId(), loaded.getPreviousSnapshotId());
    assertEquals(expected.getVersion(), loaded.getVersion());
    assertEquals(expected.getVersionSstFileInfos(), loaded.getVersionSstFileInfos());

    // Without previousSnapshotVersions the SST file lists are parsed.
    File oldTruncated = writeTruncatedAtSstFiles(oldLayout);
    assertThrows(IOException.class, () -> OmSnapshotLocalDataYaml.loadWithoutSstFiles(oldTruncated));
  }

  @Test
  public void testChecksumWithAndWithoutPreviousSnapshotVersions() throws IOException {
    File yamlFile = writeToYaml(UUID.randomUUID(), "snapshot9", TransactionInfo.valueOf(1, 2)).yamlFile();
    File oldLayout = writeWithoutPreviousSnapshotVersions(yamlFile);
    OmSnapshotLocalData newData = omSnapshotLocalDataSerializer.load(yamlFile);
    OmSnapshotLocalData oldData = omSnapshotLocalDataSerializer.load(oldLayout);

    // previousSnapshotVersions is not part of the checksum, so a file verifies the same with or without it.
    assertEquals(newData.getChecksum(), oldData.getChecksum());
    assertTrue(omSnapshotLocalDataSerializer.verifyChecksum(newData));
    assertTrue(omSnapshotLocalDataSerializer.verifyChecksum(oldData));

    // Saving a file loaded without previousSnapshotVersions adds it back.
    omSnapshotLocalDataSerializer.save(oldLayout, oldData);
    assertEquals(FileUtils.readFileToString(yamlFile, StandardCharsets.UTF_8),
        FileUtils.readFileToString(oldLayout, StandardCharsets.UTF_8));
  }

  @Test
  public void testLoadWithoutSstFiles() throws IOException {
    File newLayout = writeToYaml(UUID.randomUUID(), "snapshot7", TransactionInfo.valueOf(1, 2)).yamlFile();
    for (File yamlFile : asList(newLayout, writeWithoutPreviousSnapshotVersions(newLayout))) {
      assertLoadWithoutSstFiles(yamlFile);
    }

    File noSnapshotId = new File(testRoot, "noSnapshotId.yaml");
    FileUtils.writeStringToFile(noSnapshotId, FileUtils.readFileToString(newLayout, StandardCharsets.UTF_8)
        .replaceFirst("(?m)^" + OzoneConsts.OM_SLD_SNAP_ID + ": .*\\n", ""), StandardCharsets.UTF_8);
    IOException ex = assertThrows(IOException.class, () -> OmSnapshotLocalDataYaml.loadWithoutSstFiles(noSnapshotId));
    assertThat(ex).hasMessageContaining("Missing " + OzoneConsts.OM_SLD_SNAP_ID);
  }

  private void assertLoadWithoutSstFiles(File yamlFile) throws IOException {
    OmSnapshotLocalData fullData = omSnapshotLocalDataSerializer.load(yamlFile);
    OmSnapshotLocalData metaData = OmSnapshotLocalDataYaml.loadWithoutSstFiles(yamlFile);

    assertEquals(fullData.getSnapshotId(), metaData.getSnapshotId());
    assertEquals(fullData.getPreviousSnapshotId(), metaData.getPreviousSnapshotId());
    assertEquals(fullData.getVersion(), metaData.getVersion());
    assertThat(metaData.getVersionSstFileInfos()).hasSameSizeAs(fullData.getVersionSstFileInfos());
    fullData.getVersionSstFileInfos().forEach((version, versionMeta) -> {
      assertThat(versionMeta.getSstFiles()).isNotEmpty();
      assertThat(metaData.getVersionSstFileInfos()).containsKey(version);
      VersionMeta metaOnly = metaData.getVersionSstFileInfos().get(version);
      assertEquals(versionMeta.getPreviousSnapshotVersion(), metaOnly.getPreviousSnapshotVersion());
      assertThat(metaOnly.getSstFiles()).isEmpty();
    });
  }

  @Test
  public void testCompressedYaml() throws IOException {
    File yamlFile = writeToYaml(UUID.randomUUID(), "snapshot8", TransactionInfo.valueOf(1, 2)).getLeft();
    assertFalse(OmSnapshotLocalDataYaml.isCompressed(yamlFile));
    OmSnapshotLocalData plainData = omSnapshotLocalDataSerializer.load(yamlFile);
    long plainSize = yamlFile.length();

    // Compressing in place keeps the content, so the checksum still matches.
    OmSnapshotLocalDataYaml.compress(yamlFile);
    assertTrue(OmSnapshotLocalDataYaml.isCompressed(yamlFile));
    assertThat(yamlFile.length()).isLessThan(plainSize);
    OmSnapshotLocalData compressedData = omSnapshotLocalDataSerializer.load(yamlFile);
    assertEquals(plainData.getChecksum(), compressedData.getChecksum());
    assertEquals(plainData.getVersionSstFileInfos(), compressedData.getVersionSstFileInfos());
    assertTrue(omSnapshotLocalDataSerializer.verifyChecksum(compressedData));
    assertLoadWithoutSstFiles(yamlFile);

    File written = new File(testRoot, "snapshot8-written.yaml");
    OmSnapshotLocalDataYaml.dumpCompressed(YAML_FACTORY.create(), compressedData, written);
    assertTrue(OmSnapshotLocalDataYaml.isCompressed(written));
    assertEquals(compressedData.getChecksum(), omSnapshotLocalDataSerializer.load(written).getChecksum());

    // A failed write keeps the previous file and leaves no temporary file behind.
    byte[] before = FileUtils.readFileToByteArray(written);
    Yaml failingYaml = mock(Yaml.class);
    doThrow(new IllegalStateException("injected")).when(failingYaml).dump(any(), any(Writer.class));
    assertThrows(IllegalStateException.class,
        () -> OmSnapshotLocalDataYaml.dumpCompressed(failingYaml, compressedData, written));
    assertArrayEquals(before, FileUtils.readFileToByteArray(written));
    assertThat(new File(written.getPath() + ".tmp")).doesNotExist();

    // A truncated compressed file fails to load instead of returning partial data.
    File truncated = new File(testRoot, "truncated.yaml");
    byte[] bytes = FileUtils.readFileToByteArray(yamlFile);
    FileUtils.writeByteArrayToFile(truncated, Arrays.copyOf(bytes, bytes.length / 2));
    assertTrue(OmSnapshotLocalDataYaml.isCompressed(truncated));
    assertThrows(IOException.class, () -> omSnapshotLocalDataSerializer.load(truncated));
  }

  @Test
  public void testEmptyFile() throws IOException {
    File emptyFile = new File(testRoot, "empty.yaml");
    assertTrue(emptyFile.createNewFile());

    IOException ex = assertThrows(IOException.class, () -> omSnapshotLocalDataSerializer.load(emptyFile));

    assertThat(ex).hasMessageContaining("Failed to load file. File is empty.");
    assertThrows(IOException.class, () -> OmSnapshotLocalDataYaml.loadWithoutSstFiles(emptyFile));
  }

  @Test
  public void testLoadYamlLargerThanDefaultSnakeYamlLimit() throws IOException {
    UUID snapshotId = UUID.randomUUID();
    File yamlFile = new File(testRoot, "large-snapshot.yaml");
    StringBuilder yaml = new StringBuilder(4 * 1024 * 1024);
    yaml.append("!<OmSnapshotLocalData>\n")
        .append("checksum: \"0000000000000000000000000000000000000000000000000000000000000000\"\n")
        .append("dbTxSequenceNumber: 10\n")
        .append("isSSTFiltered: false\n")
        .append("lastDefragTime: 0\n")
        .append("needsDefrag: false\n")
        .append("snapshotId: \"").append(snapshotId).append("\"\n")
        .append("version: 0\n")
        .append("versionSstFileInfos:\n")
        .append("  0: !<VersionMeta>\n")
        .append("    previousSnapshotVersion: 0\n")
        .append("    sstFiles:\n");
    int sstFileCount = 0;
    while (yaml.length() <= 3 * 1024 * 1024 + 1024) {
      yaml.append("    - !<SstFileInfo>\n")
          .append("      fileName: file-").append(sstFileCount).append(".sst\n")
          .append("      startKey: key-start-").append(sstFileCount).append("-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n")
          .append("      endKey: key-end-").append(sstFileCount).append("-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n")
          .append("      columnFamily: fileTable\n");
      sstFileCount++;
    }
    FileUtils.writeStringToFile(yamlFile, yaml.toString(), StandardCharsets.UTF_8);
    assertThat(yamlFile.length()).isGreaterThan(3L * 1024 * 1024);

    OmSnapshotLocalData snapshotData = omSnapshotLocalDataSerializer.load(yamlFile);

    assertThat(snapshotData.getSnapshotId()).isEqualTo(snapshotId);
    assertThat(snapshotData.getVersionSstFileInfos().get(0).getSstFiles()).hasSize(sstFileCount);
  }

  @Test
  public void testChecksum() throws IOException {
    UUID snapshotId = UUID.randomUUID();
    TransactionInfo transactionInfo = TransactionInfo.valueOf(ThreadLocalRandom.current().nextLong(),
        ThreadLocalRandom.current().nextLong());
    YamlWriteResult writeResult = writeToYaml(snapshotId, "snapshot3", transactionInfo);
    File yamlFile = writeResult.yamlFile();
    // Read from YAML file
    OmSnapshotLocalData snapshotData = omSnapshotLocalDataSerializer.load(yamlFile);

    // Get the original checksum
    String originalChecksum = snapshotData.getChecksum();

    // Verify the checksum is not null or empty
    assertThat(originalChecksum).isNotNull().isNotEmpty();

    assertTrue(omSnapshotLocalDataSerializer.verifyChecksum(snapshotData));
  }

  @Test
  public void testYamlContainsCurrentFields() throws IOException {
    UUID snapshotId = UUID.randomUUID();
    TransactionInfo transactionInfo = TransactionInfo.valueOf(ThreadLocalRandom.current().nextLong(),
        ThreadLocalRandom.current().nextLong());
    YamlWriteResult writeResult = writeToYaml(snapshotId, "snapshot4", transactionInfo);
    File yamlFile = writeResult.yamlFile();
    String content = FileUtils.readFileToString(yamlFile, Charset.defaultCharset());

    // Verify the YAML content contains all expected fields
    assertThat(content).contains(OzoneConsts.OM_SLD_VERSION);
    assertThat(content).contains(OzoneConsts.OM_SLD_CHECKSUM);
    assertThat(content).contains(OzoneConsts.OM_SLD_IS_SST_FILTERED);
    assertThat(content).contains(OzoneConsts.OM_SLD_LAST_DEFRAG_TIME);
    assertThat(content).contains(OzoneConsts.OM_SLD_NEEDS_DEFRAG);
    assertThat(content).contains(OzoneConsts.OM_SLD_VERSION_SST_FILE_INFO);
    assertThat(content).contains(OzoneConsts.OM_SLD_SNAP_ID);
    assertThat(content).contains(OzoneConsts.OM_SLD_PREV_SNAP_ID);
    assertThat(content).contains(OzoneConsts.OM_SLD_TXN_INFO);
  }

  @Test
  public void testLoadYamlWithoutLastDefragTimeDefaultsTo0() throws IOException {
    UUID snapshotId = UUID.randomUUID();
    YamlWriteResult writeResult = writeToYaml(snapshotId, "snapshot5", null);
    File yamlFile = writeResult.yamlFile();
    String content = FileUtils.readFileToString(yamlFile, Charset.defaultCharset());
    String legacyContent = content.replace("lastDefragTime: " + LAST_DEFRAG_TIME + "\n", "");
    FileUtils.writeStringToFile(yamlFile, legacyContent, Charset.defaultCharset());

    OmSnapshotLocalData snapshotData = omSnapshotLocalDataSerializer.load(yamlFile);

    assertEquals(44, snapshotData.getVersion());
    assertEquals(0L, snapshotData.getLastDefragTime());
    assertTrue(snapshotData.getNeedsDefrag());
    assertTrue(snapshotData.getSstFiltered());
    assertEquals(3, snapshotData.getVersionSstFileInfos().size());
  }

  @Test
  public void testLoadYamlWithEmptyLastDefragTimeDefaultsTo0() throws IOException {
    // Parser compatibility for older/edited YAML: removing this field or
    // leaving it empty must not make deserialization fail.
    UUID snapshotId = UUID.randomUUID();
    YamlWriteResult writeResult = writeToYaml(snapshotId, "snapshot6", null);
    File yamlFile = writeResult.yamlFile();
    String content = FileUtils.readFileToString(yamlFile, Charset.defaultCharset());
    String legacyContent = content.replace("lastDefragTime: " + LAST_DEFRAG_TIME,
        "lastDefragTime:");
    FileUtils.writeStringToFile(yamlFile, legacyContent, Charset.defaultCharset());

    OmSnapshotLocalData snapshotData = omSnapshotLocalDataSerializer.load(yamlFile);

    assertEquals(44, snapshotData.getVersion());
    assertEquals(0L, snapshotData.getLastDefragTime());
    assertTrue(snapshotData.getNeedsDefrag());
    assertTrue(snapshotData.getSstFiltered());
    assertEquals(3, snapshotData.getVersionSstFileInfos().size());
  }

  /**
   * A written snapshot local data YAML file paired with its previous snapshot id,
   * used as the result of {@link #writeToYaml}.
   */
  private record YamlWriteResult(File yamlFile, UUID previousSnapshotId) {
  }
}
