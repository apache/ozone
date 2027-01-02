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

package org.apache.hadoop.hdds.utils.db;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.db.managed.ManagedColumnFamilyOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedCompactRangeOptions;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.rocksdb.TableProperties;

/**
 * Tests RDBStore creation.
 */
public class TestDBStoreBuilder {

  @BeforeEach
  public void setUp(@TempDir Path tempDir) throws Exception {
    System.setProperty(DBConfigFromFile.CONFIG_DIR, tempDir.toString());
  }

  @Test
  public void builderWithoutAnyParams() {
    OzoneConfiguration conf = new OzoneConfiguration();
    assertThrows(IOException.class,
        () -> DBStoreBuilder.newBuilder(conf).build());
  }

  @Test
  public void builderWithOneParamV1() {
    OzoneConfiguration conf = new OzoneConfiguration();
    assertThrows(IOException.class,
        () -> DBStoreBuilder.newBuilder(conf).setName("Test.db").build());
  }

  @Test
  public void builderWithOneParamV2(@TempDir Path tempDir) {
    OzoneConfiguration conf = new OzoneConfiguration();
    assertThrows(IOException.class,
        () -> DBStoreBuilder.newBuilder(conf).setPath(tempDir).build());
  }

  @Test
  public void builderWithOpenClose(@TempDir Path tempDir) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    DBStore dbStore = DBStoreBuilder.newBuilder(conf)
        .setName("Test.db")
        .setPath(tempDir)
        .build();
    // Nothing to do just open and Close.
    dbStore.close();
  }

  @ParameterizedTest
  @EnumSource(value = DBProfile.class, names = {"SSD", "DISK"})
  public void testCompactionOnDeletion(DBProfile profile, @TempDir Path tempDir) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setDouble("hadoop.hdds.db.rocksdb.compaction.deletion.ratio", 0.5);
    conf.setEnum(HddsConfigKeys.HDDS_DB_PROFILE, profile);
    try (RDBStore store = DBStoreBuilder.newBuilder(conf).setName("deletions.db")
        .setPath(tempDir).addTable("test").build()) {
      Table<byte[], byte[]> table = store.getTable("test");
      writeThenDelete(store, table);
      store.flushDB();
      GenericTestUtils.waitFor(() -> {
        try {
          return numDeletions(store) == 0;
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      }, 100, 10000);
      int count = 0;
      try (Table.KeyValueIterator<byte[], byte[]> iterator = table.iterator()) {
        while (iterator.hasNext()) {
          Table.KeyValue<byte[], byte[]> entry = iterator.next();
          assertArrayEquals(StringCodec.get().toPersistedFormat(String.format("%04d", 750 + count)), entry.getKey());
          assertArrayEquals(new byte[100], entry.getValue());
          count++;
        }
      }
      assertEquals(250, count);
    }
  }

  @ParameterizedTest
  @ValueSource(doubles = {0, 1})
  public void testCompactionNotTriggered(double ratio, @TempDir Path tempDir) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    if (ratio != 0) {
      conf.setDouble("hadoop.hdds.db.rocksdb.compaction.deletion.ratio", ratio);
    }
    try (RDBStore store = DBStoreBuilder.newBuilder(conf).setName("deletions.db")
        .setPath(tempDir).addTable("test").setProfile(DBProfile.DISK).build()) {
      Table<byte[], byte[]> table = store.getTable("test");
      writeThenDelete(store, table);
      // Keep the second SST's deletion ratio below 1.
      table.put(StringCodec.get().toPersistedFormat("new-key"), new byte[100]);
      store.flushDB();
      assertThrows(TimeoutException.class, () -> GenericTestUtils.waitFor(() -> {
        try {
          return numDeletions(store) < 750;
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      }, 100, 2000));
    }
  }

  @ParameterizedTest
  @ValueSource(doubles = {-0.1, 1.1, Double.NaN, Double.POSITIVE_INFINITY})
  public void testInvalidDeletionRatio(double ratio, @TempDir Path tempDir) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setDouble("hadoop.hdds.db.rocksdb.compaction.deletion.ratio", ratio);
    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
        () -> DBStoreBuilder.newBuilder(conf).setName("deletions.db").setPath(tempDir).build());
    assertThat(exception).hasMessageContaining("hadoop.hdds.db.rocksdb.compaction.deletion.ratio");
  }

  @ParameterizedTest
  @CsvSource({
      "'', '', Snappy, Snappy",
      "NONE, '', NoCompression, NoCompression",
      "SNAPPY, LZ4, Snappy, LZ4",
      "LZ4, ZSTD:3, LZ4, ZSTD",
      "ZSTD:1, NONE, ZSTD, NoCompression"})
  public void testCompression(String compression, String bottommost, String expected, String expectedBottommost,
      @TempDir Path tempDir) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    if (!compression.isEmpty()) {
      conf.set("hadoop.hdds.db.rocksdb.compression", compression);
      conf.set("hadoop.hdds.db.rocksdb.bottommost.compression", bottommost);
    }
    try (RDBStore store = DBStoreBuilder.newBuilder(conf).setName("compression.db")
        .setPath(tempDir).addTable("test").addTable("ingested").build()) {
      Table<byte[], byte[]> table = store.getTable("test");
      byte[] key = StringCodec.get().toPersistedFormat("key");
      table.put(key, new byte[1000]);
      store.flushDB();
      assertThat(compressionNames(store, "test")).containsExactly(expected);
      try (ManagedCompactRangeOptions options = new ManagedCompactRangeOptions()) {
        options.setBottommostLevelCompaction(ManagedCompactRangeOptions.BottommostLevelCompaction.kForce);
        store.compactTable("test", options);
      }
      assertThat(compressionNames(store, "test")).containsExactly(expectedBottommost);

      File exported = tempDir.resolve("exported.sst").toFile();
      table.dumpToFileWithPrefix(exported, null);
      store.getTable("ingested").loadFromFile(exported);
      assertThat(compressionNames(store, "ingested")).containsExactly(expectedBottommost);
      assertArrayEquals(new byte[1000], store.getTable("ingested").get(key));
    }
  }

  @Test
  public void testCompressionLevel(@TempDir Path tempDir) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("hadoop.hdds.db.rocksdb.compression", "ZSTD:1");
    conf.set("hadoop.hdds.db.rocksdb.bottommost.compression", "ZSTD:19");
    try (RDBStore store = DBStoreBuilder.newBuilder(conf).setName("compression.db")
        .setPath(tempDir).addTable("test").build()) {
      File[] files = store.getDbLocation().listFiles((dir, name) -> name.startsWith("OPTIONS-"));
      assertThat(files).isNotEmpty();
      assertThat(files[0]).content()
          .containsPattern("\\n  compression_opts=\\{[^}]*\\blevel=1;")
          .containsPattern("\\n  bottommost_compression_opts=\\{[^}]*\\blevel=19;")
          .containsPattern("\\n  bottommost_compression_opts=\\{[^}]*\\benabled=true;");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "GZIP", "snappy", "LZ4:3", "ZSTD:", "ZSTD:0", "ZSTD:23"})
  public void testInvalidCompression(String compression, @TempDir Path tempDir) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("hadoop.hdds.db.rocksdb.compression", compression);
    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
        () -> DBStoreBuilder.newBuilder(conf).setName("compression.db").setPath(tempDir).build());
    assertThat(exception).hasMessageContaining("hadoop.hdds.db.rocksdb.compression")
        .hasMessageContaining("'" + compression + "'");
  }

  private static List<String> compressionNames(RDBStore store, String table) throws Exception {
    return store.getDb().getManagedRocksDb().get()
        .getPropertiesOfAllTables(store.getDb().getColumnFamily(table).getHandle()).values().stream()
        .map(TableProperties::getCompressionName).collect(Collectors.toList());
  }

  private static void writeThenDelete(RDBStore store, Table<byte[], byte[]> table) throws Exception {
    for (int i = 0; i < 1000; i++) {
      table.put(StringCodec.get().toPersistedFormat(String.format("%04d", i)), new byte[100]);
    }
    store.flushDB();
    for (int i = 0; i < 750; i++) {
      table.delete(StringCodec.get().toPersistedFormat(String.format("%04d", i)));
    }
  }

  private static long numDeletions(RDBStore store) throws Exception {
    return store.getDb().getManagedRocksDb().get()
        .getPropertiesOfAllTables(store.getDb().getColumnFamily("test").getHandle()).values().stream()
        .mapToLong(TableProperties::getNumDeletions).sum();
  }

  @Test
  public void builderWithDoubleTableName(@TempDir Path tempDir)
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    // Registering a new table with the same name should replace the previous
    // one.
    DBStore dbStore = DBStoreBuilder.newBuilder(conf)
        .setName("Test.db")
        .setPath(tempDir)
        .addTable("FIRST")
        .addTable("FIRST", new ManagedColumnFamilyOptions())
        .build();
    // Building should succeed without error.

    final Table<byte[], byte[]> firstTable = dbStore.getTable("FIRST");
    byte[] key = RandomStringUtils.secure().next(9).getBytes(StandardCharsets.UTF_8);
    byte[] value = RandomStringUtils.secure().next(9).getBytes(StandardCharsets.UTF_8);
    firstTable.put(key, value);
    byte[] temp = firstTable.get(key);
    assertArrayEquals(value, temp);

    dbStore.close();
  }

  @Test
  public void builderWithDataWrites(@TempDir Path tempDir) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    try (DBStore dbStore = DBStoreBuilder.newBuilder(conf)
        .setName("Test.db")
        .setPath(tempDir)
        .addTable("First")
        .addTable("Second")
        .build()) {
      final Table<byte[], byte[]> firstTable = dbStore.getTable("First");
      byte[] key = RandomStringUtils.secure().next(9).getBytes(StandardCharsets.UTF_8);
      byte[] value = RandomStringUtils.secure().next(9).getBytes(StandardCharsets.UTF_8);
      firstTable.put(key, value);
      byte[] temp = firstTable.get(key);
      assertArrayEquals(value, temp);


      final Table<byte[], byte[]> secondTable = dbStore.getTable("Second");
      assertTrue(secondTable.isEmpty());
    }
  }

  @Test
  public void builderWithDiskProfileWrites(@TempDir Path tempDir)
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    try (DBStore dbStore = DBStoreBuilder.newBuilder(conf)
        .setName("Test.db")
        .setPath(tempDir)
        .addTable("First")
        .addTable("Second")
        .setProfile(DBProfile.DISK)
        .build()) {
      Table<byte[], byte[]> firstTable = dbStore.getTable("First");
      byte[] key = RandomStringUtils.secure().next(9).getBytes(StandardCharsets.UTF_8);
      byte[] value = RandomStringUtils.secure().next(9).getBytes(StandardCharsets.UTF_8);
      firstTable.put(key, value);
      byte[] temp = firstTable.get(key);
      assertArrayEquals(value, temp);

      Table<byte[], byte[]> secondTable = dbStore.getTable("Second");
      assertTrue(secondTable.isEmpty());
    }
  }

  @Test
  public void builderWithColumnFamilyOptions(@TempDir Path tempDir)
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(HddsConfigKeys.OZONE_METADATA_DIRS, tempDir.toString());
    File newFolder = new File(tempDir.toString() + "/newFolder");

    if (!newFolder.exists()) {
      assertTrue(newFolder.mkdirs());
    }

    String sampleTableName = "sampleTable";
    final DBColumnFamilyDefinition<String, Long> sampleTable =
        new DBColumnFamilyDefinition<>(sampleTableName,
            StringCodec.get(), LongCodec.get());
    final DBDefinition sampleDB = new DBDefinition.WithMap(
        DBColumnFamilyDefinition.newUnmodifiableMap(sampleTable)) {
      {
        ManagedColumnFamilyOptions cfOptions = new ManagedColumnFamilyOptions();
        // reverse the default option for check
        cfOptions.setForceConsistencyChecks(
            !cfOptions.forceConsistencyChecks());
        sampleTable.setCfOptions(cfOptions);
      }

      @Override
      public String getName() {
        return "sampleDB";
      }

      @Override
      public String getLocationConfigKey() {
        return null;
      }

      @Override
      public File getDBLocation(ConfigurationSource conf) {
        return null;
      }
    };

    try (RDBStore rdbStore = DBStoreBuilder.newBuilder(conf, sampleDB, "SampleStore", newFolder.toPath()).build()) {
      Collection<RocksDatabase.ColumnFamily> cfFamilies =
          rdbStore.getColumnFamilies();

      // we also have the default column family, so there are 2
      assertEquals(2, cfFamilies.size());

      boolean checked = false;
      for (RocksDatabase.ColumnFamily cfFamily : cfFamilies) {
        if (Arrays.equals(cfFamily.getHandle().getName(),
            sampleTableName.getBytes(StandardCharsets.UTF_8))) {
          // get the default value
          boolean defaultValue = new ManagedColumnFamilyOptions()
              .forceConsistencyChecks();

          // the value should be different from the default value
          assertNotEquals(cfFamily.getHandle().getDescriptor()
              .getOptions().forceConsistencyChecks(), defaultValue);
          checked = true;
        }
      }
      assertTrue(checked);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testIfAutoCompactionDisabled(boolean disableAutoCompaction,
          @TempDir Path tempDir)
          throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(HddsConfigKeys.OZONE_METADATA_DIRS, tempDir.toString());
    File newFolder = new File(tempDir.toString(), "newFolder");

    if (!newFolder.exists()) {
      assertTrue(newFolder.mkdirs());
    }

    String sampleTableName = "sampleTable";
    final DBColumnFamilyDefinition<String, Long> sampleTable =
        new DBColumnFamilyDefinition<>(sampleTableName,
            StringCodec.get(), LongCodec.get());
    final DBDefinition sampleDB = new DBDefinition.WithMap(
        DBColumnFamilyDefinition.newUnmodifiableMap(sampleTable)) {
      @Override
      public String getName() {
        return "sampleDB";
      }

      @Override
      public String getLocationConfigKey() {
        return null;
      }

      @Override
      public File getDBLocation(ConfigurationSource conf) {
        return null;
      }
    };

    try (RDBStore rdbStore = DBStoreBuilder.newBuilder(conf, sampleDB, "SampleStore", newFolder.toPath())
        .disableDefaultCFAutoCompaction(disableAutoCompaction)
        .build()) {
      Collection<RocksDatabase.ColumnFamily> cfFamilies =
              rdbStore.getColumnFamilies();

      // we also have the default column family, so there are 2
      assertEquals(2, cfFamilies.size());

      for (RocksDatabase.ColumnFamily cfFamily : cfFamilies) {
        // the value should be different from the default value
        assertEquals(cfFamily.getHandle().getDescriptor()
                .getOptions().disableAutoCompactions(),
                disableAutoCompaction);
      }
    }
  }
}
