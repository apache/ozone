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

package org.apache.hadoop.ozone.om.service;

import static org.apache.hadoop.ozone.om.service.CompactionServiceConfig.Keys.BOTTOMMOST_LEVEL_COMPACTION;
import static org.apache.hadoop.ozone.om.service.CompactionServiceConfig.Keys.COLUMN_FAMILIES;
import static org.apache.hadoop.ozone.om.service.CompactionServiceConfig.Keys.ENABLED;
import static org.apache.hadoop.ozone.om.service.CompactionServiceConfig.Keys.MIN_TOMBSTONE_COUNT;
import static org.apache.hadoop.ozone.om.service.CompactionServiceConfig.Keys.RUN_INTERVAL;
import static org.apache.hadoop.ozone.om.service.CompactionServiceConfig.Keys.TIMEOUT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.hdds.utils.db.DBConfigFromFile;
import org.apache.hadoop.hdds.utils.db.TypedTable;
import org.apache.hadoop.hdds.utils.db.managed.ManagedCompactRangeOptions;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.util.ExitUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestCompactionService {
  private static final Logger LOG = LoggerFactory.getLogger(TestCompactionService.class);

  private static final int SERVICE_INTERVAL = 1;
  private static final int WAIT_TIME = (int) Duration.ofSeconds(10).toMillis();
  private OzoneManager ozoneManager;

  @BeforeAll
  void setup(@TempDir Path tempDir) {
    ExitUtils.disableSystemExit();

    OzoneConfiguration conf = new OzoneConfiguration();
    System.setProperty(DBConfigFromFile.CONFIG_DIR, "/");
    ServerUtils.setOzoneMetaDirPath(conf, tempDir.toString());
    conf.setBoolean(ENABLED, true);
    conf.setTimeDuration(RUN_INTERVAL,
        SERVICE_INTERVAL, TimeUnit.MILLISECONDS);
    conf.setQuietMode(false);

    ozoneManager = mock(OzoneManager.class);
    OMMetadataManager metadataManager = mock(OMMetadataManager.class);
    when(ozoneManager.getMetadataManager()).thenReturn(metadataManager);
    when(ozoneManager.getConfiguration()).thenReturn(conf);
    TypedTable table = mock(TypedTable.class);

    Set<String> tables = new HashSet<>();
    tables.add("keyTable");
    tables.add("fileTable");
    tables.add("directoryTable");
    tables.add("deletedTable");
    tables.add("deletedDirectoryTable");
    tables.add("multipartInfoTable");
    when(metadataManager.getTable(anyString())).thenReturn(table);
    when(metadataManager.listTableNames()).thenReturn(tables);
  }

  /**
   * Add a compaction request and verify that it is processed.
   *
   * @throws IOException - on Failure.
   */
  @Test
  public void testCompactSuccessfully() throws Exception {

    CompactionService compactionService = getCompactionService(Arrays.asList(
        ozoneManager.getConfiguration().getObject(CompactionServiceConfig.class).getColumnFamilies().split(",")));
    compactionService.start();

    compactionService.suspend();
    // wait for submitted tasks to complete
    Thread.sleep(SERVICE_INTERVAL);
    final long oldkeyCount = compactionService.getNumCompactions();
    LOG.info("oldkeyCount={}", oldkeyCount);

    final int compactionTriggered = 1;

    compactionService.resume();

    GenericTestUtils.waitFor(
        () -> compactionService.getNumCompactions() >= oldkeyCount + compactionTriggered,
        SERVICE_INTERVAL, WAIT_TIME);
  }

  @Test
  public void testCompactSkipInvalidTable() throws Exception {

    List<String> compactTables = new ArrayList<>();
    compactTables.add("fileTable");
    compactTables.add("keyTable");
    compactTables.add("invalidTable");


    CompactionService compactionService = getCompactionService(compactTables);

    // compaction should start, but with only the valid tables
    compactionService.start();
    compactionService.suspend();
    // wait for submitted tasks to complete
    Thread.sleep(SERVICE_INTERVAL);

    assertTrue(compactionService.getCompactableTables().contains("fileTable"));
    assertTrue(compactionService.getCompactableTables().contains("keyTable"));
    assertFalse(compactionService.getCompactableTables().contains("invalidTable"));

    final long oldkeyCount = compactionService.getNumCompactions();
    LOG.info("oldkeyCount={}", oldkeyCount);

    final int compactionTriggered = 1;

    compactionService.resume();

    GenericTestUtils.waitFor(
        () -> compactionService.getNumCompactions() >= oldkeyCount + compactionTriggered,
        SERVICE_INTERVAL, WAIT_TIME);
  }

  @Test
  public void testCompactFailure() {

    List<String> compactTables = new ArrayList<>();
    compactTables.add("invalidTable2");
    compactTables.add("invalidTable1");

    // initialization should fail if all tables are invalid
    assertThrows(IllegalArgumentException.class,
        () -> getCompactionService(compactTables));
  }

  @Test
  public void testDefaultCompactionLevelIsKSkip() {
    CompactionService compactionService = getCompactionService(Arrays.asList("keyTable", "fileTable"));
    assertEquals(ManagedCompactRangeOptions.BottommostLevelCompaction.kSkip,
        compactionService.getBottommostLevelCompaction());
  }

  @Test
  public void testConfiguredCompactionLevelKForce() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(BOTTOMMOST_LEVEL_COMPACTION, "kForce");
    when(ozoneManager.getConfiguration()).thenReturn(conf);

    CompactionService compactionService = getCompactionService(Arrays.asList("keyTable", "fileTable"));
    assertEquals(ManagedCompactRangeOptions.BottommostLevelCompaction.kForce,
        compactionService.getBottommostLevelCompaction());
  }

  @Test
  public void testInvalidCompactionLevelFallsBackToDefault() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(BOTTOMMOST_LEVEL_COMPACTION, "kForceeeee");
    when(ozoneManager.getConfiguration()).thenReturn(conf);

    CompactionService compactionService = getCompactionService(Arrays.asList("keyTable", "fileTable"));
    assertEquals(ManagedCompactRangeOptions.BottommostLevelCompaction.kSkip,
        compactionService.getBottommostLevelCompaction());
  }

  @Test
  public void testCompactSkippedWhenTombstoneCountBelowThreshold() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration(ozoneManager.getConfiguration());
    conf.setLong(MIN_TOMBSTONE_COUNT, 1000);
    when(ozoneManager.getConfiguration()).thenReturn(conf);

    // Report a tombstone count below the configured threshold so compaction is gated off.
    CompactionService compactionService = getCompactionService(Arrays.asList("keyTable", "fileTable"), 999);
    compactionService.start();

    compactionService.suspend();
    Thread.sleep(SERVICE_INTERVAL);
    final long oldCount = compactionService.getNumCompactions();

    compactionService.resume();
    // Give the scheduled tasks time to run and confirm none triggered a compaction.
    Thread.sleep(WAIT_TIME / 2);
    assertEquals(oldCount, compactionService.getNumCompactions());
  }

  private CompactionService getCompactionService(List<String> compactTables) {
    return getCompactionService(compactTables, Long.MAX_VALUE);
  }

  private CompactionService getCompactionService(List<String> compactTables, long tombstoneCount) {
    OzoneConfiguration conf = new OzoneConfiguration(ozoneManager.getConfiguration());
    conf.set(COLUMN_FAMILIES, String.join(",", compactTables));
    conf.setTimeDuration(RUN_INTERVAL, SERVICE_INTERVAL, TimeUnit.SECONDS);
    conf.setTimeDuration(TIMEOUT, 60, TimeUnit.SECONDS);
    CompactionService compactionService = new CompactionService(ozoneManager,
        conf.getObject(CompactionServiceConfig.class)) {

      @Override
      public void compactFully(String tableName) throws IOException {
        LOG.info("Compacting column family: {}", tableName);
      }

      @Override
      protected long getTombstoneCount(String tableName) {
        return tombstoneCount;
      }
    };
    return compactionService;
  }
}
