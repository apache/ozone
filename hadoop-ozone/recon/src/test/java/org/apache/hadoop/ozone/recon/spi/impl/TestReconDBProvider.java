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

package org.apache.hadoop.ozone.recon.spi.impl;

import static org.apache.hadoop.ozone.recon.ReconServerConfigKeys.OZONE_RECON_DB_DIR;
import static org.apache.hadoop.ozone.recon.spi.impl.ReconDBDefinition.CONTAINER_KEY_COUNT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Singleton;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests the class that provides the instance of the DB Store used by Recon to
 * store its container - key data.
 */
public class TestReconDBProvider {

  @TempDir
  private Path temporaryFolder;

  private Injector injector;
  private ReconDBProvider reconDBProvider;

  @BeforeEach
  public void setUp() throws IOException {
    injector = Guice.createInjector(new AbstractModule() {
      @Override
      protected void configure() {
        File dbDir = temporaryFolder.toFile();
        OzoneConfiguration configuration = new OzoneConfiguration();
        configuration.set(OZONE_RECON_DB_DIR, dbDir.getAbsolutePath());
        bind(OzoneConfiguration.class).toInstance(configuration);
        bind(ReconDBProvider.class).in(Singleton.class);
      }
    });
  }

  @AfterEach
  public void tearDown() throws Exception {
    if (reconDBProvider != null) {
      reconDBProvider.close();
    }
  }

  @Test
  public void testGet() throws Exception {
    reconDBProvider = injector.getInstance(ReconDBProvider.class);
    assertNotNull(reconDBProvider.getDbStore());
  }

  @Test
  public void testFailedSwapKeepsCurrentDb() throws Exception {
    reconDBProvider = injector.getInstance(ReconDBProvider.class);
    CONTAINER_KEY_COUNT.getTable(reconDBProvider.getDbStore()).put(1L, 10L);
    ReconDBProvider stagedProvider = reconDBProvider.getStagedReconDBProvider();
    // Fail the swap after the current DB has been moved aside: the staged DB is gone.
    FileUtils.deleteDirectory(stagedProvider.getDbStore().getDbLocation());

    assertThatThrownBy(() -> reconDBProvider.replaceStagedDb(stagedProvider)).isInstanceOf(NoSuchFileException.class);

    assertThat(reconDBProvider.getDbStore()).isNotNull();
    assertThat(CONTAINER_KEY_COUNT.getTable(reconDBProvider.getDbStore()).get(1L)).isEqualTo(10L);
  }

  @Test
  public void testFailedBackupRenameKeepsCurrentDb() throws Exception {
    reconDBProvider = injector.getInstance(ReconDBProvider.class);
    CONTAINER_KEY_COUNT.getTable(reconDBProvider.getDbStore()).put(1L, 10L);
    ReconDBProvider stagedProvider = reconDBProvider.getStagedReconDBProvider();
    // Fail the swap before the current DB has been moved aside as the Recon DB directory is read-only.
    File reconDbDir = temporaryFolder.toFile();
    assumeThat(reconDbDir.setWritable(false)).isTrue();
    assumeThat(Files.isWritable(temporaryFolder)).isFalse();
    try {
      assertThatThrownBy(() -> reconDBProvider.replaceStagedDb(stagedProvider))
          .isInstanceOf(AccessDeniedException.class);
    } finally {
      assertThat(reconDbDir.setWritable(true)).isTrue();
    }

    assertThat(reconDBProvider.getDbStore()).isNotNull();
    assertThat(CONTAINER_KEY_COUNT.getTable(reconDBProvider.getDbStore()).get(1L)).isEqualTo(10L);
  }

  @Test
  public void testUnopenableSwappedDbKeepsCurrentDb() throws Exception {
    reconDBProvider = injector.getInstance(ReconDBProvider.class);
    CONTAINER_KEY_COUNT.getTable(reconDBProvider.getDbStore()).put(1L, 10L);
    File dbPath = reconDBProvider.getDbStore().getDbLocation();
    ReconDBProvider stagedProvider = reconDBProvider.getStagedReconDBProvider();
    File stagedCurrent = new File(stagedProvider.getDbStore().getDbLocation(), "CURRENT");
    FileUtils.writeStringToFile(stagedCurrent, "garbage\n", StandardCharsets.UTF_8);

    assertThatThrownBy(() -> reconDBProvider.replaceStagedDb(stagedProvider))
        .hasMessageStartingWith("Unable to open Recon DB");

    assertThat(reconDBProvider.getDbStore()).isNotNull();
    assertThat(CONTAINER_KEY_COUNT.getTable(reconDBProvider.getDbStore()).get(1L)).isEqualTo(10L);
    assertThat(new File(dbPath.getAbsolutePath() + ".backup")).doesNotExist();

    reconDBProvider.replaceStagedDb(reconDBProvider.getStagedReconDBProvider());
    assertThat(CONTAINER_KEY_COUNT.getTable(reconDBProvider.getDbStore()).get(1L)).isNull();
  }

}
