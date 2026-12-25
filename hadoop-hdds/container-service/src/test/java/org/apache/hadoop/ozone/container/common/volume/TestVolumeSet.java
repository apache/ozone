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

package org.apache.hadoop.ozone.container.common.volume;

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_DATANODE_DIR_KEY;
import static org.apache.hadoop.ozone.container.common.volume.HddsVolume.HDDS_VOLUME_DIR;
import static org.apache.ozone.test.MetricsAsserts.assertGauge;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.container.common.utils.HddsVolumeUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests {@link MutableVolumeSet} operations.
 */
public class TestVolumeSet {

  private OzoneConfiguration conf;
  private MutableVolumeSet volumeSet;

  @TempDir
  private Path baseDir;

  private String volume1;
  private String volume2;
  private final List<String> volumes = new ArrayList<>();

  private void initializeVolumeSet() throws Exception {
    volumeSet = new MutableVolumeSet(UUID.randomUUID().toString(), conf,
        null, StorageVolume.VolumeType.DATA_VOLUME, null);
  }

  @BeforeEach
  public void setup() throws Exception {
    conf = new OzoneConfiguration();
    volume1 = baseDir.resolve("disk1").toString();
    volume2 = baseDir.resolve("disk2").toString();

    String dataDirValue = volume1 + "," + volume2;
    volumes.add(volume1);
    volumes.add(volume2);
    conf.set(HDDS_DATANODE_DIR_KEY, dataDirValue);
    conf.set(OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATANODE_STORAGE_DIR,
        dataDirValue);
    initializeVolumeSet();
  }

  @AfterEach
  public void shutdown() throws IOException {
    List<StorageVolume> vols = new ArrayList<>();
    vols.addAll(volumeSet.getVolumesList());
    vols.addAll(volumeSet.getFailedVolumesList());

    for (StorageVolume volume : vols) {
      FileUtils.deleteDirectory(volume.getStorageDir());
    }
    volumeSet.shutdown();
  }

  private boolean checkVolumeExistsInVolumeSet(String volumeRoot) {
    for (StorageVolume volume : volumeSet.getVolumesList()) {
      if (volume.getStorageDir().getPath().equals(volumeRoot)
          || volume.getStorageDir().getParent().equals(volumeRoot)) {
        return true;
      }
    }
    return false;
  }

  static void assertNumVolumes(MutableVolumeSet volumeSet, int expectedHealthyVolumes, int expectedFailedVolumes) {
    MetricsRecordBuilder metricsRecords = getMetrics(volumeSet.getVolumeHealthMetrics());
    assertGauge("TotalVolumes", expectedHealthyVolumes + expectedFailedVolumes, metricsRecords);
    assertGauge("NumHealthyVolumes", expectedHealthyVolumes, metricsRecords);
    assertGauge("NumFailedVolumes", expectedFailedVolumes, metricsRecords);
  }

  @Test
  public void testVolumeSetInitialization() throws Exception {

    List<StorageVolume> volumesList = volumeSet.getVolumesList();

    // VolumeSet initialization should load volume1 and volume2.
    assertEquals(volumesList.size(), volumes.size());
    assertTrue(checkVolumeExistsInVolumeSet(volume1));
    assertTrue(checkVolumeExistsInVolumeSet(volume2));

    assertNumVolumes(volumeSet, 2, 0);
  }

  @Test
  public void testFailVolume() throws Exception {
    assertNumVolumes(volumeSet, 2, 0);

    String volumeRoot = HddsVolumeUtil.getHddsRoot(volume1);
    Map<String, StorageVolume> volumeMap = new HashMap<>(volumeSet.getVolumeMap());
    StorageVolume failedVolume = spy(volumeMap.get(volumeRoot));
    volumeMap.put(volumeRoot, failedVolume);
    volumeSet.setVolumeMapForTesting(volumeMap);
    volumeSet.failVolume(HddsVolumeUtil.getHddsRoot(volume1));

    assertEquals(1, volumeSet.getVolumesList().size());

    assertEquals(1, volumeSet.getFailedVolumesList().size());
    assertEquals(HddsVolumeUtil.getHddsRoot(volume1),
        volumeSet.getFailedVolumesList().get(0).getStorageDir().getPath());

    assertThat(volumeSet.getVolumeMap()).doesNotContainKey(volume1);

    assertNumVolumes(volumeSet, 1, 1);

    MetricsSystem ms = DefaultMetricsSystem.instance();
    String sourceName = VolumeInfoMetrics.class.getSimpleName() + "-" + volume1;
    assertNotNull(ms.getSource(sourceName));
    volumeSet.shutdown();
    verify(failedVolume, never()).shutdown();
    assertNull(ms.getSource(sourceName));
  }

  @Test
  public void testVolumeInInconsistentState() throws Exception {
    assertNumVolumes(volumeSet, 2, 0);
    assertEquals(2, volumeSet.getVolumesList().size());

    String volume3 = baseDir.resolve("disk3").toString();

    File newVolume = new File(volume3, HDDS_VOLUME_DIR);
    assertTrue(newVolume.mkdirs());
    File dataDir = new File(newVolume, "chunks");
    assertTrue(dataDir.mkdirs());

    // Root dir is non-empty but version file is missing, so the volume should not be loaded.
    conf.set(ScmConfigKeys.HDDS_DATANODE_DIR_KEY, conf.get(ScmConfigKeys.HDDS_DATANODE_DIR_KEY) + "," + volume3);
    volumeSet.shutdown();
    initializeVolumeSet();

    assertEquals(2, volumeSet.getVolumesList().size());
    assertFalse(checkVolumeExistsInVolumeSet(volume3));

    assertNumVolumes(volumeSet, 2, 1);
    FileUtils.deleteDirectory(new File(volume3));
  }

  @Test
  public void testShutdown() throws Exception {
    assertNumVolumes(volumeSet, 2, 0);
    List<StorageVolume> volumesList = volumeSet.getVolumesList();

    volumeSet.shutdown();

    for (StorageVolume volume : volumesList) {
      assertThat(volume.getVolumeUsage()).isNotNull();
      volume.getCurrentUsage();
    }
  }

  @Test
  void testFailVolumes(@TempDir File readOnlyVolumePath, @TempDir File volumePath) throws Exception {
    assumeThat(readOnlyVolumePath.setReadOnly()).isTrue();
    OzoneConfiguration ozoneConfig = new OzoneConfiguration();
    ozoneConfig.set(HDDS_DATANODE_DIR_KEY, readOnlyVolumePath.getAbsolutePath()
        + "," + volumePath.getAbsolutePath());
    ozoneConfig.set(HddsConfigKeys.OZONE_METADATA_DIRS,
        volumePath.getAbsolutePath());
    MutableVolumeSet volSet = new MutableVolumeSet(UUID.randomUUID().toString(), ozoneConfig,
        null, StorageVolume.VolumeType.DATA_VOLUME, null);
    assertEquals(1, volSet.getFailedVolumesList().size());
    assertEquals(readOnlyVolumePath, volSet.getFailedVolumesList().get(0)
        .getStorageDir());
    assertNumVolumes(volSet, 1, 1);

    // The failed volume's VolumeInfoMetrics is registered on creation
    // (HDDS-7086) and must be unregistered when the volume set shuts down.
    MetricsSystem ms = DefaultMetricsSystem.instance();
    String failedVolumeMetrics = VolumeInfoMetrics.class.getSimpleName()
        + "-" + readOnlyVolumePath.getAbsolutePath();
    assertNotNull(ms.getSource(failedVolumeMetrics));

    volSet.shutdown();
    assertNull(ms.getSource(failedVolumeMetrics));
  }

  @Test
  void testFailMetadataVolume(@TempDir File tempDir) throws Exception {
    File badVolumePath = new File(tempDir, "bad");
    assertTrue(badVolumePath.createNewFile());
    File volumePath = new File(tempDir, "good");
    OzoneConfiguration ozoneConfig = new OzoneConfiguration();
    ozoneConfig.set(OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATANODE_STORAGE_DIR,
        badVolumePath.getAbsolutePath() + "," + volumePath.getAbsolutePath());
    MutableVolumeSet volSet = new MutableVolumeSet(UUID.randomUUID().toString(), ozoneConfig,
        null, StorageVolume.VolumeType.META_VOLUME, null);
    assertEquals(1, volSet.getVolumesList().size());
    assertEquals(1, volSet.getFailedVolumesList().size());
    assertTrue(volSet.getFailedVolumesList().get(0).isFailed());
    volSet.shutdown();
  }

  @Test
  public void testStorageReportSnapshotDoesNotBlockOnWriteLock() throws Exception {
    // Regression test: DatanodeStorageMetrics.getMetrics() samples the volume
    // set while the DefaultMetricsSystem monitor is held. It must not block on
    // the volume-set lock, otherwise it deadlocks with a volume-failure handler
    // that holds the write lock while unregistering volume metrics.
    volumeSet.writeLock();
    try {
      CompletableFuture<Integer> snapshot = CompletableFuture.supplyAsync(
          () -> volumeSet.getStorageReportSnapshot().length);
      // The snapshot must return without waiting for the write lock.
      assertEquals(2, snapshot.get(10, TimeUnit.SECONDS));

      // Sanity check that the lock is genuinely held: the locking variant does
      // block behind the write lock (it must time out here).
      CompletableFuture<Integer> locked = CompletableFuture.supplyAsync(
          () -> volumeSet.getStorageReport().length);
      assertThrows(TimeoutException.class, () -> locked.get(2, TimeUnit.SECONDS));
    } finally {
      volumeSet.writeUnlock();
    }
  }

  @Test
  public void testInterrupt() throws Exception {
    Method method = this.volumeSet.getClass()
        .getDeclaredMethod("checkAllVolumes");
    method.setAccessible(true);
    String exceptionMessage = "";

    try {
      Thread.currentThread().interrupt();
      method.invoke(this.volumeSet);
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedException("Interruption Occur");
      }
    } catch (InterruptedException interruptedException) {
      exceptionMessage = "InterruptedException Occur.";
    }

    assertEquals(
        "InterruptedException Occur.",
        exceptionMessage);
  }

}
