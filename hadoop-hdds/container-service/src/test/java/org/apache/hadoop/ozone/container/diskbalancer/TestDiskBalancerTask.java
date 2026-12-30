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

package org.apache.hadoop.ozone.container.diskbalancer;

import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result.CLOSED_CONTAINER_IO;
import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result.CONTAINER_INTERNAL_ERROR;
import static org.apache.hadoop.ozone.container.checksum.ContainerMerkleTreeTestUtils.buildTestTree;
import static org.apache.hadoop.ozone.container.common.ContainerTestUtils.createDbInstancesForTestIfNeeded;
import static org.apache.hadoop.ozone.container.diskbalancer.DiskBalancerService.DISK_BALANCER_DIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.fs.MockSpaceUsageCheckFactory;
import org.apache.hadoop.hdds.fs.SpaceUsageCheckFactory;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerDataProto.State;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.utils.BackgroundTaskQueue;
import org.apache.hadoop.hdds.utils.BackgroundTaskResult;
import org.apache.hadoop.hdds.utils.FaultInjector;
import org.apache.hadoop.ozone.container.ContainerTestHelper;
import org.apache.hadoop.ozone.container.checksum.ContainerChecksumTreeManager;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.helpers.ContainerMetrics;
import org.apache.hadoop.ozone.container.common.helpers.ContainerUtils;
import org.apache.hadoop.ozone.container.common.impl.ContainerData;
import org.apache.hadoop.ozone.container.common.impl.ContainerDataYaml;
import org.apache.hadoop.ozone.container.common.impl.ContainerImplTestUtils;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.common.impl.ContainerSet;
import org.apache.hadoop.ozone.container.common.impl.HddsDispatcher;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.interfaces.ContainerDispatcher;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.common.interfaces.Handler;
import org.apache.hadoop.ozone.container.common.interfaces.VolumeChoosingPolicy;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.volume.HddsVolume;
import org.apache.hadoop.ozone.container.common.volume.MutableVolumeSet;
import org.apache.hadoop.ozone.container.common.volume.StorageVolume;
import org.apache.hadoop.ozone.container.common.volume.VolumeSet;
import org.apache.hadoop.ozone.container.keyvalue.ContainerTestVersionInfo;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueHandler;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.apache.hadoop.ozone.container.keyvalue.helpers.KeyValueContainerLocationUtil;
import org.apache.hadoop.ozone.container.keyvalue.helpers.KeyValueContainerUtil;
import org.apache.hadoop.ozone.container.metadata.ContainerCreateInfo;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerReader;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ozone.test.MockClock;
import org.assertj.core.api.Fail;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * Tests the container move logic within DiskBalancerTask.
 */
@Timeout(60)
public class TestDiskBalancerTask {
  @TempDir
  private Path tmpDir;

  private File testRoot;
  private final String scmId = UUID.randomUUID().toString();
  private final String datanodeUuid = UUID.randomUUID().toString();
  private final OzoneConfiguration conf = new OzoneConfiguration();

  private OzoneContainer ozoneContainer;
  private ContainerSet containerSet;
  private HddsDispatcher dispatcher;
  private MutableVolumeSet volumeSet;
  private HddsVolume sourceVolume;
  private HddsVolume destVolume;
  private DiskBalancerServiceTestImpl diskBalancerService;
  private MockClock clock;

  private static final long CONTAINER_ID = 1L;
  private static final long CONTAINER_SIZE = 1024L * 1024L; // 1 MB

  private final TestFaultInjector kvFaultInjector = new TestFaultInjector();

  /**
   * A FaultInjector that can be configured to throw an exception on a
   * specific invocation number. This allows tests to target failure points
   * that occur after initial checks.
   */
  private static class TestFaultInjector extends FaultInjector {
    private Throwable exception;
    private int throwOnInvocation = -1; // -1 means never throw
    private int invocationCount = 0;
    private CountDownLatch ready;
    private CountDownLatch wait;

    TestFaultInjector() {
      init();
    }

    @Override
    public void init() {
      this.ready = new CountDownLatch(1);
      this.wait = new CountDownLatch(1);
    }

    @Override
    public void pause() throws IOException {
      ready.countDown();
      try {
        wait.await();
      } catch (InterruptedException e) {
        throw new IOException(e);
      }
    }

    @Override
    public void resume() throws IOException {
      // Make sure injector pauses before resuming.
      try {
        ready.await();
      } catch (InterruptedException e) {
        e.printStackTrace();
        Assertions.assertTrue(Fail.fail("resume interrupted"));
      }
      wait.countDown();
    }

    /**
     * Sets an exception to be thrown on a specific invocation.
     * @param e The exception to throw.
     * @param onInvocation The invocation number to throw on (e.g., 1 for the
     * first call, 2 for the second, etc.).
     */
    public void setException(Throwable e, int onInvocation) {
      this.exception = e;
      this.throwOnInvocation = onInvocation;
      this.invocationCount = 0; // Reset count for each new test setup
    }

    @Override
    public void setException(Throwable e) {
      // Default to throwing on the first invocation if no number is specified.
      setException(e, 1);
    }

    @Override
    public Throwable getException() {
      invocationCount++;
      if (exception != null && invocationCount == throwOnInvocation) {
        return exception;
      }
      return null;
    }

    @Override
    public void reset() {
      this.exception = null;
      this.throwOnInvocation = -1;
      this.invocationCount = 0;
    }
  }

  @BeforeEach
  public void setup() throws Exception {
    testRoot = tmpDir.toFile();
    conf.set(HddsConfigKeys.OZONE_METADATA_DIRS, testRoot.getAbsolutePath());

    // Setup with 2 volumes
    conf.set(ScmConfigKeys.HDDS_DATANODE_DIR_KEY,
        testRoot.getAbsolutePath() + "/vol1," + testRoot.getAbsolutePath()
            + "/vol2");
    conf.setClass(SpaceUsageCheckFactory.Conf.configKeyForClassName(),
        MockSpaceUsageCheckFactory.HalfTera.class,
        SpaceUsageCheckFactory.class);
    volumeSet = new MutableVolumeSet(datanodeUuid, scmId, conf, null,
        StorageVolume.VolumeType.DATA_VOLUME, null);
    createDbInstancesForTestIfNeeded(volumeSet, scmId, scmId, conf);

    List<StorageVolume> volumes = volumeSet.getVolumesList();
    sourceVolume = (HddsVolume) volumes.get(0);
    destVolume = (HddsVolume) volumes.get(1);

    // reset volume's usedBytes
    sourceVolume.incrementUsedSpace(0 - sourceVolume.getCurrentUsage().getUsedSpace());
    destVolume.incrementUsedSpace(0 - destVolume.getCurrentUsage().getUsedSpace());
    sourceVolume.incrementUsedSpace(sourceVolume.getCurrentUsage().getCapacity() / 2);

    containerSet = ContainerImplTestUtils.newContainerSet(1000);
    ContainerMetrics containerMetrics = ContainerMetrics.create(conf);
    KeyValueHandler keyValueHandler = new KeyValueHandler(conf, datanodeUuid,
        containerSet, volumeSet, containerMetrics, c -> {
    }, new ContainerChecksumTreeManager(conf));
    keyValueHandler.setClusterID(scmId);

    Map<ContainerProtos.ContainerType, Handler> handlers = new HashMap<>();
    handlers.put(ContainerProtos.ContainerType.KeyValueContainer, keyValueHandler);
    dispatcher = new HddsDispatcher(conf, containerSet, volumeSet, handlers, mock(StateContext.class),
        containerMetrics, null);
    ContainerController controller = new ContainerController(containerSet, handlers);
    ozoneContainer = mock(OzoneContainer.class);
    when(ozoneContainer.getContainerSet()).thenReturn(containerSet);
    when(ozoneContainer.getVolumeSet()).thenReturn(volumeSet);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(ozoneContainer.getDispatcher())
        .thenReturn(mock(ContainerDispatcher.class));

    DiskBalancerConfiguration diskBalancerConfiguration = conf.getObject(DiskBalancerConfiguration.class);
    diskBalancerConfiguration.setDiskBalancerShouldRun(true);
    conf.setFromObject(diskBalancerConfiguration);
    clock = MockClock.newInstance();
    diskBalancerService = new DiskBalancerServiceTestImpl(ozoneContainer,
        100, conf, 1, clock);
    diskBalancerService.setReplicaDeletionDelay(0);
    KeyValueContainer.setInjector(kvFaultInjector);
  }

  @AfterEach
  public void cleanup() throws IOException {
    if (diskBalancerService != null) {
      diskBalancerService.shutdown();
    }

    BlockUtils.shutdownCache(conf);
    if (volumeSet != null) {
      volumeSet.shutdown();
    }
    if (testRoot.exists()) {
      FileUtils.deleteDirectory(testRoot);
    }

    kvFaultInjector.reset();
    KeyValueContainer.setInjector(null);
    DiskBalancerService.setInjector(null);
  }

  @ParameterizedTest
  @EnumSource(names = {"CLOSED", "QUASI_CLOSED"})
  public void moveSuccess(State containerState) throws IOException {
    long initialSourceUsed = sourceVolume.getCurrentUsage().getUsedSpace();
    long initialDestUsed = destVolume.getCurrentUsage().getUsedSpace();
    long initialDestCommitted = destVolume.getCommittedBytes();
    long initialSourceDelta = diskBalancerService.getDeltaSizes().get(sourceVolume) == null ?
        0L : diskBalancerService.getDeltaSizes().get(sourceVolume);

    Container container = createContainer(CONTAINER_ID, sourceVolume, containerState);
    State originalState = container.getContainerState();
    assertEquals(initialSourceUsed + CONTAINER_SIZE, sourceVolume.getCurrentUsage().getUsedSpace());
    assertEquals(initialDestUsed, destVolume.getCurrentUsage().getUsedSpace());
    Iterator<Long> containerIterator = sourceVolume.getContainerIterator();
    assertTrue(containerIterator.hasNext());
    assertEquals(CONTAINER_ID, containerIterator.next());
    containerIterator = destVolume.getContainerIterator();
    assertFalse(containerIterator.hasNext());

    String oldContainerPath = container.getContainerData().getContainerPath();
    DiskBalancerService.DiskBalancerTask task = getTask();
    task.call();
    assertEquals(State.DELETED, container.getContainerState());

    // Asserts
    Container newContainer = containerSet.getContainer(CONTAINER_ID);
    assertNotNull(newContainer);
    assertNotEquals(container, newContainer);
    assertEquals(originalState, newContainer.getContainerState());
    assertEquals(destVolume, newContainer.getContainerData().getVolume());
    assertEquals(initialSourceUsed, sourceVolume.getCurrentUsage().getUsedSpace());
    assertEquals(initialDestUsed + CONTAINER_SIZE, destVolume.getCurrentUsage().getUsedSpace());
    assertFalse(new File(oldContainerPath).exists());
    assertTrue(new File(newContainer.getContainerData().getContainerPath()).exists());
    assertEquals(1, diskBalancerService.getMetrics().getSuccessCount());
    assertEquals(CONTAINER_SIZE, diskBalancerService.getMetrics().getSuccessBytes());
    assertEquals(initialDestCommitted, destVolume.getCommittedBytes());
    assertEquals(initialSourceDelta, diskBalancerService.getDeltaSizes().get(sourceVolume));

    containerIterator = sourceVolume.getContainerIterator();
    assertFalse(containerIterator.hasNext());
    containerIterator = destVolume.getContainerIterator();
    assertTrue(containerIterator.hasNext());
    assertEquals(CONTAINER_ID, containerIterator.next());
  }

  @ContainerTestVersionInfo.ContainerTest
  public void moveKeepsContainerReport(ContainerTestVersionInfo versionInfo) throws IOException {
    setLayoutAndSchemaForTest(versionInfo);
    KeyValueContainer container = createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    KeyValueContainerData data = container.getContainerData();
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      db.getStore().getBlockDataTable().put(data.getBlockKey(1L), new BlockData(new BlockID(CONTAINER_ID, 1L)));
      db.getStore().getMetadataTable().put(data.getBlockCountKey(), 1L);
      db.getStore().getMetadataTable().put(data.getBytesUsedKey(), CONTAINER_SIZE);
    }
    ozoneContainer.getController().updateContainerChecksum(CONTAINER_ID, buildTestTree(conf));
    // Load the in-memory container data from disk, as a datanode start does.
    KeyValueContainerUtil.parseKVContainerData(data, conf);
    ContainerReplicaProto reportBeforeMove = container.getContainerReport();
    assertThat(reportBeforeMove.getDataChecksum()).isNotZero();

    getTask().call();

    Container<?> newContainer = containerSet.getContainer(CONTAINER_ID);
    assertThat(newContainer).isNotSameAs(container);
    assertThat(newContainer.getContainerData().getVolume()).isEqualTo(destVolume);
    // The container has seen no I/O, so the next container report must be the same as before.
    assertThat(newContainer.getContainerReport()).isEqualTo(reportBeforeMove);
    assertThat(ContainerDataYaml.readContainerFile(newContainer.getContainerFile()).getState()).isEqualTo(State.CLOSED);
  }

  @ContainerTestVersionInfo.ContainerTest
  public void moveOfContainerWithoutDataChecksum(ContainerTestVersionInfo versionInfo) throws IOException {
    setLayoutAndSchemaForTest(versionInfo);
    createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);

    getTask().call();

    Container<?> newContainer = containerSet.getContainer(CONTAINER_ID);
    assertThat(newContainer.getContainerData().getVolume()).isEqualTo(destVolume);
    // No merkle tree was written yet, so the checksum stays unset for the scanner to fill in.
    assertThat(newContainer.getContainerData().needsDataChecksum()).isTrue();
    assertThat(newContainer.getContainerReport().getDataChecksum()).isZero();
    // The container has no blocks, which the import detects as a datanode start does.
    assertThat(newContainer.getContainerData().isEmpty()).isTrue();
  }

  @ContainerTestVersionInfo.ContainerTest
  public void moveFailsAfterCopy(ContainerTestVersionInfo versionInfo)
      throws IOException, InterruptedException, TimeoutException, ExecutionException {
    setLayoutAndSchemaForTest(versionInfo);

    Container container = createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    long initialSourceUsed = sourceVolume.getCurrentUsage().getUsedSpace();
    long initialDestUsed = destVolume.getCurrentUsage().getUsedSpace();
    long initialDestCommitted = destVolume.getCommittedBytes();
    long initialSourceDelta = diskBalancerService.getDeltaSizes().get(sourceVolume) == null ?
        0L : diskBalancerService.getDeltaSizes().get(sourceVolume);
    String oldContainerPath = container.getContainerData().getContainerPath();

    // verify temp container directory doesn't exist before task execution
    Path tempContainerDir = destVolume.getTmpDir().toPath()
        .resolve(DISK_BALANCER_DIR).resolve(String.valueOf(CONTAINER_ID));
    File dir = new File(String.valueOf(tempContainerDir));
    assertFalse(dir.exists(), "Temp container directory should not exist before task starts");

    kvFaultInjector.setException(new IOException("Fault injection: copy failed"), 1);
    final TestFaultInjector serviceFaultInjector = new TestFaultInjector();
    DiskBalancerService.setInjector(serviceFaultInjector);
    DiskBalancerService.DiskBalancerTask task = getTask();
    CompletableFuture completableFuture = CompletableFuture.runAsync(() -> task.call());
    GenericTestUtils.waitFor(() -> {
      try {
        return Files.exists(tempContainerDir) && !FileUtils.isEmptyDirectory(tempContainerDir.toFile());
      } catch (IOException e) {
        fail("Failed to check temp container directory existence", e);
      }
      return false;
    }, 100, 30000);
    assertTrue(diskBalancerService.getInProgressContainers().contains(ContainerID.valueOf(CONTAINER_ID)));

    serviceFaultInjector.resume();
    // wait for task to be completed
    completableFuture.get();
    Container originalContainer = containerSet.getContainer(CONTAINER_ID);
    assertNotNull(originalContainer);
    assertEquals(container, originalContainer);
    assertEquals(sourceVolume,
        originalContainer.getContainerData().getVolume());
    assertEquals(initialSourceUsed, sourceVolume.getCurrentUsage().getUsedSpace());
    assertEquals(initialDestUsed, destVolume.getCurrentUsage().getUsedSpace());
    assertTrue(new File(oldContainerPath).exists());
    assertFalse(Files.exists(tempContainerDir), "Temp container directory should be cleaned up");
    assertEquals(1, diskBalancerService.getMetrics().getFailureCount());
    assertEquals(initialDestCommitted, destVolume.getCommittedBytes());
    assertFalse(diskBalancerService.getInProgressContainers().contains(ContainerID.valueOf(CONTAINER_ID)));
    assertEquals(initialSourceDelta, diskBalancerService.getDeltaSizes().get(sourceVolume));
  }

  @ContainerTestVersionInfo.ContainerTest
  public void moveFailsOnAtomicMove(ContainerTestVersionInfo versionInfo)
      throws IOException, InterruptedException, TimeoutException, ExecutionException {
    setLayoutAndSchemaForTest(versionInfo);

    Container container = createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    long initialSourceUsed = sourceVolume.getCurrentUsage().getUsedSpace();
    long initialDestUsed = destVolume.getCurrentUsage().getUsedSpace();
    long initialDestCommitted = destVolume.getCommittedBytes();
    long initialSourceDelta = diskBalancerService.getDeltaSizes().get(sourceVolume) == null ?
        0L : diskBalancerService.getDeltaSizes().get(sourceVolume);
    String oldContainerPath = container.getContainerData().getContainerPath();
    Path tempDir = destVolume.getTmpDir().toPath()
        .resolve(DISK_BALANCER_DIR)
        .resolve(String.valueOf(CONTAINER_ID));
    assertFalse(Files.exists(tempDir), "Temp container directory should not exist");
    Path destDirPath = Paths.get(
        KeyValueContainerLocationUtil.getBaseContainerLocation(
            destVolume.getHddsRootDir().toString(), scmId,
            container.getContainerData().getContainerID()));
    assertFalse(Files.exists(destDirPath), "Dest container directory should not exist");

    // create dest container directory
    assertTrue(destDirPath.toFile().mkdirs());
    // create one file in the dest container directory
    Path testfile = destDirPath.resolve("testfile");
    assertTrue(testfile.toFile().createNewFile());

    GenericTestUtils.LogCapturer serviceLog = GenericTestUtils.LogCapturer.captureLogs(DiskBalancerService.class);
    final TestFaultInjector serviceFaultInjector = new TestFaultInjector();
    DiskBalancerService.setInjector(serviceFaultInjector);
    DiskBalancerService.DiskBalancerTask task = getTask();
    CompletableFuture completableFuture = CompletableFuture.runAsync(() -> task.call());
    // wait for temp container directory to be created
    GenericTestUtils.waitFor(() -> {
      try {
        return Files.exists(tempDir) && !FileUtils.isEmptyDirectory(tempDir.toFile());
      } catch (IOException e) {
        fail("Failed to check temp container directory existence", e);
      }
      return false;
    }, 100, 30000);
    assertTrue(diskBalancerService.getInProgressContainers().contains(ContainerID.valueOf(CONTAINER_ID)));
    serviceFaultInjector.resume();
    completableFuture.get();

    String expectedString = "Container Directory " + destDirPath + " already exists and are not empty";
    assertTrue(serviceLog.getOutput().contains(expectedString));
    Container originalContainer = containerSet.getContainer(CONTAINER_ID);
    assertNotNull(originalContainer);
    assertEquals(container, originalContainer);
    assertEquals(sourceVolume, originalContainer.getContainerData().getVolume());
    assertEquals(initialSourceUsed, sourceVolume.getCurrentUsage().getUsedSpace());
    assertEquals(initialDestUsed, destVolume.getCurrentUsage().getUsedSpace());
    assertTrue(new File(oldContainerPath).exists());
    assertFalse(Files.exists(tempDir), "Temp copy should be cleaned up");
    assertTrue(Files.exists(destDirPath), "Dest container directory should not be cleaned up");
    assertTrue(testfile.toFile().exists(), "testfile should not be cleaned up");
    assertEquals(1, diskBalancerService.getMetrics().getFailureCount());
    assertEquals(initialDestCommitted, destVolume.getCommittedBytes());
    assertFalse(diskBalancerService.getInProgressContainers().contains(ContainerID.valueOf(CONTAINER_ID)));
    assertEquals(initialSourceDelta, diskBalancerService.getDeltaSizes().get(sourceVolume));
  }

  @ContainerTestVersionInfo.ContainerTest
  public void moveFailsDuringInMemoryUpdate(ContainerTestVersionInfo versionInfo)
      throws IOException, InterruptedException, TimeoutException, ExecutionException {
    setLayoutAndSchemaForTest(versionInfo);

    Container container = createContainer(CONTAINER_ID, sourceVolume, State.QUASI_CLOSED);
    long initialSourceUsed = sourceVolume.getCurrentUsage().getUsedSpace();
    long initialDestUsed = destVolume.getCurrentUsage().getUsedSpace();
    long initialDestCommitted = destVolume.getCommittedBytes();
    long initialSourceDelta = diskBalancerService.getDeltaSizes().get(sourceVolume) == null ?
        0L : diskBalancerService.getDeltaSizes().get(sourceVolume);
    String oldContainerPath = container.getContainerData().getContainerPath();
    Path destDirPath = Paths.get(
        KeyValueContainerLocationUtil.getBaseContainerLocation(
            destVolume.getHddsRootDir().toString(), scmId,
            container.getContainerData().getContainerID()));
    assertFalse(Files.exists(destDirPath),
        "Destination container should not exist before task execution");

    ContainerSet spyContainerSet = spy(containerSet);
    doThrow(new StorageContainerException("Mockito spy: updateContainer failed",
        CONTAINER_INTERNAL_ERROR))
        .when(spyContainerSet).updateContainer(any(Container.class));
    when(ozoneContainer.getContainerSet()).thenReturn(spyContainerSet);

    DiskBalancerService.DiskBalancerTask task = getTask();
    CompletableFuture completableFuture = CompletableFuture.runAsync(() -> task.call());

    final TestFaultInjector serviceFaultInjector = new TestFaultInjector();
    DiskBalancerService.setInjector(serviceFaultInjector);
    GenericTestUtils.waitFor(() -> {
      try {
        return Files.exists(destDirPath) && !FileUtils.isEmptyDirectory(destDirPath.toFile());
      } catch (IOException e) {
        fail("Failed to check dest container directory existence", e);
      }
      return false;
    }, 100, 30000);
    assertTrue(diskBalancerService.getInProgressContainers().contains(ContainerID.valueOf(CONTAINER_ID)));
    serviceFaultInjector.resume();
    // wait for task to be completed
    completableFuture.get();

    // Asserts for rollback
    // The move succeeded on disk but should be reverted by the catch block
    Container originalContainer = containerSet.getContainer(CONTAINER_ID);
    assertNotNull(originalContainer);
    assertEquals(container, originalContainer);
    assertEquals(sourceVolume, originalContainer.getContainerData().getVolume());
    assertEquals(initialSourceUsed, sourceVolume.getCurrentUsage().getUsedSpace());
    assertEquals(initialDestUsed, destVolume.getCurrentUsage().getUsedSpace());
    assertTrue(new File(oldContainerPath).exists());
    assertFalse(FileUtils.isEmptyDirectory(new File(oldContainerPath)));
    assertEquals(State.QUASI_CLOSED, originalContainer.getContainerState(),
        "Container state should remain QUASI_CLOSED after rollback");

    // Verify the partially moved container at destination is cleaned up
    assertFalse(Files.exists(destDirPath),
        "Moved container at destination should be cleaned up on failure");
    assertEquals(1, diskBalancerService.getMetrics().getFailureCount());
    assertEquals(initialDestCommitted, destVolume.getCommittedBytes());
    assertFalse(diskBalancerService.getInProgressContainers().contains(ContainerID.valueOf(CONTAINER_ID)));
    assertEquals(initialSourceDelta, diskBalancerService.getDeltaSizes().get(sourceVolume));
  }

  /**
   * When markContainerForDelete fails after import and ContainerSet update,
   * the move is still reported as success, the destination replica is active, the source
   * replica is queued for lazy deletion, and cleanup removes it after the delay.
   */
  @ContainerTestVersionInfo.ContainerTest
  public void moveSucceedsWhenMarkContainerForDeleteFails(
      ContainerTestVersionInfo versionInfo)
      throws IOException, InterruptedException, TimeoutException {
    setLayoutAndSchemaForTest(versionInfo);
    long delay = 2_000L;
    diskBalancerService.setReplicaDeletionDelay(delay);

    KeyValueContainer container = createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    File oldContainerDir = new File(container.getContainerData().getContainerPath());
    Path destDirPath = Paths.get(
        KeyValueContainerLocationUtil.getBaseContainerLocation(
            destVolume.getHddsRootDir().toString(), scmId, CONTAINER_ID));
    assertThat(destDirPath.toFile())
        .as("Destination container should not exist before task execution")
        .doesNotExist();

    KeyValueContainer spyContainer = spy(container);
    containerSet.removeContainer(CONTAINER_ID);
    containerSet.addContainer(spyContainer);
    doThrow(new RuntimeException("simulated markContainerForDelete failure"))
        .when(spyContainer).markContainerForDelete();

    LogCapturer serviceLog = GenericTestUtils.LogCapturer.captureLogs(DiskBalancerService.class);
    DiskBalancerService.DiskBalancerTask task = getTask();
    task.call();

    assertThat(serviceLog.getOutput())
        .contains("Failed to mark the old container " + CONTAINER_ID + " for delete");
    assertThat(serviceLog.getOutput())
        .as("move should not roll back when markContainerForDelete fails")
        .doesNotContain("Rolling back move");

    assertEquals(1, diskBalancerService.getMetrics().getSuccessCount());
    assertEquals(0, diskBalancerService.getMetrics().getFailureCount());
    assertEquals(CONTAINER_SIZE, diskBalancerService.getMetrics().getSuccessBytes());

    Container activeReplica = containerSet.getContainer(CONTAINER_ID);
    assertThat(activeReplica).isNotSameAs(spyContainer);
    assertEquals(destVolume, activeReplica.getContainerData().getVolume());
    assertThat(new File(activeReplica.getContainerData().getContainerPath())).exists();
    assertThat(oldContainerDir)
        .as("Source replica should remain on disk until lazy deletion runs")
        .exists();
    assertEquals(1, diskBalancerService.getPendingDeletionQueueSize(),
        "Source replica should be queued for lazy deletion after mark failure");

    clock.fastForward(delay);
    diskBalancerService.cleanupPendingDeletionContainers();

    assertThat(oldContainerDir)
        .as("Source replica should be removed after lazy deletion delay")
        .doesNotExist();
    assertEquals(0, diskBalancerService.getPendingDeletionQueueSize());
  }

  /**
   * When lazy deletion fails, the pending queue entry is dropped and
   * the source replica is not retried for deletion.
   */
  @ContainerTestVersionInfo.ContainerTest
  public void lazyDeletionFailureDoesNotRetry(
      ContainerTestVersionInfo versionInfo) throws Exception {
    setLayoutAndSchemaForTest(versionInfo);
    long delay = 2_000L;
    diskBalancerService.setReplicaDeletionDelay(delay);

    Container container = createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    File oldContainerDir = new File(container.getContainerData().getContainerPath());

    DiskBalancerService.DiskBalancerTask task = getTask();
    task.call();

    assertEquals(1, diskBalancerService.getMetrics().getSuccessCount());
    assertEquals(1, diskBalancerService.getPendingDeletionQueueSize());
    assertThat(oldContainerDir).exists();

    clock.fastForward(delay);

    LogCapturer serviceLog = GenericTestUtils.LogCapturer.captureLogs(DiskBalancerService.class);
    try (MockedStatic<KeyValueContainerUtil> mockedUtil =
             mockStatic(KeyValueContainerUtil.class, Mockito.CALLS_REAL_METHODS)) {
      mockedUtil.when(() -> KeyValueContainerUtil.removeContainer(
              any(KeyValueContainerData.class), any(OzoneConfiguration.class)))
          .thenThrow(new IOException("simulated lazy deletion failure"));

      diskBalancerService.cleanupPendingDeletionContainers();

      assertThat(oldContainerDir)
          .as("Source replica should remain when lazy deletion fails")
          .exists();
      assertEquals(0, diskBalancerService.getPendingDeletionQueueSize(),
          "Failed deletion should be removed from the pending queue");
      assertThat(serviceLog.getOutput())
          .contains("Failed to delete old container " + CONTAINER_ID);
      assertThat(serviceLog.getOutput()).contains("background scanners");
    }

    diskBalancerService.cleanupPendingDeletionContainers();
    assertThat(oldContainerDir)
        .as("Source replica should not be retried after lazy deletion failure")
        .exists();
  }

  @ContainerTestVersionInfo.ContainerTest
  public void moveFailsDuringOldContainerRemove(ContainerTestVersionInfo versionInfo) throws IOException {
    setLayoutAndSchemaForTest(versionInfo);

    Container container = createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    long initialSourceUsed = sourceVolume.getCurrentUsage().getUsedSpace();
    long initialDestUsed = destVolume.getCurrentUsage().getUsedSpace();
    long initialDestCommitted = destVolume.getCommittedBytes();
    long initialSourceDelta = diskBalancerService.getDeltaSizes().get(sourceVolume) == null ?
        0L : diskBalancerService.getDeltaSizes().get(sourceVolume);

    // Use a static mock for the KeyValueContainer utility class
    try (MockedStatic<KeyValueContainerUtil> mockedUtil =
             mockStatic(KeyValueContainerUtil.class, Mockito.CALLS_REAL_METHODS)) {
      // Stub the static method to throw an exception
      mockedUtil.when(() -> KeyValueContainerUtil.removeContainer(
              any(KeyValueContainerData.class), any(OzoneConfiguration.class)))
          .thenThrow(new IOException("Mockito: old container delete() failed"));

      DiskBalancerService.DiskBalancerTask task = getTask();
      task.call();

      // Assertions for successful move despite old container cleanup failure
      assertEquals(1, diskBalancerService.getMetrics().getSuccessCount());
      assertEquals(0, diskBalancerService.getMetrics().getFailureCount());
      assertEquals(CONTAINER_SIZE, diskBalancerService.getMetrics().getSuccessBytes());

      // Verify new container is active on the destination volume
      Container newContainer = containerSet.getContainer(CONTAINER_ID);
      assertNotNull(newContainer);
      assertNotEquals(container, newContainer);
      assertEquals(destVolume, newContainer.getContainerData().getVolume());
      assertTrue(new File(newContainer.getContainerData().getContainerPath()).exists());

      // Verify old container still exists
      assertTrue(new File(container.getContainerData().getContainerPath()).exists());
      assertFalse(FileUtils.isEmptyDirectory(new File(container.getContainerData().getContainerPath())));
      assertEquals(State.DELETED, container.getContainerState());

      // Verify volume usage is updated correctly
      assertEquals(initialSourceUsed,
          sourceVolume.getCurrentUsage().getUsedSpace());
      assertEquals(initialDestUsed + CONTAINER_SIZE,
          destVolume.getCurrentUsage().getUsedSpace());
      assertEquals(initialDestCommitted, destVolume.getCommittedBytes());
      assertFalse(diskBalancerService.getInProgressContainers().contains(ContainerID.valueOf(CONTAINER_ID)));
      assertEquals(initialSourceDelta, diskBalancerService.getDeltaSizes().get(sourceVolume));
    }
  }

  @ContainerTestVersionInfo.ContainerTest
  public void testDestVolumeCommittedSpaceReleased(ContainerTestVersionInfo versionInfo) throws IOException {
    setLayoutAndSchemaForTest(versionInfo);

    createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    long initialSourceUsed = sourceVolume.getCurrentUsage().getUsedSpace();
    long initialDestUsed = destVolume.getCurrentUsage().getUsedSpace();
    long initialDestCommitted = destVolume.getCommittedBytes();
    long initialSourceDelta = diskBalancerService.getDeltaSizes().get(sourceVolume) == null ?
        0L : diskBalancerService.getDeltaSizes().get(sourceVolume);

    GenericTestUtils.LogCapturer serviceLog = GenericTestUtils.LogCapturer.captureLogs(DiskBalancerService.class);
    DiskBalancerService.DiskBalancerTask task = getTask();
    // verify committed space is reserved for destination volume (uses actual container size)
    assertEquals(CONTAINER_SIZE, destVolume.getCommittedBytes() - initialDestCommitted);

    // delete the container from containerSet to simulate a failure
    containerSet.removeContainer(CONTAINER_ID);

    task.call();
    String expectedString = "Container " + CONTAINER_ID + " doesn't exist in ContainerSet";
    assertTrue(serviceLog.getOutput().contains(expectedString));
    Container originalContainer = containerSet.getContainer(CONTAINER_ID);
    assertNull(originalContainer);
    assertEquals(initialSourceUsed, sourceVolume.getCurrentUsage().getUsedSpace());
    assertEquals(initialDestUsed, destVolume.getCurrentUsage().getUsedSpace());
    assertEquals(0, destVolume.getCommittedBytes() - initialDestCommitted);
    assertEquals(1, diskBalancerService.getMetrics().getFailureCount());
    assertEquals(initialDestCommitted, destVolume.getCommittedBytes());
    assertFalse(diskBalancerService.getInProgressContainers().contains(ContainerID.valueOf(CONTAINER_ID)));
    assertEquals(initialSourceDelta, diskBalancerService.getDeltaSizes().get(sourceVolume));
  }

  @ContainerTestVersionInfo.ContainerTest
  public void testOldReplicaDelayedDeletion(ContainerTestVersionInfo versionInfo)
      throws IOException, InterruptedException, TimeoutException {
    setLayoutAndSchemaForTest(versionInfo);
    long delay = 2000L; // 2 second delay
    diskBalancerService.setReplicaDeletionDelay(delay);

    Container container = createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    KeyValueContainerData keyValueContainerData = (KeyValueContainerData) container.getContainerData();
    File oldContainerDir = new File(keyValueContainerData.getContainerPath());
    assertTrue(oldContainerDir.exists());

    DiskBalancerService.DiskBalancerTask task = getTask();
    task.call();
    assertEquals(State.DELETED, container.getContainerState());
    // Verify that the old container is not deleted immediately
    assertTrue(oldContainerDir.exists());

    // create another container to trigger the deletion of old replicas
    createContainer(CONTAINER_ID + 1, sourceVolume, State.CLOSED);
    task = getTask();
    // Advance the injected clock until the delayed deletion is eligible.
    clock.fastForward(delay);
    task.call();
    // Verify that the old container is deleted
    assertFalse(oldContainerDir.exists());
  }

  /**
   * A write for a container that DiskBalancer moved, after the old replica is deleted, is refused by the closed replica
   * on the destination volume. No replica is created on the source volume, the block is still served, the witnessed
   * container entry is kept, and after a restart only the moved replica loads.
   */
  @ContainerTestVersionInfo.ContainerTest
  public void testLateWriteAfterMoveAndOldReplicaDeletion(ContainerTestVersionInfo versionInfo) throws Exception {
    setLayoutAndSchemaForTest(versionInfo);
    long delay = 2000L;
    diskBalancerService.setReplicaDeletionDelay(delay);
    KeyValueContainer container = createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    KeyValueContainerData data = container.getContainerData();
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      db.getStore().getBlockDataTable().put(data.getBlockKey(1L), new BlockData(new BlockID(CONTAINER_ID, 1L)));
      db.getStore().getMetadataTable().put(data.getBlockCountKey(), 1L);
    }
    assertNotNull(getWitnessedEntry());
    assertTrue(containerDir(sourceVolume).exists());

    getTask().call();
    assertTrue(containerDir(sourceVolume).exists());
    clock.fastForward(delay);
    diskBalancerService.cleanupPendingDeletionContainers();
    assertFalse(containerDir(sourceVolume).exists());
    Container<?> movedContainer = containerSet.getContainer(CONTAINER_ID);
    assertEquals(destVolume, movedContainer.getContainerData().getVolume());
    assertTrue(containerDir(destVolume).exists());

    // A late write is refused by the closed replica on the destination volume.
    ContainerProtos.ContainerCommandRequestProto writeChunk = ContainerTestHelper.getWriteChunkRequest(
        MockPipeline.createPipeline(1), new BlockID(CONTAINER_ID, 2L), 100);
    assertEquals(CLOSED_CONTAINER_IO, dispatcher.dispatch(writeChunk, null).getResult());
    assertSame(movedContainer, containerSet.getContainer(CONTAINER_ID));
    assertEquals(1, containerSet.containerCount());
    assertFalse(containerDir(sourceVolume).exists());
    assertTrue(containerDir(destVolume).exists());
    assertEquals(ContainerProtos.Result.SUCCESS, dispatcher.dispatch(getBlockRequest(1L), null).getResult());
    ContainerCreateInfo entry = getWitnessedEntry();
    assertNotNull(entry);
    assertNotEquals(State.DELETED, entry.getState());

    // After a restart that reads both volumes, only the moved replica loads.
    ContainerSet restartedContainerSet =
        ContainerImplTestUtils.newContainerSet(1000, containerSet.getContainerMetadataStore());
    new ContainerReader(volumeSet, sourceVolume, restartedContainerSet, conf, true).run();
    new ContainerReader(volumeSet, destVolume, restartedContainerSet, conf, true).run();
    assertEquals(1, restartedContainerSet.containerCount());
    Container<?> reloadedContainer = restartedContainerSet.getContainer(CONTAINER_ID);
    assertEquals(destVolume, reloadedContainer.getContainerData().getVolume());
    assertEquals(State.CLOSED, reloadedContainer.getContainerState());
    assertNotNull(getWitnessedEntry());
  }

  /**
   * A move that stops after the copy reached its final directory leaves a RECOVERING copy on the destination volume.
   * The next start must handle that copy in its own directory, in either volume order: the source replica stays
   * CLOSED on disk, a Ratis copy is removed and an EC copy is marked UNHEALTHY.
   */
  @ParameterizedTest
  @CsvSource({"RATIS, true", "RATIS, false", "EC, true", "EC, false"})
  public void testRestartAfterStoppedMoveKeepsSourceReplica(ReplicationType replicationType, boolean sourceReadFirst)
      throws Exception {
    createContainer(CONTAINER_ID, sourceVolume, State.CLOSED, replicationType);
    // A failed import leaves the same files as a datanode stop between the directory move and the import.
    ContainerController controller = spy(ozoneContainer.getController());
    doThrow(new IOException("import failed")).when(controller).importContainer(any(ContainerData.class));
    when(ozoneContainer.getController()).thenReturn(controller);

    getTask().call();
    assertEquals(1, diskBalancerService.getMetrics().getFailureCount());
    File copyDir = containerDir(destVolume);
    ContainerData copy = ContainerDataYaml.readContainerFile(ContainerUtils.getContainerFile(copyDir));
    assertEquals(State.RECOVERING, copy.getState());
    assertEquals(KeyValueContainerLocationUtil.getContainerMetaDataPath(copyDir.getPath()).getPath(),
        copy.getMetadataPath());
    assertEquals(KeyValueContainerLocationUtil.getChunksLocationPath(copyDir.getPath()).getPath(),
        copy.getChunksPath());

    ContainerSet restartedContainerSet =
        ContainerImplTestUtils.newContainerSet(1000, containerSet.getContainerMetadataStore());
    List<HddsVolume> readOrder = sourceReadFirst
        ? Arrays.asList(sourceVolume, destVolume)
        : Arrays.asList(destVolume, sourceVolume);
    for (HddsVolume volume : readOrder) {
      new ContainerReader(volumeSet, volume, restartedContainerSet, conf, true).run();
    }

    assertEquals(State.CLOSED, readContainerFileState(sourceVolume));
    if (replicationType == ReplicationType.RATIS) {
      assertFalse(containerDir(destVolume).exists());
      Container<?> reloadedContainer = restartedContainerSet.getContainer(CONTAINER_ID);
      assertEquals(sourceVolume, reloadedContainer.getContainerData().getVolume());
      assertEquals(State.CLOSED, reloadedContainer.getContainerState());
    } else {
      assertEquals(State.UNHEALTHY, readContainerFileState(destVolume));
    }
  }

  /**
   * Testing that invalid states are correctly rejected.
   */
  @ParameterizedTest
  @EnumSource(names = {"OPEN", "CLOSING", "UNHEALTHY", "INVALID", "DELETED", "RECOVERING"})
  public void testMoveSkippedWhenContainerStateChanged(State invalidState)
      throws IOException, InterruptedException, TimeoutException {
    LogCapturer serviceLog = LogCapturer.captureLogs(DiskBalancerService.class);

    // Create a CLOSED container which will be selected by DefaultVolumeContainerChoosingPolicy
    Container container = createContainer(CONTAINER_ID, sourceVolume, State.CLOSED);
    long initialSourceUsed = sourceVolume.getCurrentUsage().getUsedSpace();
    long initialDestUsed = destVolume.getCurrentUsage().getUsedSpace();
    long initialDestCommitted = destVolume.getCommittedBytes();
    long initialSourceDelta = diskBalancerService.getDeltaSizes().get(sourceVolume) == null ?
        0L : diskBalancerService.getDeltaSizes().get(sourceVolume);
    String oldContainerPath = container.getContainerData().getContainerPath();

    // Verify temp container directory doesn't exist before task execution
    Path tempContainerDir = destVolume.getTmpDir().toPath()
        .resolve(DISK_BALANCER_DIR).resolve(String.valueOf(CONTAINER_ID));
    assertFalse(Files.exists(tempContainerDir));

    // Get the task (container is selected as CLOSED)
    DiskBalancerService.DiskBalancerTask task = getTask();
    assertNotNull(task);

    // Change container state to invalid state (OPEN or DELETED) before move process starts
    KeyValueContainerData containerData = (KeyValueContainerData) container.getContainerData();
    containerData.setState(invalidState);

    // Execute the task - it should skip the move due to invalid state
    task.call();

    // Verify that move process was skipped
    GenericTestUtils.waitFor(() ->
            serviceLog.getOutput().contains("skipping move process") &&
            serviceLog.getOutput().contains(String.valueOf(CONTAINER_ID)) &&
            serviceLog.getOutput().contains(invalidState.toString()),
        100, 5000);

    // Verify container is still in the original location
    Container originalContainer = containerSet.getContainer(CONTAINER_ID);
    assertNotNull(originalContainer);
    assertEquals(container, originalContainer);
    assertEquals(invalidState, originalContainer.getContainerState());
    assertEquals(sourceVolume, originalContainer.getContainerData().getVolume());
    assertTrue(new File(oldContainerPath).exists(), "Container should still exist in original location");

    // Verify no temp directory was created
    assertFalse(Files.exists(tempContainerDir), "Temp container directory should not be created");

    // Verify volume usage is unchanged
    assertEquals(initialSourceUsed, sourceVolume.getCurrentUsage().getUsedSpace());
    assertEquals(initialDestUsed, destVolume.getCurrentUsage().getUsedSpace());

    // Verify metrics show failure (since move was skipped)
    assertEquals(1, diskBalancerService.getMetrics().getFailureCount());
    assertEquals(0, diskBalancerService.getMetrics().getSuccessCount());
    assertEquals(0, diskBalancerService.getMetrics().getSuccessBytes());

    // Verify committed bytes are released
    assertEquals(initialDestCommitted, destVolume.getCommittedBytes());

    // Verify container is removed from in-progress set
    assertFalse(diskBalancerService.getInProgressContainers().contains(ContainerID.valueOf(CONTAINER_ID)));

    // Verify delta sizes are restored
    assertEquals(initialSourceDelta, diskBalancerService.getDeltaSizes().get(sourceVolume));
  }

  @ContainerTestVersionInfo.ContainerTest
  public void testPendingDeletionDoesNotDropReplicasOnSameMillisecondKey(
      ContainerTestVersionInfo versionInfo)
      throws Exception {
    setLayoutAndSchemaForTest(versionInfo);

    long delayMs = 2_000L;
    diskBalancerService.setReplicaDeletionDelay(delayMs);

    long id1 = CONTAINER_ID;
    long id2 = CONTAINER_ID + 1;
    long initialSourceUsed = sourceVolume.getCurrentUsage().getUsedSpace();

    Container c1 = createContainer(id1, sourceVolume, State.CLOSED);
    Container c2 = createContainer(id2, sourceVolume, State.CLOSED);

    File oldDir1 = new File(c1.getContainerData().getContainerPath());
    File oldDir2 = new File(c2.getContainerData().getContainerPath());
    assertTrue(oldDir1.exists());
    assertTrue(oldDir2.exists());

    // Reserve dest space like the choosing policy would.
    destVolume.incCommittedBytes(c1.getContainerData().getBytesUsed());
    destVolume.incCommittedBytes(c2.getContainerData().getBytesUsed());

    // Schedule two moves (parallelThread default is 5 in config).
    BackgroundTaskQueue queue = diskBalancerService.getTasks();
    assertEquals(2, queue.size());
    DiskBalancerService.DiskBalancerTask task1 =
        (DiskBalancerService.DiskBalancerTask) queue.poll();
    DiskBalancerService.DiskBalancerTask task2 =
        (DiskBalancerService.DiskBalancerTask) queue.poll();
    assertNotNull(task1);
    assertNotNull(task2);

    // Run both moves concurrently; fixed MockClock => same deadline key.
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      List<Future<BackgroundTaskResult>> futures = pool.invokeAll(Arrays.asList(
          task1::call,
          task2::call));
      for (Future<BackgroundTaskResult> future : futures) {
        future.get(30, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
    }

    assertEquals(2, diskBalancerService.getMetrics().getSuccessCount());

    assertEquals(1, diskBalancerService.getPendingDeletionDeadlineCount(),
        "both moves should share one deadline key");
    assertEquals(2, diskBalancerService.getPendingDeletionQueueSize(),
        "both container replicas should be queued for deletion");

    // Not deleted yet — delay has not elapsed.
    assertTrue(oldDir1.exists());
    assertTrue(oldDir2.exists());

    clock.fastForward(delayMs);
    diskBalancerService.cleanupPendingDeletionContainers();

    assertEquals(0, diskBalancerService.getPendingDeletionQueueSize());
    assertFalse(oldDir1.exists());
    assertFalse(oldDir2.exists());
    assertFalse(sourceVolume.getContainerIterator().hasNext(),
        "source volume should have no containers after delayed deletion");
    assertEquals(initialSourceUsed, sourceVolume.getCurrentUsage().getUsedSpace(),
        "source volume used space should return to pre-move level after old replicas are deleted");

    // New replicas live on dest volume.
    assertTrue(new File(containerSet.getContainer(id1).getContainerData().getContainerPath()).exists());
    assertTrue(new File(containerSet.getContainer(id2).getContainerData().getContainerPath()).exists());
  }

  private KeyValueContainer createContainer(long containerId, HddsVolume vol, State state)
      throws IOException {
    return createContainer(containerId, vol, state, ReplicationType.RATIS);
  }

  private KeyValueContainer createContainer(long containerId, HddsVolume vol, State state,
      ReplicationType replicationType) throws IOException {
    KeyValueContainerData containerData = new KeyValueContainerData(
        containerId, ContainerLayoutVersion.FILE_PER_BLOCK, CONTAINER_SIZE,
        UUID.randomUUID().toString(), datanodeUuid, replicationType,
        replicationType == ReplicationType.EC ? 1 : 0);
    containerData.setState(state);
    containerData.getStatistics().setBlockBytesForTesting(CONTAINER_SIZE);

    KeyValueContainer container = new KeyValueContainer(containerData, conf);
    VolumeChoosingPolicy policy = mock(VolumeChoosingPolicy.class);
    when(policy.chooseVolume(any(List.class), any(Long.class)))
        .thenReturn(vol);
    container.create((VolumeSet) volumeSet, policy, scmId);
    containerSet.addContainer(container);

    // Manually update volume usage for test purposes
    vol.incrementUsedSpace(containerData.getBytesUsed());
    return container;
  }

  private ContainerCreateInfo getWitnessedEntry() throws IOException {
    return containerSet.getContainerMetadataStore().getContainerCreateInfoTable()
        .get(ContainerID.valueOf(CONTAINER_ID));
  }

  private File containerDir(HddsVolume volume) {
    return new File(KeyValueContainerLocationUtil.getBaseContainerLocation(
        volume.getHddsRootDir().toString(), scmId, CONTAINER_ID));
  }

  private State readContainerFileState(HddsVolume volume) throws IOException {
    File containerFile = ContainerUtils.getContainerFile(containerDir(volume));
    return containerFile.exists() ? ContainerDataYaml.readContainerFile(containerFile).getState() : null;
  }

  private ContainerProtos.ContainerCommandRequestProto getBlockRequest(long localId) {
    return ContainerProtos.ContainerCommandRequestProto.newBuilder()
        .setCmdType(ContainerProtos.Type.GetBlock)
        .setContainerID(CONTAINER_ID)
        .setDatanodeUuid(datanodeUuid)
        .setGetBlock(ContainerProtos.GetBlockRequestProto.newBuilder()
            .setBlockID(new BlockID(CONTAINER_ID, localId).getDatanodeBlockIDProtobuf()))
        .build();
  }

  private DiskBalancerService.DiskBalancerTask getTask() {
    return (DiskBalancerService.DiskBalancerTask) diskBalancerService.getTasks().poll();
  }

  private void setLayoutAndSchemaForTest(ContainerTestVersionInfo versionInfo) {
    String schemaVersion = versionInfo.getSchemaVersion();
    ContainerTestVersionInfo.setTestSchemaVersion(schemaVersion, conf);
  }
}
