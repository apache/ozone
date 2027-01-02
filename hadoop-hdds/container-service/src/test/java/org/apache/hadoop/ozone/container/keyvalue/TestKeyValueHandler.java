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

package org.apache.hadoop.ozone.container.keyvalue;

import static org.apache.hadoop.hdds.HddsConfigKeys.OZONE_METADATA_DIRS;
import static org.apache.hadoop.hdds.protocol.MockDatanodeDetails.randomDatanodeDetails;
import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerDataProto.State.CLOSED;
import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerDataProto.State.QUASI_CLOSED;
import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerDataProto.State.UNHEALTHY;
import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result.CONTAINER_INTERNAL_ERROR;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType.RATIS;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_DATANODE_DIR_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_LAYOUT_KEY;
import static org.apache.hadoop.hdds.scm.protocolPB.ContainerCommandResponseBuilders.MAX_ECHO_PAYLOAD_SIZE;
import static org.apache.hadoop.hdds.scm.protocolPB.ContainerCommandResponseBuilders.MAX_ECHO_SLEEP_MS;
import static org.apache.hadoop.ozone.OzoneConsts.GB;
import static org.apache.hadoop.ozone.container.checksum.ContainerMerkleTreeTestUtils.assertTreesSortedAndMatch;
import static org.apache.hadoop.ozone.container.checksum.ContainerMerkleTreeTestUtils.buildTestTree;
import static org.apache.hadoop.ozone.container.checksum.ContainerMerkleTreeTestUtils.verifyAllDataChecksumsMatch;
import static org.apache.hadoop.ozone.container.common.ContainerTestUtils.createBlockMetaData;
import static org.apache.hadoop.ozone.container.common.impl.ContainerImplTestUtils.newContainerSet;
import static org.apache.ozone.test.MetricsAsserts.assertCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.atMostOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.Sets;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.StorageUnit;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.hdds.HDDSVersion;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerDataProto.State;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerType;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.security.token.TokenVerifier;
import org.apache.hadoop.hdds.utils.db.InMemoryTestTable;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.common.Checksum;
import org.apache.hadoop.ozone.common.ChecksumData;
import org.apache.hadoop.ozone.common.ChunkBuffer;
import org.apache.hadoop.ozone.container.ContainerTestHelper;
import org.apache.hadoop.ozone.container.checksum.ContainerChecksumTreeManager;
import org.apache.hadoop.ozone.container.checksum.ContainerMerkleTreeWriter;
import org.apache.hadoop.ozone.container.checksum.DNContainerOperationClient;
import org.apache.hadoop.ozone.container.common.ContainerTestUtils;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.helpers.ChunkInfo;
import org.apache.hadoop.ozone.container.common.helpers.ContainerMetrics;
import org.apache.hadoop.ozone.container.common.helpers.ReadBlockContext;
import org.apache.hadoop.ozone.container.common.impl.ContainerDataYaml;
import org.apache.hadoop.ozone.container.common.impl.ContainerImplTestUtils;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.common.impl.ContainerSet;
import org.apache.hadoop.ozone.container.common.impl.HddsDispatcher;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.interfaces.Handler;
import org.apache.hadoop.ozone.container.common.report.IncrementalReportSender;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.transport.server.XceiverServerSpi;
import org.apache.hadoop.ozone.container.common.transport.server.ratis.DispatcherContext;
import org.apache.hadoop.ozone.container.common.utils.StorageVolumeUtil;
import org.apache.hadoop.ozone.container.common.volume.HddsVolume;
import org.apache.hadoop.ozone.container.common.volume.MutableVolumeSet;
import org.apache.hadoop.ozone.container.common.volume.RoundRobinVolumeChoosingPolicy;
import org.apache.hadoop.ozone.container.common.volume.StorageVolume;
import org.apache.hadoop.ozone.container.common.volume.VolumeSet;
import org.apache.hadoop.ozone.container.keyvalue.helpers.KeyValueContainerLocationUtil;
import org.apache.hadoop.ozone.container.keyvalue.interfaces.BlockManager;
import org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager;
import org.apache.hadoop.ozone.container.keyvalue.statemachine.background.StaleRecoveringContainerScrubbingService;
import org.apache.hadoop.ozone.container.metadata.ContainerCreateInfo;
import org.apache.hadoop.ozone.container.metadata.WitnessedContainerMetadataStore;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerScannerConfiguration;
import org.apache.hadoop.ozone.container.ozoneimpl.OnDemandContainerScanner;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ozone.test.MockClock;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Unit tests for {@link KeyValueHandler}.
 */
public class TestKeyValueHandler {

  private static final Logger LOG = LoggerFactory.getLogger(TestKeyValueHandler.class);

  @TempDir
  private Path tempDir;
  @TempDir
  private Path dbFile;

  private static final long DUMMY_CONTAINER_ID = 9999;
  private static final String DUMMY_PATH = "dummy/dir/doesnt/exist";
  private static final String DATANODE_UUID = UUID.randomUUID().toString();
  private static final String CLUSTER_ID = UUID.randomUUID().toString();
  // The checksum boundary readBlock aligns to when the chunk carries no checksums.
  private static final long BYTES_PER_CHECKSUM = 1024 * 64;
  // Deliberately not a multiple of BYTES_PER_CHECKSUM, so an offset past the end of the block can still have its
  // checksum aligned floor inside the block.
  private static final int BLOCK_SIZE = 1000;
  private static final int GET_BLOCK_TEST_CHUNK_LEN = 1024;

  private HddsDispatcher dispatcher;
  private KeyValueHandler handler;
  private OzoneConfiguration conf;
  private ContainerSet mockContainerSet;
  private long maxContainerSize;
  private InMemoryTestTable<ContainerID, ContainerCreateInfo> witnessTable;
  private final AtomicBoolean failWitnessGet = new AtomicBoolean();
  private final AtomicBoolean failWitnessPut = new AtomicBoolean();

  @BeforeEach
  public void setup() throws IOException {
    // Create mock HddsDispatcher and KeyValueHandler.
    conf = new OzoneConfiguration();
    conf.set(HDDS_DATANODE_DIR_KEY, tempDir.toString());
    conf.set(OZONE_METADATA_DIRS, tempDir.toString());
    handler = mock(KeyValueHandler.class);

    HashMap<ContainerType, Handler> handlers = new HashMap<>();
    handlers.put(ContainerType.KeyValueContainer, handler);

    mockContainerSet = Mockito.mock(ContainerSet.class);

    dispatcher = new HddsDispatcher(
        new OzoneConfiguration(),
        mockContainerSet,
        mock(VolumeSet.class),
        handlers,
        mock(StateContext.class),
        mock(ContainerMetrics.class),
        mock(TokenVerifier.class)
    );

    maxContainerSize = (long) conf.getStorageSize(
        ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE,
        ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE_DEFAULT, StorageUnit.BYTES);
  }

  /**
   * Test that Handler handles different command types correctly.
   */
  @Test
  public void testHandlerCommandHandling() throws Exception {
    reset(handler);
    // Test Create Container Request handling
    ContainerCommandRequestProto createContainerRequest =
        ContainerProtos.ContainerCommandRequestProto.newBuilder()
            .setCmdType(ContainerProtos.Type.CreateContainer)
            .setContainerID(DUMMY_CONTAINER_ID)
            .setDatanodeUuid(DATANODE_UUID)
            .setCreateContainer(ContainerProtos.CreateContainerRequestProto
                .getDefaultInstance())
            .build();

    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData containerData = mock(KeyValueContainerData.class);
    Mockito.when(container.getContainerData()).thenReturn(containerData);
    Mockito.when(containerData.getReplicaIndex()).thenReturn(1);
    ContainerProtos.ContainerCommandResponseProto responseProto = KeyValueHandler.dispatchRequest(handler,
        createContainerRequest, container, null);
    assertEquals(ContainerProtos.Result.INVALID_ARGUMENT, responseProto.getResult());
    Mockito.when(handler.getDatanodeId()).thenReturn(DATANODE_UUID);
    KeyValueHandler
        .dispatchRequest(handler, createContainerRequest, container, null);
    verify(handler, times(0)).handleListBlock(
        any(ContainerCommandRequestProto.class), any());

    // Test Read Container Request handling
    ContainerCommandRequestProto readContainerRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.ReadContainer);
    KeyValueHandler
        .dispatchRequest(handler, readContainerRequest, container, null);
    verify(handler, times(1)).handleReadContainer(
        any(ContainerCommandRequestProto.class), any());

    // Test Update Container Request handling
    ContainerCommandRequestProto updateContainerRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.UpdateContainer);
    KeyValueHandler
        .dispatchRequest(handler, updateContainerRequest, container, null);
    verify(handler, times(1)).handleUpdateContainer(
        any(ContainerCommandRequestProto.class), any());

    // Test Delete Container Request handling
    ContainerCommandRequestProto deleteContainerRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.DeleteContainer);
    KeyValueHandler
        .dispatchRequest(handler, deleteContainerRequest, container, null);
    verify(handler, times(1)).handleDeleteContainer(
        any(ContainerCommandRequestProto.class), any());

    // Test List Container Request handling
    ContainerCommandRequestProto listContainerRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.ListContainer);
    KeyValueHandler
        .dispatchRequest(handler, listContainerRequest, container, null);
    verify(handler, times(1)).handleUnsupportedOp(
        any(ContainerCommandRequestProto.class));

    // Test Close Container Request handling
    ContainerCommandRequestProto closeContainerRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.CloseContainer);
    KeyValueHandler
        .dispatchRequest(handler, closeContainerRequest, container, null);
    verify(handler, times(1)).handleCloseContainer(
        any(ContainerCommandRequestProto.class), any());

    // Test Put Block Request handling
    ContainerCommandRequestProto putBlockRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.PutBlock);
    KeyValueHandler
        .dispatchRequest(handler, putBlockRequest, container, null);
    verify(handler, times(1)).handlePutBlock(
        any(ContainerCommandRequestProto.class), any(), any());

    // Test Get Block Request handling
    ContainerCommandRequestProto getBlockRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.GetBlock);
    KeyValueHandler
        .dispatchRequest(handler, getBlockRequest, container, null);
    verify(handler, times(1)).handleGetBlock(
        any(ContainerCommandRequestProto.class), any(), any());

    // Block Deletion is handled by BlockDeletingService and need not be
    // tested here.

    ContainerCommandRequestProto listBlockRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.ListBlock);
    KeyValueHandler
        .dispatchRequest(handler, listBlockRequest, container, null);
    verify(handler, times(1)).handleUnsupportedOp(
        any(ContainerCommandRequestProto.class));

    // Test Read Chunk Request handling
    ContainerCommandRequestProto readChunkRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.ReadChunk);
    KeyValueHandler
        .dispatchRequest(handler, readChunkRequest, container, null);
    verify(handler, times(1)).handleReadChunk(
        any(ContainerCommandRequestProto.class), any(), any());

    // Chunk Deletion is handled by BlockDeletingService and need not be
    // tested here.

    // Test Write Chunk Request handling
    ContainerCommandRequestProto writeChunkRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.WriteChunk);
    KeyValueHandler
        .dispatchRequest(handler, writeChunkRequest, container, null);
    verify(handler, times(1)).handleWriteChunk(
        any(ContainerCommandRequestProto.class), any(), any());

    // Test List Chunk Request handling
    ContainerCommandRequestProto listChunkRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.ListChunk);
    KeyValueHandler
        .dispatchRequest(handler, listChunkRequest, container, null);
    verify(handler, times(2)).handleUnsupportedOp(
        any(ContainerCommandRequestProto.class));

    // Test Put Small File Request handling
    ContainerCommandRequestProto putSmallFileRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.PutSmallFile);
    KeyValueHandler
        .dispatchRequest(handler, putSmallFileRequest, container, null);
    verify(handler, times(1)).handlePutSmallFile(
        any(ContainerCommandRequestProto.class), any(), any());

    // Test Get Small File Request handling
    ContainerCommandRequestProto getSmallFileRequest =
        getDummyCommandRequestProto(ContainerProtos.Type.GetSmallFile);
    KeyValueHandler
        .dispatchRequest(handler, getSmallFileRequest, container, null);
    verify(handler, times(1)).handleGetSmallFile(
        any(ContainerCommandRequestProto.class), any());

    // Test Finalize Block Request handling
    ContainerCommandRequestProto finalizeBlock =
        getDummyCommandRequestProto(ContainerProtos.Type.FinalizeBlock);
    KeyValueHandler
        .dispatchRequest(handler, finalizeBlock, container, null);
    verify(handler, times(1)).handleFinalizeBlock(
        any(ContainerCommandRequestProto.class), any());
  }

  @Test
  public void testEchoSleepIsClamped() throws Exception {
    KeyValueHandler kvHandler = createKeyValueHandler(tempDir).getHandler();

    ContainerCommandResponseProto quick = KeyValueHandler.dispatchRequest(kvHandler, echoRequest(1, 1), null, null);
    assertThat(quick.getResult()).isEqualTo(ContainerProtos.Result.SUCCESS);

    final int wellAboveCap = MAX_ECHO_SLEEP_MS + 10_000;
    long start = System.nanoTime();
    ContainerCommandResponseProto clamped =
        KeyValueHandler.dispatchRequest(kvHandler, echoRequest(wellAboveCap, 1), null, null);
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    assertThat(clamped.getResult()).isEqualTo(ContainerProtos.Result.SUCCESS);
    assertThat(elapsedMs).isLessThan(wellAboveCap - MAX_ECHO_SLEEP_MS);
  }

  @Test
  public void testEchoPayloadIsClamped() throws Exception {
    KeyValueHandler kvHandler = createKeyValueHandler(tempDir).getHandler();

    ContainerCommandResponseProto small = KeyValueHandler.dispatchRequest(kvHandler, echoRequest(0, 1), null, null);
    assertThat(small.getResult()).isEqualTo(ContainerProtos.Result.SUCCESS);
    assertThat(small.getEcho().getPayload().size()).isEqualTo(1);

    ContainerCommandResponseProto clamped =
        KeyValueHandler.dispatchRequest(kvHandler, echoRequest(0, MAX_ECHO_PAYLOAD_SIZE + 1), null, null);
    assertThat(clamped.getResult()).isEqualTo(ContainerProtos.Result.SUCCESS);
    assertThat(clamped.getEcho().getPayload().size()).isEqualTo(MAX_ECHO_PAYLOAD_SIZE);

    ContainerCommandResponseProto negative = KeyValueHandler.dispatchRequest(kvHandler, echoRequest(0, -1), null, null);
    assertThat(negative.getResult()).isEqualTo(ContainerProtos.Result.SUCCESS);
    assertThat(negative.getEcho().getPayload().size()).isZero();
  }

  private static ContainerCommandRequestProto echoRequest(int sleepTimeMs, int payloadSizeResp) {
    return ContainerCommandRequestProto.newBuilder()
        .setCmdType(ContainerProtos.Type.Echo)
        .setContainerID(DUMMY_CONTAINER_ID)
        .setDatanodeUuid(DATANODE_UUID)
        .setEcho(ContainerProtos.EchoRequestProto.newBuilder().setSleepTimeMs(sleepTimeMs)
            .setPayloadSizeResp(payloadSizeResp))
        .build();
  }

  @Test
  public void testVolumeSetInKeyValueHandler() throws Exception {
    File datanodeDir =
        Files.createDirectory(tempDir.resolve("datanodeDir")).toFile();
    File metadataDir =
        Files.createDirectory(tempDir.resolve("metadataDir")).toFile();

    conf = new OzoneConfiguration();
    conf.set(HDDS_DATANODE_DIR_KEY, datanodeDir.getAbsolutePath());
    conf.set(OZONE_METADATA_DIRS, metadataDir.getAbsolutePath());
    MutableVolumeSet
        volumeSet = new MutableVolumeSet(UUID.randomUUID().toString(), conf,
        null, StorageVolume.VolumeType.DATA_VOLUME, null);
    try {
      ContainerSet cset = newContainerSet();
      DatanodeDetails datanodeDetails = mock(DatanodeDetails.class);
      StateContext context = ContainerTestUtils.getMockContext(
          datanodeDetails, conf);

      // Ensures that KeyValueHandler falls back to FILE_PER_BLOCK.
      conf.set(OZONE_SCM_CONTAINER_LAYOUT_KEY, "FILE_PER_CHUNK");
      ContainerTestUtils.getKeyValueHandler(conf,
          context.getParent().getDatanodeDetails().getUuidString(), cset, volumeSet);
      assertEquals(ContainerLayoutVersion.FILE_PER_BLOCK,
          conf.getEnum(OZONE_SCM_CONTAINER_LAYOUT_KEY, ContainerLayoutVersion.FILE_PER_CHUNK));
    } finally {
      volumeSet.shutdown();
      FileUtil.fullyDelete(datanodeDir);
      FileUtil.fullyDelete(metadataDir);
    }
  }

  private ContainerCommandRequestProto getDummyCommandRequestProto(
      ContainerProtos.Type cmdType) {
    return ContainerCommandRequestProto.newBuilder()
        .setCmdType(cmdType)
        .setContainerID(DUMMY_CONTAINER_ID)
        .setDatanodeUuid(DATANODE_UUID)
        .build();
  }

  @ContainerLayoutTestInfo.ContainerTest
  public void testCloseInvalidContainer(ContainerLayoutVersion layoutVersion)
      throws IOException {
    conf = new OzoneConfiguration();
    conf.set(OZONE_SCM_CONTAINER_LAYOUT_KEY, layoutVersion.name());
    HandlerWithVolumeSet handlerCtx = createKeyValueHandler(tempDir);
    KeyValueHandler keyValueHandler = handlerCtx.getHandler();
    ContainerSet containerSet = handlerCtx.getContainerSet();

    long containerId = DUMMY_CONTAINER_ID + layoutVersion.getVersion();
    ContainerCommandRequestProto createContainerRequest =
        createContainerRequest(DATANODE_UUID, containerId);
    keyValueHandler.handleCreateContainer(createContainerRequest, null, RATIS);

    KeyValueContainer container =
        (KeyValueContainer) containerSet.getContainer(containerId);
    KeyValueContainerData kvData = container.getContainerData();

    // Make the container state as invalid.
    kvData.setState(ContainerProtos.ContainerDataProto.State.INVALID);

    // Create Close container request
    ContainerCommandRequestProto closeContainerRequest =
        ContainerProtos.ContainerCommandRequestProto.newBuilder()
            .setCmdType(ContainerProtos.Type.CloseContainer)
            .setContainerID(containerId)
            .setDatanodeUuid(DATANODE_UUID)
            .setCloseContainer(ContainerProtos.CloseContainerRequestProto
                .getDefaultInstance())
            .build();

    // Closing invalid container should return error response.
    ContainerProtos.ContainerCommandResponseProto response =
        keyValueHandler.handleCloseContainer(closeContainerRequest, container);
    // Checksum will not be generated for an invalid container.
    assertFalse(ContainerChecksumTreeManager.getContainerChecksumFile(kvData).exists());

    assertEquals(ContainerProtos.Result.INVALID_CONTAINER_STATE,
        response.getResult(),
        "Close container should return Invalid container error");
  }

  @ContainerLayoutTestInfo.ContainerTest
  public void testCloseRecoveringContainerTriggersScan(ContainerLayoutVersion layoutVersion) {
    final KeyValueHandler keyValueHandler = new KeyValueHandler(conf,
        DATANODE_UUID, mockContainerSet, mock(MutableVolumeSet.class),  mock(ContainerMetrics.class),
        c -> { }, new ContainerChecksumTreeManager(conf));

    conf = new OzoneConfiguration();
    KeyValueContainerData kvData = new KeyValueContainerData(DUMMY_CONTAINER_ID,
        layoutVersion,
        (long) StorageUnit.GB.toBytes(1), UUID.randomUUID().toString(),
        UUID.randomUUID().toString());
    kvData.setMetadataPath(tempDir.toString());
    kvData.setDbFile(dbFile.toFile());
    KeyValueContainer container = new KeyValueContainer(kvData, conf);
    ContainerCommandRequestProto createContainerRequest =
        createContainerRequest(DATANODE_UUID, DUMMY_CONTAINER_ID);
    keyValueHandler.handleCreateContainer(createContainerRequest, container, RATIS);

    // Make the container state as invalid.
    kvData.setState(State.RECOVERING);

    // Create Close container request
    ContainerCommandRequestProto closeContainerRequest =
        ContainerProtos.ContainerCommandRequestProto.newBuilder()
            .setCmdType(ContainerProtos.Type.CloseContainer)
            .setContainerID(DUMMY_CONTAINER_ID)
            .setDatanodeUuid(DATANODE_UUID)
            .setCloseContainer(ContainerProtos.CloseContainerRequestProto
                .getDefaultInstance())
            .build();
    dispatcher.dispatch(closeContainerRequest, null);

    keyValueHandler.handleCloseContainer(closeContainerRequest, container);

    verify(mockContainerSet, atLeastOnce()).scanContainer(DUMMY_CONTAINER_ID, "EC Reconstruction");
  }

  @ContainerLayoutTestInfo.ContainerTest
  public void testQuasiCloseChainedContainer(ContainerLayoutVersion layoutVersion) {
    final KeyValueHandler keyValueHandler = new KeyValueHandler(conf, DATANODE_UUID, mockContainerSet,
        mock(MutableVolumeSet.class), mock(ContainerMetrics.class), c -> { }, new ContainerChecksumTreeManager(conf));
    final KeyValueContainerData kvData = new KeyValueContainerData(DUMMY_CONTAINER_ID, layoutVersion, GB,
        UUID.randomUUID().toString(), DATANODE_UUID, ReplicationType.CHAINED, 0);
    kvData.setState(State.CLOSING);
    final KeyValueContainer container = new KeyValueContainer(kvData, conf);

    final StorageContainerException e = assertThrows(StorageContainerException.class,
        () -> keyValueHandler.quasiCloseContainer(container, "test"));
    assertEquals(CONTAINER_INTERNAL_ERROR, e.getResult());
    assertEquals(State.CLOSING, container.getContainerState());
  }

  @Test
  public void testCreateContainerWithFailure() throws Exception {
    final String testDir = tempDir.toString();
    final long containerID = 1L;
    final String clusterId = UUID.randomUUID().toString();
    final String datanodeId = UUID.randomUUID().toString();
    conf = new OzoneConfiguration();
    final ContainerSet containerSet = spy(newContainerSet());
    final MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);

    HddsVolume hddsVolume = new HddsVolume.Builder(testDir).conf(conf)
        .clusterID(clusterId).datanodeUuid(datanodeId)
        .volumeSet(volumeSet)
        .build();

    hddsVolume.format(clusterId);
    hddsVolume.createWorkingDir(clusterId, null);
    hddsVolume.createTmpDirs(clusterId);

    when(volumeSet.getVolumesList())
        .thenReturn(Collections.singletonList(hddsVolume));

    List<HddsVolume> hddsVolumeList = StorageVolumeUtil
        .getHddsVolumesList(volumeSet.getVolumesList());

    assertEquals(1, hddsVolumeList.size());

    final ContainerMetrics metrics = ContainerMetrics.create(conf);

    final AtomicInteger icrReceived = new AtomicInteger(0);

    final KeyValueHandler kvHandler = new KeyValueHandler(conf,
        datanodeId, containerSet, volumeSet, metrics,
        c -> icrReceived.incrementAndGet(), new ContainerChecksumTreeManager(conf));
    kvHandler.setClusterID(clusterId);

    final ContainerCommandRequestProto createContainer =
        createContainerRequest(datanodeId, containerID);

    Semaphore semaphore = new Semaphore(1);
    doAnswer(invocation -> {
      semaphore.acquire();
      throw new StorageContainerException(ContainerProtos.Result.IO_EXCEPTION);
    }).when(containerSet).addContainer(any());

    semaphore.acquire();
    CompletableFuture.runAsync(() ->
        kvHandler.handleCreateContainer(createContainer, null, RATIS)
    );

    // commit bytes has been allocated by volumeChoosingPolicy which is called in KeyValueContainer#create
    GenericTestUtils.waitFor(() -> hddsVolume.getCommittedBytes() == maxContainerSize,
            1000, 50000);
    semaphore.release();

    LOG.info("Committed bytes: {}", hddsVolume.getCommittedBytes());

    // release committed bytes as exception is thrown
    GenericTestUtils.waitFor(() -> hddsVolume.getCommittedBytes() == 0,
            1000, 50000);
  }

  @Test
  public void testDeleteContainer() throws IOException {
    final String testDir = tempDir.toString();
    try {
      // Case 1 : Regular container delete
      final long containerID = 1L;
      final String clusterId = UUID.randomUUID().toString();
      final String datanodeId = UUID.randomUUID().toString();
      conf = new OzoneConfiguration();
      final ContainerSet containerSet = newContainerSet();
      final MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);

      HddsVolume hddsVolume = new HddsVolume.Builder(testDir).conf(conf)
          .clusterID(clusterId).datanodeUuid(datanodeId)
          .volumeSet(volumeSet)
          .build();
      hddsVolume.format(clusterId);
      hddsVolume.createWorkingDir(clusterId, null);
      hddsVolume.createTmpDirs(clusterId);

      when(volumeSet.getVolumesList())
          .thenReturn(Collections.singletonList(hddsVolume));

      List<HddsVolume> hddsVolumeList = StorageVolumeUtil
          .getHddsVolumesList(volumeSet.getVolumesList());

      assertEquals(1, hddsVolumeList.size());

      final ContainerMetrics metrics = ContainerMetrics.create(conf);

      final AtomicInteger icrReceived = new AtomicInteger(0);

      final KeyValueHandler kvHandler = new KeyValueHandler(conf,
          datanodeId, containerSet, volumeSet, metrics,
          c -> icrReceived.incrementAndGet(), new ContainerChecksumTreeManager(conf));
      kvHandler.setClusterID(clusterId);

      final ContainerCommandRequestProto createContainer =
          createContainerRequest(datanodeId, containerID);

      kvHandler.handleCreateContainer(createContainer, null, RATIS);
      assertEquals(1, icrReceived.get());
      assertNotNull(containerSet.getContainer(containerID));

      kvHandler.deleteContainer(containerSet.getContainer(containerID), true);
      assertEquals(2, icrReceived.get());
      assertNull(containerSet.getContainer(containerID));

      File[] deletedContainers =
          hddsVolume.getDeletedContainerDir().listFiles();
      assertNotNull(deletedContainers);
      assertEquals(0, deletedContainers.length);

      // Case 2 : failed move of container dir to tmp location should trigger
      // a volume scan

      final long container2ID = 2L;

      final ContainerCommandRequestProto createContainer2 =
          createContainerRequest(datanodeId, container2ID);

      kvHandler.handleCreateContainer(createContainer2, null, RATIS);

      assertEquals(3, icrReceived.get());
      Container<?> container = containerSet.getContainer(container2ID);
      assertNotNull(container);
      File deletedContainerDir = hddsVolume.getDeletedContainerDir();
      // to simulate failed move
      File dummyDir = new File(DUMMY_PATH);
      hddsVolume.setDeletedContainerDir(dummyDir);
      try {
        kvHandler.deleteContainer(container, true);
      } catch (StorageContainerException sce) {
        assertThat(sce.getMessage()).contains("Failed to delete container");
      }
      verify(volumeSet).checkVolumeAsync(hddsVolume);
      // cleanup
      hddsVolume.setDeletedContainerDir(deletedContainerDir);

      // Case 3:  Delete Container on a failed volume
      hddsVolume.failVolume();
      LogCapturer kvHandlerLogs = LogCapturer.captureLogs(KeyValueHandler.class);
      // add the container back to containerSet as removed in previous delete
      containerSet.addContainer(container);
      kvHandler.deleteContainer(container, true);
      String expectedLog =
          "Delete container issued on containerID 2 which is " +
              "in a failed volume";
      assertThat(kvHandlerLogs.getOutput()).contains(expectedLog);
    } finally {
      FileUtils.deleteDirectory(new File(testDir));
    }
  }

  @ParameterizedTest
  @EnumSource(value = ReplicationType.class, names = {"RATIS", "CHAINED"})
  public void testCreateContainerWithReplicationType(ReplicationType type) throws IOException {
    HandlerWithVolumeSet handlerCtx = createKeyValueHandler(tempDir);
    KeyValueHandler keyValueHandler = handlerCtx.getHandler();
    try {
      final DispatcherContext context = DispatcherContext.newBuilder(DispatcherContext.Op.APPLY_TRANSACTION)
          .setReplicationType(type)
          .build();
      assertThat(KeyValueHandler.dispatchRequest(keyValueHandler,
          createContainerRequest(DATANODE_UUID, DUMMY_CONTAINER_ID), null, context).getResult())
          .isEqualTo(ContainerProtos.Result.SUCCESS);
      final Container<?> container = handlerCtx.getContainerSet().getContainer(DUMMY_CONTAINER_ID);
      assertEquals(type, container.getContainerData().getReplicationType());
      // the type is persisted in the .container file
      assertEquals(type, ContainerDataYaml.readContainerFile(container.getContainerFile()).getReplicationType());
    } finally {
      keyValueHandler.stop();
      handlerCtx.getVolumeSet().getVolumesList().forEach(StorageVolume::shutdown);
    }
  }

  /** A request not sent through Ratis, e.g. EC, has no DispatcherContext. */
  @ParameterizedTest
  @ValueSource(ints = {0, 3})
  public void testCreateContainerWithoutDispatcherContext(int replicaIndex) throws IOException {
    HandlerWithVolumeSet handlerCtx = createKeyValueHandler(tempDir);
    KeyValueHandler keyValueHandler = handlerCtx.getHandler();
    try {
      final ContainerCommandRequestProto.Builder request = createContainerRequest(DATANODE_UUID, DUMMY_CONTAINER_ID)
          .toBuilder();
      request.getCreateContainerBuilder().setReplicaIndex(replicaIndex);
      assertThat(KeyValueHandler.dispatchRequest(keyValueHandler, request.build(), null, null).getResult())
          .isEqualTo(ContainerProtos.Result.SUCCESS);

      final ReplicationType expected = replicaIndex > 0 ? ReplicationType.EC : RATIS;
      final Container<?> container = handlerCtx.getContainerSet().getContainer(DUMMY_CONTAINER_ID);
      assertEquals(expected, container.getContainerData().getReplicationType());
      // RATIS and EC are not persisted but are restored from the replicaIndex
      assertThat(FileUtils.readFileToString(container.getContainerFile(), StandardCharsets.UTF_8))
          .doesNotContain(OzoneConsts.REPLICATION_TYPE);
      assertEquals(expected, ContainerDataYaml.readContainerFile(container.getContainerFile()).getReplicationType());
    } finally {
      keyValueHandler.stop();
      handlerCtx.getVolumeSet().getVolumesList().forEach(StorageVolume::shutdown);
    }
  }

  @Test
  public void testDeleteRecoveringContainer() throws IOException {
    HandlerWithVolumeSet handlerCtx = createKeyValueHandler(tempDir);
    KeyValueHandler keyValueHandler = handlerCtx.getHandler();
    ContainerSet containerSet = handlerCtx.getContainerSet();
    try {
      ContainerCommandRequestProto.Builder request = createContainerRequest(DATANODE_UUID, DUMMY_CONTAINER_ID)
          .toBuilder();
      request.getCreateContainerBuilder().setState(State.RECOVERING);
      assertThat(keyValueHandler.handleCreateContainer(request.build(), null, RATIS).getResult())
          .isEqualTo(ContainerProtos.Result.SUCCESS);
      Container<?> container = containerSet.getContainer(DUMMY_CONTAINER_ID);
      assertThat(container).isNotNull();
      assertThat(container.getContainerState()).isEqualTo(State.RECOVERING);
      assertThat(containerSet.getRecoveringContainerMap()).containsKey(DUMMY_CONTAINER_ID);

      keyValueHandler.deleteContainer(container, true);

      assertThat(containerSet.getContainer(DUMMY_CONTAINER_ID)).isNull();
      assertThat(containerSet.getRecoveringContainerMap()).doesNotContainKey(DUMMY_CONTAINER_ID);
    } finally {
      keyValueHandler.stop();
      handlerCtx.getVolumeSet().getVolumesList().forEach(StorageVolume::shutdown);
    }
  }

  @Test
  public void testFailedCloseKeepsRecoveringContainerTracked() throws IOException {
    HandlerWithVolumeSet handlerCtx = createKeyValueHandler(tempDir);
    KeyValueHandler keyValueHandler = handlerCtx.getHandler();
    ContainerSet containerSet = handlerCtx.getContainerSet();
    try {
      ContainerCommandRequestProto.Builder request = createContainerRequest(DATANODE_UUID, DUMMY_CONTAINER_ID)
          .toBuilder();
      request.getCreateContainerBuilder().setState(State.RECOVERING);
      assertThat(keyValueHandler.handleCreateContainer(request.build(), null, RATIS).getResult())
          .isEqualTo(ContainerProtos.Result.SUCCESS);
      KeyValueContainer container = (KeyValueContainer) containerSet.getContainer(DUMMY_CONTAINER_ID);
      assertThat(container).isNotNull();
      assertThat(container.getContainerState()).isEqualTo(State.RECOVERING);
      assertThat(containerSet.getRecoveringContainerMap()).containsKey(DUMMY_CONTAINER_ID);

      File metadataDir = new File(container.getContainerData().getMetadataPath());
      assumeThat(metadataDir.setWritable(false)).isTrue();
      assumeThat(Files.isWritable(metadataDir.toPath())).isFalse();
      try {
        StorageContainerException ex = assertThrows(StorageContainerException.class,
            () -> keyValueHandler.markContainerForClose(container));
        assertEquals(ContainerProtos.Result.CONTAINER_FILES_CREATE_ERROR, ex.getResult());
      } finally {
        assertThat(metadataDir.setWritable(true)).isTrue();
      }
      assertThat(container.getContainerState()).isEqualTo(State.RECOVERING);
      assertThat(containerSet.getRecoveringContainerMap()).containsKey(DUMMY_CONTAINER_ID);

      keyValueHandler.markContainerForClose(container);
      assertThat(container.getContainerState()).isEqualTo(State.CLOSING);
      assertThat(containerSet.getRecoveringContainerMap()).doesNotContainKey(DUMMY_CONTAINER_ID);
    } finally {
      keyValueHandler.stop();
      handlerCtx.getVolumeSet().getVolumesList().forEach(StorageVolume::shutdown);
    }
  }

  @Test
  public void testFailedCloseRecoveringContainerScrubbedToUnhealthy() throws Exception {
    MockClock testClock = new MockClock(Instant.now(), ZoneOffset.UTC);
    HandlerWithVolumeSet handlerCtx = createKeyValueHandler(tempDir, newContainerSet(1000, testClock));
    KeyValueHandler keyValueHandler = handlerCtx.getHandler();
    ContainerSet containerSet = handlerCtx.getContainerSet();
    try {
      ContainerCommandRequestProto.Builder request = createContainerRequest(DATANODE_UUID, DUMMY_CONTAINER_ID)
          .toBuilder();
      request.getCreateContainerBuilder().setState(State.RECOVERING);
      assertThat(keyValueHandler.handleCreateContainer(request.build(), null, RATIS).getResult())
          .isEqualTo(ContainerProtos.Result.SUCCESS);
      KeyValueContainer container = (KeyValueContainer) containerSet.getContainer(DUMMY_CONTAINER_ID);
      assertThat(containerSet.getRecoveringContainerMap()).containsKey(DUMMY_CONTAINER_ID);

      File metadataDir = new File(container.getContainerData().getMetadataPath());
      assumeThat(metadataDir.setWritable(false)).isTrue();
      assumeThat(Files.isWritable(metadataDir.toPath())).isFalse();
      try {
        assertThrows(StorageContainerException.class,
            () -> keyValueHandler.markContainerForClose(container));
      } finally {
        assertThat(metadataDir.setWritable(true)).isTrue();
      }
      assertThat(container.getContainerState()).isEqualTo(State.RECOVERING);
      assertThat(containerSet.getRecoveringContainerMap()).containsKey(DUMMY_CONTAINER_ID);

      testClock.fastForward(1000L);
      StaleRecoveringContainerScrubbingService scrubbingService =
          new StaleRecoveringContainerScrubbingService(
              50, TimeUnit.MILLISECONDS, 10,
              Duration.ofSeconds(300).toMillis(),
              containerSet);
      scrubbingService.runPeriodicalTaskNow();
      assertThat(container.getContainerState()).isEqualTo(UNHEALTHY);
    } finally {
      keyValueHandler.stop();
      handlerCtx.getVolumeSet().getVolumesList().forEach(StorageVolume::shutdown);
    }
  }

  /**
   * An ordinary create is refused for an ID that has a witnessed entry, whatever the entry holds.
   */
  @ParameterizedTest
  @CsvSource({"OPEN,0", "CLOSED,2", "RECOVERING,4", "DELETED,-1"})
  public void testCreateIsRefusedForWitnessedEntry(State entryState, int entryReplicaIndex) throws Exception {
    final long containerID = 1L;
    HandlerWithVolumeSet handlerWithVolume = createHandlerWithWitnessTable();
    witnessTable.put(ContainerID.valueOf(containerID), ContainerCreateInfo.valueOf(entryState, entryReplicaIndex));
    KeyValueHandler kvHandler = handlerWithVolume.getHandler();

    assertEquals(ContainerProtos.Result.CLOSED_CONTAINER_IO, kvHandler.handleCreateContainer(
        createContainerRequest(kvHandler.getDatanodeId(), containerID), null, RATIS).getResult());
    assertNull(handlerWithVolume.getContainerSet().getContainer(containerID));
    assertFalse(containerDirExists(handlerWithVolume, containerID));
    assertWitnessEntry(containerID, entryState, entryReplicaIndex);
  }

  /**
   * A RECOVERING create is not subject to the witnessed entry: it re-adds a deleted container with its replica index,
   * and deleting it again leaves a DELETED entry.
   */
  @Test
  public void testRecoveringCreateAfterDeleteIsAllowed() throws Exception {
    final long containerID = 1L;
    HandlerWithVolumeSet handlerWithVolume = createHandlerWithWitnessTable();
    KeyValueHandler kvHandler = handlerWithVolume.getHandler();
    ContainerSet containerSet = handlerWithVolume.getContainerSet();
    ContainerCommandRequestProto createRequest = createContainerRequest(kvHandler.getDatanodeId(), containerID);
    assertEquals(ContainerProtos.Result.SUCCESS,
        kvHandler.handleCreateContainer(createRequest, null, RATIS).getResult());
    kvHandler.deleteContainer(containerSet.getContainer(containerID), true);

    ContainerCommandRequestProto.Builder recoveringRequest = createRequest.toBuilder();
    recoveringRequest.getCreateContainerBuilder().setState(State.RECOVERING).setReplicaIndex(4);
    assertEquals(ContainerProtos.Result.SUCCESS,
        kvHandler.handleCreateContainer(recoveringRequest.build(), null, ReplicationType.EC).getResult());
    Container<?> container = containerSet.getContainer(containerID);
    assertNotNull(container);
    assertTrue(containerDirExists(handlerWithVolume, containerID));
    assertEquals(4, container.getContainerData().getReplicaIndex());
    assertEquals(4, witnessTable.get(ContainerID.valueOf(containerID)).getReplicaIndex());

    kvHandler.deleteContainer(container, true);
    assertNull(containerSet.getContainer(containerID));
    assertWitnessEntry(containerID, State.DELETED, -1);
  }

  /**
   * An ordinary create is refused, and leaves nothing behind, when the witnessed entry cannot be read.
   */
  @Test
  public void testCreateIsRefusedWhenWitnessedEntryCannotBeRead() throws Exception {
    final long containerID = 1L;
    HandlerWithVolumeSet handlerWithVolume = createHandlerWithWitnessTable();
    KeyValueHandler kvHandler = handlerWithVolume.getHandler();
    failWitnessGet.set(true);

    assertEquals(ContainerProtos.Result.IO_EXCEPTION, kvHandler.handleCreateContainer(
        createContainerRequest(kvHandler.getDatanodeId(), containerID), null, RATIS).getResult());
    assertNull(handlerWithVolume.getContainerSet().getContainer(containerID));
    assertFalse(containerDirExists(handlerWithVolume, containerID));
  }

  /**
   * A delete whose DELETED entry cannot be written fails, and the cause names the witnessed container DB. The replica
   * stays in the container set, marked deleted on disk. The delete succeeds when it is sent again.
   */
  @Test
  public void testDeleteFailsWhenWitnessedEntryCannotBeWritten() throws Exception {
    final long containerID = 1L;
    HandlerWithVolumeSet handlerWithVolume = createHandlerWithWitnessTable();
    KeyValueHandler kvHandler = handlerWithVolume.getHandler();
    ContainerSet containerSet = handlerWithVolume.getContainerSet();
    assertEquals(ContainerProtos.Result.SUCCESS, kvHandler.handleCreateContainer(
        createContainerRequest(kvHandler.getDatanodeId(), containerID), null, RATIS).getResult());
    Container<?> container = containerSet.getContainer(containerID);
    assertNotNull(container);

    failWitnessPut.set(true);
    StorageContainerException e = assertThrows(StorageContainerException.class,
        () -> kvHandler.deleteContainer(container, true));
    assertEquals(ContainerProtos.Result.CONTAINER_INTERNAL_ERROR, e.getResult());
    assertThat(e.getMessage()).contains("Failed to delete container");
    assertThat(e.getCause()).hasMessageContaining("witnessed container DB");
    assertSame(container, containerSet.getContainer(containerID));
    assertEquals(State.DELETED, container.getContainerState());
    assertTrue(containerDirExists(handlerWithVolume, containerID));

    failWitnessPut.set(false);
    kvHandler.deleteContainer(container, true);
    assertNull(containerSet.getContainer(containerID));
    assertWitnessEntry(containerID, State.DELETED, -1);
  }

  private static Answer<Object> failWhen(AtomicBoolean fail) {
    return invocation -> {
      if (fail.get()) {
        throw new RocksDatabaseException("injected");
      }
      return invocation.callRealMethod();
    };
  }

  /**
   * Creates a handler over a real volume whose witnessed container table is {@link #witnessTable}. Reads and writes of
   * the table fail while {@link #failWitnessGet} or {@link #failWitnessPut} is set.
   */
  private HandlerWithVolumeSet createHandlerWithWitnessTable() throws IOException {
    witnessTable = spy(new InMemoryTestTable<ContainerID, ContainerCreateInfo>());
    doAnswer(failWhen(failWitnessGet)).when(witnessTable).get(any());
    doAnswer(failWhen(failWitnessPut)).when(witnessTable).put(any(), any());
    WitnessedContainerMetadataStore store = mock(WitnessedContainerMetadataStore.class);
    when(store.getContainerCreateInfoTable()).thenReturn(witnessTable);
    return createKeyValueHandlerWithVolumeSet(tempDir, null, newContainerSet(1000, store));
  }

  private void assertWitnessEntry(long containerID, State state, int replicaIndex) {
    ContainerCreateInfo entry = witnessTable.get(ContainerID.valueOf(containerID));
    assertNotNull(entry, "no witnessed entry for container " + containerID);
    assertEquals(state, entry.getState());
    assertEquals(replicaIndex, entry.getReplicaIndex());
  }

  private static boolean containerDirExists(HandlerWithVolumeSet handlerWithVolume, long containerID) {
    return handlerWithVolume.getVolumeSet().getVolumesList().stream()
        .map(volume -> ((HddsVolume) volume).getHddsRootDir().toString())
        .anyMatch(root -> new File(KeyValueContainerLocationUtil.getBaseContainerLocation(
            root, CLUSTER_ID, containerID)).exists());
  }

  /**
   * Tests that deleting a container decrements the cached used space of its volume.
   */
  @Test
  public void testDeleteDecrementsVolumeUsedSpace() throws IOException {
    final long containerID = 1;
    final String clusterId = UUID.randomUUID().toString();
    final String datanodeId = UUID.randomUUID().toString();
    final ContainerSet containerSet = newContainerSet();
    final MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);
    final HddsVolume hddsVolume = mock(HddsVolume.class);
    when(hddsVolume.getDeletedContainerDir()).thenReturn(new File(""));

    conf = new OzoneConfiguration();
    final ContainerMetrics metrics = ContainerMetrics.create(conf);
    final AtomicInteger icrReceived = new AtomicInteger(0);
    final long containerBytesUsed = 1024 * 1024;

    // We're testing KeyValueHandler in this test, all the other objects are mocked
    final KeyValueHandler kvHandler = new KeyValueHandler(conf,
        datanodeId, containerSet, volumeSet, metrics,
        c -> icrReceived.incrementAndGet(), new ContainerChecksumTreeManager(conf));
    kvHandler.setClusterID(clusterId);

    // Setup ContainerData and Container mocks
    KeyValueContainerData containerData = mock(KeyValueContainerData.class);
    when(containerData.getContainerID()).thenReturn(containerID);
    when(containerData.getVolume()).thenReturn(hddsVolume);
    when(containerData.getBytesUsed()).thenReturn(containerBytesUsed);
    when(containerData.getState()).thenReturn(ContainerProtos.ContainerDataProto.State.CLOSED);
    when(containerData.isOpen()).thenReturn(false);
    when(containerData.getLayoutVersion()).thenReturn(ContainerLayoutVersion.FILE_PER_BLOCK);
    when(containerData.getDbFile()).thenReturn(new File(tempDir.toFile(), "dummy.db"));
    when(containerData.getContainerPath()).thenReturn(tempDir.toString());
    when(containerData.getMetadataPath()).thenReturn(tempDir.toString());

    KeyValueContainer container = mock(KeyValueContainer.class);
    when(container.getContainerData()).thenReturn(containerData);
    when(container.hasBlocks()).thenReturn(true);

    containerSet.addContainer(container);
    assertNotNull(containerSet.getContainer(containerID));

    // This is the method we're testing. It should decrement used space in the volume when deleting this container
    kvHandler.deleteContainer(container, true);
    assertNull(containerSet.getContainer(containerID));

    // Verify ICR was sent (once for delete)
    assertEquals(1, icrReceived.get(), "ICR should be sent for delete");
    verify(container, times(1)).delete();
    // Verify decrementUsedSpace was called with the correct amount
    verify(hddsVolume, times(1)).decrementUsedSpace(eq(containerBytesUsed));
  }

  @ContainerLayoutTestInfo.ContainerTest
  public void testContainerChecksumInvocation(ContainerLayoutVersion layoutVersion) throws Exception {
    conf = new OzoneConfiguration();

    KeyValueContainerData data = new KeyValueContainerData(123L, layoutVersion, GB,
        PipelineID.randomId().toString(), randomDatanodeDetails().getUuidString());
    data.setMetadataPath(tempDir.toString());
    data.setDbFile(dbFile.toFile());

    Container container = new KeyValueContainer(data, conf);
    createBlockMetaData(data, 5, 3);
    ContainerSet containerSet = newContainerSet();
    containerSet.addContainer(container);

    // Allows checking the invocation count of the lambda.
    AtomicInteger icrCount = new AtomicInteger(0);
    IncrementalReportSender<Container> icrSender = c -> {
      // Check that the ICR contains expected info about the container.
      ContainerReplicaProto report = c.getContainerReport();
      long reportedID = report.getContainerID();
      Assertions.assertEquals(container.getContainerData().getContainerID(), reportedID);

      long reportDataChecksum = report.getDataChecksum();
      assertNotEquals(0, reportDataChecksum,
          "Container report should have populated the checksum field with a non-zero value.");
      icrCount.incrementAndGet();
    };

    KeyValueHandler keyValueHandler = new KeyValueHandler(conf, randomDatanodeDetails().getUuidString(), containerSet,
        mock(MutableVolumeSet.class), mock(ContainerMetrics.class), icrSender, new ContainerChecksumTreeManager(conf));

    Assertions.assertEquals(0, icrCount.get());
    // This should trigger container report validation in the ICR handler above.
    DNContainerOperationClient mockDnClient = mock(DNContainerOperationClient.class);
    DatanodeDetails peer1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails peer2 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails peer3 = MockDatanodeDetails.randomDatanodeDetails();
    when(mockDnClient.getContainerChecksumInfo(anyLong(), any())).thenReturn(null);
    keyValueHandler.reconcileContainer(mockDnClient, container, Sets.newHashSet(peer1, peer2, peer3));
    // Make sure all the replicas are used for reconciliation.
    Mockito.verify(mockDnClient, atMostOnce()).getContainerChecksumInfo(anyLong(), eq(peer1));
    Mockito.verify(mockDnClient, atMostOnce()).getContainerChecksumInfo(anyLong(), eq(peer2));
    Mockito.verify(mockDnClient, atMostOnce()).getContainerChecksumInfo(anyLong(), eq(peer3));
    Assertions.assertEquals(1, icrCount.get());
  }

  @ParameterizedTest
  @EnumSource(value = ContainerLayoutVersion.class, names = {"FILE_PER_CHUNK", "FILE_PER_BLOCK"})
  public void testDeleteUnreferencedPreservesOtherBlocks(ContainerLayoutVersion layoutVersion) throws Exception {
    KeyValueHandler keyValueHandler = new KeyValueHandler(conf,
        DATANODE_UUID, newContainerSet(), mock(MutableVolumeSet.class),
        mock(ContainerMetrics.class), c -> { },
        new ContainerChecksumTreeManager(conf));
    Path chunkDir = Files.createDirectory(tempDir.resolve("chunks"));
    Path target = Files.createFile(chunkDir.resolve(getUnreferencedChunkName(layoutVersion, 1L)));
    String otherFileName = layoutVersion == ContainerLayoutVersion.FILE_PER_BLOCK
        ? "1.block.extra" : getUnreferencedChunkName(layoutVersion, 2L);
    Path other = Files.createFile(chunkDir.resolve(otherFileName));
    KeyValueContainer container = createContainerWithChunksPath(layoutVersion, chunkDir);

    keyValueHandler.deleteUnreferenced(container, 1L);

    assertFalse(Files.exists(target));
    assertTrue(Files.exists(other));

    keyValueHandler.deleteUnreferenced(container, 1L);

    assertTrue(Files.exists(other));
  }

  @ContainerLayoutTestInfo.ContainerTest
  public void testDeleteUnreferencedFailsWhenChunkDirCannotBeListed(
      ContainerLayoutVersion layoutVersion) throws Exception {
    KeyValueHandler keyValueHandler = new KeyValueHandler(conf,
        DATANODE_UUID, newContainerSet(), mock(MutableVolumeSet.class),
        mock(ContainerMetrics.class), c -> { },
        new ContainerChecksumTreeManager(conf));
    KeyValueContainer container = createContainerWithChunksPath(layoutVersion,
        Files.createFile(tempDir.resolve("chunks-file")));

    IOException exception = Assertions.assertThrows(IOException.class,
        () -> keyValueHandler.deleteUnreferenced(container, 1L));

    assertThat(exception)
        .hasMessageContaining("Failed to list chunks under")
        .hasMessageContaining("for unreferenced block 1")
        .hasMessageContaining("in container " + DUMMY_CONTAINER_ID);
  }

  @ContainerLayoutTestInfo.ContainerTest
  public void testDeleteUnreferencedFailsWhenFileDeletionFails(
      ContainerLayoutVersion layoutVersion) throws Exception {
    FailingUnreferencedDeleteKeyValueHandler keyValueHandler =
        new FailingUnreferencedDeleteKeyValueHandler(conf);
    Path chunkDir = Files.createDirectory(tempDir.resolve("chunks"));
    Path chunkFile = Files.createFile(chunkDir.resolve(
        getUnreferencedChunkName(layoutVersion, 1L)));
    KeyValueContainer container =
        createContainerWithChunksPath(layoutVersion, chunkDir);

    IOException exception = Assertions.assertThrows(IOException.class,
        () -> keyValueHandler.deleteUnreferenced(container, 1L));

    assertThat(exception)
        .hasMessageContaining("Failed to delete unreferenced chunk/block")
        .hasMessageContaining(chunkFile.toString())
        .hasMessageContaining("in container " + DUMMY_CONTAINER_ID);
    assertTrue(Files.exists(chunkFile));
  }

  @ContainerLayoutTestInfo.ContainerTest
  public void testUpdateContainerChecksum(ContainerLayoutVersion layoutVersion) throws Exception {
    conf = new OzoneConfiguration();
    KeyValueContainerData data = new KeyValueContainerData(123L, layoutVersion, GB,
        PipelineID.randomId().toString(), randomDatanodeDetails().getUuidString());
    data.setMetadataPath(tempDir.toString());
    data.setDbFile(dbFile.toFile());
    KeyValueContainer container = new KeyValueContainer(data, conf);
    KeyValueContainerData containerData = container.getContainerData();
    ContainerSet containerSet = ContainerImplTestUtils.newContainerSet();
    containerSet.addContainer(container);

    // Allows checking the invocation count of the lambda.
    AtomicInteger icrCount = new AtomicInteger(0);
    ContainerMerkleTreeWriter treeWriter = buildTestTree(conf);
    final long updatedDataChecksum = treeWriter.toProto().getDataChecksum();
    IncrementalReportSender<Container> icrSender = c -> {
      // Check that the ICR contains expected info about the container.
      ContainerReplicaProto report = c.getContainerReport();
      long reportedID = report.getContainerID();
      Assertions.assertEquals(containerData.getContainerID(), reportedID);

      assertEquals(updatedDataChecksum, report.getDataChecksum());
      icrCount.incrementAndGet();
    };

    ContainerChecksumTreeManager checksumManager = new ContainerChecksumTreeManager(conf);
    KeyValueHandler keyValueHandler = new KeyValueHandler(conf, randomDatanodeDetails().getUuidString(), containerSet,
        mock(MutableVolumeSet.class), mock(ContainerMetrics.class), icrSender, checksumManager);


    // Initially, container should have no checksum information.
    assertEquals(0, containerData.getDataChecksum());
    assertFalse(checksumManager.read(containerData).hasContainerMerkleTree());
    assertFalse(ContainerChecksumTreeManager.getContainerChecksumFile(containerData).exists());
    assertEquals(0, icrCount.get());

    // Update container with checksum information.
    keyValueHandler.updateContainerChecksum(container, treeWriter);
    // Check ICR sent. The ICR sender verifies that the expected checksum is present in the report.
    assertEquals(1, icrCount.get());
    // Check all data checksums are updated correctly.
    verifyAllDataChecksumsMatch(containerData, conf);
    // Check disk content.
    ContainerProtos.ContainerChecksumInfo checksumInfo = checksumManager.read(containerData);
    assertTreesSortedAndMatch(treeWriter.toProto(), checksumInfo.getContainerMerkleTree());
  }

  @Test
  public void testGetContainerChecksumInfoOnInvalidContainerStates() {
    when(handler.handleGetContainerChecksumInfo(any(), any())).thenCallRealMethod();

    // Only mock what is necessary for the request to fail. This test does not cover allowed states.
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData containerData = mock(KeyValueContainerData.class);
    when(container.getContainerData()).thenReturn(containerData);

    ContainerCommandRequestProto request = mock(ContainerCommandRequestProto.class);
    when(request.hasGetContainerChecksumInfo()).thenReturn(true);
    when(request.getCmdType()).thenReturn(ContainerProtos.Type.GetContainerChecksumInfo);
    when(request.getTraceID()).thenReturn("123");

    Set<State> disallowedStates = EnumSet.allOf(State.class);
    disallowedStates.removeAll(EnumSet.of(CLOSED, QUASI_CLOSED, UNHEALTHY));

    for (State state : disallowedStates) {
      when(containerData.getState()).thenReturn(state);
      ContainerProtos.ContainerCommandResponseProto response = handler.handleGetContainerChecksumInfo(request,
          container);
      assertNotNull(response);
      assertEquals(ContainerProtos.Result.UNCLOSED_CONTAINER_IO, response.getResult());
      assertTrue(response.getMessage().contains(state.toString()), "Response message did not contain the container " +
          "state " + state);
    }
  }

  @Test
  public void testDeleteContainerTimeout() throws IOException {
    final String testDir = tempDir.toString();
    final long containerID = 1L;
    final String clusterId = UUID.randomUUID().toString();
    final String datanodeId = UUID.randomUUID().toString();
    conf = new OzoneConfiguration();
    final ContainerSet containerSet = newContainerSet();
    final MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);
    final Clock clock = mock(Clock.class);
    long startTime = Time.monotonicNow();

    DatanodeConfiguration dnConf = conf.getObject(DatanodeConfiguration.class);
    when(clock.millis())
        .thenReturn(startTime)
        .thenReturn(startTime + dnConf.getDeleteContainerTimeoutMs() + 1);

    HddsVolume hddsVolume = new HddsVolume.Builder(testDir).conf(conf)
        .clusterID(clusterId).datanodeUuid(datanodeId)
        .volumeSet(volumeSet)
        .build();
    hddsVolume.format(clusterId);
    hddsVolume.createWorkingDir(clusterId, null);
    hddsVolume.createTmpDirs(clusterId);

    when(volumeSet.getVolumesList())
        .thenReturn(Collections.singletonList(hddsVolume));

    List<HddsVolume> hddsVolumeList = StorageVolumeUtil
        .getHddsVolumesList(volumeSet.getVolumesList());

    assertEquals(1, hddsVolumeList.size());

    final ContainerMetrics metrics = ContainerMetrics.create(conf);

    final AtomicInteger icrReceived = new AtomicInteger(0);

    final KeyValueHandler kvHandler = new KeyValueHandler(conf,
        datanodeId, containerSet, volumeSet, null, metrics,
        c -> icrReceived.incrementAndGet(), clock, new ContainerChecksumTreeManager(conf), null);
    kvHandler.setClusterID(clusterId);

    final ContainerCommandRequestProto createContainer =
        createContainerRequest(datanodeId, containerID);
    kvHandler.handleCreateContainer(createContainer, null, RATIS);
    assertEquals(1, icrReceived.get());
    assertNotNull(containerSet.getContainer(containerID));

    // The delete should not have gone through due to the mocked clock. The implementation calls the clock twice:
    // Once at the start of the method prior to taking the lock, when the clock will return the start time of the test.
    // On the second call to the clock, where the implementation checks if the timeout has expired, the clock will
    // return start_time + timeout + 1. This will cause the delete to timeout and the container will not be deleted.
    kvHandler.deleteContainer(containerSet.getContainer(containerID), true);
    assertEquals(1, icrReceived.get());
    assertNotNull(containerSet.getContainer(containerID));

    // Delete the container normally, and it should go through. At this stage all calls to the clock mock will return
    // the same value, indicating no delay to the delete operation will succeed.
    kvHandler.deleteContainer(containerSet.getContainer(containerID), true);
    assertEquals(2, icrReceived.get());
    assertNull(containerSet.getContainer(containerID));
  }

  /**
   * Test to verify that immediate ICRs are sent when container state changes,
   * and deferred ICRs are sent when closing a container without a state change.
   */
  @ContainerLayoutTestInfo.ContainerTest
  public void testICRsOnContainerClose(ContainerLayoutVersion containerLayoutVersion) throws Exception {
    final long containerID = 1L;
    final ContainerSet containerSet = newContainerSet();
    final MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);

    KeyValueContainerData containerData = new KeyValueContainerData(
        containerID, containerLayoutVersion, (long) StorageUnit.GB.toBytes(1),
        UUID.randomUUID().toString(), DATANODE_UUID);

    HddsVolume hddsVolume = new HddsVolume.Builder(tempDir.toString()).conf(conf)
        .clusterID(CLUSTER_ID).datanodeUuid(DATANODE_UUID)
        .volumeSet(volumeSet)
        .build();
    hddsVolume.format(CLUSTER_ID);
    hddsVolume.createWorkingDir(CLUSTER_ID, null);
    hddsVolume.createTmpDirs(CLUSTER_ID);

    when(volumeSet.getVolumesList()).thenReturn(Collections.singletonList(hddsVolume));
    when(volumeSet.getFailedVolumesList()).thenReturn(Collections.emptyList());

    IncrementalReportSender<Container> mockIcrSender = mock(IncrementalReportSender.class);

    KeyValueHandler kvHandler = new KeyValueHandler(conf,
        DATANODE_UUID, containerSet, volumeSet, ContainerMetrics.create(conf),
        mockIcrSender, new ContainerChecksumTreeManager(conf));
    kvHandler.setClusterID(CLUSTER_ID);

    try {
      // markContainerForClose - OPEN -> CLOSING (should send immediate ICR)
      containerData.setState(ContainerProtos.ContainerDataProto.State.OPEN);
      KeyValueContainer container = new KeyValueContainer(containerData, conf);
      container.create(volumeSet, new RoundRobinVolumeChoosingPolicy(), CLUSTER_ID);
      containerSet.addContainer(container);

      kvHandler.markContainerForClose(container);
      verify(mockIcrSender, times(1)).send(any(Container.class)); // Immediate ICR
      verify(mockIcrSender, times(0)).sendDeferred(any(Container.class)); // No deferred ICR
      assertEquals(ContainerProtos.ContainerDataProto.State.CLOSING, container.getContainerState());

      // markContainerForClose - CLOSING -> CLOSING (should send deferred ICR)
      reset(mockIcrSender);
      kvHandler.markContainerForClose(container);

      verify(mockIcrSender, times(0)).send(any(Container.class)); // No immediate ICR
      verify(mockIcrSender, times(1)).sendDeferred(any(Container.class)); // Deferred ICR
      assertEquals(ContainerProtos.ContainerDataProto.State.CLOSING, container.getContainerState());

      // closeContainer - CLOSING -> CLOSED (should send immediate ICR)
      reset(mockIcrSender);
      kvHandler.closeContainer(container);

      verify(mockIcrSender, times(1)).send(any(Container.class));         // Immediate ICR
      verify(mockIcrSender, times(0)).sendDeferred(any(Container.class)); // No deferred ICR
      assertEquals(ContainerProtos.ContainerDataProto.State.CLOSED, container.getContainerState());

      // closeContainer - CLOSED -> CLOSED (should return, no ICR)
      reset(mockIcrSender);
      kvHandler.closeContainer(container);

      verify(mockIcrSender, times(0)).send(any(Container.class));         // No immediate ICR
      verify(mockIcrSender, times(0)).sendDeferred(any(Container.class)); // No deferred ICR
      assertEquals(ContainerProtos.ContainerDataProto.State.CLOSED, container.getContainerState());
    } finally {
      FileUtils.deleteDirectory(tempDir.toFile());
    }
  }

  @Test
  public void testCreateContainerReleasesSpaceOnUncheckedFailure() throws Exception {
    final long containerID = 1L;
    HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(tempDir);
    HddsVolume hddsVolume = (HddsVolume) handlerWithVolume.getVolumeSet().getVolumesList().get(0);
    hddsVolume.setDbParentDir(null);
    String datanodeId = handlerWithVolume.getHandler().getDatanodeId();

    ContainerCommandResponseProto response = handlerWithVolume.getHandler().handle(
        createContainerRequest(datanodeId, containerID), null, null);

    assertEquals(CONTAINER_INTERNAL_ERROR, response.getResult());
    assertThat(response.getMessage()).contains("dbParentDir == null");
    assertEquals(0, hddsVolume.getCommittedBytes());
    assertNull(handlerWithVolume.getContainerSet().getContainer(containerID));
  }

  @Test
  public void testCreateContainerKeepsSpaceOfCreatedContainer() throws Exception {
    final long containerID = 1L;
    HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(tempDir);
    HddsVolume hddsVolume = (HddsVolume) handlerWithVolume.getVolumeSet().getVolumesList().get(0);
    String datanodeId = handlerWithVolume.getHandler().getDatanodeId();
    KeyValueHandler kvHandler = handlerWithVolume.getHandler();

    ContainerCommandResponseProto response =
        kvHandler.handleCreateContainer(createContainerRequest(datanodeId, containerID), null, RATIS);
    assertEquals(ContainerProtos.Result.SUCCESS, response.getResult());
    KeyValueContainer container =
        (KeyValueContainer) handlerWithVolume.getContainerSet().getContainer(containerID);
    assertNotNull(container);
    assertEquals(maxContainerSize, hddsVolume.getCommittedBytes());
    assertTrue(container.getContainerData().isCommittedSpace());

    long committedAfterFirst = hddsVolume.getCommittedBytes();
    ContainerCommandResponseProto response2 =
        kvHandler.handleCreateContainer(createContainerRequest(datanodeId, containerID), null, RATIS);
    assertEquals(ContainerProtos.Result.SUCCESS, response2.getResult());
    assertEquals(committedAfterFirst, hddsVolume.getCommittedBytes());
    assertTrue(container.getContainerData().isCommittedSpace());
  }

  private static ContainerCommandRequestProto createContainerRequest(
      String datanodeId, long containerID) {
    return ContainerCommandRequestProto.newBuilder()
        .setCmdType(ContainerProtos.Type.CreateContainer)
        .setDatanodeUuid(datanodeId).setCreateContainer(
            ContainerProtos.CreateContainerRequestProto.newBuilder()
                .setContainerType(ContainerType.KeyValueContainer).build())
        .setContainerID(containerID).setPipelineID(UUID.randomUUID().toString())
        .build();
  }

  private HandlerWithVolumeSet createKeyValueHandler(Path path) throws IOException {
    return createKeyValueHandler(path, newContainerSet());
  }

  private HandlerWithVolumeSet createKeyValueHandler(Path path, ContainerSet containerSet) throws IOException {
    final MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);

    HddsVolume hddsVolume = new HddsVolume.Builder(path.toString()).conf(conf)
        .clusterID(CLUSTER_ID).datanodeUuid(DATANODE_UUID)
        .volumeSet(volumeSet)
        .build();
    hddsVolume.format(CLUSTER_ID);
    hddsVolume.createWorkingDir(CLUSTER_ID, null);
    hddsVolume.createTmpDirs(CLUSTER_ID);
    when(volumeSet.getVolumesList()).thenReturn(Collections.singletonList(hddsVolume));
    final KeyValueHandler kvHandler = ContainerTestUtils.getKeyValueHandler(conf,
        DATANODE_UUID, containerSet, volumeSet);
    kvHandler.setClusterID(CLUSTER_ID);
    // Clean up metrics for next tests.
    hddsVolume.getVolumeInfoStats().unregister();
    hddsVolume.getVolumeIOStats().unregister();
    ContainerMetrics.remove();

    // Register the on-demand container scanner with the container set used by the KeyValueHandler.
    ContainerController controller = new ContainerController(containerSet,
        Collections.singletonMap(ContainerType.KeyValueContainer, kvHandler));
    OnDemandContainerScanner onDemandScanner = new OnDemandContainerScanner(
        conf.getObject(ContainerScannerConfiguration.class), controller);
    containerSet.registerOnDemandScanner(onDemandScanner);

    return new HandlerWithVolumeSet(kvHandler, volumeSet, containerSet);
  }

  /**
   * EC/standalone writes reach the datanode with a null DispatcherContext, so KeyValueHandler
   * fabricates one. Verify the client-supplied write pipeline version is carried onto that
   * context for WriteChunk.
   */
  @Test
  public void testWriteChunkCarriesWritePipelineVersionForEc() throws Exception {
    Path testDir = Files.createTempDirectory("testWriteChunkEcVersion");
    conf.set(OZONE_SCM_CONTAINER_LAYOUT_KEY, ContainerLayoutVersion.FILE_PER_BLOCK.name());
    HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(testDir);
    KeyValueHandler kvHandler = handlerWithVolume.getHandler();

    long containerID = ContainerTestHelper.getTestContainerID();
    KeyValueContainer container = createOpenContainer(containerID,
        handlerWithVolume.getVolumeSet(), handlerWithVolume.getContainerSet());
    ChunkManager spyChunkManager = spyChunkManager(kvHandler);

    BlockID blockID = ContainerTestHelper.getTestBlockID(containerID);
    ContainerCommandRequestProto request = ContainerTestHelper
        .getWriteChunkRequest(MockPipeline.createSingleNodePipeline(), blockID, 1024)
        .toBuilder()
        .setWritePipelineVersion(HDDSVersion.ZDU.serialize())
        .build();

    kvHandler.handleWriteChunk(request, container, null);

    ArgumentCaptor<DispatcherContext> captor = ArgumentCaptor.forClass(DispatcherContext.class);
    verify(spyChunkManager).writeChunk(eq(container), any(), any(), any(ChunkBuffer.class), captor.capture());
    assertEquals(HDDSVersion.ZDU, captor.getValue().getWriteVersion());
  }

  /**
   * Same as {@link #testWriteChunkCarriesWritePipelineVersionForEc()} but for PutSmallFile.
   */
  @Test
  public void testPutSmallFileCarriesWritePipelineVersionForEc() throws Exception {
    Path testDir = Files.createTempDirectory("testPutSmallFileEcVersion");
    conf.set(OZONE_SCM_CONTAINER_LAYOUT_KEY, ContainerLayoutVersion.FILE_PER_BLOCK.name());
    HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(testDir);
    KeyValueHandler kvHandler = handlerWithVolume.getHandler();

    long containerID = ContainerTestHelper.getTestContainerID();
    KeyValueContainer container = createOpenContainer(containerID,
        handlerWithVolume.getVolumeSet(), handlerWithVolume.getContainerSet());
    ChunkManager spyChunkManager = spyChunkManager(kvHandler);

    BlockID blockID = ContainerTestHelper.getTestBlockID(containerID);
    ContainerCommandRequestProto request = ContainerTestHelper
        .getWriteSmallFileRequest(MockPipeline.createSingleNodePipeline(), blockID, 1024)
        .toBuilder()
        .setWritePipelineVersion(HDDSVersion.ZDU.serialize())
        .build();

    kvHandler.handlePutSmallFile(request, container, null);

    ArgumentCaptor<DispatcherContext> captor = ArgumentCaptor.forClass(DispatcherContext.class);
    verify(spyChunkManager).writeChunk(eq(container), any(), any(), any(ChunkBuffer.class), captor.capture());
    assertEquals(HDDSVersion.ZDU, captor.getValue().getWriteVersion());
  }

  private static ChunkManager spyChunkManager(KeyValueHandler kvHandler) throws Exception {
    Field field = KeyValueHandler.class.getDeclaredField("chunkManager");
    field.setAccessible(true);
    ChunkManager spy = spy((ChunkManager) field.get(kvHandler));
    field.set(kvHandler, spy);
    return spy;
  }

  private KeyValueContainer createOpenContainer(long containerID,
      MutableVolumeSet volumeSet, ContainerSet containerSet) throws IOException {
    KeyValueContainerData containerData = new KeyValueContainerData(
        containerID, ContainerLayoutVersion.FILE_PER_BLOCK,
        (long) StorageUnit.GB.toBytes(1), UUID.randomUUID().toString(), DATANODE_UUID);
    KeyValueContainer container = new KeyValueContainer(containerData, conf);
    container.create(volumeSet, new RoundRobinVolumeChoosingPolicy(), CLUSTER_ID);
    containerSet.addContainer(container);
    return container;
  }

  private static class HandlerWithVolumeSet {
    private final KeyValueHandler handler;
    private final MutableVolumeSet volumeSet;
    private final ContainerSet containerSet;
    private final ContainerMetrics containerMetrics;

    HandlerWithVolumeSet(KeyValueHandler handler, MutableVolumeSet volumeSet, ContainerSet containerSet) {
      this(handler, volumeSet, containerSet, null);
    }

    HandlerWithVolumeSet(KeyValueHandler handler, MutableVolumeSet volumeSet,
        ContainerSet containerSet, ContainerMetrics containerMetrics) {
      this.handler = handler;
      this.volumeSet = volumeSet;
      this.containerSet = containerSet;
      this.containerMetrics = containerMetrics;
    }

    KeyValueHandler getHandler() {
      return handler;
    }

    MutableVolumeSet getVolumeSet() {
      return volumeSet;
    }

    ContainerSet getContainerSet() {
      return containerSet;
    }

    ContainerMetrics getContainerMetrics() {
      return containerMetrics;
    }
  }

  private HandlerWithVolumeSet createKeyValueHandlerWithVolumeSet(Path path) throws IOException {
    return createKeyValueHandlerWithVolumeSet(path, null);
  }

  private HandlerWithVolumeSet createKeyValueHandlerWithVolumeSet(Path path, OzoneContainer ozoneContainer)
      throws IOException {
    return createKeyValueHandlerWithVolumeSet(path, ozoneContainer, newContainerSet());
  }

  private HandlerWithVolumeSet createKeyValueHandlerWithVolumeSet(
      Path path, OzoneContainer ozoneContainer, ContainerSet containerSet) throws IOException {
    ContainerMetrics.remove();
    final MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);
    final ContainerMetrics containerMetrics = ContainerMetrics.create(conf);

    HddsVolume hddsVolume = new HddsVolume.Builder(path.toString()).conf(conf)
        .clusterID(CLUSTER_ID).datanodeUuid(DATANODE_UUID)
        .volumeSet(volumeSet)
        .build();
    hddsVolume.format(CLUSTER_ID);
    hddsVolume.createWorkingDir(CLUSTER_ID, null);
    hddsVolume.createTmpDirs(CLUSTER_ID);
    when(volumeSet.getVolumesList()).thenReturn(Collections.singletonList(hddsVolume));

    final KeyValueHandler kvHandler = ContainerTestUtils.getKeyValueHandler(conf,
        DATANODE_UUID, containerSet, volumeSet, containerMetrics,
        new ContainerChecksumTreeManager(conf), ozoneContainer);
    kvHandler.setClusterID(CLUSTER_ID);
    hddsVolume.getVolumeInfoStats().unregister();
    hddsVolume.getVolumeIOStats().unregister();

    ContainerController controller = new ContainerController(containerSet,
        Collections.singletonMap(ContainerType.KeyValueContainer, kvHandler));
    OnDemandContainerScanner onDemandScanner = new OnDemandContainerScanner(
        conf.getObject(ContainerScannerConfiguration.class), controller);
    containerSet.registerOnDemandScanner(onDemandScanner);

    return new HandlerWithVolumeSet(kvHandler, volumeSet, containerSet, containerMetrics);
  }

  private HddsDispatcher createGetBlockDispatcher(HandlerWithVolumeSet handlerWithVolume) throws IOException {
    DatanodeDetails datanodeDetails =
        MockDatanodeDetails.createDatanodeDetails(DatanodeID.fromUuidString(DATANODE_UUID));
    StateContext context = ContainerTestUtils.getMockContext(datanodeDetails, conf);
    HashMap<ContainerType, Handler> handlers = new HashMap<>();
    handlers.put(ContainerType.KeyValueContainer, handlerWithVolume.getHandler());
    return new HddsDispatcher(conf, handlerWithVolume.getContainerSet(), handlerWithVolume.getVolumeSet(), handlers,
        context, handlerWithVolume.getContainerMetrics(), null);
  }

  private void writeTestBlockForGetBlock(
      KeyValueHandler kvHandler, KeyValueContainer container, BlockID blockID) throws IOException {
    BlockData blockData = new BlockData(blockID);
    ChunkInfo chunkInfo = new ChunkInfo("chunk1", 0, GET_BLOCK_TEST_CHUNK_LEN);
    blockData.addChunk(chunkInfo.getProtoBufMessage());
    kvHandler.getBlockManager().putBlock(container, blockData);
    ChunkBuffer data = ChunkBuffer.wrap(ByteBuffer.allocate(GET_BLOCK_TEST_CHUNK_LEN));
    kvHandler.getChunkManager().writeChunk(container, blockID, chunkInfo, data,
        DispatcherContext.getHandleWriteChunk());
  }

  private static ContainerCommandRequestProto newGetBlockRequest(
      long containerID, BlockID blockID, boolean requestShortCircuitAccess) {
    ContainerProtos.GetBlockRequestProto.Builder getBlock = ContainerProtos.GetBlockRequestProto.newBuilder()
        .setBlockID(blockID.getDatanodeBlockIDProtobuf());
    if (requestShortCircuitAccess) {
      getBlock.setRequestShortCircuitAccess(true);
    }
    return ContainerCommandRequestProto.newBuilder()
        .setCmdType(ContainerProtos.Type.GetBlock)
        .setContainerID(containerID)
        .setDatanodeUuid(DATANODE_UUID)
        .setGetBlock(getBlock)
        .build();
  }

  private static OzoneContainer mockOzoneContainerWithSCDomainSocket() {
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    XceiverServerSpi domainSocketServer = mock(XceiverServerSpi.class);
    when(ozoneContainer.getReadDomainSocketChannel()).thenReturn(domainSocketServer);
    when(domainSocketServer.isStarted()).thenReturn(true);
    return ozoneContainer;
  }

  @Test
  public void testGetBlockMetrics() throws Exception {
    Path testDir = Files.createTempDirectory("testGetBlockMetrics");
    try {
      conf.set(OZONE_SCM_CONTAINER_LAYOUT_KEY, ContainerLayoutVersion.FILE_PER_BLOCK.name());
      HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(testDir,
          mockOzoneContainerWithSCDomainSocket());
      KeyValueHandler kvHandler = handlerWithVolume.getHandler();
      HddsDispatcher getBlockDispatcher = createGetBlockDispatcher(handlerWithVolume);

      long containerID = ContainerTestHelper.getTestContainerID();
      KeyValueContainer container = createOpenContainer(containerID, handlerWithVolume.getVolumeSet(),
          handlerWithVolume.getContainerSet());
      BlockID blockID = ContainerTestHelper.getTestBlockID(containerID);
      writeTestBlockForGetBlock(kvHandler, container, blockID);

      ContainerCommandResponseProto response = getBlockDispatcher.dispatch(
          newGetBlockRequest(containerID, blockID, false), null);
      assertEquals(ContainerProtos.Result.SUCCESS, response.getResult());
      long blockMetadataBytes = response.getGetBlock().getBlockData().getSerializedSize();

      MetricsRecordBuilder containerMetrics = getMetrics(
          ContainerMetrics.STORAGE_CONTAINER_METRICS);
      assertCounter("numGetBlock", 1L, containerMetrics);
      assertCounter("bytesGetBlock", blockMetadataBytes, containerMetrics);
      assertCounter("localBytesGetBlock", 0L, containerMetrics);

      ContainerCommandRequestProto shortCircuitRequest = newGetBlockRequest(containerID, blockID, true);
      DispatcherContext shortCircuitContext = newShortCircuitContext();
      response = getBlockDispatcher.dispatch(shortCircuitRequest, shortCircuitContext);
      assertEquals(ContainerProtos.Result.SUCCESS, response.getResult());
      assertTrue(response.getGetBlock().getShortCircuitAccessGranted());
      try (RandomAccessFile blockFile = shortCircuitContext.getShortCircuitBlockFile()) {
        assertNotNull(blockFile);
      }

      containerMetrics = getMetrics(ContainerMetrics.STORAGE_CONTAINER_METRICS);
      assertCounter("numGetBlock", 2L, containerMetrics);
      assertCounter("bytesGetBlock", 2 * blockMetadataBytes, containerMetrics);
      assertCounter("localBytesGetBlock", blockMetadataBytes, containerMetrics);
    } finally {
      FileUtils.deleteDirectory(testDir.toFile());
      ContainerMetrics.remove();
    }
  }

  @Test
  public void testShortCircuitGetBlockHandsFileToOwnContext() throws Exception {
    Path testDir = Files.createTempDirectory("testShortCircuitGetBlockHandsFileToOwnContext");
    try {
      conf.set(OZONE_SCM_CONTAINER_LAYOUT_KEY, ContainerLayoutVersion.FILE_PER_BLOCK.name());
      HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(testDir,
          mockOzoneContainerWithSCDomainSocket());
      HddsDispatcher getBlockDispatcher = createGetBlockDispatcher(handlerWithVolume);
      long containerID = ContainerTestHelper.getTestContainerID();
      KeyValueContainer container = createOpenContainer(containerID, handlerWithVolume.getVolumeSet(),
          handlerWithVolume.getContainerSet());
      BlockID blockID = ContainerTestHelper.getTestBlockID(containerID);
      writeTestBlockForGetBlock(handlerWithVolume.getHandler(), container, blockID);
      ContainerCommandRequestProto shortCircuitRequest = newGetBlockRequest(containerID, blockID, true);

      // Without a short-circuit context (gRPC) only the block data is returned.
      ContainerCommandResponseProto response = getBlockDispatcher.dispatch(shortCircuitRequest, null);
      assertThat(response.getResult()).isEqualTo(ContainerProtos.Result.SUCCESS);
      assertThat(response.getGetBlock().getShortCircuitAccessGranted()).isFalse();
      assertCounter("localBytesGetBlock", 0L, getMetrics(ContainerMetrics.STORAGE_CONTAINER_METRICS));

      // A short-circuit context without the access flag gets no file either.
      DispatcherContext withoutFlag = newShortCircuitContext();
      response = getBlockDispatcher.dispatch(newGetBlockRequest(containerID, blockID, false), withoutFlag);
      assertThat(response.getResult()).isEqualTo(ContainerProtos.Result.SUCCESS);
      assertThat(response.getGetBlock().getShortCircuitAccessGranted()).isFalse();
      assertThat(withoutFlag.getShortCircuitBlockFile()).isNull();

      // Requests with identical ids each get their own file in their own context.
      DispatcherContext first = newShortCircuitContext();
      DispatcherContext second = newShortCircuitContext();
      ContainerCommandResponseProto firstResponse = getBlockDispatcher.dispatch(shortCircuitRequest, first);
      ContainerCommandResponseProto secondResponse = getBlockDispatcher.dispatch(shortCircuitRequest, second);
      assertThat(firstResponse.getGetBlock().getShortCircuitAccessGranted()).isTrue();
      assertThat(secondResponse.getGetBlock().getShortCircuitAccessGranted()).isTrue();
      try (RandomAccessFile firstFile = first.getShortCircuitBlockFile();
           RandomAccessFile secondFile = second.getShortCircuitBlockFile()) {
        assertThat(firstFile).isNotNull().isNotSameAs(secondFile);
        assertThat(secondFile).isNotNull();
        assertThat(firstFile.getFD().valid()).isTrue();
        assertThat(secondFile.getFD().valid()).isTrue();
      }
    } finally {
      FileUtils.deleteDirectory(testDir.toFile());
      ContainerMetrics.remove();
    }
  }

  private static DispatcherContext newShortCircuitContext() {
    return DispatcherContext.newBuilder(DispatcherContext.Op.HANDLE_SHORT_CIRCUIT_READ).build();
  }

  @Test
  public void testReadBlockCancellationIsNotAContainerFailure() throws Exception {
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, 1024);
      ContainerCommandRequestProto request = ContainerCommandRequestProto.newBuilder()
          .setCmdType(ContainerProtos.Type.ReadBlock)
          .setContainerID(fixture.container.getContainerData().getContainerID())
          .setDatanodeUuid(DATANODE_UUID)
          .setReadBlock(ContainerProtos.ReadBlockRequestProto.newBuilder()
              .setBlockID(fixture.blockID.getDatanodeBlockIDProtobuf()).setOffset(0).setLength(1024))
          .build();
      @SuppressWarnings("unchecked")
      StreamObserver<ContainerCommandResponseProto> observer = mock(StreamObserver.class);
      doThrow(Status.CANCELLED.asRuntimeException()).when(observer).onNext(any());

      assertThrows(StatusRuntimeException.class,
          () -> fixture.kvHandler.readBlock(request, fixture.container, fixture.readBlockContext, observer));
    }
  }

  @Test
  public void testReadBlockMetrics() throws Exception {
    Path testDir = Files.createTempDirectory("testReadBlockMetrics");
    ReadBlockContext readBlockContext = null;
    try {
      conf.set(OZONE_SCM_CONTAINER_LAYOUT_KEY, ContainerLayoutVersion.FILE_PER_BLOCK.name());
      HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(testDir);
      KeyValueHandler kvHandler = handlerWithVolume.getHandler();
      MutableVolumeSet volumeSet = handlerWithVolume.getVolumeSet();
      ContainerSet containerSet = handlerWithVolume.getContainerSet();

      long containerID = ContainerTestHelper.getTestContainerID();
      KeyValueContainerData containerData = new KeyValueContainerData(
          containerID, ContainerLayoutVersion.FILE_PER_BLOCK,
          (long) StorageUnit.GB.toBytes(1), UUID.randomUUID().toString(),
          DATANODE_UUID);
      KeyValueContainer container = new KeyValueContainer(containerData, conf);
      container.create(volumeSet, new RoundRobinVolumeChoosingPolicy(), CLUSTER_ID);
      containerSet.addContainer(container);

      BlockID blockID = ContainerTestHelper.getTestBlockID(containerID);
      BlockData blockData = new BlockData(blockID);
      ChunkInfo chunkInfo = new ChunkInfo("chunk1", 0, 1024);
      blockData.addChunk(chunkInfo.getProtoBufMessage());
      kvHandler.getBlockManager().putBlock(container, blockData);

      ChunkBuffer data = ChunkBuffer.wrap(ByteBuffer.allocate(1024));
      kvHandler.getChunkManager().writeChunk(container, blockID, chunkInfo, data,
          DispatcherContext.getHandleWriteChunk());

      ContainerCommandRequestProto readBlockRequest =
          ContainerCommandRequestProto.newBuilder()
              .setCmdType(ContainerProtos.Type.ReadBlock)
              .setContainerID(containerID)
              .setDatanodeUuid(DATANODE_UUID)
              .setReadBlock(ContainerProtos.ReadBlockRequestProto.newBuilder()
                  .setBlockID(blockID.getDatanodeBlockIDProtobuf())
                  .setOffset(0)
                  .setLength(1024)
                  .build())
              .build();

      final AtomicInteger responseCount = new AtomicInteger(0);

      StreamObserver<ContainerCommandResponseProto> streamObserver =
          new StreamObserver<ContainerCommandResponseProto>() {
            @Override
            public void onNext(ContainerCommandResponseProto response) {
              assertEquals(ContainerProtos.Result.SUCCESS, response.getResult());
              responseCount.incrementAndGet();
            }

            @Override
            public void onError(Throwable t) {
              fail("ReadBlock failed", t);
            }

            @Override
            public void onCompleted() {
            }
          };

      readBlockContext = new ReadBlockContext();
      ContainerCommandResponseProto response = kvHandler.readBlock(
          readBlockRequest, container, readBlockContext, streamObserver);

      assertNull(response, "ReadBlock should return null on success");
      assertTrue(responseCount.get() > 0, "Should receive at least one response");

      MetricsRecordBuilder containerMetrics = getMetrics(
          ContainerMetrics.STORAGE_CONTAINER_METRICS);
      assertCounter("bytesReadBlock", 1024L, containerMetrics);
    } finally {
      if (readBlockContext != null) {
        readBlockContext.close();
      }
      FileUtils.deleteDirectory(testDir.toFile());
      ContainerMetrics.remove();
    }
  }

  /**
   * An offset which is aligned to the checksum boundary but past the end of the block must be rejected before any
   * data is streamed.
   */
  @Test
  public void testReadBlockOutOfRangeAlignedOffset() throws Exception {
    // BYTES_PER_CHECKSUM below is used when the chunk has no checksums, so this offset is checksum aligned.
    ReadBlockResult result = readBlock(BLOCK_SIZE, BYTES_PER_CHECKSUM, 1024);
    assertOutOfRange(result, BYTES_PER_CHECKSUM);
  }

  /**
   * An offset past the end of the block whose checksum aligned floor still falls inside the block must be rejected
   * as well, even though the aligned read itself would be in range.
   */
  @Test
  public void testReadBlockOutOfRangeMisalignedSliver() throws Exception {
    final long offset = BLOCK_SIZE + 500;
    assertThat(offset - offset % BYTES_PER_CHECKSUM).isLessThan((long) BLOCK_SIZE);
    ReadBlockResult result = readBlock(BLOCK_SIZE, offset, 1024);
    assertOutOfRange(result, offset);
  }

  /**
   * The first offset past the last byte of the block must be rejected.
   */
  @Test
  public void testReadBlockOutOfRangeAtBlockSize() throws Exception {
    ReadBlockResult result = readBlock(BLOCK_SIZE, BLOCK_SIZE, 1024);
    assertOutOfRange(result, BLOCK_SIZE);
  }

  /**
   * The last byte of the block is still in range, even if the requested length runs past the end of the block.
   */
  @Test
  public void testReadBlockOutOfRangeLastByteInRange() throws Exception {
    ReadBlockResult result = readBlock(BLOCK_SIZE, BLOCK_SIZE - 1, 1024);
    // The offset is aligned down to the checksum boundary, so the whole block is streamed.
    assertResponses(result, 0, BLOCK_SIZE);
  }

  private void assertOutOfRange(ReadBlockResult result, long offset) {
    assertNull(result.getResponse(),
        "ReadBlock must return null so the dispatcher does not scan the container");
    assertThat(result.getDataResponses()).isEmpty();
    assertEquals(1, result.getErrors().size(), "Exactly one onError is expected");
    StatusRuntimeException sre = assertInstanceOf(StatusRuntimeException.class, result.getErrors().get(0));
    assertEquals(Status.Code.OUT_OF_RANGE, sre.getStatus().getCode());
    assertThat(sre.getStatus().getDescription())
        .contains(String.valueOf(result.getBlockID().getContainerID()))
        .contains(String.valueOf(result.getBlockID().getLocalID()))
        .contains(String.valueOf(offset))
        .contains(String.valueOf(BLOCK_SIZE));
  }

  /** A request rejected on the stream ends the call from the datanode side, so the block file must be closed there. */
  @Test
  public void testReadBlockErrorOnTheStreamClosesTheBlockFile() throws Exception {
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, BLOCK_SIZE);
      assertResponses(fixture.read(0, BLOCK_SIZE), 0, BLOCK_SIZE);
      assertTrue(fixture.readBlockContext.getBlockFile().isOpen(),
          "block file stays open on the stream after a successful read");
      assertOutOfRange(fixture.read(BLOCK_SIZE, 1024), BLOCK_SIZE);
      assertFalse(fixture.readBlockContext.getBlockFile().isOpen(), "block file closed after OUT_OF_RANGE");

      assertInvalidArgument(fixture.read(-1, 1024));
      assertFalse(fixture.readBlockContext.getBlockFile().isOpen(), "block file closed after INVALID_ARGUMENT");

      assertInvalidArgument(fixture.read(0, -1));
      assertFalse(fixture.readBlockContext.getBlockFile().isOpen(), "block file closed after negative length");
    }
  }

  private static void assertInvalidArgument(ReadBlockResult result) {
    assertNull(result.getResponse());
    assertThat(result.getDataResponses()).isEmpty();
    StatusRuntimeException sre = assertInstanceOf(StatusRuntimeException.class, result.getErrors().get(0));
    assertEquals(Status.Code.INVALID_ARGUMENT, sre.getStatus().getCode());
  }

  /** The read buffer is sized by what the request needs, not by the client's response size. */
  @Test
  public void testReadBlockReadBufferIsSizedByTheRequest() throws Exception {
    final int chunkSize = 4 * (int) BYTES_PER_CHECKSUM;
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, chunkSize);
      assertResponses(fixture.read(0, 1, Integer.MAX_VALUE), 0, BYTES_PER_CHECKSUM);
      verify(fixture.readBlockContext).getReadBuffer((int) BYTES_PER_CHECKSUM);
      assertResponses(fixture.read(0, chunkSize, Integer.MAX_VALUE), 0, chunkSize);
      verify(fixture.readBlockContext).getReadBuffer(chunkSize);
    }
  }

  /** A length past the end of the block is clamped before rounding, so it cannot overflow. */
  @Test
  public void testReadBlockLengthBeyondTheBlockIsClamped() throws Exception {
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, BLOCK_SIZE);
      assertResponses(fixture.read(0, Long.MAX_VALUE), 0, BLOCK_SIZE);
      // a misaligned offset adds the alignment to the length before rounding
      assertResponses(fixture.read(1, Long.MAX_VALUE), 0, BLOCK_SIZE);
    }
  }

  @Test
  public void testReadBlockCachedBlockDataIsReusedWithinTheBlock() throws Exception {
    final int chunkSize = 4 * (int) BYTES_PER_CHECKSUM;
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, chunkSize);
      assertResponses(fixture.read(0, BYTES_PER_CHECKSUM), 0, BYTES_PER_CHECKSUM);
      assertResponses(fixture.read(BYTES_PER_CHECKSUM, BYTES_PER_CHECKSUM), BYTES_PER_CHECKSUM, BYTES_PER_CHECKSUM);
      verify(fixture.blockManager, times(1)).getBlock(any(), any());
    }
  }

  @Test
  void testRatisReadBlockReusesOnlyTheSameClosedBlockFile() throws Exception {
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, 4 * (int) BYTES_PER_CHECKSUM);
      final ContainerProtos.ReadBlockRequestProto.Builder range = ContainerProtos.ReadBlockRequestProto.newBuilder()
          .setOffset(0).setLength(BYTES_PER_CHECKSUM);
      assertResponses(fixture.read(range, null), 0, BYTES_PER_CHECKSUM);
      assertResponses(fixture.read(range, null), 0, BYTES_PER_CHECKSUM);
      verify(fixture.blockManager, times(2)).getBlock(any(), any());

      fixture.closeContainer();
      try {
        assertResponses(fixture.read(range, null), 0, BYTES_PER_CHECKSUM);
        range.setOffset(BYTES_PER_CHECKSUM);
        assertResponses(fixture.read(range, null), BYTES_PER_CHECKSUM, BYTES_PER_CHECKSUM);
        verify(fixture.blockManager, times(3)).getBlock(any(), any());

        final Path file = fixture.blockFile().toPath();
        final Path oldFile = Files.move(file, file.resolveSibling("removed"));
        assertEquals(ContainerProtos.Result.IO_EXCEPTION, fixture.read(range, null).getResponse().getResult());
        Files.copy(oldFile, file);
        assertResponses(fixture.read(range, null), BYTES_PER_CHECKSUM, BYTES_PER_CHECKSUM);
        verify(fixture.blockManager, times(4)).getBlock(any(), any());

        // Reconciliation can commit metadata after the file was repaired, without changing the BCSID.
        fixture.kvHandler.putBlockForClosedContainer(fixture.container, fixture.blockData, 0, false, false);
        assertResponses(fixture.read(range, null), BYTES_PER_CHECKSUM, BYTES_PER_CHECKSUM);
        verify(fixture.blockManager, times(5)).getBlock(any(), any());
      } finally {
        fixture.kvHandler.stop();
      }
    }
  }

  @Test
  void testRatisReadBlockDoesNotShareActiveContextsOrKeepFailedReads() throws Exception {
    try (StreamFixture fixture = new StreamFixture();
         RatisReadBlockContexts contexts = new RatisReadBlockContexts(1, Duration.ofMinutes(1))) {
      fixture.appendChunk("chunk1", 0, 4 * (int) BYTES_PER_CHECKSUM);
      fixture.closeContainer();
      final ContainerProtos.DatanodeBlockID block = fixture.blockID.getDatanodeBlockIDProtobuf();
      final File file = fixture.blockFile();
      final List<ReadBlockContext> reads = new ArrayList<>();
      contexts.read(fixture.container, block, first -> {
        reads.add(first);
        first.getBlockFile().open(file);
        return contexts.read(fixture.container, block, second -> {
          assertThat(second).isNotSameAs(first);
          reads.add(second);
          second.getBlockFile().open(file);
          return 1L;
        });
      });
      assertFalse(reads.get(0).getBlockFile().isOpen());
      assertTrue(reads.get(1).getBlockFile().isOpen());
      assertThrows(IOException.class, () -> contexts.read(fixture.container, block, context -> {
        assertSame(reads.get(1), context);
        throw new IOException("read failed");
      }));
      assertFalse(reads.get(1).getBlockFile().isOpen());
      contexts.read(fixture.container, block, context -> {
        reads.add(context);
        context.getBlockFile().open(file);
        contexts.close();
        assertTrue(context.getBlockFile().isOpen());
        return 1L;
      });
      assertFalse(reads.get(2).getBlockFile().isOpen());
    }
  }

  @Test
  void testRatisReadBlockClosesIdleFilesOnEvictionAndShutdown() throws Exception {
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, (int) BYTES_PER_CHECKSUM);
      fixture.closeContainer();
      final ContainerProtos.DatanodeBlockID block = fixture.blockID.getDatanodeBlockIDProtobuf();
      final List<ReadBlockContext> reads = new ArrayList<>();
      try (RatisReadBlockContexts contexts = new RatisReadBlockContexts(1, Duration.ofMinutes(1))) {
        for (long bcsId = 1; bcsId <= 2; bcsId++) {
          contexts.read(fixture.container, block.toBuilder().setBlockCommitSequenceId(bcsId).build(), context -> {
            reads.add(context);
            context.getBlockFile().open(fixture.blockFile());
            return 1L;
          });
        }
        assertThat(reads).doesNotHaveDuplicates();
        assertEquals(1, reads.stream().filter(context -> context.getBlockFile().isOpen()).count());
      }
      assertThat(reads).noneMatch(context -> context.getBlockFile().isOpen());
    }
  }

  /** A request reaching the end of the cached BlockData must see a block that grew under the open stream. */
  @Test
  public void testReadBlockCachedBlockDataIsRefreshedWhenTheBlockGrows() throws Exception {
    final int chunkSize = 2 * (int) BYTES_PER_CHECKSUM;
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, chunkSize);
      assertResponses(fixture.read(0, chunkSize), 0, chunkSize);

      fixture.appendChunk("chunk2", chunkSize, chunkSize);
      // straddles the cached size: a stale cache would cap it at chunkSize - BYTES_PER_CHECKSUM bytes
      assertResponses(fixture.read(BYTES_PER_CHECKSUM, chunkSize), BYTES_PER_CHECKSUM, chunkSize);
    }
  }

  /** A request inside the cached size after the block grew must not read past the cached BlockData. */
  @Test
  public void testReadBlockCachedBlockDataBoundsTheReadWhenTheBlockGrows() throws Exception {
    final int chunkSize = 3 * (int) BYTES_PER_CHECKSUM;
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, chunkSize);
      assertResponses(fixture.read(0, BYTES_PER_CHECKSUM), 0, BYTES_PER_CHECKSUM);

      fixture.appendChunk("chunk2", chunkSize, chunkSize);
      // rounds up to the cached size and needs two responses: the second must stop at the cached size, not fill
      // the response buffer from the grown file
      assertResponses(fixture.read(0, 2 * BYTES_PER_CHECKSUM + 1, 2 * (int) BYTES_PER_CHECKSUM), 0, chunkSize);
    }
  }

  @Test
  void testReadBlockResponseSize() throws Exception {
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, BLOCK_SIZE);
      for (int responseSize : new int[] {0, 64 * 1024 * 1024}) {
        assertResponses(fixture.read(0, BLOCK_SIZE, responseSize), 0, BLOCK_SIZE);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testReadBlockWithoutResponseChecksums(boolean validateChecksums) throws Exception {
    DatanodeConfiguration datanodeConfig = conf.getObject(DatanodeConfiguration.class);
    datanodeConfig.setChunkDataValidationCheck(validateChecksums);
    conf.setFromObject(datanodeConfig);
    try (StreamFixture fixture = new StreamFixture()) {
      long offset = 0;
      for (int length : new int[] {3, 9}) {
        ChunkInfo chunk = new ChunkInfo("chunk-" + offset, offset, length);
        chunk.setChecksumData(new Checksum(ContainerProtos.ChecksumType.CRC32, 4)
            .computeChecksum(ByteBuffer.wrap(writtenBytes(offset, length))));
        fixture.appendChunk(chunk);
        offset += length;
      }
      ContainerProtos.ReadBlockRequestProto.Builder request = ContainerProtos.ReadBlockRequestProto.newBuilder()
          .setOffset(4).setLength(8).setResponseDataSize(4);
      ReadBlockResult withChecksums = fixture.read(request);
      assertResponses(withChecksums, 3, 9);
      assertResponses(fixture.read(request.setIncludeChecksums(true)), 3, 9);
      ReadBlockResult withoutChecksums = fixture.read(request.setIncludeChecksums(false));
      if (validateChecksums) {
        // The datanode verifies, so the ranges stay aligned; only the chunk infos are left out.
        assertNull(withoutChecksums.getResponse());
        assertThat(withoutChecksums.getErrors()).isEmpty();
        assertEquals(withChecksums.getDataResponses().size(), withoutChecksums.getDataResponses().size());
        for (int i = 0; i < withChecksums.getDataResponses().size(); i++) {
          ContainerProtos.ReadBlockResponseProto expected = withChecksums.getDataResponses().get(i).getReadBlock();
          assertEquals(expected.toBuilder().clearChunkInfoList().build(),
              withoutChecksums.getDataResponses().get(i).getReadBlock());
        }
      } else {
        // Nothing sends or verifies checksums: exactly the requested bytes, in responseDataSize pieces.
        assertNull(withoutChecksums.getResponse());
        assertThat(withoutChecksums.getErrors()).isEmpty();
        assertEquals(2, withoutChecksums.getDataResponses().size());
        long expectedOffset = 4;
        for (ContainerCommandResponseProto response : withoutChecksums.getDataResponses()) {
          assertEquals(expectedOffset, response.getReadBlock().getOffset());
          assertArrayEquals(writtenBytes(expectedOffset, 4), response.getReadBlock().getData().toByteArray());
          assertEquals(0, response.getReadBlock().getChunkInfoListCount());
          expectedOffset += 4;
        }
      }

      File file = ContainerLayoutVersion.FILE_PER_BLOCK.getChunkFile(
          fixture.container.getContainerData(), fixture.blockID, "unused");
      try (java.io.RandomAccessFile corrupt = new java.io.RandomAccessFile(file, "rw")) {
        corrupt.seek(4);
        corrupt.write(255);
      }
      ReadBlockResult corrupt = fixture.read(request);
      if (validateChecksums) {
        assertEquals(ContainerProtos.Result.IO_EXCEPTION, corrupt.getResponse().getResult());
        assertThat(corrupt.getDataResponses()).isEmpty();
      } else {
        assertNull(corrupt.getResponse());
        assertThat(corrupt.getErrors()).isEmpty();
        assertEquals((byte) 255, corrupt.getDataResponses().get(0).getReadBlock().getData().byteAt(0));
      }
    }
  }

  /**
   * A chunk boundary inside the response window that is not checksum aligned makes a response shorter than
   * responseDataSize; the next response must continue from where the short one stopped.
   */
  @Test
  public void testReadBlockResponseShorterThanResponseDataSize() throws Exception {
    final int unit = (int) BYTES_PER_CHECKSUM;
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, unit);
      fixture.appendChunk("chunk2", unit, 20);
      fixture.appendChunk("chunk3", unit + 20, unit);
      final long blockSize = 2L * unit + 20;
      ReadBlockResult result = fixture.read(0, blockSize, 2 * unit);
      assertResponses(result, 0, blockSize);
      assertEquals(unit + 20, result.getDataResponses().get(0).getReadBlock().getData().size());
    }
  }

  @Test
  public void testReadBlockResponseDataSizeIsBounded() throws Exception {
    final int defaultSize = 1 << 20;
    assertEquals(defaultSize, KeyValueHandler.boundResponseDataSize(0));
    // uint32 values above Integer.MAX_VALUE arrive negative
    assertEquals(defaultSize, KeyValueHandler.boundResponseDataSize(-1));
    assertEquals(1024, KeyValueHandler.boundResponseDataSize(1024));
    assertEquals(KeyValueHandler.MAX_READ_BLOCK_RESPONSE_DATA_SIZE,
        KeyValueHandler.boundResponseDataSize(KeyValueHandler.MAX_READ_BLOCK_RESPONSE_DATA_SIZE));
    assertEquals(KeyValueHandler.MAX_READ_BLOCK_RESPONSE_DATA_SIZE,
        KeyValueHandler.boundResponseDataSize(Integer.MAX_VALUE));
    assertThat(KeyValueHandler.MAX_READ_BLOCK_RESPONSE_DATA_SIZE).isLessThan(OzoneConsts.OZONE_SCM_CHUNK_MAX_SIZE);

    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, BLOCK_SIZE);
      assertResponses(fixture.read(0, BLOCK_SIZE, 0), 0, BLOCK_SIZE);
      assertResponses(fixture.read(0, BLOCK_SIZE, -1), 0, BLOCK_SIZE);
      assertResponses(fixture.read(0, BLOCK_SIZE, Integer.MAX_VALUE), 0, BLOCK_SIZE);
    }
  }

  /** Each byte of the block is the low byte of its position. */
  private static byte[] writtenBytes(long offset, int length) {
    final byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = (byte) (offset + i);
    }
    return bytes;
  }

  /** Asserts a successful read of {@code totalLength} contiguous bytes from {@code firstOffset}. */
  private static void assertResponses(ReadBlockResult result, long firstOffset, long totalLength) throws Exception {
    assertNull(result.getResponse());
    assertThat(result.getErrors()).isEmpty();
    long offset = firstOffset;
    for (ContainerCommandResponseProto response : result.getDataResponses()) {
      assertEquals(ContainerProtos.Result.SUCCESS, response.getResult());
      assertEquals(offset, response.getReadBlock().getOffset());
      final ByteString data = response.getReadBlock().getData();
      assertArrayEquals(writtenBytes(offset, data.size()), data.toByteArray());
      Checksum.validateChecksums(data.asReadOnlyByteBuffer(), offset, 0,
          response.getReadBlock().getChunkInfoListList());
      offset += data.size();
    }
    assertEquals(totalLength, offset - firstOffset, "total bytes delivered");
  }

  /**
   * A real FILE_PER_BLOCK container with one block and one {@link ReadBlockContext} standing in for the
   * per-stream state of GrpcXceiverService. The block manager is spied to count block table lookups.
   */
  private final class StreamFixture implements AutoCloseable {
    private final Path testDir = Files.createTempDirectory("testReadBlock");
    private final KeyValueHandler kvHandler;
    private final BlockManager blockManager;
    private final KeyValueContainer container;
    private final BlockID blockID;
    private final BlockData blockData;
    private final ReadBlockContext readBlockContext = spy(new ReadBlockContext());

    StreamFixture() throws Exception {
      try {
        conf.set(OZONE_SCM_CONTAINER_LAYOUT_KEY, ContainerLayoutVersion.FILE_PER_BLOCK.name());
        HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(testDir);
        KeyValueHandler realHandler = handlerWithVolume.getHandler();
        blockManager = spy(realHandler.getBlockManager());
        kvHandler = spy(realHandler);
        doReturn(blockManager).when(kvHandler).getBlockManager();
        MutableVolumeSet volumeSet = handlerWithVolume.getVolumeSet();
        ContainerSet containerSet = handlerWithVolume.getContainerSet();

        long containerID = ContainerTestHelper.getTestContainerID();
        KeyValueContainerData containerData = new KeyValueContainerData(
            containerID, ContainerLayoutVersion.FILE_PER_BLOCK,
            (long) StorageUnit.GB.toBytes(1), UUID.randomUUID().toString(),
            DATANODE_UUID);
        container = new KeyValueContainer(containerData, conf);
        container.create(volumeSet, new RoundRobinVolumeChoosingPolicy(), CLUSTER_ID);
        containerSet.addContainer(container);

        blockID = ContainerTestHelper.getTestBlockID(containerID);
        blockData = new BlockData(blockID);
      } catch (Exception e) {
        close();
        throw e;
      }
    }

    /** Write one more chunk and re-put the block with it. */
    void appendChunk(String name, long offset, int length) throws Exception {
      appendChunk(new ChunkInfo(name, offset, length));
    }

    void appendChunk(ChunkInfo chunkInfo) throws Exception {
      blockData.addChunk(chunkInfo.getProtoBufMessage());
      ChunkBuffer data = ChunkBuffer.wrap(ByteBuffer.wrap(
          writtenBytes(chunkInfo.getOffset(), (int) chunkInfo.getLen())));
      kvHandler.getChunkManager().writeChunk(container, blockID, chunkInfo, data,
          DispatcherContext.getHandleWriteChunk());
      kvHandler.getBlockManager().putBlock(container, blockData);
    }

    void closeContainer() throws IOException {
      kvHandler.markContainerForClose(container);
      kvHandler.closeContainer(container);
    }

    File blockFile() throws IOException {
      return ContainerLayoutVersion.FILE_PER_BLOCK.getChunkFile(container.getContainerData(), blockID, "unused");
    }

    /** Read with one checksum unit per response. */
    ReadBlockResult read(long offset, long length) {
      return read(offset, length, (int) BYTES_PER_CHECKSUM);
    }

    ReadBlockResult read(long offset, long length, int responseDataSize) {
      return read(ContainerProtos.ReadBlockRequestProto.newBuilder()
          .setOffset(offset).setLength(length).setResponseDataSize(responseDataSize));
    }

    ReadBlockResult read(ContainerProtos.ReadBlockRequestProto.Builder readBlock) {
      return read(readBlock, readBlockContext);
    }

    ReadBlockResult read(ContainerProtos.ReadBlockRequestProto.Builder readBlock, ReadBlockContext context) {
      ContainerCommandRequestProto request = ContainerCommandRequestProto.newBuilder()
          .setCmdType(ContainerProtos.Type.ReadBlock)
          .setContainerID(container.getContainerData().getContainerID())
          .setDatanodeUuid(DATANODE_UUID)
          .setReadBlock(readBlock.setBlockID(blockID.getDatanodeBlockIDProtobuf()))
          .build();
      ReadBlockResult result = new ReadBlockResult(blockID);
      result.setResponse(kvHandler.readBlock(request, container, context, result));
      return result;
    }

    @Override
    public void close() throws IOException {
      readBlockContext.close();
      FileUtils.deleteDirectory(testDir.toFile());
      ContainerMetrics.remove();
    }
  }

  /**
   * Reads a block of {@code blockSize} bytes from a real container through {@link Handler#readBlock},
   * collecting the streamed responses and errors.
   */
  private ReadBlockResult readBlock(int blockSize, long offset, long length) throws Exception {
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, blockSize);
      return fixture.read(offset, length);
    }
  }

  /**
   * Collects everything a single readBlock call produced: the streamed data responses, the errors and the response
   * proto returned by the handler.
   */
  private static final class ReadBlockResult implements StreamObserver<ContainerCommandResponseProto> {
    private final BlockID blockID;
    private final List<ContainerCommandResponseProto> dataResponses = new ArrayList<>();
    private final List<Throwable> errors = new ArrayList<>();
    private ContainerCommandResponseProto response;

    ReadBlockResult(BlockID blockID) {
      this.blockID = blockID;
    }

    @Override
    public void onNext(ContainerCommandResponseProto dataResponse) {
      // The payload may wrap the stream's read buffer, so keep a copy.
      final ContainerProtos.ReadBlockResponseProto readBlock = dataResponse.getReadBlock();
      dataResponses.add(dataResponse.toBuilder()
          .setReadBlock(readBlock.toBuilder().setData(ByteString.copyFrom(readBlock.getData().asReadOnlyByteBuffer())))
          .build());
    }

    @Override
    public void onError(Throwable t) {
      errors.add(t);
    }

    @Override
    public void onCompleted() {
    }

    BlockID getBlockID() {
      return blockID;
    }

    List<ContainerCommandResponseProto> getDataResponses() {
      return dataResponses;
    }

    List<Throwable> getErrors() {
      return errors;
    }

    ContainerCommandResponseProto getResponse() {
      return response;
    }

    void setResponse(ContainerCommandResponseProto response) {
      this.response = response;
    }
  }

  private KeyValueContainer createContainerWithChunksPath(
      ContainerLayoutVersion layoutVersion, Path chunksPath) {
    KeyValueContainerData data = new KeyValueContainerData(DUMMY_CONTAINER_ID,
        layoutVersion, GB, PipelineID.randomId().toString(), DATANODE_UUID);
    data.setChunksPath(chunksPath.toString());
    return new KeyValueContainer(data, conf);
  }

  private static String getUnreferencedChunkName(
      ContainerLayoutVersion layoutVersion, long localID) {
    switch (layoutVersion) {
    case FILE_PER_BLOCK:
      return localID + ".block";
    case FILE_PER_CHUNK:
      return localID + "_chunk_0";
    default:
      throw new IllegalArgumentException(
          "Unsupported container layout version " + layoutVersion);
    }
  }

  private static final class FailingUnreferencedDeleteKeyValueHandler
      extends KeyValueHandler {
    private FailingUnreferencedDeleteKeyValueHandler(OzoneConfiguration conf) {
      super(conf, DATANODE_UUID, newContainerSet(), mock(MutableVolumeSet.class),
          mock(ContainerMetrics.class), c -> { },
          new ContainerChecksumTreeManager(conf));
    }

    @Override
    boolean deleteUnreferencedFile(File file) {
      return false;
    }
  }

  @Test
  public void testReadBlockWithSmallChunks() throws Exception {
    int[] chunkLens = {1, 1, 1, 1, 1};
    Path testDir = Files.createTempDirectory("testReadBlock");
    try {
      HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(testDir);
      long containerID = ContainerTestHelper.getTestContainerID();
      KeyValueContainerData containerData = new KeyValueContainerData(
          containerID, ContainerLayoutVersion.FILE_PER_BLOCK,
          (long) StorageUnit.GB.toBytes(1), UUID.randomUUID().toString(),
          DATANODE_UUID);
      KeyValueContainer container = new KeyValueContainer(containerData, conf);
      BlockID blockID = ContainerTestHelper.getTestBlockID(container.getContainerData().getContainerID());
      int totalLen = 0;
      for (int len : chunkLens) {
        totalLen += len;
      }

      byte[] rawData = new byte[totalLen];
      new java.util.Random(16258).nextBytes(rawData);
      writeBlock(handlerWithVolume, container, blockID, chunkLens, rawData);
      readBlockAndVerify(handlerWithVolume, container, blockID, rawData, 2, 2, 2, 2);
    } finally {
      FileUtils.deleteDirectory(testDir.toFile());
      ContainerMetrics.remove();
    }
  }

  @Test
  public void testReadBlockWithChunksNotMultipleOfBytesPerChecksum() throws Exception {
    int[] chunkLens = {1024, 20, 4096};
    Path testDir = Files.createTempDirectory("testReadBlock");
    try {
      HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(testDir);
      long containerID = ContainerTestHelper.getTestContainerID();
      KeyValueContainerData containerData = new KeyValueContainerData(
          containerID, ContainerLayoutVersion.FILE_PER_BLOCK,
          (long) StorageUnit.GB.toBytes(1), UUID.randomUUID().toString(),
          DATANODE_UUID);
      KeyValueContainer container = new KeyValueContainer(containerData, conf);
      BlockID blockID = ContainerTestHelper.getTestBlockID(container.getContainerData().getContainerID());
      int totalLen = 0;
      for (int len : chunkLens) {
        totalLen += len;
      }

      byte[] rawData = new byte[totalLen];
      new java.util.Random(16258).nextBytes(rawData);
      writeBlock(handlerWithVolume, container, blockID, chunkLens, rawData);
      readBlockAndVerify(handlerWithVolume, container, blockID, rawData, 2048, 2048, 1044, 3072);
    } finally {
      FileUtils.deleteDirectory(testDir.toFile());
      ContainerMetrics.remove();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testReadBlockMultipleResponse(boolean validateChecksums) throws Exception {
    DatanodeConfiguration datanodeConfig = conf.getObject(DatanodeConfiguration.class);
    datanodeConfig.setChunkDataValidationCheck(validateChecksums);
    conf.setFromObject(datanodeConfig);
    int[] chunkLens = {(1 << 20) + 10, 20, 4096};
    Path testDir = Files.createTempDirectory("testReadBlock");
    try {
      HandlerWithVolumeSet handlerWithVolume = createKeyValueHandlerWithVolumeSet(testDir);
      long containerID = ContainerTestHelper.getTestContainerID();
      KeyValueContainerData containerData = new KeyValueContainerData(
          containerID, ContainerLayoutVersion.FILE_PER_BLOCK,
          (long) StorageUnit.GB.toBytes(1), UUID.randomUUID().toString(),
          DATANODE_UUID);
      KeyValueContainer container = new KeyValueContainer(containerData, conf);
      BlockID blockID = ContainerTestHelper.getTestBlockID(container.getContainerData().getContainerID());
      int totalLen = 0;
      for (int len : chunkLens) {
        totalLen += len;
      }

      byte[] rawData = new byte[totalLen];
      new java.util.Random(16258).nextBytes(rawData);
      writeBlock(handlerWithVolume, container, blockID, chunkLens, rawData);
      readBlockAndVerify(handlerWithVolume, container, blockID, rawData, 20, (1 << 20) + 20, 0, (1 << 20) + 30 + 1024);
    } finally {
      FileUtils.deleteDirectory(testDir.toFile());
      ContainerMetrics.remove();
    }

  }

  /**
   * Creates a container with the given chunk layout, generates random data,
   * computes real CRC32 checksums, writes each chunk to disk, and persists
   * the block metadata.
   */
  private void writeBlock(HandlerWithVolumeSet handlerWithVolume, KeyValueContainer container,
      BlockID blockID, int[] chunkLens, byte[] rawData) throws Exception {
    KeyValueHandler kvHandler = handlerWithVolume.getHandler();
    MutableVolumeSet volumeSet = handlerWithVolume.getVolumeSet();
    ContainerSet containerSet = handlerWithVolume.getContainerSet();

    container.create(volumeSet, new RoundRobinVolumeChoosingPolicy(), CLUSTER_ID);
    containerSet.addContainer(container);

    int bytesPerChecksum = 1024;

    BlockData blockData = new BlockData(blockID);

    long offset = 0;
    Checksum checksum = new Checksum(ContainerProtos.ChecksumType.CRC32, bytesPerChecksum);
    for (int c = 0; c < chunkLens.length; c++) {
      int len = chunkLens[c];
      byte[] chunkBytes = new byte[len];
      System.arraycopy(rawData, (int) offset, chunkBytes, 0, len);

      ChunkBuffer chunkData = ChunkBuffer.wrap(ByteBuffer.wrap(chunkBytes));
      ChecksumData checksumData = checksum.computeChecksum(chunkData);
      chunkData.rewind();

      ChunkInfo chunkInfo = new ChunkInfo("chunk" + (c + 1), offset, len);
      chunkInfo.setChecksumData(checksumData);
      blockData.addChunk(chunkInfo.getProtoBufMessage());

      kvHandler.getChunkManager().writeChunk(container, blockID, chunkInfo, chunkData,
          DispatcherContext.getHandleWriteChunk());
      offset += len;
    }
    kvHandler.getBlockManager().putBlock(container, blockData);
  }

  /**
   * Reads the block at the given offset/length via
   * {@link Handler#readBlock} and verifies that the response data
   * matches the original bytes written by {@link #writeBlock}.
   */
  @SuppressWarnings("checkstyle:ParameterNumber")
  private void readBlockAndVerify(HandlerWithVolumeSet handlerWithVolume, KeyValueContainer container,
      BlockID blockID, byte[] rawData, long readOffset, long length, long readBackOffset, long readBackLength)
      throws Exception {
    ContainerCommandRequestProto readBlockRequest =
        ContainerCommandRequestProto.newBuilder()
            .setCmdType(ContainerProtos.Type.ReadBlock)
            .setContainerID(container.getContainerData().getContainerID())
            .setDatanodeUuid(DATANODE_UUID)
            .setReadBlock(ContainerProtos.ReadBlockRequestProto.newBuilder()
                .setBlockID(blockID.getDatanodeBlockIDProtobuf())
                .setOffset(readOffset)
                .setLength(length)
                .build())
            .build();

    @SuppressWarnings("unchecked")
    StreamObserver<ContainerCommandResponseProto> streamObserver = mock(StreamObserver.class);
    List<ContainerCommandResponseProto> capturedResponses = new java.util.ArrayList<>();
    doAnswer(invocation -> {
      // The payload may wrap the stream's read buffer, so keep a copy.
      final ContainerCommandResponseProto dataResponse = invocation.getArgument(0);
      final ContainerProtos.ReadBlockResponseProto readBlock = dataResponse.getReadBlock();
      capturedResponses.add(dataResponse.toBuilder()
          .setReadBlock(readBlock.toBuilder().setData(ByteString.copyFrom(readBlock.getData().asReadOnlyByteBuffer())))
          .build());
      return null;
    }).when(streamObserver).onNext(any(ContainerCommandResponseProto.class));

    try (ReadBlockContext readBlockContext = new ReadBlockContext()) {
      ContainerCommandResponseProto response = handlerWithVolume.getHandler().readBlock(
          readBlockRequest, container, readBlockContext, streamObserver);

      assertNull(response, "ReadBlock should return null on success");
    }

    assertFalse(capturedResponses.isEmpty(), "Should receive at least one response");
    verify(streamObserver, atLeastOnce()).onNext(any());

    int returnedDataLen = 0;
    for (ContainerCommandResponseProto resp : capturedResponses) {
      returnedDataLen += resp.getReadBlock().getData().size();
    }
    List<ContainerProtos.ChunkInfo> storedChunks = handlerWithVolume.getHandler().getBlockManager()
        .getBlock(container, blockID).getChunks();
    ByteBuffer allData = ByteBuffer.allocate(returnedDataLen);
    long firstResponseOffset = capturedResponses.get(0).getReadBlock().getOffset();

    for (ContainerCommandResponseProto resp : capturedResponses) {
      assertEquals(ContainerProtos.Result.SUCCESS, resp.getResult());
      assertTrue(resp.hasReadBlock());
      long responseOffset = resp.getReadBlock().getOffset();
      long responseEnd = responseOffset + resp.getReadBlock().getData().size();
      List<ContainerProtos.ChunkInfo> overlapping = storedChunks.stream()
          .filter(chunk -> chunk.getOffset() < responseEnd && chunk.getOffset() + chunk.getLen() > responseOffset)
          .collect(java.util.stream.Collectors.toList());
      assertEquals(overlapping, resp.getReadBlock().getChunkInfoListList());
      Checksum.validateChecksums(resp.getReadBlock().getData().asReadOnlyByteBuffer(),
          resp.getReadBlock().getOffset(), 0, resp.getReadBlock().getChunkInfoListList());
      allData.put(resp.getReadBlock().getData().asReadOnlyByteBuffer());
    }

    assertEquals(readBackOffset, firstResponseOffset);
    assertEquals(readBackLength, returnedDataLen);

    // Verify the returned data matches the expected slice of the original data
    allData.flip();
    byte[] readBack = new byte[allData.remaining()];
    allData.get(readBack);
    for (int i = 0; i < readBack.length; i++) {
      assertEquals(rawData[(int) firstResponseOffset + i], readBack[i],
          "Data mismatch at returned byte index " + i);
    }
  }

  @Test
  void testReadBlockZeroLengthAndOversizedRange() throws Exception {
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, BLOCK_SIZE);
      assertResponses(fixture.read(1, 0), 1, 0);
      assertResponses(fixture.read(1, Long.MAX_VALUE), 0, BLOCK_SIZE);
    }
  }

  @Test
  void testReadBlockUnexpectedEof() throws Exception {
    try (StreamFixture fixture = new StreamFixture()) {
      fixture.appendChunk("chunk1", 0, BLOCK_SIZE);
      File file = ContainerLayoutVersion.FILE_PER_BLOCK.getChunkFile(
          fixture.container.getContainerData(), fixture.blockID, "unused");
      try (java.io.RandomAccessFile truncated = new java.io.RandomAccessFile(file, "rw")) {
        truncated.setLength(BLOCK_SIZE - 1);
      }
      ReadBlockResult result = fixture.read(0, BLOCK_SIZE);
      assertEquals(ContainerProtos.Result.IO_EXCEPTION, result.getResponse().getResult());
      assertThat(result.getDataResponses()).isEmpty();
    }
  }

}
