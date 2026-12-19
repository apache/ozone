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

package org.apache.hadoop.hdds.scm.storage;

import static java.util.concurrent.Executors.newFixedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.RandomUtils;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChecksumType;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.GetCommittedBlockLengthResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.PutBlockResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Type;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.scm.ContainerClientMetrics;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.StreamBufferArgs;
import org.apache.hadoop.hdds.scm.XceiverClientManager;
import org.apache.hadoop.hdds.scm.XceiverClientReply;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.tracing.InMemorySpanCollectorForTesting;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.common.ChunkBuffer;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.helpers.ChunkInfo;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * UNIT test for BlockOutputStream.
 * <p>
 * Compares bytes written to the stream and received in the ChunkWriteRequests.
 */
class TestBlockOutputStreamCorrectness {

  private static final int DATA_SIZE = 16 * (int) OzoneConsts.MB;
  private static final int BUFFER_SIZE = 1024 * 1024 / 4;
  private static final int FLUSH_SIZE = 1024 * 1024;
  private static final byte[] DATA = RandomUtils.secure().randomBytes(DATA_SIZE);

  @ParameterizedTest
  @ValueSource(ints = { 1, 1024, 1024 * 1024 })
  void test(final int writeSize) throws IOException {
    assertEquals(0, DATA_SIZE % writeSize);

    final BufferPool bufferPool = new BufferPool(1024 * 1024 / 4, 32 / 4);

    for (int block = 0; block < 10; block++) {
      try (BlockOutputStream outputStream = createBlockOutputStream(bufferPool)) {
        for (int i = 0; i < DATA_SIZE / writeSize; i++) {
          if (writeSize > 1) {
            outputStream.write(DATA, i * writeSize, writeSize);
          } else {
            outputStream.write(DATA[i]);
          }
        }
      }
    }
  }

  @Test
  void testInterruptedBufferAllocationKeepsInterruptFlag() throws IOException {
    BlockOutputStream outputStream = createBlockOutputStream(new BufferPool(1024 * 1024 / 4, 32 / 4));
    Thread.currentThread().interrupt();
    try {
      assertThrows(IOException.class, () -> outputStream.write(DATA, 0, 1));
      assertThat(Thread.currentThread().isInterrupted()).as("interrupt flag").isTrue();
    } finally {
      Thread.interrupted();
      outputStream.cleanup(false);
    }
  }

  @Test
  void testInterruptedWaitForAllPendingFlushesKeepsInterruptFlag() throws Exception {
    ExecutorService executor = newFixedThreadPool(10);
    try {
      BlockOutputStream outputStream = createBlockOutputStreamWithPendingWatches(
          new BufferPool(BUFFER_SIZE, 8), executor);
      try {
        // a full flush period sends a PutBlock whose watch for commit stays pending
        outputStream.write(DATA, 0, 1024 * 1024);
        assertInterruptedWaitKeepsInterruptFlag(outputStream::waitForAllPendingFlushes, () -> { });
      } finally {
        outputStream.cleanup(false);
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void testInterruptedWriteOnRetryKeepsInterruptFlag() throws Exception {
    BufferPool bufferPool = new BufferPool(1024 * 1024 / 4, 32 / 4);
    ExecutorService executor = newFixedThreadPool(10);
    try {
      BlockOutputStream failedStream = createBlockOutputStreamWithPendingWatches(bufferPool, executor);
      try {
        // the data stays in the buffer pool since its watch for commit is pending
        failedStream.write(DATA, 0, 1024 * 1024);
        BlockOutputStream retryStream = createBlockOutputStreamWithPendingWatches(bufferPool, executor);
        assertInterruptedWaitKeepsInterruptFlag(() -> retryStream.writeOnRetry(1024 * 1024),
            () -> retryStream.cleanup(false));
      } finally {
        failedStream.cleanup(false);
      }
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * Runs the given call, which blocks on a pending watch for commit, in a new thread and interrupts it.
   * The call must fail with an IOException and keep the interrupt flag of the thread.
   */
  private static void assertInterruptedWaitKeepsInterruptFlag(Executable call, Runnable cleanup) throws Exception {
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    AtomicBoolean interrupted = new AtomicBoolean();
    Thread thread = new Thread(() -> {
      try {
        call.execute();
      } catch (Throwable t) {
        thrown.set(t);
      } finally {
        interrupted.set(Thread.currentThread().isInterrupted());
        cleanup.run();
      }
    });
    thread.setDaemon(true);
    try {
      thread.start();
      GenericTestUtils.waitFor(() -> thread.getState() == Thread.State.WAITING, 10, 10_000);
      thread.interrupt();
      thread.join(10_000);

      assertThat(thread.isAlive()).isFalse();
      assertThat(thrown.get()).isInstanceOf(IOException.class);
      assertThat(interrupted.get()).as("interrupt flag").isTrue();
    } finally {
      if (thread.isAlive()) {
        thread.interrupt();
        thread.join(10_000);
      }
    }
  }

  @Test
  void testFlushOnCloseIsTraced() throws IOException {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("client")) {
      try (BlockOutputStream outputStream = createBlockOutputStream(new BufferPool(BUFFER_SIZE, 16))) {
        outputStream.write(DATA, 0, 1024);
      }

      collector.assertNotError("BlockOutputStream.handleFlush");
    }
  }

  /**
   * The reply handler of a later PutBlock runs before the one of an earlier PutBlock.
   * The block must still end up with the bcsId of the latest PutBlock.
   */
  @Test
  void testBcsIdOfLatestPutBlockWhenReplyHandlersRunLate() throws IOException {
    final HeldExecutor executor = new HeldExecutor();
    final MockXceiverClientSpi xceiverClient = new MockXceiverClientSpi(MockPipeline.createRatisPipeline());
    try (BlockOutputStream outputStream = createBlockOutputStream(new BufferPool(BUFFER_SIZE, 16), xceiverClient,
        executor)) {
      outputStream.write(DATA, 0, 2 * FLUSH_SIZE);
      executor.runDirectly();

      assertThat(outputStream.getBlockID().getBlockCommitSequenceId())
          .isEqualTo(xceiverClient.getLastPutBlockIndex());
    }
  }

  /**
   * The reply handler of a later PutBlock runs, then a later WriteChunk fails, then the reply handler of an earlier
   * PutBlock runs. The buffers not acknowledged yet must hold exactly the data after the acknowledged length, since
   * that is the data rewritten to a new block.
   */
  @Test
  void testUnackedBuffersFollowAckedLengthWhenReplyHandlersRunLate() throws IOException {
    final HeldExecutor executor = new HeldExecutor();
    final MockXceiverClientSpi xceiverClient = new MockXceiverClientSpi(MockPipeline.createRatisPipeline());
    final BufferPool bufferPool = new BufferPool(BUFFER_SIZE, 16);
    final BlockOutputStream outputStream = createBlockOutputStream(bufferPool, xceiverClient, executor);
    outputStream.write(DATA, 0, 2 * FLUSH_SIZE);
    executor.runLatest();
    xceiverClient.setReplyResult(Result.CLOSED_CONTAINER_IO);
    outputStream.write(DATA, 2 * FLUSH_SIZE, BUFFER_SIZE);
    executor.runLatest();
    executor.runDirectly();
    assertThat(outputStream.getIoException()).isNotNull();

    final int acked = (int) outputStream.getTotalAckDataLength();
    ByteString unacked = ByteString.EMPTY;
    for (ChunkBuffer buffer : bufferPool.getAllocatedBuffers()) {
      unacked = unacked.concat(buffer.duplicate(0, buffer.position()).toByteString(bufferPool.byteStringConversion()));
    }
    assertThat(unacked).as("unacknowledged data after %d acknowledged bytes", acked)
        .isEqualTo(ByteString.copyFrom(DATA, acked, 2 * FLUSH_SIZE + BUFFER_SIZE - acked));

    assertThatThrownBy(outputStream::close).isInstanceOf(IOException.class);
  }

  /**
   * A failed WriteChunk reply must complete the returned future exceptionally.
   * A later WriteChunk must also fail, with the earlier error, even if its own reply is successful.
   */
  @Test
  void testFailedWriteChunkCompletesExceptionally() throws Exception {
    final MockXceiverClientSpi xceiverClient = new MockXceiverClientSpi(MockPipeline.createRatisPipeline());
    final BlockOutputStream outputStream = createBlockOutputStream(new BufferPool(BUFFER_SIZE, 16), xceiverClient,
        newFixedThreadPool(2));
    try {
      xceiverClient.setReplyResult(Result.CLOSED_CONTAINER_IO);
      assertFailed(outputStream.writeChunkToContainer(ChunkBuffer.wrap(ByteBuffer.wrap(DATA, 0, BUFFER_SIZE))));
      final IOException ioe = outputStream.getIoException();
      assertThat(ioe).isNotNull();

      xceiverClient.setReplyResult(Result.SUCCESS);
      assertFailed(outputStream.writeChunkToContainer(
          ChunkBuffer.wrap(ByteBuffer.wrap(DATA, BUFFER_SIZE, BUFFER_SIZE).slice())));
      assertThat(outputStream.getIoException()).isSameAs(ioe);
    } finally {
      outputStream.cleanup(false);
    }
  }

  /**
   * For EC, a failed WriteChunk reply must also complete the returned future exceptionally,
   * and set the IOException checked by the EC key output stream.
   */
  @Test
  void testFailedEcWriteChunkCompletesExceptionally() throws Exception {
    final ECReplicationConfig replicationConfig = new ECReplicationConfig(3, 2);
    final DatanodeDetails datanodeDetails = MockDatanodeDetails.randomDatanodeDetails();
    final Pipeline pipeline = Pipeline.newBuilder()
        .setId(datanodeDetails.getID())
        .setReplicationConfig(replicationConfig)
        .setNodes(ImmutableList.of(datanodeDetails))
        .setState(Pipeline.PipelineState.CLOSED)
        .setReplicaIndexes(ImmutableMap.of(datanodeDetails, 2))
        .build();
    final MockXceiverClientSpi xceiverClient = new MockXceiverClientSpi(pipeline);
    xceiverClient.setReplyResult(Result.CLOSED_CONTAINER_IO);
    final ECBlockOutputStream outputStream = createECBlockOutputStream(new OzoneClientConfig(), replicationConfig,
        new BlockID(1, 1), xceiverClient, true);
    try {
      assertFailed(outputStream.write(ByteBuffer.wrap(DATA, 0, BUFFER_SIZE)));
      assertThat(outputStream.getIoException()).isNotNull();
    } finally {
      outputStream.cleanup(false);
    }
  }

  private static void assertFailed(CompletableFuture<ContainerCommandResponseProto> future) {
    assertThatThrownBy(future::get).isInstanceOf(ExecutionException.class);
  }

  /**
   * Tests an EC offline reconstruction scenario in which none of the ChunkInfo in an EC stripe have stripeChecksum.
   * Such ChunkInfo will exist for any EC data that was written in a version in which the ChunkInfo protobuf message did
   * not have the stripeChecksum field. Here, we assert that executePutBlock during reconstruction does not throw an
   * exception because of missing stripeChecksum. This essentially tests compatibility between an Ozone version that
   * did not have stripeChecksum and a version that has stripeChecksum.
   */
  @Test
  public void testMissingStripeChecksumDoesNotMakeExecutePutBlockFailDuringECReconstruction() throws IOException {
    // setup some parameters required for creating ECBlockOutputStream
    OzoneClientConfig config = new OzoneClientConfig();
    ECReplicationConfig replicationConfig = new ECReplicationConfig(3, 2);
    BlockID blockID = new BlockID(1, 1);
    DatanodeDetails datanodeDetails = MockDatanodeDetails.randomDatanodeDetails();
    Pipeline pipeline = Pipeline.newBuilder()
        .setId(datanodeDetails.getID())
        .setReplicationConfig(replicationConfig)
        .setNodes(ImmutableList.of(datanodeDetails))
        .setState(Pipeline.PipelineState.CLOSED)
        // we'll executePutBlock for the parity index 5 because stripeChecksum is written to either the first or the
        // parity indexes
        .setReplicaIndexes(ImmutableMap.of(datanodeDetails, 5)).build();

    BlockLocationInfo locationInfo = new BlockLocationInfo.Builder()
        .setBlockID(blockID)
        .setOffset(1)
        .setLength(10)
        .setPipeline(pipeline).build();

    /*
    The array of BlockData contains metadata about blocks and their chunks, and is read in executePutBlock. In
    this test, we deliberately don't write stripeChecksum to any chunk. The expectation is that executePutBlock
    should not throw an exception because of missing stripeChecksum.
     */
    BlockData[] blockData = createBlockDataWithoutStripeChecksum(blockID, replicationConfig);
    try (ECBlockOutputStream ecBlockOutputStream = createECBlockOutputStream(config, replicationConfig, blockID,
        pipeline)) {
      Assertions.assertDoesNotThrow(() -> ecBlockOutputStream.executePutBlock(true, true, locationInfo.getLength(),
          blockData));
    }
  }

  @Test
  public void testEcReconstructionStreamDisablesContainerAutoCreate() throws IOException {
    OzoneClientConfig config = new OzoneClientConfig();
    ECReplicationConfig replicationConfig = new ECReplicationConfig(3, 2);
    BlockID blockID = new BlockID(1, 1);
    DatanodeDetails datanodeDetails = MockDatanodeDetails.randomDatanodeDetails();
    Pipeline pipeline = Pipeline.newBuilder()
        .setId(datanodeDetails.getID())
        .setReplicationConfig(replicationConfig)
        .setNodes(ImmutableList.of(datanodeDetails))
        .setState(Pipeline.PipelineState.CLOSED)
        .setReplicaIndexes(ImmutableMap.of(datanodeDetails, 2))
        .build();

    try (ECBlockOutputStream ecBlockOutputStream = createECBlockOutputStream(config, replicationConfig,
        blockID, pipeline, false)) {
      assertFalse(ecBlockOutputStream.isContainerAutoCreate());
    }
  }

  @Test
  public void testEcClientStreamAllowsContainerAutoCreate() throws IOException {
    OzoneClientConfig config = new OzoneClientConfig();
    ECReplicationConfig replicationConfig = new ECReplicationConfig(3, 2);
    BlockID blockID = new BlockID(1, 1);
    DatanodeDetails datanodeDetails = MockDatanodeDetails.randomDatanodeDetails();
    Pipeline pipeline = Pipeline.newBuilder()
        .setId(datanodeDetails.getID())
        .setReplicationConfig(replicationConfig)
        .setNodes(ImmutableList.of(datanodeDetails))
        .setState(Pipeline.PipelineState.CLOSED)
        .setReplicaIndexes(ImmutableMap.of(datanodeDetails, 2))
        .build();

    try (ECBlockOutputStream ecBlockOutputStream = createECBlockOutputStream(config, replicationConfig,
        blockID, pipeline)) {
      assertTrue(ecBlockOutputStream.isContainerAutoCreate());
    }
  }

  /**
   * Creates a BlockData array with {@link ECReplicationConfig#getRequiredNodes()} number of elements.
   */
  private BlockData[] createBlockDataWithoutStripeChecksum(BlockID blockID, ECReplicationConfig replicationConfig) {
    int requiredNodes = replicationConfig.getRequiredNodes();
    BlockData[] blockDataArray = new BlockData[requiredNodes];

    // add just one ChunkInfo to each BlockData.
    for (int i = 0; i < requiredNodes; i++) {
      BlockData data = new BlockData(blockID);
      // create a ChunkInfo with no stripeChecksum
      ChunkInfo chunkInfo = new ChunkInfo("abc", 0, 10);
      data.addChunk(chunkInfo.getProtoBufMessage());
      blockDataArray[i] = data;
    }
    return blockDataArray;
  }

  private BlockOutputStream createBlockOutputStreamWithPendingWatches(BufferPool bufferPool, ExecutorService executor)
      throws IOException {
    return createBlockOutputStream(bufferPool, new MockXceiverClientSpi(MockPipeline.createRatisPipeline(), true),
        executor);
  }

  private BlockOutputStream createBlockOutputStream(BufferPool bufferPool)
      throws IOException {
    return createBlockOutputStream(bufferPool, new MockXceiverClientSpi(MockPipeline.createRatisPipeline()),
        newFixedThreadPool(10));
  }

  private BlockOutputStream createBlockOutputStream(BufferPool bufferPool, XceiverClientSpi xceiverClient,
      ExecutorService responseExecutor) throws IOException {

    final Pipeline pipeline = xceiverClient.getPipeline();

    final XceiverClientManager xcm = mock(XceiverClientManager.class);
    when(xcm.acquireClient(any()))
        .thenReturn(xceiverClient);

    OzoneClientConfig config = new OzoneClientConfig();
    config.setStreamBufferSize(BUFFER_SIZE);
    config.setStreamBufferMaxSize(2 * 1024 * 1024);
    config.setStreamBufferFlushDelay(true);
    config.setStreamBufferFlushSize(FLUSH_SIZE);
    config.setChecksumType(ChecksumType.NONE);
    config.setBytesPerChecksum(16 * 1024);
    StreamBufferArgs streamBufferArgs =
        StreamBufferArgs.getDefaultStreamBufferArgs(pipeline.getReplicationConfig(), config);

    return new RatisBlockOutputStream(
        new BlockID(1L, 1L),
        -1,
        xcm,
        pipeline,
        bufferPool,
        config,
        null,
        ContainerClientMetrics.acquire(),
        streamBufferArgs,
        () -> responseExecutor);
  }

  private ECBlockOutputStream createECBlockOutputStream(OzoneClientConfig clientConfig,
      ECReplicationConfig repConfig, BlockID blockID, Pipeline pipeline,
      boolean containerAutoCreate) throws IOException {
    return createECBlockOutputStream(clientConfig, repConfig, blockID, new MockXceiverClientSpi(pipeline),
        containerAutoCreate);
  }

  private ECBlockOutputStream createECBlockOutputStream(OzoneClientConfig clientConfig,
      ECReplicationConfig repConfig, BlockID blockID, XceiverClientSpi xceiverClient,
      boolean containerAutoCreate) throws IOException {
    final Pipeline pipeline = xceiverClient.getPipeline();
    final XceiverClientManager xcm = mock(XceiverClientManager.class);
    when(xcm.acquireClient(any()))
        .thenReturn(xceiverClient);

    ContainerClientMetrics clientMetrics = ContainerClientMetrics.acquire();
    StreamBufferArgs streamBufferArgs =
        StreamBufferArgs.getDefaultStreamBufferArgs(repConfig, clientConfig);

    return new ECBlockOutputStream(blockID, xcm, pipeline, BufferPool.empty(), clientConfig, null,
        clientMetrics, streamBufferArgs, () -> newFixedThreadPool(2), containerAutoCreate);
  }

  private ECBlockOutputStream createECBlockOutputStream(OzoneClientConfig clientConfig,
      ECReplicationConfig repConfig, BlockID blockID, Pipeline pipeline) throws IOException {
    return createECBlockOutputStream(clientConfig, repConfig, blockID, pipeline, true);
  }

  /**
   * XCeiverClient which simulates responses.
   */
  private static class MockXceiverClientSpi extends XceiverClientSpi {

    private final Pipeline pipeline;

    private final AtomicInteger counter = new AtomicInteger();
    private int i;
    private Result replyResult = Result.SUCCESS;
    private long lastPutBlockIndex;
    private final boolean pendingWatches;

    MockXceiverClientSpi(Pipeline pipeline) {
      this(pipeline, false);
    }

    MockXceiverClientSpi(Pipeline pipeline, boolean pendingWatches) {
      super();
      this.pipeline = pipeline;
      this.pendingWatches = pendingWatches;
    }

    @Override
    public void connect() {

    }

    @Override
    public void close() {

    }

    @Override
    public Pipeline getPipeline() {
      return pipeline;
    }

    @Override
    public XceiverClientReply sendCommandAsync(ContainerCommandRequestProto request) {

      if (!request.hasVersion()) {
        request = ContainerCommandRequestProto.newBuilder(request)
            .setVersion(ClientVersion.CURRENT.serialize()).build();
      }
      final long logIndex = counter.incrementAndGet();
      final ContainerCommandResponseProto.Builder builder =
          ContainerCommandResponseProto.newBuilder()
              .setResult(replyResult)
              .setCmdType(request.getCmdType());

      switch (request.getCmdType()) {
      case PutBlock:
        lastPutBlockIndex = logIndex;
        builder.setPutBlock(PutBlockResponseProto.newBuilder()
            .setCommittedBlockLength(
                GetCommittedBlockLengthResponseProto.newBuilder()
                    .setBlockID(request.getPutBlock().getBlockData().getBlockID().toBuilder()
                        .setBlockCommitSequenceId(logIndex))
                    .setBlockLength(
                        request.getPutBlock().getBlockData().getSize())
                    .build())
            .build());
        break;
      case WriteChunk:
        ByteString data = request.getWriteChunk().getData();
        final byte[] writePayload = data.toByteArray();
        for (byte b : writePayload) {
          assertEquals(DATA[i], b);
          ++i;
        }
        break;
      default:
        //no-op
      }
      final XceiverClientReply result = new XceiverClientReply(
          CompletableFuture.completedFuture(builder.build()));
      result.setLogIndex(logIndex);
      return result;

    }

    void setReplyResult(Result replyResult) {
      this.replyResult = replyResult;
    }

    long getLastPutBlockIndex() {
      return lastPutBlockIndex;
    }

    @Override
    public ReplicationType getPipelineType() {
      return null;
    }

    @Override
    public CompletableFuture<XceiverClientReply> watchForCommit(long index) {
      final ContainerCommandResponseProto.Builder builder =
          ContainerCommandResponseProto.newBuilder()
              .setCmdType(Type.WriteChunk)
              .setResult(Result.SUCCESS);
      final XceiverClientReply xceiverClientReply = new XceiverClientReply(
          CompletableFuture.completedFuture(builder.build()));
      xceiverClientReply.setLogIndex(index);
      return pendingWatches ? new CompletableFuture<>() : CompletableFuture.completedFuture(xceiverClientReply);
    }

    @Override
    public long getReplicatedMinCommitIndex() {
      return 0;
    }

    @Override
    public Map<DatanodeDetails, ContainerCommandResponseProto>
        sendCommandOnAllNodes(ContainerCommandRequestProto request) {
      return null;
    }
  }

  /**
   * Holds the submitted tasks until the test runs them, to control the order in which reply handlers run.
   */
  private static class HeldExecutor extends AbstractExecutorService {

    private final Deque<Runnable> tasks = new ArrayDeque<>();
    private boolean direct;

    @Override
    public void execute(Runnable task) {
      if (direct) {
        task.run();
      } else {
        tasks.addLast(task);
      }
    }

    /** Run the most recently submitted task. */
    void runLatest() {
      tasks.removeLast().run();
    }

    /**
     * Run the held tasks, the most recently submitted first, including those submitted meanwhile.
     * Then run each new task when it is submitted.
     */
    void runDirectly() {
      while (!tasks.isEmpty()) {
        runLatest();
      }
      direct = true;
    }

    @Override
    public void shutdown() {
    }

    @Override
    public List<Runnable> shutdownNow() {
      return Collections.emptyList();
    }

    @Override
    public boolean isShutdown() {
      return false;
    }

    @Override
    public boolean isTerminated() {
      return false;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
      return true;
    }
  }
}
