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

package org.apache.hadoop.ozone.container.common.transport.server.ratis;

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_CONTAINER_RATIS_STATEMACHINE_WRITE_WAIT_INTERVAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.ratis.ContainerCommandRequestMessage;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.ozone.container.common.interfaces.ContainerDispatcher;
import org.apache.hadoop.ozone.container.keyvalue.impl.KeyValueStreamDataChannel;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.ozone.test.tag.Flaky;
import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.DataStreamException;
import org.apache.ratis.server.DivisionInfo;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.apache.ratis.util.ProtoUtils;
import org.apache.ratis.util.function.CheckedConsumer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

/**
 * Test class to ContainerStateMachine class.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class ContainerStateMachineTests {
  private ContainerDispatcher dispatcher;
  private final OzoneConfiguration conf = new OzoneConfiguration();
  private ContainerStateMachine stateMachine;
  private ContainerStateMachine chainedStateMachine;
  private final List<ThreadPoolExecutor> executor = IntStream.range(0, 2).mapToObj(i -> new ThreadPoolExecutor(1, 1,
      0, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), new ThreadFactoryBuilder()
      .setDaemon(true)
      .setNameFormat("ChunkWriter-" + i + "-%d")
      .build())).collect(Collectors.toList());
  private final boolean isLeader;
  private static final String CONTAINER_DATA = "Test Data";

  ContainerStateMachineTests(boolean isLeader) {
    this.isLeader = isLeader;
  }

  @BeforeEach
  public void setup() throws IOException {
    conf.setTimeDuration(HDDS_CONTAINER_RATIS_STATEMACHINE_WRITE_WAIT_INTERVAL,
        1000_000_000, TimeUnit.NANOSECONDS);
    dispatcher = mock(ContainerDispatcher.class);
    ContainerController controller = mock(ContainerController.class);
    XceiverServerRatis ratisServer = mock(XceiverServerRatis.class);
    RaftServer raftServer = mock(RaftServer.class);
    RaftServer.Division division = mock(RaftServer.Division.class);
    RaftGroup raftGroup = mock(RaftGroup.class);
    DivisionInfo info = mock(DivisionInfo.class);
    RaftPeer raftPeer = mock(RaftPeer.class);
    when(ratisServer.getServer()).thenReturn(raftServer);
    when(raftServer.getDivision(any())).thenReturn(division);
    when(division.getGroup()).thenReturn(raftGroup);
    when(raftGroup.getPeer(any())).thenReturn(raftPeer);
    when(division.getInfo()).thenReturn(info);
    when(info.isLeader()).thenReturn(isLeader);
    when(ratisServer.getServerDivision(any())).thenReturn(division);
    stateMachine = newStateMachine(ReplicationType.RATIS, controller, ratisServer, raftServer);
    chainedStateMachine = newStateMachine(ReplicationType.CHAINED, controller, ratisServer, raftServer);
  }

  private ContainerStateMachine newStateMachine(ReplicationType type, ContainerController controller,
      XceiverServerRatis ratisServer, RaftServer raftServer) {
    final ContainerStateMachine sm = new ContainerStateMachine(null, RaftGroupId.randomId(), type,
        dispatcher, controller, executor, ratisServer, conf, "containerOp");
    try {
      sm.initialize(raftServer, sm.getGroupId(), null);
    } catch (Exception e) {
      // Ingore exception, as need init server to be closed
    }
    return sm;
  }

  @AfterEach
  public void teardown() {
    stateMachine.close();
    chainedStateMachine.close();
  }

  @AfterAll
  public void shutdown() {
    executor.forEach(ThreadPoolExecutor::shutdown);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testContainerNotOpenDoesNotMakeStateMachineUnhealthy(boolean writeData) throws Exception {
    RaftProtos.LogEntryProto entry = mock(RaftProtos.LogEntryProto.class);
    when(entry.getTerm()).thenReturn(1L);
    when(entry.getIndex()).thenReturn(1L);
    TransactionContext trx = mock(TransactionContext.class);
    ContainerStateMachine.Context context = mock(ContainerStateMachine.Context.class);
    when(trx.getLogEntry()).thenReturn(entry);
    when(trx.getStateMachineContext()).thenReturn(context);
    when(dispatcher.dispatch(any(), any())).thenReturn(ContainerProtos.ContainerCommandResponseProto.newBuilder()
        .setCmdType(writeData ? ContainerProtos.Type.WriteChunk : ContainerProtos.Type.PutBlock)
        .setResult(ContainerProtos.Result.CONTAINER_NOT_OPEN).build());

    Message message;
    if (writeData) {
      setUpMockRequestProtoReturn(context, 1, 1);
      message = stateMachine.write(entry, trx).get();
    } else {
      when(context.getLogProto()).thenReturn(newPutBlock(1, newBlockID(1, 1)));
      message = stateMachine.applyTransaction(trx).get();
    }
    assertEquals(ContainerProtos.Result.CONTAINER_NOT_OPEN,
        ContainerProtos.ContainerCommandResponseProto.parseFrom(message.getContent()).getResult());
    assertTrue(stateMachine.isStateMachineHealthy());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testWriteFailure(boolean failWithException) throws ExecutionException, InterruptedException {
    RaftProtos.LogEntryProto entry = mock(RaftProtos.LogEntryProto.class);
    when(entry.getTerm()).thenReturn(1L);
    when(entry.getIndex()).thenReturn(1L);
    RaftProtos.LogEntryProto entryNext = mock(RaftProtos.LogEntryProto.class);
    when(entryNext.getTerm()).thenReturn(1L);
    when(entryNext.getIndex()).thenReturn(2L);
    TransactionContext trx = mock(TransactionContext.class);
    ContainerStateMachine.Context context = mock(ContainerStateMachine.Context.class);
    when(trx.getStateMachineContext()).thenReturn(context);

    setUpMockDispatcherReturn(failWithException);
    setUpMockRequestProtoReturn(context, 1, 1);

    ThrowableCatcher catcher = new ThrowableCatcher();

    stateMachine.write(entry, trx).exceptionally(catcher.asSetter()).get();
    verify(dispatcher, times(1)).dispatch(any(ContainerProtos.ContainerCommandRequestProto.class),
        any(DispatcherContext.class));
    reset(dispatcher);
    assertNotNull(catcher.getReceived());
    assertResults(failWithException, catcher.getCaught());

    // Writing data to another container(containerId 2) should also fail.
    setUpMockRequestProtoReturn(context, 2, 1);
    stateMachine.write(entryNext, trx).exceptionally(catcher.asSetter()).get();
    verify(dispatcher, times(0)).dispatch(any(ContainerProtos.ContainerCommandRequestProto.class),
        any(DispatcherContext.class));
    assertInstanceOf(StorageContainerException.class, catcher.getReceived().getCause());
    StorageContainerException sce = (StorageContainerException) catcher.getReceived().getCause();
    assertEquals(ContainerProtos.Result.CONTAINER_UNHEALTHY, sce.getResult());
  }

  @Test
  public void testWriteFailsWhenDispatcherThrowsError() throws Exception {
    RaftProtos.LogEntryProto entry = mock(RaftProtos.LogEntryProto.class);
    when(entry.getTerm()).thenReturn(1L);
    when(entry.getIndex()).thenReturn(1L);
    TransactionContext trx = mock(TransactionContext.class);
    ContainerStateMachine.Context context = mock(ContainerStateMachine.Context.class);
    when(trx.getStateMachineContext()).thenReturn(context);
    setUpMockRequestProtoReturn(context, 1, 1);
    final OutOfMemoryError error = new OutOfMemoryError("injected");
    when(dispatcher.dispatch(any(), any())).thenThrow(error);

    final CompletableFuture<Message> write = stateMachine.write(entry, trx);

    // The future must complete, otherwise Ratis keeps waiting for the write.
    final ExecutionException e = assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS));
    assertSame(error, e.getCause());
    assertFalse(stateMachine.isStateMachineHealthy());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Flaky("HDDS-14962")
  public void testApplyTransactionFailure(boolean failWithException) throws ExecutionException,
      InterruptedException, IOException {
    RaftProtos.LogEntryProto entry = mock(RaftProtos.LogEntryProto.class);
    when(entry.getTerm()).thenReturn(1L);
    when(entry.getIndex()).thenReturn(1L);
    TransactionContext trx = mock(TransactionContext.class);
    ContainerStateMachine.Context context = mock(ContainerStateMachine.Context.class);
    when(trx.getLogEntry()).thenReturn(entry);
    when(trx.getStateMachineContext()).thenReturn(context);

    setUpMockDispatcherReturn(failWithException);
    // Failing apply transaction on congtainer 1.
    setUpLogProtoReturn(context, 1, 1);
    ThrowableCatcher catcher = new ThrowableCatcher();
    //apply transaction will fail because of runtime exception thrown by dispatcher, which marks the first
    // failure on container 1.
    stateMachine.applyTransaction(trx).exceptionally(catcher.asSetter()).get();
    verify(dispatcher, times(1)).dispatch(any(ContainerProtos.ContainerCommandRequestProto.class),
        any(DispatcherContext.class));
    reset(dispatcher);
    assertNotNull(catcher.getCaught());
    assertResults(failWithException, catcher.getCaught());
    // Another apply transaction on same container 1 should fail because the previous apply transaction failed.
    stateMachine.applyTransaction(trx).exceptionally(catcher.asSetter()).get();
    verify(dispatcher, times(0)).dispatch(any(ContainerProtos.ContainerCommandRequestProto.class),
        any(DispatcherContext.class));
    assertInstanceOf(StorageContainerException.class, catcher.getReceived());
    StorageContainerException sce = (StorageContainerException) catcher.getReceived();
    assertEquals(ContainerProtos.Result.CONTAINER_UNHEALTHY, sce.getResult());

    // Another apply transaction on a different container 2 shouldn't fail because the previous apply transaction
    // failure was only on container 1.
    setUpLogProtoReturn(context, 2, 1);
    reset(dispatcher);
    catcher.getCaught().set(null);
    when(dispatcher.dispatch(any(), any())).thenReturn(ContainerProtos.ContainerCommandResponseProto
        .newBuilder().setCmdType(ContainerProtos.Type.WriteChunk).setResult(ContainerProtos.Result.SUCCESS)
        .build());
    Message succcesfulTransaction = stateMachine.applyTransaction(trx).exceptionally(catcher.asSetter()).get();
    verify(dispatcher, times(1)).dispatch(any(ContainerProtos.ContainerCommandRequestProto.class),
        any(DispatcherContext.class));
    assertNull(catcher.getReceived());
    ContainerProtos.ContainerCommandResponseProto resp =
        ContainerProtos.ContainerCommandResponseProto.parseFrom(succcesfulTransaction.getContent());
    assertEquals(ContainerProtos.Result.SUCCESS, resp.getResult());
  }

  @Test
  public void testWriteTimout() throws Exception {
    RaftProtos.LogEntryProto entry = mock(RaftProtos.LogEntryProto.class);
    when(entry.getTerm()).thenReturn(1L);
    when(entry.getIndex()).thenReturn(1L);
    RaftProtos.LogEntryProto entryNext = mock(RaftProtos.LogEntryProto.class);
    when(entryNext.getTerm()).thenReturn(1L);
    when(entryNext.getIndex()).thenReturn(2L);
    TransactionContext trx = mock(TransactionContext.class);
    ContainerStateMachine.Context context = mock(ContainerStateMachine.Context.class);
    when(trx.getStateMachineContext()).thenReturn(context);
    doAnswer(e -> {
      try {
        Thread.sleep(200000);
      } catch (InterruptedException ie) {
        Thread.currentThread().interrupt();
        throw ie;
      }
      return null;
    }).when(dispatcher).dispatch(any(), any());

    setUpMockRequestProtoReturn(context, 1, 1);
    ThrowableCatcher catcher = new ThrowableCatcher();

    CompletableFuture<Message> firstWrite = stateMachine.write(entry, trx);
    Thread.sleep(2000);
    CompletableFuture<Message> secondWrite = stateMachine.write(entryNext, trx);
    firstWrite.exceptionally(catcher.asSetter()).get();
    assertNotNull(catcher.getCaught());
    assertInstanceOf(InterruptedException.class, catcher.getReceived().getCause());

    secondWrite.exceptionally(catcher.asSetter()).get();
    assertNotNull(catcher.getReceived().getCause());
    assertInstanceOf(StorageContainerException.class, catcher.getReceived().getCause());
    StorageContainerException sce = (StorageContainerException) catcher.getReceived().getCause();
    assertEquals(ContainerProtos.Result.CONTAINER_INTERNAL_ERROR, sce.getResult());
  }

  @Test
  public void testTransferToReadBlock() throws Exception {
    final ByteString first = ByteString.copyFromUtf8("first data");
    final List<ContainerProtos.ContainerCommandResponseProto> responses = Arrays.asList(
        readBlockResponse(0, first), readBlockResponse(first.size(), ByteString.copyFromUtf8("second data")));
    setUpMockReadBlock(observer -> responses.forEach(observer::onNext));
    final List<ByteBuffer> replies = new ArrayList<>();
    final WritableByteChannel stream = newReadStream(replies);

    final long written = stateMachine.transferTo(newRequest(ContainerProtos.Type.ReadBlock), stream);

    // Each response is one reply: [metadata length][the response without its data][data]
    assertEquals(responses.size(), replies.size());
    long replyBytes = 0;
    for (int i = 0; i < responses.size(); i++) {
      final ContainerProtos.ContainerCommandResponseProto response = responses.get(i);
      final ByteBuffer reply = replies.get(i);
      replyBytes += reply.remaining();
      assertEquals(readBlockResponse(response.getReadBlock().getOffset(), ByteString.EMPTY), parseMetadata(reply));
      assertEquals(response.getReadBlock().getData(), ByteString.copyFrom(reply));
    }
    assertEquals(replyBytes, written);
    verify(stream).close();
  }

  @Test
  public void testTransferToReadBlockErrorResponse() throws Exception {
    final ContainerProtos.ContainerCommandResponseProto error = errorResponse();
    setUpMockReadBlock(observer -> observer.onNext(error));
    final List<ByteBuffer> replies = new ArrayList<>();
    final WritableByteChannel stream = newReadStream(replies);

    stateMachine.transferTo(newRequest(ContainerProtos.Type.ReadBlock), stream);

    assertEquals(1, replies.size());
    assertEquals(error, parseMetadata(replies.get(0)));
    assertFalse(replies.get(0).hasRemaining());
    verify(stream).close();
  }

  /** The stream stays open, so Ratis sends the failure as the terminal reply. */
  @Test
  public void testTransferToReadBlockReadFailure() throws Exception {
    final StatusRuntimeException failure = Status.OUT_OF_RANGE.withDescription("Offset past EOF").asRuntimeException();
    setUpMockReadBlock(observer -> observer.onError(failure));
    final WritableByteChannel stream = mock(WritableByteChannel.class);

    final IOException e = assertThrows(IOException.class,
        () -> stateMachine.transferTo(newRequest(ContainerProtos.Type.ReadBlock), stream));

    final DataStreamException error = new DataStreamException(RaftPeerId.valueOf("s0"), e);
    final RaftProtos.ThrowableProto proto = ProtoUtils.toThrowableProto(error);
    assertTrue(ProtoUtils.toThrowable(proto, DataStreamException.class).getMessage().contains(failure.getMessage()));
    verify(stream, never()).write(any());
    verify(stream, never()).close();
  }

  @Test
  public void testTransferToReadBlockWriteFailure() throws Exception {
    setUpMockReadBlock(observer -> {
      final StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
          () -> observer.onNext(readBlockResponse(0, ByteString.EMPTY)));
      // KeyValueHandler passes a CANCELLED status on, so the dispatcher does not scan the container.
      assertEquals(Status.Code.CANCELLED, e.getStatus().getCode());
    });
    final IOException failure = new IOException("Connection closed");
    final WritableByteChannel stream = mock(WritableByteChannel.class);
    when(stream.write(any())).thenThrow(failure);

    final IOException e = assertThrows(IOException.class,
        () -> stateMachine.transferTo(newRequest(ContainerProtos.Type.ReadBlock), stream));

    assertSame(failure, e.getCause());
    verify(stream, times(1)).write(any());
    verify(stream, never()).close();
  }

  @Test
  public void testTransferToUnsupportedCommand() throws Exception {
    final WritableByteChannel stream = mock(WritableByteChannel.class);

    assertThrows(IOException.class, () -> stateMachine.transferTo(newRequest(ContainerProtos.Type.GetBlock), stream));

    verify(dispatcher, never()).streamDataReadOnly(any(), any(), any(), any());
    verify(stream, never()).write(any());
  }

  private void setUpMockReadBlock(Consumer<StreamObserver<ContainerProtos.ContainerCommandResponseProto>> readBlock) {
    doAnswer(invocation -> {
      readBlock.accept(invocation.getArgument(1));
      return null;
    }).when(dispatcher).streamDataReadOnly(any(), any(), any(), any());
  }

  private static Message newRequest(ContainerProtos.Type type) {
    return ContainerCommandRequestMessage.toMessage(ContainerProtos.ContainerCommandRequestProto.newBuilder()
        .setCmdType(type)
        .setContainerID(1)
        .setDatanodeUuid(UUID.randomUUID().toString())
        .build(), null);
  }

  private static ContainerProtos.ContainerCommandResponseProto readBlockResponse(long offset, ByteString data) {
    return ContainerProtos.ContainerCommandResponseProto.newBuilder()
        .setCmdType(ContainerProtos.Type.ReadBlock)
        .setResult(ContainerProtos.Result.SUCCESS)
        .setReadBlock(ContainerProtos.ReadBlockResponseProto.newBuilder()
            .setOffset(offset)
            .setData(data))
        .build();
  }

  private static ContainerProtos.ContainerCommandResponseProto errorResponse() {
    return ContainerProtos.ContainerCommandResponseProto.newBuilder()
        .setCmdType(ContainerProtos.Type.ReadBlock)
        .setResult(ContainerProtos.Result.CONTAINER_NOT_FOUND)
        .setMessage("Container not found")
        .build();
  }

  /** @return a mock Ratis read-only stream, which sends each buffer as one reply and does not move its position. */
  private static WritableByteChannel newReadStream(List<ByteBuffer> replies) throws IOException {
    final WritableByteChannel stream = mock(WritableByteChannel.class);
    when(stream.write(any())).thenAnswer(invocation -> {
      final ByteBuffer buffer = invocation.getArgument(0);
      final ByteBuffer reply = ByteBuffer.allocate(buffer.remaining());
      reply.put(buffer.duplicate());
      reply.flip();
      replies.add(reply);
      return reply.remaining();
    });
    return stream;
  }

  /** Parses the metadata of a reply, and moves the reply to its data. */
  private static ContainerProtos.ContainerCommandResponseProto parseMetadata(ByteBuffer reply) throws IOException {
    final int length = reply.getInt();
    final ByteBuffer metadata = reply.slice();
    metadata.limit(length);
    reply.position(reply.position() + length);
    return ContainerProtos.ContainerCommandResponseProto.parseFrom(metadata);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testStreamCommandDrainsBuffersBeforePutBlock(boolean sync) throws Exception {
    final KeyValueStreamDataChannel channel = mock(KeyValueStreamDataChannel.class);
    final StateMachine.DataStream stream = setUpStream(channel);

    stream.onCommand(newPutBlockCommand(sync), 0).get();

    final InOrder inOrder = inOrder(channel, dispatcher);
    inOrder.verify(channel).drainBuffers();
    inOrder.verify(channel, times(sync ? 1 : 0)).force(false);
    inOrder.verify(dispatcher).dispatch(argThat(r -> r.getCmdType() == ContainerProtos.Type.PutBlock),
        argThat(c -> DispatcherContext.op(c) == DispatcherContext.Op.STREAM_COMMAND));
  }

  @Test
  public void testStreamCommandNotDispatchedIfDrainFails() throws Exception {
    final KeyValueStreamDataChannel channel = mock(KeyValueStreamDataChannel.class);
    doThrow(new IOException("drain failed")).when(channel).drainBuffers();
    final StateMachine.DataStream stream = setUpStream(channel);

    final ExecutionException e = assertThrows(ExecutionException.class,
        () -> stream.onCommand(newPutBlockCommand(), 0).get());
    assertInstanceOf(IOException.class, e.getCause());
    verify(dispatcher, never()).dispatch(argThat(r -> r.getCmdType() == ContainerProtos.Type.PutBlock), any());
  }

  @Test
  public void testStreamCommandWithUnexpectedDataChannel() throws Exception {
    final StateMachine.DataStream stream = setUpStream(mock(StateMachine.DataChannel.class));

    final ExecutionException e = assertThrows(ExecutionException.class,
        () -> stream.onCommand(newPutBlockCommand(), 0).get());
    assertInstanceOf(IllegalStateException.class, e.getCause());
    verify(dispatcher, never()).dispatch(argThat(r -> r.getCmdType() == ContainerProtos.Type.PutBlock), any());
  }

  @ParameterizedTest
  @EnumSource(value = ContainerProtos.Type.class, names = {"StreamInit", "StreamInitWithPutBlock"})
  public void testStreamOpenedOnlyIfStreamInitSucceeds(ContainerProtos.Type streamInitType) throws Exception {
    when(dispatcher.dispatch(any(), any())).thenReturn(ContainerProtos.ContainerCommandResponseProto.newBuilder()
        .setCmdType(streamInitType).setResult(ContainerProtos.Result.BLOCK_TOKEN_VERIFICATION_FAILED).build());

    final ExecutionException e = assertThrows(
        ExecutionException.class, () -> stateMachine.stream(newStreamRequest(streamInitType)).get());
    assertInstanceOf(StorageContainerException.class, e.getCause());
    final StorageContainerException sce = (StorageContainerException) e.getCause();
    assertEquals(ContainerProtos.Result.BLOCK_TOKEN_VERIFICATION_FAILED, sce.getResult());
    verify(dispatcher, never()).getStreamDataChannel(any(), any());
  }

  @Test
  public void testStreamCommandPutBlockNotMatchingStreamBlockIsRejected() throws Exception {
    final StateMachine.DataStream stream = setUpStream(mock(KeyValueStreamDataChannel.class));

    for (ContainerProtos.ContainerCommandRequestProto putBlock : newPutBlocksNotMatchingStreamBlock()) {
      final ByteBuffer command = ContainerCommandRequestMessage.toMessage(putBlock, null).getContent()
          .asReadOnlyByteBuffer();
      final ExecutionException e = assertThrows(ExecutionException.class, () -> stream.onCommand(command, 0).get());
      final StorageContainerException sce = assertInstanceOf(StorageContainerException.class, e.getCause());
      assertEquals(ContainerProtos.Result.MALFORMED_REQUEST, sce.getResult());
    }
    verify(dispatcher, never()).dispatch(argThat(r -> r.getCmdType() == ContainerProtos.Type.PutBlock), any());

    stream.onCommand(newPutBlockCommand(), 0).get();
    verify(dispatcher).dispatch(argThat(r -> r.getCmdType() == ContainerProtos.Type.PutBlock),
        argThat(c -> DispatcherContext.op(c) == DispatcherContext.Op.STREAM_COMMAND));
  }

  @Test
  public void testStreamClosePutBlockNotMatchingStreamBlockIsRejected() throws Exception {
    final AtomicReference<CheckedConsumer<ContainerProtos.ContainerCommandRequestProto, IOException>> closePutBlock
        = new AtomicReference<>();
    setUpStream(mock(KeyValueStreamDataChannel.class), ContainerProtos.Type.StreamInitWithPutBlock, closePutBlock);

    for (ContainerProtos.ContainerCommandRequestProto request : newPutBlocksNotMatchingStreamBlock()) {
      final StorageContainerException e = assertThrows(StorageContainerException.class,
          () -> closePutBlock.get().accept(request));
      assertEquals(ContainerProtos.Result.MALFORMED_REQUEST, e.getResult());
    }
    verify(dispatcher, never()).dispatch(argThat(r -> r.getCmdType() == ContainerProtos.Type.PutBlock), any());

    closePutBlock.get().accept(newPutBlock(1, newBlockID()));
    verify(dispatcher).dispatch(argThat(r -> r.getCmdType() == ContainerProtos.Type.PutBlock),
        argThat(c -> DispatcherContext.op(c) == DispatcherContext.Op.STREAM_LINK));
  }

  @Test
  public void testStreamClosePutBlockFailsIfDispatchFails() throws Exception {
    final AtomicReference<CheckedConsumer<ContainerProtos.ContainerCommandRequestProto, IOException>> closePutBlock
        = new AtomicReference<>();
    setUpStream(mock(KeyValueStreamDataChannel.class), ContainerProtos.Type.StreamInitWithPutBlock, closePutBlock);
    when(dispatcher.dispatch(any(), any())).thenReturn(
        ContainerProtos.ContainerCommandResponseProto.newBuilder()
            .setCmdType(ContainerProtos.Type.PutBlock)
            .setResult(ContainerProtos.Result.CLOSED_CONTAINER_IO)
            .setMessage("Requested operation not allowed as ContainerState is CLOSED")
            .build());

    final StorageContainerException e = assertThrows(
        StorageContainerException.class, () -> closePutBlock.get().accept(newPutBlock(1, newBlockID())));
    assertEquals(ContainerProtos.Result.CLOSED_CONTAINER_IO, e.getResult());
    verify(dispatcher).dispatch(
        argThat(r -> r.getCmdType() == ContainerProtos.Type.PutBlock),
        argThat(c -> DispatcherContext.op(c) == DispatcherContext.Op.STREAM_LINK));
  }

  @Test
  public void testChainedStartTransactionUnsupported() throws Exception {
    final ContainerProtos.ContainerCommandRequestProto putBlock = newPutBlock(1, newBlockID());
    final RaftClientRequest request = RaftClientRequest.newBuilder()
        .setClientId(ClientId.randomId())
        .setServerId(RaftPeerId.valueOf("s0"))
        .setGroupId(RaftGroupId.randomId())
        .setCallId(1)
        .setMessage(ContainerCommandRequestMessage.toMessage(putBlock, null))
        .setType(RaftClientRequest.writeRequestType())
        .build();

    final TransactionContext trx = chainedStateMachine.startTransaction(request);
    assertUnsupported(trx.getException());
    verify(dispatcher, never()).validateContainerCommand(any());
  }

  @Test
  public void testChainedFollowerStartTransactionUnsupported() {
    final ContainerProtos.ContainerCommandRequestProto putBlock = newPutBlock(1, newBlockID());
    final RaftProtos.LogEntryProto entry = RaftProtos.LogEntryProto.newBuilder()
        .setTerm(1)
        .setIndex(1)
        .setStateMachineLogEntry(RaftProtos.StateMachineLogEntryProto.newBuilder()
            .setLogData(ContainerCommandRequestMessage.toMessage(putBlock, null).getContent()))
        .build();

    final TransactionContext trx = chainedStateMachine.startTransaction(entry, RaftProtos.RaftPeerRole.FOLLOWER);
    assertUnsupported(trx.getException());
  }

  @Test
  public void testChainedApplyTransactionUnsupported() {
    final ExecutionException e = assertThrows(ExecutionException.class,
        () -> chainedStateMachine.applyTransaction(mock(TransactionContext.class)).get());
    assertUnsupported(e.getCause());
    verify(dispatcher, never()).dispatch(any(), any());
  }

  private static void assertUnsupported(Throwable t) {
    final StorageContainerException sce = assertInstanceOf(StorageContainerException.class, t);
    assertEquals(ContainerProtos.Result.UNSUPPORTED_REQUEST, sce.getResult());
  }

  /** Set up a stream in a CHAINED pipeline since stream commands are only supported in CHAINED pipelines. */
  private StateMachine.DataStream setUpStream(StateMachine.DataChannel channel) throws Exception {
    return setUpStream(chainedStateMachine, channel, ContainerProtos.Type.StreamInit, new AtomicReference<>());
  }

  private StateMachine.DataStream setUpStream(StateMachine.DataChannel channel, ContainerProtos.Type streamInitType,
      AtomicReference<CheckedConsumer<ContainerProtos.ContainerCommandRequestProto, IOException>> closePutBlock)
      throws Exception {
    return setUpStream(stateMachine, channel, streamInitType, closePutBlock);
  }

  private StateMachine.DataStream setUpStream(ContainerStateMachine sm, StateMachine.DataChannel channel,
      ContainerProtos.Type streamInitType,
      AtomicReference<CheckedConsumer<ContainerProtos.ContainerCommandRequestProto, IOException>> closePutBlock)
      throws Exception {
    when(dispatcher.dispatch(any(), any())).thenReturn(ContainerProtos.ContainerCommandResponseProto.newBuilder()
        .setCmdType(ContainerProtos.Type.PutBlock).setResult(ContainerProtos.Result.SUCCESS).build());
    when(dispatcher.getStreamDataChannel(any(), any())).thenAnswer(invocation -> {
      closePutBlock.set(invocation.getArgument(1));
      return channel;
    });
    return sm.stream(newStreamRequest(streamInitType)).get();
  }

  private RaftClientRequest newStreamRequest(ContainerProtos.Type streamInitType) {
    final ContainerProtos.ContainerCommandRequestProto streamInit = ContainerProtos.ContainerCommandRequestProto
        .newBuilder()
        .setCmdType(streamInitType)
        .setWriteChunk(ContainerProtos.WriteChunkRequestProto.newBuilder().setBlockID(newBlockID()).build())
        .setContainerID(1)
        .setDatanodeUuid(UUID.randomUUID().toString())
        .build();
    final RaftClientRequest request = mock(RaftClientRequest.class);
    when(request.getMessage()).thenReturn(ContainerCommandRequestMessage.toMessage(streamInit, null));
    return request;
  }

  private static ByteBuffer newPutBlockCommand() {
    return newPutBlockCommand(false);
  }

  private static ByteBuffer newPutBlockCommand(boolean sync) {
    final ContainerProtos.ContainerCommandRequestProto putBlock = ContainerProtos.ContainerCommandRequestProto
        .newBuilder()
        .setCmdType(ContainerProtos.Type.PutBlock)
        .setPutBlock(ContainerProtos.PutBlockRequestProto.newBuilder()
            .setBlockData(ContainerProtos.BlockData.newBuilder().setBlockID(newBlockID()).build())
            .setSync(sync))
        .setContainerID(1)
        .setDatanodeUuid(UUID.randomUUID().toString())
        .build();
    return ContainerCommandRequestMessage.toMessage(putBlock, null).getContent().asReadOnlyByteBuffer();
  }

  private static ContainerProtos.ContainerCommandRequestProto newPutBlock(long containerID,
      ContainerProtos.DatanodeBlockID blockID) {
    return ContainerProtos.ContainerCommandRequestProto.newBuilder()
        .setCmdType(ContainerProtos.Type.PutBlock)
        .setPutBlock(ContainerProtos.PutBlockRequestProto.newBuilder()
            .setBlockData(ContainerProtos.BlockData.newBuilder().setBlockID(blockID).build()))
        .setContainerID(containerID)
        .setDatanodeUuid(UUID.randomUUID().toString())
        .build();
  }

  /** PutBlocks that do not match the stream block (container 1, local ID 1). */
  private static List<ContainerProtos.ContainerCommandRequestProto> newPutBlocksNotMatchingStreamBlock() {
    return Arrays.asList(
        newPutBlock(1, newBlockID(1, 2)),
        newPutBlock(2, newBlockID(2, 1)),
        newPutBlock(2, newBlockID()));
  }

  private static ContainerProtos.DatanodeBlockID newBlockID() {
    return newBlockID(1, 1);
  }

  private static ContainerProtos.DatanodeBlockID newBlockID(long containerID, long localID) {
    return ContainerProtos.DatanodeBlockID.newBuilder().setContainerID(containerID).setLocalID(localID).build();
  }

  private void setUpMockDispatcherReturn(boolean failWithException) {
    if (failWithException) {
      when(dispatcher.dispatch(any(), any())).thenThrow(new RuntimeException());
    } else {
      when(dispatcher.dispatch(any(), any())).thenReturn(ContainerProtos.ContainerCommandResponseProto
          .newBuilder().setCmdType(ContainerProtos.Type.WriteChunk)
          .setResult(ContainerProtos.Result.CONTAINER_INTERNAL_ERROR)
          .build());
    }
  }

  private void setUpMockRequestProtoReturn(ContainerStateMachine.Context context,
                                           int containerId, int localId) {
    when(context.getRequestProto()).thenReturn(ContainerProtos.ContainerCommandRequestProto.newBuilder()
        .setCmdType(ContainerProtos.Type.WriteChunk).setWriteChunk(
            ContainerProtos.WriteChunkRequestProto.newBuilder().setData(ByteString.copyFromUtf8(CONTAINER_DATA))
                .setBlockID(
                    ContainerProtos.DatanodeBlockID.newBuilder().setContainerID(containerId)
                        .setLocalID(localId).build()).build())
        .setContainerID(containerId)
        .setDatanodeUuid(UUID.randomUUID().toString()).build());
  }

  private void assertResults(boolean failWithException, AtomicReference<Throwable> throwable) {
    if (failWithException) {
      assertInstanceOf(RuntimeException.class, throwable.get());
    } else {
      Throwable th = throwable.get();
      if (null != th.getCause()) {
        th = th.getCause();
      }
      assertInstanceOf(StorageContainerException.class, th);
      StorageContainerException sce = (StorageContainerException) th;
      assertEquals(ContainerProtos.Result.CONTAINER_INTERNAL_ERROR, sce.getResult());
    }
  }

  private void setUpLogProtoReturn(ContainerStateMachine.Context context, int containerId, int localId) {
    when(context.getLogProto()).thenReturn(ContainerProtos.ContainerCommandRequestProto.newBuilder()
        .setCmdType(ContainerProtos.Type.WriteChunk).setWriteChunk(
            ContainerProtos.WriteChunkRequestProto.newBuilder().setBlockID(
                ContainerProtos.DatanodeBlockID.newBuilder().
                    setContainerID(containerId).setLocalID(localId).build()).build())
        .setContainerID(containerId)
        .setDatanodeUuid(UUID.randomUUID().toString()).build());
  }

  private static class ThrowableCatcher {

    private final AtomicReference<Throwable> caught = new AtomicReference<>(null);

    public Function<Throwable, ? extends Message> asSetter() {
      return t -> {
        caught.set(t);
        return null;
      };
    }

    public AtomicReference<Throwable> getCaught() {
      return caught;
    }

    public Throwable getReceived() {
      return caught.get();
    }

    public void reset() {
      caught.set(null);
    }
  }
}
