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

import static org.apache.hadoop.hdds.scm.storage.PositionedReadTestHelper.BUFFER_SIZE;
import static org.apache.hadoop.hdds.scm.storage.PositionedReadTestHelper.SOURCE_SIZE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChecksumData;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ReadBlockResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Type;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.StreamingReadResponse;
import org.apache.hadoop.hdds.scm.StreamingReaderSpi;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.XceiverClientGrpc;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.security.token.OzoneBlockTokenIdentifier;
import org.apache.hadoop.ozone.common.Checksum;
import org.apache.hadoop.ozone.common.OzoneChecksumException;
import org.apache.hadoop.security.token.Token;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.stub.ClientCallStreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/**
 * Tests for StreamBlockInputStream custom configuration behavior.
 */
public class TestStreamBlockInputStream {

  private static final Duration STREAM_READ_TIMEOUT = Duration.ofSeconds(5);
  private static final int KB = 1 << 10;
  private static final Function<BlockID, BlockLocationInfo> NO_REFRESH = b -> null;

  @Test
  public void testPositionedReadsOverlapWithoutMovingCursor() throws Exception {
    XceiverClientGrpc client = mock(XceiverClientGrpc.class);
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    when(factory.acquireClientForReadData(any())).thenReturn(client);
    Map<StreamingReadResponse, StreamingReaderSpi> readers = new ConcurrentHashMap<>();
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      StreamingReadResponse response = new StreamingReadResponse(
          MockDatanodeDetails.randomDatanodeDetails(), mock(ClientCallStreamObserver.class));
      reader.setStreamingReadResponse(response);
      readers.put(response, reader);
      return null;
    }).when(client).initStreamRead(any(), any(), any());
    CountDownLatch started = new CountDownLatch(2);
    doAnswer(inv -> {
      ContainerCommandRequestProto request = inv.getArgument(0);
      started.countDown();
      assertTrue(started.await(5, TimeUnit.SECONDS), "positioned reads must overlap");
      long offset = request.getReadBlock().getOffset();
      assertEquals(2, request.getReadBlock().getLength(), "positioned reads must not request read-ahead");
      StreamingReaderSpi reader = readers.get(inv.getArgument(1));
      reader.onNext(buildResponseProto(new byte[] {(byte) offset}, offset));
      reader.onNext(buildResponseProto(new byte[] {(byte) (offset + 1)}, offset + 1));
      reader.onCompleted();
      return null;
    }).when(client).streamRead(any(), any());
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try (StreamBlockInputStream stream = new StreamBlockInputStream(newBlockInfo(new BlockID(1, 22), 100),
        mockStandalonePipeline(), null, factory, NO_REFRESH, newStreamReadConfig())) {
      stream.seek(50);
      Future<?> first = executor.submit(() -> {
        ByteBuffer buffer = ByteBuffer.allocate(2);
        stream.readFully(10, buffer);
        assertArrayEquals(new byte[] {10, 11}, buffer.array());
        return null;
      });
      Future<?> second = executor.submit(() -> {
        byte[] buffer = new byte[2];
        stream.readFully(20, buffer);
        assertArrayEquals(new byte[] {20, 21}, buffer);
        return null;
      });
      first.get(10, TimeUnit.SECONDS);
      second.get(10, TimeUnit.SECONDS);
      assertEquals(50, stream.getPos());
    } finally {
      executor.shutdownNow();
    }
    verify(factory, times(2)).releaseClientForReadData(client, false);
    verify(client, times(2)).completeStreamRead();
    for (StreamingReadResponse response : readers.keySet()) {
      verify(response.getRequestObserver()).onCompleted();
    }
  }

  @Test
  public void testIncompletePositionedReadReleasesResources() throws Exception {
    ClientCallStreamObserver<ContainerCommandRequestProto> observer = mock(ClientCallStreamObserver.class);
    XceiverClientGrpc client = mockCapturingStreamingReadClient(observer, StreamingReaderSpi::onCompleted);
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    when(factory.acquireClientForReadData(any())).thenReturn(client);
    try (StreamBlockInputStream stream = new StreamBlockInputStream(newBlockInfo(new BlockID(1, 23), 100),
        mockStandalonePipeline(), null, factory, NO_REFRESH, newStreamReadConfig())) {
      stream.seek(50);
      ByteBuffer buffer = ByteBuffer.allocate(2);
      assertThrows(EOFException.class, () -> stream.readFully(10, buffer));
      assertEquals(0, buffer.position());
      assertEquals(50, stream.getPos());
    }
    verify(factory).releaseClientForReadData(client, false);
    verify(client).completeStreamRead();
    verify(observer).onCompleted();
  }

  @Test
  public void testFailedPositionedReadInitializationReleasesClient() throws Exception {
    XceiverClientGrpc client = mock(XceiverClientGrpc.class);
    doThrow(new IOException("initialization failed")).when(client).initStreamRead(any(), any(), any());
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    when(factory.acquireClientForReadData(any())).thenReturn(client);
    try (StreamBlockInputStream stream = new StreamBlockInputStream(newBlockInfo(new BlockID(1, 24), 100),
        mockStandalonePipeline(), null, factory, NO_REFRESH, newStreamReadConfig())) {
      assertThrows(IOException.class, () -> stream.readFully(10, ByteBuffer.allocate(2)));
    }
    verify(factory).releaseClientForReadData(client, false);
    verify(client, never()).completeStreamRead();
  }

  @Test
  public void testCustomStreamReadConfigIsApplied() throws Exception {
    // Arrange: create a config with non-default values
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setStreamReadPreReadSize(64L << 20);
    clientConfig.setStreamReadResponseDataSize(2 << 20);

    // Sanity check
    assertEquals(STREAM_READ_TIMEOUT, clientConfig.getStreamReadTimeout());
    // Create a dummy BlockID for the test
    BlockID blockID = new BlockID(1L, 1L);
    long length = 1024L;
    // Create a mock Pipeline instance.
    Pipeline pipeline = mock(Pipeline.class);

    Token<OzoneBlockTokenIdentifier> token = null;
    // Mock XceiverClientFactory since StreamBlockInputStream requires it in the constructor
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    // Create a StreamBlockInputStream instance
    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, length), pipeline, token,
        xceiverClientFactory, NO_REFRESH, clientConfig)) {

      // Assert: fields should match config values
      assertEquals(64L << 20, sbis.getMaxPreReadSize());
      assertEquals(2 << 20, sbis.getResponseDataSize());
      assertEquals(STREAM_READ_TIMEOUT, sbis.getReadTimeout());
    }
  }

  @Test
  public void testPositionedReadIsStateless() throws Exception {
    byte[] data = new byte[100];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) i;
    }
    try (StreamBlockInputStream sbis = newStreamForData(data)) {
      byte[] seq = new byte[10];
      assertEquals(10, sbis.read(seq, 0, 10));
      assertArrayEquals(Arrays.copyOfRange(data, 0, 10), seq);
      long posBeforePositionedRead = sbis.getPos();
      assertEquals(10, posBeforePositionedRead);

      ByteBuffer dst = ByteBuffer.allocate(15);
      int read = sbis.readPositioned(50, dst);
      assertEquals(15, read);
      dst.flip();
      byte[] positioned = new byte[15];
      dst.get(positioned);
      assertArrayEquals(Arrays.copyOfRange(data, 50, 65), positioned);
      assertEquals(posBeforePositionedRead, sbis.getPos());

      byte[] seq2 = new byte[10];
      assertEquals(10, sbis.read(seq2, 0, 10));
      assertArrayEquals(Arrays.copyOfRange(data, 10, 20), seq2);
    }
  }

  @Test
  public void testPositionedReadAtEof() throws Exception {
    byte[] data = new byte[100];
    try (StreamBlockInputStream sbis = newStreamForData(data)) {
      ByteBuffer dst = ByteBuffer.allocate(10);
      assertEquals(-1, sbis.readPositioned(data.length, dst));
      assertEquals(-1, sbis.readPositioned(data.length + 1, dst));
      ByteBuffer empty = ByteBuffer.allocate(1);
      empty.position(1);
      for (long position : new long[] {0, data.length, data.length + 1}) {
        assertEquals(0, sbis.readPositioned(position, empty));
        assertEquals(0, sbis.read(position, empty));
      }
    }
  }

  @Test
  public void testPositionedReadDoesNotReleasePermitWhenInitStreamReadFails() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setMaxReadRetryCount(0);
    BlockID blockID = new BlockID(1L, 18L);
    Pipeline pipeline = mockStandalonePipeline();

    // Like XceiverClientGrpc, fail before the gRPC call starts: initStreamRead then releases its own permit.
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doThrow(new IOException("initStreamRead failed"))
        .when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);
    doNothing().when(xceiverClientFactory).releaseClientForReadData(any(), anyBoolean());

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, 64L), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer dst = ByteBuffer.allocate(16);
      assertThrows(IOException.class, () -> sbis.readPositioned(0, dst));
    }

    verify(xceiverClient, never()).completeStreamRead();
  }

  @Test
  public void testPositionedReadReleasesUnexpectedClient() throws Exception {
    XceiverClientSpi client = mock(XceiverClientSpi.class);
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    when(factory.acquireClientForReadData(any(Pipeline.class))).thenReturn(client);
    try (StreamBlockInputStream stream = new StreamBlockInputStream(
        newBlockInfo(new BlockID(1, 25), 64), mockStandalonePipeline(), null, factory, NO_REFRESH,
        newStreamReadConfig())) {
      assertThrows(IOException.class, () -> stream.readPositioned(0, ByteBuffer.allocate(1)));
    }
    verify(factory).releaseClientForReadData(client, false);
  }

  @Test
  public void testConcurrentPositionedRead() throws Exception {
    byte[] data = TestChunkInputStream.generateRandomData(SOURCE_SIZE);
    try (StreamBlockInputStream sbis = newStreamForData(data)) {
      PositionedReadTestHelper.runConcurrentPositionedReads(data,
          (offset, buf) -> {
            int read = sbis.readPositioned(offset, buf);
            if (read != BUFFER_SIZE) {
              throw new AssertionError("expected " + BUFFER_SIZE + " bytes at " + offset
                  + " but read " + read);
            }
          });
    }
  }

  @Test
  public void testPositionedReadsReuseStreamsByDefault() {
    assertTrue(newStreamReadConfig().isStreamReadPreadReuseEnabled());
  }

  @Test
  public void testPositionedReadsDoNotReuseStreamsWhenDisabled() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    OzoneClientConfig config = newStreamReadConfig();
    config.setStreamReadPreadReuseEnabled(false);
    try (StreamBlockInputStream stream = dn.newStream(config)) {
      dn.assertPositionedRead(stream, 0, 10);
      dn.assertPositionedRead(stream, 10, 10);
    }
    verify(dn.client, times(2)).initStreamRead(any(), any(), any());
    verify(dn.client, never()).resumeStreamRead(any());
    assertEquals(2, dn.halfClosed.get());
  }

  @Test
  public void testSequentialPositionedReadsReuseOneStream() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      for (int i = 0; i < 5; i++) {
        dn.assertPositionedRead(stream, i * 20, 20);
      }
      verify(dn.client, times(1)).initStreamRead(any(), any(), any());
      // each read after the first takes back the permit the idle reader gave up
      verify(dn.client, times(4)).resumeStreamRead(any());
      verify(dn.client, times(5)).completeStreamRead();
      assertEquals(0, dn.halfClosed.get());
    }
    assertEquals(1, dn.halfClosed.get());
    // closing the idle reader must not release its permit again
    verify(dn.client, times(5)).completeStreamRead();
    // every read acquires the client, so the client cache sees it in use; each acquire is released
    verify(dn.factory, times(5)).acquireClientForReadData(any());
    verify(dn.factory, times(5)).releaseClientForReadData(dn.client, false);
  }

  /** An idle reader is only reused with the client the read acquired: one the client cache replaced is closed. */
  @Test
  public void testIdleReaderOfAReplacedClientIsNotReused() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      dn.assertPositionedRead(stream, 0, 10);
      assertEquals(0, dn.halfClosed.get());

      // the cache evicted the client, so the next acquire returns a new one for the same pipeline
      XceiverClientGrpc replacement = dn.replaceClient();
      dn.assertPositionedRead(stream, 10, 10);
      // the idle reader of the old client was closed and released its reference, and a stream opened on the new one
      assertEquals(1, dn.halfClosed.get());
      verify(dn.client, never()).resumeStreamRead(any());
      verify(replacement, times(1)).initStreamRead(any(), any(), any());
      verify(dn.factory, times(1)).releaseClientForReadData(dn.client, false);
    }
    verify(dn.factory, times(2)).acquireClientForReadData(any());
    verify(dn.factory, times(2)).releaseClientForReadData(any(), anyBoolean());
  }

  @Test
  public void testConcurrentPositionedReadsUseDistinctStreams() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      dn.readConcurrently(stream, 2);
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
      assertEquals(0, dn.halfClosed.get());

      // both streams are idle now and serve the next reads
      dn.readConcurrently(stream, 2);
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
    }
    assertEquals(2, dn.halfClosed.get());
  }

  @Test
  public void testIdleReadersAreBounded() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(1, Duration.ofMinutes(1)))) {
      dn.readConcurrently(stream, 2);
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
      // only one of the two streams is kept
      assertEquals(1, dn.halfClosed.get());

      dn.assertPositionedRead(stream, 30, 10);
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
    }
    assertEquals(2, dn.halfClosed.get());
  }

  @Test
  public void testFailedIdleReaderIsReplacedWithoutBlamingTheDatanode() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    ArgumentCaptor<Set<DatanodeID>> excluded = ArgumentCaptor.forClass(Set.class);
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      dn.assertPositionedRead(stream, 0, 10);
      // the idle stream broke: the next read retries on a new stream
      dn.failNextRequests.set(1);
      dn.assertPositionedRead(stream, 10, 10);
      verify(dn.client, times(2)).initStreamRead(any(), any(), excluded.capture());
      assertEquals(1, dn.halfClosed.get());
      assertThat(excluded.getValue()).isEmpty();

      dn.assertPositionedRead(stream, 20, 10);
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
    }
  }

  @Test
  public void testRetryAfterFailedIdleReaderUsesNewStream() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    ArgumentCaptor<Set<DatanodeID>> excluded = ArgumentCaptor.forClass(Set.class);
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      dn.readConcurrently(stream, 2);
      // both idle streams broke, e.g. the datanode restarted, before the client noticed
      dn.failNextRequests.set(1);
      dn.assertPositionedRead(stream, 10, 10);
      // the retry opened a new stream instead of leasing the other idle reader, which was dropped
      verify(dn.client, times(3)).initStreamRead(any(), any(), excluded.capture());
      assertEquals(2, dn.halfClosed.get());
      assertThat(excluded.getValue()).isEmpty();
    }
  }

  @Test
  public void testTrimmerClosesRemainingReadersAfterAFailure() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMillis(100)))) {
      dn.readConcurrently(stream, 2);
      // the first reader the trimmer closes fails to release its client
      doThrow(new IllegalStateException("injected")).doNothing()
          .when(dn.factory).releaseClientForReadData(any(), anyBoolean());
      GenericTestUtils.waitFor(() -> dn.halfClosed.get() == 2, 10, 10_000);
      verify(dn.factory, times(2)).releaseClientForReadData(dn.client, false);
    }
  }

  @Test
  public void testPositionedReadEndingAfterUnbufferClosesItsReader() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      Future<?> read = dn.startGatedPositionedRead(executor, stream, 0, 10);
      stream.unbuffer();
      dn.openGate();
      read.get(10, TimeUnit.SECONDS);
      // not kept after unbuffer()
      assertEquals(1, dn.halfClosed.get());
      verify(dn.factory, times(1)).releaseClientForReadData(dn.client, false);

      dn.assertPositionedRead(stream, 10, 10);
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testFailoverOfSequentialReadClosesIdleReaders() throws Exception {
    byte[] data = TestChunkInputStream.generateRandomData(100);
    ReusableStreamDatanode dn = new ReusableStreamDatanode(data);
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      dn.assertPositionedRead(stream, 50, 10);
      // the sequential read fails over: a new stream, and the block info is refreshed
      dn.failNextRequests.set(1);
      byte[] buffer = new byte[10];
      assertEquals(10, stream.read(buffer, 0, 10));
      assertArrayEquals(Arrays.copyOfRange(data, 0, 10), buffer);
      // the idle reader and the failed sequential stream are closed
      assertEquals(2, dn.halfClosed.get());

      dn.assertPositionedRead(stream, 60, 10);
      // pread, failed sequential, sequential retry, and a new stream for this pread
      verify(dn.client, times(4)).initStreamRead(any(), any(), any());
    }
  }

  @Test
  public void testPositionedReadEndingAfterFailoverClosesItsReader() throws Exception {
    byte[] data = TestChunkInputStream.generateRandomData(100);
    ReusableStreamDatanode dn = new ReusableStreamDatanode(data);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      Future<?> read = dn.startGatedPositionedRead(executor, stream, 50, 10);
      // while the positioned read waits, a sequential read fails over and refreshes the block info
      CountDownLatch gate = dn.requestGate;
      dn.requestGate = null;
      dn.failNextRequests.set(1);
      byte[] buffer = new byte[10];
      assertEquals(10, stream.read(buffer, 0, 10));
      gate.countDown();
      read.get(10, TimeUnit.SECONDS);

      dn.assertPositionedRead(stream, 60, 10);
      // the reader of the positioned read that started before the refresh was not kept
      verify(dn.client, times(4)).initStreamRead(any(), any(), any());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testTimeoutOnIdleReaderIsNotRetriedOnANewStream() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    OzoneClientConfig config = newPreadReuseConfig(2, Duration.ofMinutes(1));
    config.setStreamReadTimeout(Duration.ofMillis(300));
    ArgumentCaptor<Set<DatanodeID>> excluded = ArgumentCaptor.forClass(Set.class);
    try (StreamBlockInputStream stream = dn.newStream(config)) {
      dn.assertPositionedRead(stream, 0, 10);
      // the datanode does not answer on the live idle stream: that is the datanode's failure, not a stale stream
      dn.hangNextRequests.set(1);
      dn.assertPositionedRead(stream, 10, 10);
      verify(dn.client, times(2)).initStreamRead(any(), any(), excluded.capture());
      assertThat(excluded.getValue()).as("the timed-out datanode is excluded at once").hasSize(1);
    }
  }

  @Test
  public void testInterruptedReadOnIdleReaderIsNotRetried() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      dn.readConcurrently(stream, 2);
      dn.hangNextRequests.set(1);
      dn.requestsArrived = new CountDownLatch(1);
      Future<?> read = executor.submit(() -> stream.readPositioned(30, ByteBuffer.allocate(10)));
      assertTrue(dn.requestsArrived.await(10, TimeUnit.SECONDS));
      read.cancel(true);
      // the interrupted read neither opened a new stream nor dropped the other idle reader
      executor.shutdown();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
      dn.assertPositionedRead(stream, 40, 10);
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testCloseCompletesWhenClosingAnIdleReaderFails() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)));
    dn.assertPositionedRead(stream, 0, 10);
    doThrow(new IllegalStateException("injected")).doNothing()
        .when(dn.factory).releaseClientForReadData(any(), anyBoolean());
    assertDoesNotThrow(stream::close);
    // close() went all the way: the stream is closed
    assertThrows(IOException.class, () -> stream.readPositioned(10, ByteBuffer.allocate(10)));
  }

  @Test
  public void testInterruptedResumeClosesTheIdleReader() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      dn.assertPositionedRead(stream, 0, 10);
      doThrow(new InterruptedIOException("injected")).when(dn.client).resumeStreamRead(any());
      assertThrows(InterruptedIOException.class, () -> stream.readPositioned(10, ByteBuffer.allocate(10)));
      assertEquals(1, dn.halfClosed.get());
      // the first read's reference (kept by the idle reader) and the second read's own
      verify(dn.factory, times(2)).releaseClientForReadData(dn.client, false);
    }
    assertEquals(dn.permitsTaken.get(), dn.permitsReleased.get());
  }

  @Test
  public void testResumeTimeoutIsRetriedOnANewStream() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      dn.assertPositionedRead(stream, 0, 10);
      doThrow(new TimeoutIOException("injected")).when(dn.client).resumeStreamRead(any());
      // retried like a stream permit timeout in initStreamRead, instead of failing the read
      dn.assertPositionedRead(stream, 10, 10);
      assertEquals(1, dn.halfClosed.get());
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
    }
    assertEquals(dn.permitsTaken.get(), dn.permitsReleased.get());
  }

  @Test
  public void testIdleReaderIsClosedAfterIdleTimeout() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMillis(100)))) {
      dn.assertPositionedRead(stream, 0, 10);
      GenericTestUtils.waitFor(() -> dn.halfClosed.get() == 1, 10, 10_000);
      verify(dn.factory, times(1)).releaseClientForReadData(dn.client, false);
      verify(dn.client, times(1)).completeStreamRead();

      dn.assertPositionedRead(stream, 10, 10);
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
    }
  }

  @Test
  public void testUnbufferAndCloseCloseIdleReaders() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      dn.assertPositionedRead(stream, 0, 10);
      stream.unbuffer();
      assertEquals(1, dn.halfClosed.get());
      verify(dn.factory, times(1)).releaseClientForReadData(dn.client, false);

      dn.assertPositionedRead(stream, 10, 10);
      verify(dn.client, times(2)).initStreamRead(any(), any(), any());
      assertEquals(1, dn.halfClosed.get());
    }
    assertEquals(2, dn.halfClosed.get());
    verify(dn.factory, times(2)).releaseClientForReadData(dn.client, false);
  }

  @Test
  public void testPositionedReadEndingAfterCloseClosesItsReader() throws Exception {
    ReusableStreamDatanode dn = new ReusableStreamDatanode(TestChunkInputStream.generateRandomData(100));
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)));
      dn.requestGate = new CountDownLatch(1);
      dn.requestsArrived = new CountDownLatch(1);
      Future<?> read = executor.submit(() -> {
        dn.assertPositionedRead(stream, 0, 10);
        return null;
      });
      assertTrue(dn.requestsArrived.await(10, TimeUnit.SECONDS));
      stream.close();
      dn.requestGate.countDown();
      read.get(10, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
    assertEquals(1, dn.halfClosed.get());
    verify(dn.factory, times(1)).releaseClientForReadData(dn.client, false);
    verify(dn.client, times(1)).completeStreamRead();
  }

  @Test
  public void testConcurrentPositionedReadsWithReuseReleaseAllPermits() throws Exception {
    byte[] data = TestChunkInputStream.generateRandomData(SOURCE_SIZE);
    ReusableStreamDatanode dn = new ReusableStreamDatanode(data);
    try (StreamBlockInputStream stream = dn.newStream(newPreadReuseConfig(2, Duration.ofMinutes(1)))) {
      PositionedReadTestHelper.runConcurrentPositionedReads(data, (offset, buf) -> {
        int read = stream.readPositioned(offset, buf);
        if (read != BUFFER_SIZE) {
          throw new AssertionError("expected " + BUFFER_SIZE + " bytes at " + offset + " but read " + read);
        }
      });
    }
    // every permit taken, by opening a stream or by resuming an idle one, was given back
    assertEquals(dn.permitsTaken.get(), dn.permitsReleased.get());
    assertEquals(dn.streamsOpened.get(), dn.halfClosed.get());
  }

  @Test
  public void testReleasesStreamPermitAtBlockEof() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    BlockID blockID = new BlockID(1L, 2L);
    byte[] data = new byte[] {1, 2, 3, 4};
    long length = data.length;
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    XceiverClientGrpc xceiverClient = mockStreamingReadClient(data, requestObserver);
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, length), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      ByteBuffer firstRead = ByteBuffer.allocate((int) length - 1);
      int first = sbis.read(firstRead);
      assertEquals(length - 1, first);
      assertEquals(length - 1, sbis.getPos());
      verify(xceiverClient, never()).completeStreamRead();

      int last = sbis.read();
      assertEquals(data[(int) length - 1] & 0xFF, last);
      assertEquals(length, sbis.getPos());
      verify(xceiverClient, times(1)).completeStreamRead();
      verify(requestObserver, times(1)).onCompleted();

      // Subsequent reads should return EOF and must not trigger duplicate permit release.
      assertEquals(-1, sbis.read());
      assertEquals(-1, sbis.read());
    }

    verify(xceiverClient, times(1)).completeStreamRead();
    verify(requestObserver, times(1)).onCompleted();
    verify(requestObserver, never()).cancel(any(), any());
  }

  @Test
  public void testCancelsRequestStreamWhenOnCompletedThrows() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    BlockID blockID = new BlockID(1L, 3L);
    byte[] data = new byte[] {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    RuntimeException closeFailure = new RuntimeException("close failed");
    doThrow(closeFailure).when(requestObserver).onCompleted();

    XceiverClientGrpc xceiverClient = mockStreamingReadClient(data, requestObserver);
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer all = ByteBuffer.allocate(data.length);
      assertEquals(data.length, sbis.read(all));
      assertEquals(data.length, sbis.getPos());
      assertEquals(-1, sbis.read());
    }

    verify(requestObserver, times(1)).onCompleted();
    verify(requestObserver, times(1)).cancel(eq("StreamBlockInputStream closed"), eq(closeFailure));
    verify(xceiverClient, times(1)).completeStreamRead();
  }

  @Test
  public void testCloseDoesNotFailWhenOnCompletedAndCancelThrow() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    BlockID blockID = new BlockID(1L, 4L);
    byte[] data = new byte[] {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    RuntimeException closeFailure = new RuntimeException("close failed");
    RuntimeException cancelFailure = new RuntimeException("cancel failed");
    doThrow(closeFailure).when(requestObserver).onCompleted();
    doThrow(cancelFailure).when(requestObserver)
        .cancel(eq("StreamBlockInputStream closed"), eq(closeFailure));

    XceiverClientGrpc xceiverClient = mockStreamingReadClient(data, requestObserver);
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer all = ByteBuffer.allocate(data.length);
      assertEquals(data.length, sbis.read(all));
      assertEquals(data.length, sbis.getPos());
      assertEquals(-1, sbis.read());
    }

    verify(requestObserver, times(1)).onCompleted();
    verify(requestObserver, times(1)).cancel(eq("StreamBlockInputStream closed"), eq(closeFailure));
    verify(xceiverClient, times(1)).completeStreamRead();
  }

  /**
   * Reproduces Bug 2: poll() checks future.isDone() before draining the queue.
   *
   * When the server delivers a response (onNext) and immediately closes the stream
   * (onCompleted) — which can happen on the same gRPC thread in rapid succession —
   * the item is in the queue and the future is already complete by the time poll()
   * first runs. poll() sees isDone()==true and returns null without ever checking
   * the queue, so readFromQueue() throws NullPointerException on the null proto.
   *
   * This test will FAIL with NullPointerException on the current code and should
   * PASS once the bug is fixed (poll must drain the queue before checking isDone).
   */
  @Test
  public void testPollDoesNotDropQueuedItemWhenFutureCompletesFirst() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    BlockID blockID = new BlockID(1L, 10L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    // Capture the StreamingReaderSpi during initStreamRead so we can drive
    // its callbacks from the streamRead mock below.
    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    // Simulate the race: when the client sends a ReadBlock request, the server
    // responds with data (onNext) and closes the stream (onCompleted) before
    // poll() has had a chance to run — both callbacks fire on the same call stack
    // before streamRead() returns. This means when poll() is entered, the queue
    // already has the response item AND future.isDone() is already true.
    // poll() checks isDone() first and returns null, dropping the queued item.
    doAnswer(inv -> {
      StreamingReaderSpi reader = readerRef.get();
      reader.onNext(ContainerCommandResponseProto.newBuilder()
          .setCmdType(Type.ReadBlock)
          .setResult(ContainerProtos.Result.SUCCESS)
          .setReadBlock(buildReadBlockResponse(data))
          .build());
      reader.onCompleted(); // future is now done; item is already in the queue
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {

      ByteBuffer buf = ByteBuffer.allocate(data.length);
      // With the bug: poll() returns null (future done, queue unchecked) and
      // readFromQueue() throws NullPointerException.
      // After the fix: all 4 bytes are returned successfully.
      assertDoesNotThrow(() -> sbis.read(buf), "should not NPE when onCompleted fires before poll");
      assertEquals(data.length, buf.position(), "all bytes should be read");
    }
  }

  /**
   * The length from OM may be stale for an under construction block, e.g. the last block of an hsync-ed file,
   * so the block length must be taken from the datanode.
   */
  @Test
  public void testUnderConstructionBlockUsesLengthFromDatanode() throws Exception {
    byte[] data = {1, 2, 3, 4};
    BlockLocationInfo blockInfo = newBlockInfo(new BlockID(1L, 30L), 2);
    blockInfo.setUnderConstruction(true);
    Pipeline pipeline = mockStandalonePipeline();
    XceiverClientGrpc client = mockGetBlockClient(data, pipeline);
    try (StreamBlockInputStream sbis = newStreamForBlock(blockInfo, pipeline, client)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length + 1);
      assertEquals(data.length, sbis.read(buf));
      assertArrayEquals(data, Arrays.copyOf(buf.array(), data.length));
      assertEquals(data.length, sbis.getLength());
      assertEquals(-1, sbis.read(buf));
      sbis.seek(data.length);
    }
    verify(client, times(1)).sendCommand(any(ContainerCommandRequestProto.class), any(), any());
  }

  /**
   * A read that gives up while getting the length of an under-construction block must not leave its used retry
   * budget behind: the next read gets its own retries.
   */
  @Test
  public void testUnderConstructionBlockLengthFailureRestoresRetryBudget() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(0);
    clientConfig.setMaxReadRetryCount(1);
    byte[] data = {1, 2, 3, 4};
    BlockLocationInfo blockInfo = newBlockInfo(new BlockID(1L, 32L), 2);
    blockInfo.setUnderConstruction(true);
    Pipeline pipeline = mockStandalonePipeline();
    XceiverClientGrpc client = mockGetBlockClient(data, pipeline);
    ContainerCommandResponseProto getBlockResponse = client.sendCommand(ContainerCommandRequestProto.newBuilder()
        .setCmdType(Type.GetBlock)
        .setContainerID(blockInfo.getBlockID().getContainerID())
        .setDatanodeUuid(pipeline.getFirstNode().getUuidString())
        .setGetBlock(ContainerProtos.GetBlockRequestProto.newBuilder()
            .setBlockID(blockInfo.getBlockID().getDatanodeBlockIDProtobuf()))
        .build(), null, null);
    AtomicInteger getBlockCount = new AtomicInteger();
    when(client.sendCommand(any(ContainerCommandRequestProto.class), any(), any())).thenAnswer(inv -> {
      if (getBlockCount.incrementAndGet() <= 3) {
        // Two GetBlock calls exhaust the first read; the third must be retried by the second read.
        throw new TimeoutIOException("getBlock failed");
      }
      return getBlockResponse;
    });
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    when(factory.acquireClientForReadData(any(Pipeline.class))).thenReturn(client);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        blockInfo, pipeline, null, factory, NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertThrows(IOException.class, () -> sbis.read(buf), "the read that exhausted its retries should throw");
      assertEquals(2, getBlockCount.get());
      buf.clear();
      assertEquals(data.length, sbis.read(buf), "the stream must recover on the next read");
      assertArrayEquals(data, buf.array());
      assertEquals(4, getBlockCount.get(), "the second read should have retried once");
    }
  }

  @Test
  public void testCompletedBlockDoesNotGetBlockFromDatanode() throws Exception {
    byte[] data = {1, 2, 3, 4};
    BlockLocationInfo blockInfo = newBlockInfo(new BlockID(1L, 31L), data.length);
    Pipeline pipeline = mockStandalonePipeline();
    XceiverClientGrpc client = mockGetBlockClient(data, pipeline);
    try (StreamBlockInputStream sbis = newStreamForBlock(blockInfo, pipeline, client)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertEquals(data.length, sbis.read(buf));
      assertArrayEquals(data, buf.array());
      sbis.seek(0);
    }
    verify(client, never()).sendCommand(any(ContainerCommandRequestProto.class), any(), any());
  }

  private XceiverClientGrpc mockGetBlockClient(byte[] data, Pipeline pipeline) throws Exception {
    XceiverClientGrpc client = mockOffsetAwareStreamingReadClient(data, mock(ClientCallStreamObserver.class));
    when(client.getPipeline()).thenReturn(pipeline);
    DatanodeDetails datanode = pipeline.getFirstNode();
    when(pipeline.getClosestNode(any())).thenReturn(datanode);
    when(client.getDatanodesInOrder(any(), any())).thenReturn(Collections.singletonList(datanode));
    when(client.sendCommand(any(ContainerCommandRequestProto.class), any(), any())).thenAnswer(inv -> {
      ContainerCommandRequestProto request = inv.getArgument(0);
      return ContainerCommandResponseProto.newBuilder()
          .setCmdType(Type.GetBlock)
          .setResult(ContainerProtos.Result.SUCCESS)
          .setGetBlock(ContainerProtos.GetBlockResponseProto.newBuilder()
              .setBlockData(ContainerProtos.BlockData.newBuilder()
                  .setBlockID(request.getGetBlock().getBlockID())
                  .setSize(data.length)))
          .build();
    });
    return client;
  }

  private static BlockLocationInfo newBlockInfo(BlockID blockID, long length) {
    return new BlockLocationInfo.Builder().setBlockID(blockID).setLength(length).build();
  }

  private StreamBlockInputStream newStreamForBlock(BlockLocationInfo blockInfo, Pipeline pipeline,
      XceiverClientGrpc client) throws Exception {
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    when(factory.acquireClientForReadData(any(Pipeline.class))).thenReturn(client);
    return new StreamBlockInputStream(blockInfo, pipeline, null, factory, NO_REFRESH, newStreamReadConfig());
  }

  private StreamBlockInputStream newStreamForData(byte[] data) throws Exception {
    BlockID blockID = new BlockID(1L, 17L);
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    XceiverClientGrpc xceiverClient = mockOffsetAwareStreamingReadClient(data, requestObserver);
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);
    doNothing().when(xceiverClientFactory).releaseClientForReadData(any(), anyBoolean());
    return new StreamBlockInputStream(newBlockInfo(blockID, data.length), pipeline, null,
        xceiverClientFactory, NO_REFRESH, newStreamReadConfig());
  }

  private XceiverClientGrpc mockOffsetAwareStreamingReadClient(byte[] data,
      ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver) throws Exception {
    return mockOffsetAwareStreamingReadClient(data, requestObserver, data.length);
  }

  private XceiverClientGrpc mockOffsetAwareStreamingReadClient(byte[] data,
      ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver, int responseSize) throws Exception {
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    Map<StreamingReadResponse, StreamingReaderSpi> readersByResponse = new ConcurrentHashMap<>();
    doAnswer(invocation -> {
      StreamingReaderSpi reader = invocation.getArgument(1);
      StreamingReadResponse response = mock(StreamingReadResponse.class);
      when(response.getRequestObserver()).thenReturn(requestObserver);
      when(response.getDatanodeDetails()).thenReturn(MockDatanodeDetails.randomDatanodeDetails());
      reader.setStreamingReadResponse(response);
      readersByResponse.put(response, reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());
    doAnswer(invocation -> {
      ContainerCommandRequestProto request = invocation.getArgument(0);
      StreamingReadResponse response = invocation.getArgument(1);
      StreamingReaderSpi reader = readersByResponse.get(response);
      long offset = request.getReadBlock().getOffset();
      long length = request.getReadBlock().getLength();
      int start = (int) offset;
      int end = (int) Math.min(data.length, offset + length);
      if (start >= data.length) {
        reader.onCompleted();
        return null;
      }
      for (int from = start; from < end; from += responseSize) {
        reader.onNext(buildResponseProto(Arrays.copyOfRange(data, from, Math.min(from + responseSize, end)), from));
      }
      if (end >= data.length) {
        reader.onCompleted();
      }
      return null;
    }).when(xceiverClient).streamRead(any(ContainerCommandRequestProto.class),
        any(StreamingReadResponse.class));
    return xceiverClient;
  }

  /**
   * The pre-read window must be refilled in bulk once it drains below half, not after every response.
   */
  @Test
  public void testPreReadWindowIsRefilledInBulk() throws Exception {
    final int responseSize = 4096;
    final int preReadSize = 4 * responseSize;
    final int blockLength = 16 * responseSize;

    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setStreamReadResponseDataSize(responseSize);
    clientConfig.setStreamReadPreReadSize(preReadSize);

    BlockID blockID = new BlockID(1L, 21L);
    byte[] data = new byte[blockLength];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) i;
    }
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = new StreamingReadResponse(
        MockDatanodeDetails.randomDatanodeDetails(), requestObserver);

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    List<Long> requestLengths = Collections.synchronizedList(new ArrayList<>());

    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    doAnswer(inv -> {
      ContainerCommandRequestProto request = inv.getArgument(0);
      final long offset = request.getReadBlock().getOffset();
      final long length = request.getReadBlock().getLength();
      requestLengths.add(length);
      for (long sent = 0; sent < length; sent += responseSize) {
        final int from = Math.toIntExact(offset + sent);
        final int to = Math.toIntExact(Math.min((long) from + responseSize, blockLength));
        readerRef.get().onNext(buildResponseProto(Arrays.copyOfRange(data, from, to), from));
      }
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    final long refillThreshold;
    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, blockLength), mockStandalonePipeline(), null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      refillThreshold = StreamBlockInputStream.getPreReadRefillThreshold(sbis.getMaxPreReadSize());
      // Read one small buffer at a time, as KeyInputStream does, so every response reaches readBlock again.
      byte[] all = new byte[blockLength];
      for (int off = 0; off < blockLength; off += responseSize) {
        ByteBuffer chunk = ByteBuffer.allocate(responseSize);
        assertEquals(responseSize, sbis.read(chunk));
        System.arraycopy(chunk.array(), 0, all, off, responseSize);
      }
      assertArrayEquals(data, all);
    }

    // One request per refill threshold plus the initial one; without the gate it is one per response.
    assertThat(requestLengths)
        .withFailMessage("expected bulk refills, got %s requests for %s responses: %s",
            requestLengths.size(), blockLength / responseSize, requestLengths)
        .hasSizeLessThanOrEqualTo(Math.toIntExact(1 + blockLength / refillThreshold));
    // Each request carries at least the refill threshold (the last one may be clamped by the block end).
    for (long requested : requestLengths) {
      assertThat(requested).isGreaterThanOrEqualTo(refillThreshold);
    }
  }

  /**
   * The pre-read starts at the minimum. It is refilled once less than half of it is left, and each refill doubles it,
   * so a long read reaches the maximum. The responses are smaller than the window, as from a datanode, so every read
   * gets to decide about a refill.
   */
  @Test
  public void testPreReadGrowsOnSequentialReads() throws Exception {
    final byte[] data = sequentialBytes(4096 * KB);
    XceiverClientGrpc client = mockOffsetAwareStreamingReadClient(data, mock(ClientCallStreamObserver.class), 64 * KB);

    try (StreamBlockInputStream sbis = newStreamWithPreRead(client, data.length, 128 * KB, 1024 * KB)) {
      final ByteBuffer all = ByteBuffer.allocate(data.length);
      for (int end = 64 * KB; end <= data.length; end += 64 * KB) {
        all.limit(end);
        assertEquals(64 * KB, sbis.read(all));
      }
      assertArrayEquals(data, all.array());
    }

    assertEquals(Arrays.asList(
        "0+192", "192+320", "512+512", "1024+896", "1920+640", "2560+640", "3200+640", "3840+256"),
        requestedRangesInKb(client));
  }

  /**
   * A seek within the buffered response keeps the pre-read size the sequential read has reached; a seek away from it
   * starts again at the minimum.
   */
  @Test
  public void testPreReadStartsAgainAfterSeek() throws Exception {
    final byte[] data = sequentialBytes(4096 * KB);
    XceiverClientGrpc client = mockOffsetAwareStreamingReadClient(data, mock(ClientCallStreamObserver.class));

    try (StreamBlockInputStream sbis = newStreamWithPreRead(client, data.length, 64 * KB, 1024 * KB)) {
      final ByteBuffer buffer = ByteBuffer.allocate(64 * KB);
      for (int i = 0; i < 4; i++) {
        buffer.clear();
        assertEquals(64 * KB, sbis.read(buffer));
      }

      sbis.seek(192 * KB);
      for (int i = 0; i < 3; i++) {
        buffer.clear();
        assertEquals(64 * KB, sbis.read(buffer));
      }

      sbis.seek(2048 * KB);
      for (int i = 0; i < 4; i++) {
        buffer.clear();
        assertEquals(64 * KB, sbis.read(buffer));
      }
      assertArrayEquals(Arrays.copyOfRange(data, 2240 * KB, 2304 * KB), buffer.array());
    }

    assertEquals(Arrays.asList("0+128", "128+192", "320+320", "2048+128", "2176+192"), requestedRangesInKb(client));
  }

  /** A single pre-read size is a window that does not grow, and 0 requests only the bytes of each read. */
  @ParameterizedTest
  @ValueSource(ints = {0, 32})
  public void testSinglePreReadSizeDoesNotGrow(int preReadKb) throws Exception {
    final byte[] data = sequentialBytes(1024 * KB);
    XceiverClientGrpc client = mockOffsetAwareStreamingReadClient(data, mock(ClientCallStreamObserver.class));
    final int requestKb = 4 + preReadKb;

    try (StreamBlockInputStream sbis = newStreamWithPreRead(client, data.length, preReadKb * KB, preReadKb * KB)) {
      while (sbis.getPos() <= requestKb * KB) {
        assertEquals(4 * KB, sbis.read(ByteBuffer.allocate(4 * KB)));
      }
    }

    assertEquals(Arrays.asList("0+" + requestKb, requestKb + "+" + requestKb), requestedRangesInKb(client));
  }

  private static byte[] sequentialBytes(int length) {
    final byte[] data = new byte[length];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) i;
    }
    return data;
  }

  private StreamBlockInputStream newStreamWithPreRead(XceiverClientGrpc client, long blockLength, long minPreReadSize,
      long maxPreReadSize) throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setStreamReadPreReadSize(minPreReadSize, maxPreReadSize);
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    when(factory.acquireClientForReadData(any(Pipeline.class))).thenReturn(client);
    return new StreamBlockInputStream(newBlockInfo(new BlockID(1L, 18017L), blockLength), mockStandalonePipeline(),
        null, factory, NO_REFRESH, clientConfig);
  }

  private static List<String> requestedRangesInKb(XceiverClientGrpc client) throws Exception {
    ArgumentCaptor<ContainerCommandRequestProto> requests = ArgumentCaptor.forClass(ContainerCommandRequestProto.class);
    verify(client, atLeastOnce()).streamRead(requests.capture(), any(StreamingReadResponse.class));
    return requests.getAllValues().stream()
        .map(request -> request.getReadBlock().getOffset() / KB + "+" + request.getReadBlock().getLength() / KB)
        .collect(Collectors.toList());
  }

  /**
   * A stream killed with DEADLINE_EXCEEDED (e.g. by a deadline on the long-lived call) must be treated
   * like any other connectivity failure: fail over to a fresh stream instead of surfacing the error.
   */
  @Test
  public void testDeadlineExceededFailsOverToFreshStream() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(0);
    BlockID blockID = new BlockID(1L, 13L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);
    when(streamingReadResponse.getDatanodeDetails()).thenReturn(MockDatanodeDetails.randomDatanodeDetails());

    AtomicInteger initCount = new AtomicInteger();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      if (initCount.incrementAndGet() == 1) {
        // First stream is killed by the transport.
        reader.onError(Status.DEADLINE_EXCEEDED.asRuntimeException());
      } else {
        reader.onNext(ContainerCommandResponseProto.newBuilder()
            .setCmdType(Type.ReadBlock)
            .setResult(ContainerProtos.Result.SUCCESS)
            .setReadBlock(buildReadBlockResponse(data))
            .build());
      }
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertEquals(data.length, sbis.read(buf), "read should succeed after failing over to a fresh stream");
      assertArrayEquals(data, buf.array());
    }
    assertEquals(2, initCount.get(), "a fresh stream should have been initialized for the retry");
  }

  /**
   * A terminal stream failure must not poison the stream: the failing read throws, but the next
   * read must re-initialize a fresh stream instead of replaying the stale failure.
   */
  @Test
  public void testTerminalStreamFailureDoesNotPoisonSubsequentReads() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(0);
    clientConfig.setMaxReadRetryCount(0);
    BlockID blockID = new BlockID(1L, 12L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    AtomicInteger initCount = new AtomicInteger();
    // First stream is killed by the server/transport.
    XceiverClientGrpc xceiverClient = mockFailingThenServingClient(data, MockDatanodeDetails.randomDatanodeDetails(),
        requestObserver, initCount, 1, Status.DEADLINE_EXCEEDED, false);

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertThrows(IOException.class, () -> sbis.read(buf), "the read that hit the failure should throw");
      verify(xceiverClientFactory, times(1)).releaseClientForReadData(xceiverClient, false);
      verify(requestObserver, times(1)).onCompleted();
      buf.clear();
      assertEquals(data.length, sbis.read(buf), "the stream must recover on the next read");
      assertArrayEquals(data, buf.array());
    }
    assertEquals(2, initCount.get(), "a fresh stream should have been initialized after the failure");
  }

  /**
   * A non-retriable stream failure is terminal even with retry budget left: the failing read throws without
   * retrying, and the next read must re-initialize a fresh stream.
   */
  @Test
  public void testNonRetriableStreamFailureDoesNotPoisonSubsequentReads() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(0);
    BlockID blockID = new BlockID(1L, 14L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    AtomicInteger initCount = new AtomicInteger();
    // Not a connectivity failure, so it must not be retried.
    XceiverClientGrpc xceiverClient = mockFailingThenServingClient(data, MockDatanodeDetails.randomDatanodeDetails(),
        requestObserver, initCount, 1, Status.INTERNAL, false);

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertThrows(IOException.class, () -> sbis.read(buf), "the read that hit the failure should throw");
      assertEquals(1, initCount.get(), "a non-retriable failure must not be retried");
      buf.clear();
      assertEquals(data.length, sbis.read(buf), "the stream must recover on the next read");
      assertArrayEquals(data, buf.array());
      assertEquals(2, initCount.get(), "a fresh stream should have been initialized after the failure");
    }
  }

  /**
   * Datanodes excluded while retrying a read must not stay excluded after that read gave up: otherwise the
   * next read has no datanode left to start a fresh stream on.
   */
  @Test
  public void testTerminalStreamFailureForgetsExcludedDatanodes() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(0);
    clientConfig.setMaxReadRetryCount(1);
    BlockID blockID = new BlockID(1L, 15L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    DatanodeDetails dn = MockDatanodeDetails.randomDatanodeDetails();
    AtomicInteger initCount = new AtomicInteger();
    // First stream is killed by the transport, which excludes the datanode for the retry.
    XceiverClientGrpc xceiverClient = mockFailingThenServingClient(data, dn, requestObserver, initCount, 1,
        Status.DEADLINE_EXCEEDED, true);

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertThrows(IOException.class, () -> sbis.read(buf), "the read that ran out of datanodes should throw");
      buf.clear();
      assertEquals(data.length, sbis.read(buf), "the stream must recover on the next read");
      assertArrayEquals(data, buf.array());
      assertEquals(2, initCount.get(), "a fresh stream should have been started on the datanode again");
    }
  }

  /**
   * A read that gave up after exhausting its retries must not leave the next read without retries.
   */
  @Test
  public void testTerminalStreamFailureRestoresRetryBudget() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(0);
    clientConfig.setMaxReadRetryCount(1);
    BlockID blockID = new BlockID(1L, 16L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    AtomicInteger initCount = new AtomicInteger();
    // Two streams exhaust the first read; the third must be retried by the second read.
    XceiverClientGrpc xceiverClient = mockFailingThenServingClient(data, MockDatanodeDetails.randomDatanodeDetails(),
        requestObserver, initCount, 3, Status.DEADLINE_EXCEEDED, false);

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertThrows(IOException.class, () -> sbis.read(buf), "the read that exhausted its retries should throw");
      assertEquals(2, initCount.get());
      buf.clear();
      assertEquals(data.length, sbis.read(buf), "the stream must recover on the next read");
      assertArrayEquals(data, buf.array());
      assertEquals(4, initCount.get(), "the second read should have retried once on a fresh stream");
    }
  }

  /**
   * A stream that keeps failing to start must make the read give up once its retries are used, not retry forever.
   */
  @Test
  public void testPersistentStreamStartFailureGivesUp() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(0);
    clientConfig.setMaxReadRetryCount(1);
    BlockID blockID = new BlockID(1L, 18L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);
    when(streamingReadResponse.getDatanodeDetails()).thenReturn(MockDatanodeDetails.randomDatanodeDetails());

    AtomicInteger initCount = new AtomicInteger();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      final int n = initCount.incrementAndGet();
      if (n > 20) {
        // Not an IOException, so it ends an endless retry loop instead of hanging the test.
        throw new AssertionError("stream start retried without bound");
      }
      if (n <= 2) {
        throw new TimeoutIOException("start failed");
      }
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      reader.onNext(ContainerCommandResponseProto.newBuilder()
          .setCmdType(Type.ReadBlock)
          .setResult(ContainerProtos.Result.SUCCESS)
          .setReadBlock(buildReadBlockResponse(data))
          .build());
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertThrows(IOException.class, () -> sbis.read(buf), "the read that exhausted its retries should throw");
      assertEquals(2, initCount.get(), "one attempt plus one retry");
      buf.clear();
      assertEquals(data.length, sbis.read(buf), "the stream must recover on the next read");
      assertArrayEquals(data, buf.array());
      assertEquals(3, initCount.get(), "the second read should have started a fresh stream");
    }
  }

  /**
   * A retry that cannot refresh the block info ends the read, but must not leave the datanode excluded:
   * otherwise the next read has no datanode left to start a fresh stream on.
   */
  @Test
  public void testFailedRefreshDoesNotPoisonSubsequentReads() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(0);
    clientConfig.setMaxReadRetryCount(1);
    BlockID blockID = new BlockID(1L, 19L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    DatanodeDetails dn = MockDatanodeDetails.randomDatanodeDetails();
    AtomicInteger initCount = new AtomicInteger();
    // First stream is killed by the transport, which excludes the datanode for the retry.
    XceiverClientGrpc xceiverClient = mockFailingThenServingClient(data, dn, requestObserver, initCount, 1,
        Status.DEADLINE_EXCEEDED, true);

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    // Without a refresh function the retry cannot refresh the block info and throws.
    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, null, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertThrows(IOException.class, () -> sbis.read(buf), "the read that could not refresh should throw");
      assertEquals(1, initCount.get());
      buf.clear();
      assertEquals(data.length, sbis.read(buf), "the stream must recover on the next read");
      assertArrayEquals(data, buf.array());
      assertEquals(2, initCount.get(), "a fresh stream should have been started on the datanode again");
    }
  }

  /**
   * Same as {@link #testFailedRefreshDoesNotPoisonSubsequentReads()}, for a refresh function that fails with an
   * unchecked exception.
   */
  @Test
  public void testRefreshRuntimeFailureDoesNotPoisonSubsequentReads() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(0);
    clientConfig.setMaxReadRetryCount(1);
    BlockID blockID = new BlockID(1L, 26L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    DatanodeDetails dn = MockDatanodeDetails.randomDatanodeDetails();
    AtomicInteger initCount = new AtomicInteger();
    // First stream is killed by the transport, which excludes the datanode for the retry.
    XceiverClientGrpc xceiverClient = mockFailingThenServingClient(data, dn, requestObserver, initCount, 1,
        Status.DEADLINE_EXCEEDED, true);

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory,
        b -> {
          throw new IllegalStateException("refresh failed");
        }, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertThrows(IllegalStateException.class, () -> sbis.read(buf), "the read that could not refresh should throw");
      assertEquals(1, initCount.get());
      buf.clear();
      assertEquals(data.length, sbis.read(buf), "the stream must recover on the next read");
      assertArrayEquals(data, buf.array());
      assertEquals(2, initCount.get(), "a fresh stream should have been started on the datanode again");
    }
  }

  /**
   * A terminal failure after the cursor advanced must not lose the position: the fresh stream of the next read
   * has to request from the current position, not from the start or from the dead stream's request high-water mark.
   */
  @Test
  public void testReadAfterTerminalFailureResumesFromPosition() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    // The pre-read leaves requested-but-unreceived bytes behind when the first stream dies.
    clientConfig.setStreamReadPreReadSize(4);
    // Keep the test fast if a stale request offset makes the read wait for a response that never comes.
    clientConfig.setStreamReadTimeout(Duration.ofMillis(500));
    clientConfig.setMaxReadRetryCount(0);
    byte[] data = {1, 2, 3, 4, 5, 6, 7, 8};
    BlockID blockID = new BlockID(1L, 24L);
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);
    when(streamingReadResponse.getDatanodeDetails()).thenReturn(MockDatanodeDetails.randomDatanodeDetails());

    AtomicInteger initCount = new AtomicInteger();
    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    List<Long> secondStreamOffsets = Collections.synchronizedList(new ArrayList<>());
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      initCount.incrementAndGet();
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());
    doAnswer(inv -> {
      ContainerCommandRequestProto request = inv.getArgument(0);
      final int offset = (int) request.getReadBlock().getOffset();
      int length = (int) request.getReadBlock().getLength();
      if (initCount.get() == 1) {
        // The first stream delivers only two bytes of what was requested before it dies.
        length = Math.min(length, 2);
      } else {
        secondStreamOffsets.add((long) offset);
      }
      byte[] slice = Arrays.copyOfRange(data, offset, Math.min(offset + length, data.length));
      readerRef.get().onNext(buildResponseProto(slice, offset));
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer first = ByteBuffer.allocate(2);
      assertEquals(2, sbis.read(first), "first read should return the requested bytes");
      assertArrayEquals(new byte[] {1, 2}, first.array());

      // Not a connectivity failure, so the next read gives up on it.
      readerRef.get().onError(Status.INTERNAL.asRuntimeException());
      ByteBuffer rest = ByteBuffer.allocate(data.length - 2);
      assertThrows(IOException.class, () -> sbis.read(rest), "the read that hit the failure should throw");
      assertEquals(0, rest.position(), "the failed read must not return data");

      assertEquals(data.length - 2, sbis.read(rest), "read after the failure must resume from the current position");
      assertArrayEquals(Arrays.copyOfRange(data, 2, data.length), rest.array());
      assertEquals(2, initCount.get(), "a fresh stream should have been initialized after the failure");
      assertEquals(2L, secondStreamOffsets.get(0), "the fresh stream must request from the current position");
    }
  }

  /**
   * A read that gives up after it already copied part of the data keeps those bytes consumed, the same way as
   * BlockInputStream: the target buffer and getPos() report them, and the next read resumes right after them.
   */
  @Test
  public void testReadAfterPartiallyFailedReadResumesFromPosition() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setStreamReadPreReadSize(4);
    // The first stream never delivers the rest of the request, so the read times out waiting for it.
    clientConfig.setStreamReadTimeout(Duration.ofMillis(200));
    clientConfig.setMaxReadRetryCount(0);
    byte[] data = {1, 2, 3, 4, 5, 6, 7, 8};
    BlockID blockID = new BlockID(1L, 25L);
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);
    when(streamingReadResponse.getDatanodeDetails()).thenReturn(MockDatanodeDetails.randomDatanodeDetails());

    AtomicInteger initCount = new AtomicInteger();
    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    List<Long> secondStreamOffsets = Collections.synchronizedList(new ArrayList<>());
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      initCount.incrementAndGet();
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());
    doAnswer(inv -> {
      ContainerCommandRequestProto request = inv.getArgument(0);
      final int offset = (int) request.getReadBlock().getOffset();
      int length = (int) request.getReadBlock().getLength();
      if (initCount.get() == 1) {
        // The first stream delivers only the first two bytes of what was requested.
        length = Math.min(length, 2);
      } else {
        secondStreamOffsets.add((long) offset);
      }
      byte[] slice = Arrays.copyOfRange(data, offset, Math.min(offset + length, data.length));
      readerRef.get().onNext(buildResponseProto(slice, offset));
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      assertThrows(IOException.class, () -> sbis.read(buf), "the read that got only part of the data should throw");
      assertEquals(2, buf.position(), "the bytes copied before the failure stay in the buffer");
      assertEquals(2, sbis.getPos(), "the position must report the bytes copied before the failure");

      assertEquals(data.length - 2, sbis.read(buf), "read after the failure must resume from the current position");
      assertArrayEquals(data, buf.array());
      assertEquals(2, initCount.get(), "a fresh stream should have been initialized after the failure");
      assertEquals(2L, secondStreamOffsets.get(0), "the fresh stream must request from the current position");
    }
  }

  /**
   * An interrupt during the retry sleep ends the read, but must not leave the failed stream behind:
   * the next read would hit the stale failure again and, with the retry already spent, give up on it.
   */
  @Test
  public void testInterruptedRetrySleepDoesNotPoisonSubsequentReads() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setReadRetryInterval(1);
    clientConfig.setMaxReadRetryCount(1);
    BlockID blockID = new BlockID(1L, 17L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    AtomicInteger initCount = new AtomicInteger();
    // First stream is killed by the transport.
    XceiverClientGrpc xceiverClient = mockFailingThenServingClient(data, MockDatanodeDetails.randomDatanodeDetails(),
        requestObserver, initCount, 1, Status.DEADLINE_EXCEEDED, false);

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      Thread.currentThread().interrupt();
      try {
        assertThrows(IOException.class, () -> sbis.read(buf), "the interrupted read should throw");
      } finally {
        Thread.interrupted();
      }
      buf.clear();
      assertEquals(data.length, sbis.read(buf), "the stream must recover on the next read");
      assertArrayEquals(data, buf.array());
      assertEquals(2, initCount.get(), "a fresh stream should have been initialized after the interrupt");
    }
  }

  /**
   * unbuffer() must reset the request high-water mark: a fresh stream requesting from the stale
   * prefetch offset never receives data covering the position and stalls until the read timeout.
   * A pre-read larger than the block clamps the stale mark to the block end, so nothing is left to request;
   * a smaller one leaves enough stale outstanding bytes to skip the request.
   */
  @ParameterizedTest
  @ValueSource(longs = {1024, 4})
  public void testReadAfterUnbufferResumesFromPosition(long preReadSize) throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setStreamReadPreReadSize(preReadSize);
    // Keep the test fast if a stale request offset makes the read wait for a response that never comes.
    clientConfig.setStreamReadTimeout(Duration.ofMillis(500));
    clientConfig.setMaxReadRetryCount(0);
    byte[] data = {1, 2, 3, 4, 5, 6, 7, 8};
    BlockID blockID = new BlockID(1L, 23L);
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);
    when(streamingReadResponse.getDatanodeDetails()).thenReturn(MockDatanodeDetails.randomDatanodeDetails());

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());
    // Serve exactly the requested range, like a real datanode.
    doAnswer(inv -> {
      ContainerCommandRequestProto request = inv.getArgument(0);
      final int offset = (int) request.getReadBlock().getOffset();
      final int length = (int) request.getReadBlock().getLength();
      byte[] slice = Arrays.copyOfRange(data, offset, Math.min(offset + length, data.length));
      readerRef.get().onNext(buildResponseProto(slice, offset));
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory, NO_REFRESH, clientConfig)) {
      ByteBuffer first = ByteBuffer.allocate(2);
      assertEquals(2, sbis.read(first), "first read should return the requested bytes");
      assertArrayEquals(new byte[] {1, 2}, first.array());

      sbis.unbuffer();

      ByteBuffer second = ByteBuffer.allocate(2);
      assertEquals(2, sbis.read(second), "read after unbuffer must resume from the current position");
      assertArrayEquals(new byte[] {3, 4}, second.array());
    }
  }

  private OzoneClientConfig newPreadReuseConfig(int maxIdleReaders, Duration idleTimeout) {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setStreamReadPreadReuseEnabled(true);
    clientConfig.setStreamReadPreadMaxIdleReaders(maxIdleReaders);
    clientConfig.setStreamReadPreadIdleTimeout(idleTimeout);
    return clientConfig;
  }

  /**
   * A datanode that serves every ReadBlock request on a stream and keeps the stream open until the client ends it,
   * as GrpcXceiverService does.
   */
  private final class ReusableStreamDatanode {
    private final byte[] data;
    private final XceiverClientGrpc client = mock(XceiverClientGrpc.class);
    private final XceiverClientFactory factory = mock(XceiverClientFactory.class);
    private final Map<StreamingReadResponse, StreamingReaderSpi> readers = new ConcurrentHashMap<>();
    private final AtomicInteger streamsOpened = new AtomicInteger();
    private final AtomicInteger halfClosed = new AtomicInteger();
    private final AtomicInteger permitsTaken = new AtomicInteger();
    private final AtomicInteger permitsReleased = new AtomicInteger();
    // the number of next requests that fail with UNAVAILABLE
    private final AtomicInteger failNextRequests = new AtomicInteger();
    // the number of next requests the datanode never answers
    private final AtomicInteger hangNextRequests = new AtomicInteger();
    // when set, each request waits for the gate after counting down requestsArrived
    private volatile CountDownLatch requestGate;
    private volatile CountDownLatch requestsArrived;

    ReusableStreamDatanode(byte[] data) throws Exception {
      this.data = data;
      when(factory.acquireClientForReadData(any())).thenReturn(client);
      serveStreams(client);
    }

    /** Makes the next acquires return a new client for the same datanodes, as after the client cache evicted one. */
    XceiverClientGrpc replaceClient() throws Exception {
      XceiverClientGrpc replacement = mock(XceiverClientGrpc.class);
      serveStreams(replacement);
      when(factory.acquireClientForReadData(any())).thenReturn(replacement);
      return replacement;
    }

    private void serveStreams(XceiverClientGrpc xceiverClient) throws Exception {
      doAnswer(inv -> {
        StreamingReaderSpi reader = inv.getArgument(1);
        ClientCallStreamObserver<ContainerCommandRequestProto> observer = mock(ClientCallStreamObserver.class);
        doAnswer(i -> halfClosed.incrementAndGet()).when(observer).onCompleted();
        DatanodeDetails datanode = MockDatanodeDetails.randomDatanodeDetails();
        StreamingReadResponse response = new StreamingReadResponse(datanode, observer);
        reader.setStreamingReadResponse(response);
        readers.put(response, reader);
        streamsOpened.incrementAndGet();
        permitsTaken.incrementAndGet();
        return null;
      }).when(xceiverClient).initStreamRead(any(), any(), any());
      doAnswer(inv -> permitsTaken.incrementAndGet()).when(xceiverClient).resumeStreamRead(any());
      doAnswer(inv -> permitsReleased.incrementAndGet()).when(xceiverClient).completeStreamRead();
      doAnswer(inv -> {
        ContainerCommandRequestProto request = inv.getArgument(0);
        StreamingReaderSpi reader = readers.get(inv.getArgument(1));
        CountDownLatch gate = requestGate;
        if (gate != null) {
          requestsArrived.countDown();
          assertTrue(gate.await(10, TimeUnit.SECONDS), "request gate was not opened");
        }
        if (hangNextRequests.getAndUpdate(n -> Math.max(n - 1, 0)) > 0) {
          CountDownLatch arrived = requestsArrived;
          if (arrived != null) {
            arrived.countDown();
          }
          return null;
        }
        if (failNextRequests.getAndUpdate(n -> Math.max(n - 1, 0)) > 0) {
          reader.onError(Status.UNAVAILABLE.withDescription("injected").asRuntimeException());
          return null;
        }
        int start = (int) request.getReadBlock().getOffset();
        int end = (int) Math.min(data.length, start + request.getReadBlock().getLength());
        reader.onNext(buildResponseProto(Arrays.copyOfRange(data, start, end), start));
        return null;
      }).when(xceiverClient).streamRead(any(), any());
    }

    StreamBlockInputStream newStream(OzoneClientConfig config) throws Exception {
      return new StreamBlockInputStream(newBlockInfo(new BlockID(1L, 30L), data.length), mockStandalonePipeline(),
          null, factory, NO_REFRESH, config);
    }

    void assertPositionedRead(StreamBlockInputStream stream, int offset, int length) throws IOException {
      ByteBuffer buffer = ByteBuffer.allocate(length);
      assertEquals(length, stream.readPositioned(offset, buffer));
      assertArrayEquals(Arrays.copyOfRange(data, offset, offset + length), buffer.array());
    }

    /** Starts a positioned read that waits in the datanode until {@link #openGate()}; returns once it is waiting. */
    Future<?> startGatedPositionedRead(ExecutorService executor, StreamBlockInputStream stream, int offset,
        int length) throws InterruptedException {
      requestGate = new CountDownLatch(1);
      requestsArrived = new CountDownLatch(1);
      Future<?> read = executor.submit(() -> {
        assertPositionedRead(stream, offset, length);
        return null;
      });
      assertTrue(requestsArrived.await(10, TimeUnit.SECONDS), "positioned read did not reach the datanode");
      return read;
    }

    void openGate() {
      requestGate.countDown();
      requestGate = null;
    }

    /** Runs {@code count} positioned reads that are all in flight at the same time. */
    void readConcurrently(StreamBlockInputStream stream, int count) throws Exception {
      requestGate = new CountDownLatch(1);
      requestsArrived = new CountDownLatch(count);
      ExecutorService executor = Executors.newFixedThreadPool(count);
      try {
        List<Future<?>> reads = new ArrayList<>();
        for (int i = 0; i < count; i++) {
          final int offset = i * 10;
          reads.add(executor.submit(() -> {
            assertPositionedRead(stream, offset, 10);
            return null;
          }));
        }
        assertTrue(requestsArrived.await(10, TimeUnit.SECONDS), "positioned reads must overlap");
        requestGate.countDown();
        for (Future<?> read : reads) {
          read.get(10, TimeUnit.SECONDS);
        }
      } finally {
        requestGate = null;
        executor.shutdownNow();
      }
    }
  }

  private OzoneClientConfig newStreamReadConfig() {
    OzoneClientConfig clientConfig = new OzoneClientConfig();
    clientConfig.setChecksumVerify(false);
    clientConfig.setStreamReadPreReadSize(0);
    clientConfig.setStreamReadResponseDataSize(1024);
    clientConfig.setStreamReadTimeout(STREAM_READ_TIMEOUT);
    return clientConfig;
  }

  private Pipeline mockStandalonePipeline() throws Exception {
    Pipeline pipeline = mock(Pipeline.class);
    DatanodeDetails datanode = mock(DatanodeDetails.class);

    when(pipeline.getNodes()).thenReturn(Collections.singletonList(datanode));
    when(pipeline.getNodesInOrder()).thenReturn(Collections.singletonList(datanode));
    when(pipeline.getFirstNode()).thenReturn(datanode);
    when(pipeline.getClosestNode()).thenReturn(datanode);
    when(pipeline.getType()).thenReturn(HddsProtos.ReplicationType.STAND_ALONE);
    when(pipeline.getReplicaIndex(datanode)).thenReturn(1);
    when(datanode.getID()).thenReturn(mock(DatanodeID.class));
    when(datanode.getUuidString()).thenReturn("00000000-0000-0000-0000-000000000001");

    return pipeline;
  }

  /**
   * A client whose first {@code failures} streams are killed with {@code failure} and whose later streams
   * serve {@code data}. With {@code refuseWhenExcluded}, it starts no stream while {@code dn} is excluded.
   */
  private XceiverClientGrpc mockFailingThenServingClient(byte[] data, DatanodeDetails dn,
      ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver, AtomicInteger initCount,
      int failures, Status failure, boolean refuseWhenExcluded) throws Exception {
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);
    when(streamingReadResponse.getDatanodeDetails()).thenReturn(dn);

    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      Set<DatanodeID> excluded = inv.getArgument(2);
      if (refuseWhenExcluded && excluded.contains(dn.getID())) {
        throw new IOException("Failed to start streaming read to any available DataNodes");
      }
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      if (initCount.incrementAndGet() <= failures) {
        reader.onError(failure.asRuntimeException());
      } else {
        reader.onNext(ContainerCommandResponseProto.newBuilder()
            .setCmdType(Type.ReadBlock)
            .setResult(ContainerProtos.Result.SUCCESS)
            .setReadBlock(buildReadBlockResponse(data))
            .build());
      }
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    return xceiverClient;
  }

  private XceiverClientGrpc mockStreamingReadClient(byte[] data,
      ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver) throws Exception {
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    ReadBlockResponseProto readBlock = buildReadBlockResponse(data);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    doNothing().when(xceiverClient)
        .streamRead(any(ContainerCommandRequestProto.class),
            any(StreamingReadResponse.class));
    doAnswer(invocation -> {
      StreamingReaderSpi reader = invocation.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      reader.onNext(ContainerCommandResponseProto.newBuilder()
          .setCmdType(Type.ReadBlock)
          .setResult(ContainerProtos.Result.SUCCESS)
          .setReadBlock(readBlock)
          .build());
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    return xceiverClient;
  }

  /**
   * Realistic test for the checksum-alignment skip path.
   *
   * After a seek, the server aligns its response to the nearest checksum boundary,
   * which may be before the client's current position. With a small responseDataSize
   * (4 bytes), the server sends two 4-byte chunks:
   *   chunk 1: blockOffset=0, data=[0,1,2,3] — entirely before seek position 4
   *   chunk 2: blockOffset=4, data=[4,5,6,7] — starts at seek position
   *
   * The while(true) loop in read() must:
   *   iteration 1: receive chunk 1, skip all 4 bytes (pos-blockOffset=4 == data.size()),
   *                empty buffer → continue
   *   iteration 2: receive chunk 2, no skip needed → return buffer with [4,5,6,7]
   *
   * This was an infinite loop or MPE before fixes in the PR that added this test.
   */
  @Test
  public void testSeekReadsCorrectBytesWhenFirstResponseIsFullyBeforePosition() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setStreamReadResponseDataSize(4); // 4-byte chunks match the test data
    BlockID blockID = new BlockID(1L, 12L);
    long length = 8;
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    // Server aligns to checksum boundary 0 and sends two 4-byte responses.
    // The first chunk (bytes 0–3) is entirely before seek position 4 and will be
    // fully skipped. The second chunk (bytes 4–7) starts at our position.
    doAnswer(inv -> {
      StreamingReaderSpi reader = readerRef.get();
      reader.onNext(buildResponseProto(new byte[]{0, 1, 2, 3}, 0)); // fully skipped
      reader.onNext(buildResponseProto(new byte[]{4, 5, 6, 7}, 4)); // has our data
      reader.onCompleted();
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, length), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {

      sbis.seek(4);

      byte[] out = new byte[4];
      int bytesRead = sbis.read(out, 0, 4);
      assertEquals(4, bytesRead);
      assertArrayEquals(new byte[]{4, 5, 6, 7}, out,
          "should return bytes starting from seek position, skipping the checksum-aligned preamble");
    }
  }

  /**
   * A seek that reuses the buffered response must not rewind the requested length: once the buffer is drained,
   * the next request must continue from the current position instead of re-requesting the buffered data.
   */
  @Test
  public void testSeekReuseDoesNotRefetchBufferedData() throws Exception {
    final int chunkSize = 16;
    final byte[] data = new byte[2 * chunkSize];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) i;
    }
    XceiverClientGrpc client = mockOffsetAwareStreamingReadClient(data, mock(ClientCallStreamObserver.class));

    try (StreamBlockInputStream sbis = newStreamForBlock(
        newBlockInfo(new BlockID(1L, 15595L), data.length), mockStandalonePipeline(), client)) {
      assertEquals(chunkSize, sbis.read(ByteBuffer.allocate(chunkSize)));

      // Seek back into the buffered response and drain it: no new request is needed.
      sbis.seek(4);
      assertEquals(chunkSize - 4, sbis.read(ByteBuffer.allocate(chunkSize - 4)));
      assertEquals(chunkSize, sbis.getPos());

      // The first byte past the buffered response triggers the next request.
      assertEquals(data[chunkSize], sbis.read());
    }

    ArgumentCaptor<ContainerCommandRequestProto> requests = ArgumentCaptor.forClass(ContainerCommandRequestProto.class);
    verify(client, times(2)).streamRead(requests.capture(), any(StreamingReadResponse.class));
    assertEquals(0, requests.getAllValues().get(0).getReadBlock().getOffset());
    assertEquals(chunkSize, requests.getAllValues().get(1).getReadBlock().getOffset());
  }

  /** A single-byte read returns the byte as 0 to 255: 0xFF must not look like the end of the stream. */
  @Test
  public void testReadReturnsUnsignedByte() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    BlockID blockID = new BlockID(1L, 13L);
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());
    doAnswer(inv -> {
      StreamingReaderSpi reader = readerRef.get();
      reader.onNext(buildResponseProto(new byte[]{(byte) 0x80, (byte) 0xFF}, 0));
      reader.onCompleted();
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, 2), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      assertEquals(0x80, sbis.read());
      assertEquals(0xFF, sbis.read());
      assertEquals(-1, sbis.read());
    }
  }

  /**
   * Defensive test for readFromQueue() which NPE'ed when poll() returns null.
   *
   * This tests a server-error / edge-case scenario: the server sends only a
   * single response whose data ends before the client's seek position, then
   * immediately completes the stream. The while(true) loop in read() skips
   * all bytes in the response (empty buffer), then calls poll() again. poll()
   * finds the queue empty and isDone()==true and returns null.
   *
   * A well-behaved server would never complete the stream without covering the
   * client's position, so this scenario represents a protocol violation rather
   * than normal operation, but it serves to reproduce the NPE exception before
   * fixing the code.
   */
  @Test
  public void testReadFromQueueNpeWhenStreamCompletesWithoutCoveringSeekPosition() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    // Short timeout so the test completes quickly rather than waiting 5 s.
    clientConfig.setStreamReadTimeout(Duration.ofMillis(200));

    BlockID blockID = new BlockID(1L, 13L);
    long length = 8;
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    // Server only sends bytes 0–3 (before seek position 4) then completes —
    // simulating a protocol violation or a truncated/corrupt response.
    doAnswer(inv -> {
      StreamingReaderSpi reader = readerRef.get();
      reader.onNext(buildResponseProto(new byte[]{0, 1, 2, 3}, 0));
      reader.onCompleted();
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, length), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {

      sbis.seek(4);

      ByteBuffer buf = ByteBuffer.allocate(4);
      // Before the fixes: threw NullPointerException (Bug 1) or looped forever (Bug 3).
      // After the fixes: returns gracefully with 0 / EOF rather than crashing.
      int bytesRead = sbis.read(buf);
      assertEquals(-1, bytesRead, "should reach EOF when the stream completes before the seek position");
      assertEquals(0, buf.position(), "no bytes should be produced");
    }
  }

  /**
   * When the server delivers multiple responses plus onCompleted() inside a
   * single streamRead() call (all on the same call stack), the first response
   * is consumed correctly, but by the time read() is invoked again for the
   * second chunk, future.isDone() is already true. read() sees isDone() and
   * returns null immediately without checking the queue, so the second (and
   * any further) queued responses are silently dropped.
   */
  @Test
  public void testReadDoesNotDropQueuedItemsWhenFutureIsDoneOnSecondCall() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    BlockID blockID = new BlockID(1L, 11L);
    byte[] firstChunk = {1, 2, 3, 4};
    byte[] secondChunk = {5, 6, 7, 8};
    long length = firstChunk.length + secondChunk.length; // 8 bytes total

    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    // Server delivers both 4-byte chunks plus onCompleted() in one synchronous
    // call. After streamRead() returns: queue=[chunk1, chunk2], isDone=true.
    // read() correctly returns chunk1 on the first call, but on the second call
    // it sees isDone()==true and returns null before draining chunk2.
    doAnswer(inv -> {
      StreamingReaderSpi reader = readerRef.get();
      reader.onNext(buildResponseProto(firstChunk, 0));
      reader.onNext(buildResponseProto(secondChunk, firstChunk.length));
      reader.onCompleted(); // future done; both items still in queue
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, length), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate((int) length);
      // With the bug: read() returns null on the second call (isDone is true),
      // so only 4 bytes are read and buf.position() == 4.
      // After the fix: all 8 bytes are read and buf.position() == 8.
      int bytesRead = sbis.read(buf);
      assertEquals(length, bytesRead, "expected all bytes to be read");
      assertEquals(length, buf.position(), "buffer position should be at end of block");
    }
  }

  @Test
  public void testReadGetsFreshResponseTimeoutAfterStreamReadWait() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setStreamReadTimeout(Duration.ofMillis(500));
    BlockID blockID = new BlockID(1L, 12L);
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = new StreamingReadResponse(
        MockDatanodeDetails.randomDatanodeDetails(), requestObserver);

    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    AtomicReference<Thread> responseThreadRef = new AtomicReference<>();
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());
    doAnswer(inv -> {
      Thread.sleep(450);
      Thread responseThread = new Thread(() -> {
        try {
          Thread.sleep(100);
        } catch (InterruptedException ignored) {
          Thread.currentThread().interrupt();
        }
        readerRef.get().onNext(buildResponseProto(new byte[] {1}, 0));
      });
      responseThreadRef.set(responseThread);
      responseThread.start();
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, 1L), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(1);
      assertEquals(1, sbis.read(buf));
      responseThreadRef.get().join();
    }
  }

  @Test
  public void testReadWithoutNewRequestGetsFreshTimeoutBudget() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setStreamReadPreReadSize(10);
    clientConfig.setStreamReadTimeout(Duration.ofMillis(500));
    BlockID blockID = new BlockID(1L, 13L);
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = new StreamingReadResponse(
        MockDatanodeDetails.randomDatanodeDetails(), requestObserver);

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    AtomicInteger streamReads = new AtomicInteger();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());
    doAnswer(inv -> {
      streamReads.incrementAndGet();
      readerRef.get().onNext(buildResponseProto(new byte[] {1}, 0));
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, 2L), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      ByteBuffer first = ByteBuffer.allocate(1);
      assertEquals(1, sbis.read(first));
      Thread.sleep(600);

      Thread delayedResponse = new Thread(() -> {
        try {
          Thread.sleep(100);
        } catch (InterruptedException ignored) {
          Thread.currentThread().interrupt();
        }
        readerRef.get().onNext(buildResponseProto(new byte[] {2}, 1));
      });
      delayedResponse.start();

      ByteBuffer second = ByteBuffer.allocate(1);
      assertEquals(1, sbis.read(second));
      delayedResponse.join();
      assertEquals(1, streamReads.get(), "second read should use data from the existing request");
    }
  }

  /**
   * The server may end the stream (onCompleted) after a request has been sent but before any
   * data is delivered, e.g. when the datanode shuts down gracefully. poll() then returns null
   * (stream done, queue drained) while readFromQueue() is waiting for data. The premature end
   * of the stream must surface as EOF, not as a NullPointerException that bypasses
   * handleExceptions() retry handling.
   */
  @Test
  public void testStreamCompletedMidReadWithEmptyQueueSurfacesEof() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    BlockID blockID = new BlockID(1L, 14L);
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    // The server closes the stream without delivering any of the requested data, so the
    // reader ends up polling a drained queue with the future already completed.
    doAnswer(inv -> {
      readerRef.get().onCompleted();
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, 4L), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(4);
      int bytesRead = assertDoesNotThrow(() -> sbis.read(buf),
          "premature stream completion must not throw NullPointerException");
      assertEquals(-1, bytesRead, "premature stream completion should surface as EOF");
      assertEquals(0, buf.position());
    }
  }

  /**
   * A truncated payload fails checksum verification in onNext(). The failure handling must
   * record the real failure via setFailed() and propagate it, even though the payload is
   * shorter than the 10-byte hex preview included in the warning log.
   */
  @Test
  public void testChecksumFailureOnShortPayloadSurfacesRealError() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setChecksumVerify(true);
    BlockID blockID = new BlockID(1L, 15L);
    byte[] data = {1, 2, 3, 4};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    // Deliver a payload shorter than 10 bytes whose checksum does not match the data.
    doAnswer(inv -> {
      readerRef.get().onNext(buildCorruptResponseProto(data, 0));
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      IOException thrown = assertThrows(IOException.class, () -> sbis.read(buf),
          "checksum failure should surface as an IOException");
      assertThat(thrown).hasRootCauseInstanceOf(OzoneChecksumException.class);
    }
    verify(requestObserver, times(1)).onError(any(OzoneChecksumException.class));
  }

  /**
   * onNext() may fail before XceiverClientGrpc has registered the StreamingReadResponse, so
   * getResponse() is still null while the failure is reported. The real failure must still be
   * recorded and surfaced to the reader.
   */
  @Test
  public void testChecksumFailureBeforeResponseRegistered() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setChecksumVerify(true);
    BlockID blockID = new BlockID(1L, 16L);
    byte[] data = {1, 2, 3};
    Pipeline pipeline = mockStandalonePipeline();
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      // The corrupt response arrives before setStreamingReadResponse() has been called.
      reader.onNext(buildCorruptResponseProto(data, 0));
      reader.setStreamingReadResponse(streamingReadResponse);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, data.length), pipeline, null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(data.length);
      IOException thrown = assertThrows(IOException.class, () -> sbis.read(buf),
          "checksum failure should surface as an IOException");
      assertThat(thrown).hasRootCauseInstanceOf(OzoneChecksumException.class);
    }
    verify(requestObserver, never()).onError(any());
  }

  /**
   * A streamed error response (e.g. CONTAINER_NOT_FOUND) must fail the read immediately
   * instead of stalling until the stream read timeout expires.
   */
  @Test
  public void testFailFastOnErrorResponseProto() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setMaxReadRetryCount(0);
    BlockID blockID = new BlockID(1L, 20L);
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);

    XceiverClientGrpc xceiverClient = mockCapturingStreamingReadClient(requestObserver,
        reader -> reader.onNext(ContainerCommandResponseProto.newBuilder()
            .setCmdType(Type.ReadBlock)
            .setResult(ContainerProtos.Result.CONTAINER_NOT_FOUND)
            .setMessage("Container not found")
            .build()));
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, 1024L), mockStandalonePipeline(), null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {

      ByteBuffer buf = ByteBuffer.allocate(1024);
      final long startTime = System.nanoTime();
      IOException thrown = assertThrows(IOException.class, () -> sbis.read(buf),
          "an error response proto should surface as an IOException");
      final long elapsedMillis = Duration.ofNanos(System.nanoTime() - startTime).toMillis();

      assertThat(hasCause(thrown, StorageContainerException.class)).isTrue();
      assertThat(hasCause(thrown, TimeoutIOException.class)).isFalse();
      assertThat(elapsedMillis).isLessThan(sbis.getReadTimeout().toMillis());
      verify(requestObserver, times(1)).onError(any(StorageContainerException.class));
    }
  }

  /**
   * A server-sent gRPC status other than CANCELLED (here OUT_OF_RANGE) must fail the
   * pending read promptly rather than waiting for the stream read timeout.
   */
  @Test
  public void testFailFastOnGrpcOutOfRangeStatus() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setMaxReadRetryCount(0);
    BlockID blockID = new BlockID(1L, 21L);
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        mock(ClientCallStreamObserver.class);

    XceiverClientGrpc xceiverClient = mockCapturingStreamingReadClient(requestObserver,
        reader -> reader.onError(Status.OUT_OF_RANGE.asRuntimeException()));
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class)))
        .thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(blockID, 1024L), mockStandalonePipeline(), null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {

      ByteBuffer buf = ByteBuffer.allocate(1024);
      final long startTime = System.nanoTime();
      IOException thrown = assertThrows(IOException.class, () -> sbis.read(buf),
          "a gRPC OUT_OF_RANGE should surface as an IOException");
      final long elapsedMillis = Duration.ofNanos(System.nanoTime() - startTime).toMillis();

      assertThat(hasCause(thrown, StatusRuntimeException.class)).isTrue();
      assertThat(hasCause(thrown, TimeoutIOException.class)).isFalse();
      assertThat(elapsedMillis).isLessThan(sbis.getReadTimeout().toMillis());
    }
  }

  /**
   * An error response (e.g. UNKNOWN_BCSID from a replica that has not applied the block yet) arrives
   * asynchronously, while poll() is waiting on the empty response queue. It must surface as an IOException
   * so that handleExceptions() can fail over, not as EOF.
   */
  @Test
  public void testErrorResponseDuringPollWaitIsNotEof() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setMaxReadRetryCount(0);
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);

    AtomicReference<Thread> responseThreadRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mockCapturingStreamingReadClient(requestObserver, reader -> {
      // Deliver the error well inside the first poll() wait (100 ms), as a gRPC executor thread would.
      Thread responseThread = new Thread(() -> {
        try {
          Thread.sleep(50);
        } catch (InterruptedException ignored) {
          Thread.currentThread().interrupt();
        }
        reader.onNext(ContainerCommandResponseProto.newBuilder()
            .setCmdType(Type.ReadBlock)
            .setResult(ContainerProtos.Result.UNKNOWN_BCSID)
            .setMessage("Unable to find the block with bcsID 2")
            .build());
      });
      responseThreadRef.set(responseThread);
      responseThread.start();
    });
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(new BlockID(1L, 23L), 1024L), mockStandalonePipeline(), null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      ByteBuffer buf = ByteBuffer.allocate(1024);
      IOException thrown = assertThrows(IOException.class, () -> sbis.read(buf),
          "an error response during the poll wait should surface as an IOException, not EOF");
      responseThreadRef.get().join();

      assertThat(hasCause(thrown, StorageContainerException.class)).isTrue();
      assertThat(hasCause(thrown, TimeoutIOException.class)).isFalse();
    }
  }

  /**
   * A streamed error response (e.g. CONTAINER_NOT_FOUND) is retried after refreshing the block location,
   * for both sequential and positioned reads.
   */
  @Test
  public void testRetriesErrorResponseAfterRefresh() throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setMaxReadRetryCount(1);
    clientConfig.setReadRetryInterval(0);
    byte[] data = new byte[] {1, 2, 3, 4};
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);
    when(streamingReadResponse.getDatanodeDetails()).thenReturn(MockDatanodeDetails.randomDatanodeDetails());

    // Every other ReadBlock request gets an error response; only one reader is active at a time here.
    AtomicInteger streamReads = new AtomicInteger();
    AtomicReference<StreamingReaderSpi> lastReader = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      lastReader.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());
    doAnswer(inv -> {
      StreamingReaderSpi reader = lastReader.get();
      if (streamReads.getAndIncrement() % 2 == 0) {
        reader.onNext(ContainerCommandResponseProto.newBuilder()
            .setCmdType(Type.ReadBlock)
            .setResult(ContainerProtos.Result.CONTAINER_NOT_FOUND)
            .setMessage("Container not found")
            .build());
      } else {
        reader.onNext(buildResponseProto(data, 0));
        reader.onCompleted();
      }
      return null;
    }).when(xceiverClient).streamRead(any(), any());
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);
    AtomicInteger refreshes = new AtomicInteger();
    Function<BlockID, BlockLocationInfo> refresh = b -> {
      refreshes.incrementAndGet();
      return null;
    };

    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(new BlockID(1L, 22L), data.length), mockStandalonePipeline(), null, xceiverClientFactory,
        refresh, clientConfig)) {
      ByteBuffer positioned = ByteBuffer.allocate(data.length);
      assertEquals(data.length, sbis.readPositioned(0, positioned));
      assertArrayEquals(data, positioned.array());
      assertEquals(1, refreshes.get());

      ByteBuffer sequential = ByteBuffer.allocate(data.length);
      assertEquals(data.length, sbis.read(sequential));
      assertArrayEquals(data, sequential.array());
      assertEquals(2, refreshes.get());
    }
  }

  /**
   * A reader queued behind a full pipeline client is not failed by one admission timeout: the open is retried under
   * the read retry policy and succeeds once a slot is free.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testStreamAdmissionTimeoutIsRetried(boolean positioned) throws Exception {
    OzoneClientConfig clientConfig = newStreamReadConfig();
    clientConfig.setMaxReadRetryCount(1000);
    clientConfig.setReadRetryInterval(0);
    byte[] data = new byte[] {1, 2, 3, 4};
    ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver = mock(ClientCallStreamObserver.class);
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    // Same admission as XceiverClientGrpc: a bounded wait for the only slot, held here by another stream.
    Semaphore slots = new Semaphore(0);
    CountDownLatch timedOut = new CountDownLatch(1);
    AtomicReference<StreamingReaderSpi> lastReader = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      if (!slots.tryAcquire(20, TimeUnit.MILLISECONDS)) {
        timedOut.countDown();
        throw new TimeoutIOException("no stream slot");
      }
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      lastReader.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());
    doAnswer(inv -> {
      slots.release();
      return null;
    }).when(xceiverClient).completeStreamRead();
    doAnswer(inv -> {
      lastReader.get().onNext(buildResponseProto(data, 0));
      lastReader.get().onCompleted();
      return null;
    }).when(xceiverClient).streamRead(any(), any());
    XceiverClientFactory xceiverClientFactory = mock(XceiverClientFactory.class);
    when(xceiverClientFactory.acquireClientForReadData(any(Pipeline.class))).thenReturn(xceiverClient);

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (StreamBlockInputStream sbis = new StreamBlockInputStream(
        newBlockInfo(new BlockID(1L, 24L), data.length), mockStandalonePipeline(), null, xceiverClientFactory,
        NO_REFRESH, clientConfig)) {
      ByteBuffer buffer = ByteBuffer.allocate(data.length);
      Future<Integer> read = executor.submit(() -> positioned ? sbis.readPositioned(0, buffer) : sbis.read(buffer));
      assertTrue(timedOut.await(10, TimeUnit.SECONDS), "the open should wait for a slot and time out");
      slots.release();
      assertEquals(data.length, read.get(10, TimeUnit.SECONDS));
      assertArrayEquals(data, buffer.array());
    } finally {
      executor.shutdownNow();
    }
    assertEquals(1, slots.availablePermits(), "the retried stream must release exactly the slot it took");
  }

  /**
   * Mocks a streaming read client which captures the StreamingReaderSpi during
   * initStreamRead and drives the given callback when a ReadBlock request is sent.
   */
  private XceiverClientGrpc mockCapturingStreamingReadClient(
      ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver,
      Consumer<StreamingReaderSpi> onStreamRead) throws Exception {
    StreamingReadResponse streamingReadResponse = mock(StreamingReadResponse.class);
    when(streamingReadResponse.getRequestObserver()).thenReturn(requestObserver);

    AtomicReference<StreamingReaderSpi> readerRef = new AtomicReference<>();
    XceiverClientGrpc xceiverClient = mock(XceiverClientGrpc.class);
    doAnswer(inv -> {
      StreamingReaderSpi reader = inv.getArgument(1);
      reader.setStreamingReadResponse(streamingReadResponse);
      readerRef.set(reader);
      return null;
    }).when(xceiverClient).initStreamRead(any(BlockID.class), any(), any());

    doAnswer(inv -> {
      onStreamRead.accept(readerRef.get());
      return null;
    }).when(xceiverClient).streamRead(any(), any());

    return xceiverClient;
  }

  private static boolean hasCause(Throwable throwable, Class<? extends Throwable> type) {
    for (Throwable t = throwable; t != null; t = t.getCause()) {
      if (type.isInstance(t)) {
        return true;
      }
    }
    return false;
  }

  private ReadBlockResponseProto buildReadBlockResponse(byte[] data) {
    return ReadBlockResponseProto.newBuilder()
        .setOffset(0)
        .setData(ByteString.copyFrom(data))
        .addChunkInfoList(ContainerProtos.ChunkInfo.newBuilder()
            .setChunkName("chunk").setOffset(0).setLen(data.length)
            .setChecksumData(ChecksumData.newBuilder()
                .setType(ContainerProtos.ChecksumType.NONE)
                .setBytesPerChecksum(data.length)
                .build()))
        .build();
  }

  private ContainerCommandResponseProto buildResponseProto(byte[] data, long offset) {
    return ContainerCommandResponseProto.newBuilder()
        .setCmdType(Type.ReadBlock)
        .setResult(ContainerProtos.Result.SUCCESS)
        .setReadBlock(ReadBlockResponseProto.newBuilder()
            .setOffset(offset)
            .setData(ByteString.copyFrom(data))
            .addChunkInfoList(ContainerProtos.ChunkInfo.newBuilder()
                .setChunkName("chunk").setOffset(offset).setLen(data.length)
                .setChecksumData(ChecksumData.newBuilder()
                    .setType(ContainerProtos.ChecksumType.NONE)
                    .setBytesPerChecksum(data.length)
                    .build()))
            .build())
        .build();
  }

  private ContainerCommandResponseProto buildCorruptResponseProto(byte[] data, long offset) {
    return ContainerCommandResponseProto.newBuilder()
        .setCmdType(Type.ReadBlock)
        .setResult(ContainerProtos.Result.SUCCESS)
        .setReadBlock(ReadBlockResponseProto.newBuilder()
            .setOffset(offset)
            .setData(ByteString.copyFrom(data))
            .addChunkInfoList(ContainerProtos.ChunkInfo.newBuilder()
                .setChunkName("chunk").setOffset(offset).setLen(data.length)
                .setChecksumData(ChecksumData.newBuilder()
                    .setType(ContainerProtos.ChecksumType.CRC32)
                    .setBytesPerChecksum(data.length)
                    .addChecksums(ByteString.copyFrom(new byte[4]))
                    .build()))
            .build())
        .build();
  }

  private static ContainerProtos.ChunkInfo checksummedChunk(byte[] data, int offset, int length) throws Exception {
    return ContainerProtos.ChunkInfo.newBuilder().setChunkName("chunk-" + offset).setOffset(offset).setLen(length)
        .setChecksumData(new Checksum(ContainerProtos.ChecksumType.CRC32, 4)
            .computeChecksum(ByteBuffer.wrap(data, offset, length)).getProtoBufMessage()).build();
  }

  private static ContainerCommandResponseProto response(byte[] data, long offset,
      List<ContainerProtos.ChunkInfo> chunks) {
    return ContainerCommandResponseProto.newBuilder().setCmdType(Type.ReadBlock)
        .setResult(ContainerProtos.Result.SUCCESS).setReadBlock(ReadBlockResponseProto.newBuilder()
            .setOffset(offset).setData(ByteString.copyFrom(data)).addAllChunkInfoList(chunks)).build();
  }

  @Test
  void testChunkChecksumsAndSeekPrefix() throws Exception {
    byte[] data = new byte[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};
    List<ContainerProtos.ChunkInfo> chunks = Arrays.asList(
        checksummedChunk(data, 0, 3), checksummedChunk(data, 3, 9));
    for (int seek : new int[] {0, 4, 8, 11}) {
      int offset = seek == 0 ? 0 : 3 + (seek - 3) / 4 * 4;
      ContainerCommandResponseProto response = response(Arrays.copyOfRange(data, offset, data.length), offset,
          offset == 0 ? chunks : chunks.subList(1, 2));
      assertStreamResponse(response, data, seek, true, false);
    }
  }

  @Test
  void testMissingMetadataAndVerificationDisabled() throws Exception {
    byte[] data = new byte[] {0, 1, 2, 3};
    ContainerCommandResponseProto missing = response(data, 0, Collections.emptyList());
    assertStreamResponse(missing, data, 0, true, true);
    assertStreamResponse(missing, data, 0, false, false);
    assertStreamResponse(buildResponseProto(data, 0), data, 0, true, false);
    byte[] corruptData = data.clone();
    corruptData[0]++;
    ContainerCommandResponseProto corrupt = response(corruptData, 0,
        Collections.singletonList(checksummedChunk(data, 0, data.length)));
    assertStreamResponse(corrupt, data, 0, true, true);
    assertStreamResponse(corrupt, corruptData, 0, false, false);
  }

  private void assertStreamResponse(ContainerCommandResponseProto response, byte[] expected, int seek,
      boolean verifyChecksum, boolean fails) throws Exception {
    assertStreamResponse(response, expected, seek, verifyChecksum, fails, false);
    assertStreamResponse(response, expected, seek, verifyChecksum, fails, true);
  }

  private void assertStreamResponse(ContainerCommandResponseProto response, byte[] expected, int seek,
      boolean verifyChecksum, boolean fails, boolean positioned) throws Exception {
    OzoneClientConfig config = newStreamReadConfig();
    config.setChecksumVerify(verifyChecksum);
    config.setMaxReadRetryCount(0);
    ClientCallStreamObserver<ContainerCommandRequestProto> observer = mock(ClientCallStreamObserver.class);
    XceiverClientGrpc client = mockCapturingStreamingReadClient(observer, reader -> reader.onNext(response));
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    when(factory.acquireClientForReadData(any(Pipeline.class))).thenReturn(client);
    try (StreamBlockInputStream stream = new StreamBlockInputStream(
        newBlockInfo(new BlockID(1, 16258), expected.length), mockStandalonePipeline(), null, factory, NO_REFRESH,
        config)) {
      stream.seek(seek);
      byte[] actual = new byte[expected.length - seek];
      if (fails) {
        IOException error = assertThrows(IOException.class, () -> {
          if (positioned) {
            stream.readPositioned(seek, ByteBuffer.wrap(actual));
          } else {
            stream.read(actual);
          }
        });
        assertThat(hasCause(error, OzoneChecksumException.class)).isTrue();
        assertArrayEquals(new byte[actual.length], actual);
      } else {
        assertEquals(actual.length, positioned
            ? stream.readPositioned(seek, ByteBuffer.wrap(actual)) : stream.read(actual));
        assertArrayEquals(Arrays.copyOfRange(expected, seek, expected.length), actual);
      }
    }
    ArgumentCaptor<ContainerCommandRequestProto> request = ArgumentCaptor.forClass(ContainerCommandRequestProto.class);
    verify(client).streamRead(request.capture(), any());
    assertEquals(verifyChecksum, request.getValue().getReadBlock().getIncludeChecksums());
    verify(client, times(1)).completeStreamRead();
  }
}
