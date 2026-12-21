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

package org.apache.hadoop.ozone.client.io;

import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.XceiverClientManager;
import org.apache.hadoop.hdds.scm.XceiverClientMetrics;
import org.apache.hadoop.hdds.scm.storage.BlockExtendedInputStream;
import org.apache.hadoop.hdds.scm.storage.BlockLocationInfo;
import org.apache.hadoop.io.ElasticByteBufferPool;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

/**
 * Unit tests for the  ECBlockInputStreamProxy class.
 */
public class TestECBlockInputStreamProxy {

  private static final int ONEMB = 1024 * 1024;
  private ECReplicationConfig repConfig;
  private TestECBlockInputStreamFactory streamFactory;

  private long randomSeed;
  private ThreadLocalRandom random = ThreadLocalRandom.current();
  private SplittableRandom dataGenerator;
  private OzoneConfiguration conf = new OzoneConfiguration();

  @BeforeEach
  public void setup() {
    repConfig = new ECReplicationConfig(3, 2);
    streamFactory = new TestECBlockInputStreamFactory();
    randomSeed = random.nextLong();
    dataGenerator = new SplittableRandom(randomSeed);
  }

  @Test
  public void testExpectedDataLocations() {
    assertEquals(1,
        ECBlockInputStreamProxy.expectedDataLocations(repConfig, 1));
    assertEquals(2,
        ECBlockInputStreamProxy.expectedDataLocations(repConfig, ONEMB + 1));
    assertEquals(3,
        ECBlockInputStreamProxy.expectedDataLocations(repConfig, 3 * ONEMB));
    assertEquals(3,
        ECBlockInputStreamProxy.expectedDataLocations(repConfig, 10 * ONEMB));

    repConfig = new ECReplicationConfig(6, 3);
    assertEquals(1,
        ECBlockInputStreamProxy.expectedDataLocations(repConfig, 1));
    assertEquals(2,
        ECBlockInputStreamProxy.expectedDataLocations(repConfig, ONEMB + 1));
    assertEquals(3,
        ECBlockInputStreamProxy.expectedDataLocations(repConfig, 3 * ONEMB));
    assertEquals(6,
        ECBlockInputStreamProxy.expectedDataLocations(repConfig, 10 * ONEMB));
  }

  @Test
  public void testAvailableDataLocations() {
    Map<DatanodeDetails, Integer> dnMap =
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5);
    BlockLocationInfo blockInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 1024, dnMap);
    assertEquals(1, ECBlockInputStreamProxy.availableDataLocations(
        blockInfo.getPipeline(), 1));
    assertEquals(2, ECBlockInputStreamProxy.availableDataLocations(
        blockInfo.getPipeline(), 2));
    assertEquals(3, ECBlockInputStreamProxy.availableDataLocations(
        blockInfo.getPipeline(), 3));

    dnMap = ECStreamTestUtil.createIndexMap(1, 4, 5);
    blockInfo = ECStreamTestUtil.createKeyInfo(repConfig, 1024, dnMap);
    assertEquals(1, ECBlockInputStreamProxy.availableDataLocations(
        blockInfo.getPipeline(), 3));

    dnMap = ECStreamTestUtil.createIndexMap(2, 3, 4, 5);
    blockInfo = ECStreamTestUtil.createKeyInfo(repConfig, 1024, dnMap);
    assertEquals(0, ECBlockInputStreamProxy.availableDataLocations(
        blockInfo.getPipeline(), 1));
  }

  @Test
  public void testBlockIDCanBeRetrieved() throws IOException {
    int blockLength = 1234;
    generateData(blockLength);

    Map<DatanodeDetails, Integer> dnMap =
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5);
    BlockLocationInfo blockInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, blockLength, dnMap);

    try (ECBlockInputStreamProxy bis = createBISProxy(repConfig, blockInfo)) {
      assertEquals(blockInfo.getBlockID(), bis.getBlockID());
    }
  }

  @Test
  public void testBlockLengthCanBeRetrieved() throws IOException {
    int blockLength = 1234;
    generateData(blockLength);

    Map<DatanodeDetails, Integer> dnMap =
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5);
    BlockLocationInfo blockInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, blockLength, dnMap);

    try (ECBlockInputStreamProxy bis = createBISProxy(repConfig, blockInfo)) {
      assertEquals(1234, bis.getLength());
    }
  }

  @Test
  public void testBlockRemainingCanBeRetrieved() throws IOException {
    int blockLength = 12345;
    generateData(blockLength);

    Map<DatanodeDetails, Integer> dnMap =
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5);
    BlockLocationInfo blockInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, blockLength, dnMap);

    dataGenerator = new SplittableRandom(randomSeed);
    ByteBuffer readBuffer = ByteBuffer.allocate(100);
    try (ECBlockInputStreamProxy bis = createBISProxy(repConfig, blockInfo)) {
      assertEquals(12345, bis.getRemaining());
      assertEquals(0, bis.getPos());
      bis.read(readBuffer);
      assertEquals(12345 - 100, bis.getRemaining());
      assertEquals(100, bis.getPos());
    }
  }

  @Test
  public void testCorrectStreamCreatedDependingOnDataLocations()
      throws IOException {
    int blockLength = 5 * ONEMB;
    ByteBuffer data = generateData(blockLength);

    Map<DatanodeDetails, Integer> dnMap =
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5);
    BlockLocationInfo blockInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, blockLength, dnMap);

    try (ECBlockInputStreamProxy ignored = createBISProxy(repConfig, blockInfo)) {
      // Not all locations present, so we expect on;y the "missing=true" stream
      // to be present.
      assertThat(streamFactory.getStreams()).containsKey(false);
      assertThat(streamFactory.getStreams()).doesNotContainKey(true);
    }

    streamFactory = new TestECBlockInputStreamFactory();
    streamFactory.setData(data);
    dnMap = ECStreamTestUtil.createIndexMap(2, 3, 4, 5);
    blockInfo = ECStreamTestUtil.createKeyInfo(repConfig, blockLength, dnMap);

    try (ECBlockInputStreamProxy ignored = createBISProxy(repConfig, blockInfo)) {
      // Not all locations present, so we expect on;y the "missing=true" stream
      // to be present.
      assertThat(streamFactory.getStreams()).doesNotContainKey(false);
      assertThat(streamFactory.getStreams()).containsKey(true);
    }
  }

  @Test
  public void testCanReadNonReconstructionToEOF()
      throws IOException {
    int blockLength = 5 * ONEMB;
    generateData(blockLength);

    Map<DatanodeDetails, Integer> dnMap =
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5);
    BlockLocationInfo blockInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, blockLength, dnMap);

    ByteBuffer readBuffer = ByteBuffer.allocate(100);
    dataGenerator = new SplittableRandom(randomSeed);
    try (ECBlockInputStreamProxy bis = createBISProxy(repConfig, blockInfo)) {
      while (true) {
        int read = bis.read(readBuffer);
        ECStreamTestUtil.assertBufferMatches(readBuffer, dataGenerator);
        readBuffer.clear();
        if (read < 100) {
          break;
        }
      }
      readBuffer.clear();
      int read = bis.read(readBuffer);
      assertEquals(-1, read);
    }
  }

  @Test
  public void testCanReadReconstructionToEOF()
      throws IOException {
    int blockLength = 5 * ONEMB;
    generateData(blockLength);

    Map<DatanodeDetails, Integer> dnMap =
        ECStreamTestUtil.createIndexMap(2, 3, 4, 5);
    BlockLocationInfo blockInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, blockLength, dnMap);

    ByteBuffer readBuffer = ByteBuffer.allocate(100);
    dataGenerator = new SplittableRandom(randomSeed);
    try (ECBlockInputStreamProxy bis = createBISProxy(repConfig, blockInfo)) {
      while (true) {
        int read = bis.read(readBuffer);
        ECStreamTestUtil.assertBufferMatches(readBuffer, dataGenerator);
        readBuffer.clear();
        if (read < 100) {
          break;
        }
      }
      readBuffer.clear();
      int read = bis.read(readBuffer);
      assertEquals(-1, read);
    }
  }

  @Test
  public void testCanHandleErrorAndFailOverToReconstruction()
      throws IOException {
    int blockLength = 5 * ONEMB;
    generateData(blockLength);

    Map<DatanodeDetails, Integer> dnMap =
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5);
    BlockLocationInfo blockInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, blockLength, dnMap);

    ByteBuffer readBuffer = ByteBuffer.allocate(100);
    DatanodeDetails badDN = blockInfo.getPipeline().getFirstNode();

    dataGenerator = new SplittableRandom(randomSeed);
    try (ECBlockInputStreamProxy bis = createBISProxy(repConfig, blockInfo)) {
      // Perform one read to get the stream created
      int read = bis.read(readBuffer);
      assertEquals(100, read);
      ECStreamTestUtil.assertBufferMatches(readBuffer, dataGenerator);
      // Setup an error to be thrown part through a read, so the dataBuffer
      // will have been advanced by 50 bytes before the error. This tests it
      // correctly rewinds and the same data is loaded again from the other
      // stream.
      streamFactory.getStreams().get(false).setShouldError(true, 151,
          new BadDataLocationException(badDN, "Simulated Error"));
      while (true) {
        readBuffer.clear();
        read = bis.read(readBuffer);
        ECStreamTestUtil.assertBufferMatches(readBuffer, dataGenerator);
        if (read < 100) {
          break;
        }
      }
      readBuffer.clear();
      read = bis.read(readBuffer);
      assertEquals(-1, read);
      // Ensure the bad location was passed into the factory to create the
      // reconstruction reader
      assertEquals(badDN, streamFactory.getFailedLocations().get(0));
    }
  }

  @ParameterizedTest
  @MethodSource("failedFailoverSeeks")
  void testFailedFailoverSeekPreservesReadPosition(boolean explicitSeek, Exception failure) throws IOException {
    XceiverClientMetrics metrics = XceiverClientManager.getXceiverClientMetrics();
    long failuresBefore = getLongCounter("EcReconstructionFailsTotal", getMetrics(metrics));
    byte[] data = generateData(4096).array();
    BlockLocationInfo info = ECStreamTestUtil.createKeyInfo(repConfig, data.length,
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5));
    ECStreamTestUtil.TestBlockInputStream direct = spy(
        new ECStreamTestUtil.TestBlockInputStream(info.getBlockID(), data.length, ByteBuffer.wrap(data)));
    ECBlockReconstructedStripeInputStream stripeReader = mock(ECBlockReconstructedStripeInputStream.class);
    when(stripeReader.getLength()).thenReturn((long) data.length);
    when(stripeReader.readStripe(any())).thenThrow(failure);
    ECBlockReconstructedInputStream rejected =
        spy(new ECBlockReconstructedInputStream(repConfig, new ElasticByteBufferPool(), stripeReader));
    AtomicInteger failovers = new AtomicInteger();
    ECBlockInputStreamFactory factory = (reconstruct, failed, replication, block, xceiver, refresh, config) -> {
      if (!reconstruct) {
        return direct;
      }
      return failovers.getAndIncrement() == 0 ? rejected
          : streamFactory.create(true, failed, replication, block, xceiver, refresh, config);
    };

    int offset = 1024;
    byte[] bytes = new byte[100];
    try (ECBlockInputStreamProxy stream = new ECBlockInputStreamProxy(repConfig, info, null, null,
        factory, conf.getObject(OzoneClientConfig.class))) {
      stream.seek(offset);
      if (explicitSeek) {
        direct.setShouldErrorOnSeek(true);
        assertSame(failure, assertThrows(failure.getClass(), () -> stream.seek(2048)));
      } else {
        direct.setShouldError(true, offset,
            new BadDataLocationException(info.getPipeline().getFirstNode(), "injected direct read failure"));
        assertSame(failure, assertThrows(failure.getClass(), () -> stream.read(bytes)));
      }

      assertEquals(offset, stream.getPos());
      assertEquals(data.length - offset, stream.getRemaining());
      InOrder order = inOrder(direct, rejected);
      order.verify(direct).unbuffer();
      order.verify(rejected).seek(explicitSeek ? 2048 : offset);
      verify(stripeReader).close();
      verify(direct, never()).close();
      assertEquals(bytes.length, stream.read(bytes));
      assertArrayEquals(Arrays.copyOfRange(data, offset, offset + bytes.length), bytes);
      assertEquals(offset + bytes.length, stream.getPos());
      assertEquals(explicitSeek ? 1 : 2, failovers.get());
      assertEquals(failuresBefore + 1, getLongCounter("EcReconstructionFailsTotal", getMetrics(metrics)));
    }
    verify(direct).close();
  }

  private static Stream<Arguments> failedFailoverSeeks() {
    return Stream.of(false, true).flatMap(explicitSeek -> Stream.of(
        Arguments.of(explicitSeek, new IOException("injected stripe read failure")),
        Arguments.of(explicitSeek, new IllegalStateException("injected stripe read failure"))));
  }

  @Test
  void testInvalidSeekDoesNotAttemptReconstruction() throws IOException {
    int blockLength = 4096;
    BlockLocationInfo info = ECStreamTestUtil.createKeyInfo(repConfig, blockLength,
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5));
    ECBlockInputStreamFactory factory = ECBlockInputStreamFactoryImpl.getInstance(
        new ECStreamTestUtil.TestBlockInputStreamFactory(), new ElasticByteBufferPool(), () -> {
          throw new AssertionError("Invalid seek should not create a reconstruction reader");
        });
    XceiverClientMetrics metrics = XceiverClientManager.getXceiverClientMetrics();
    long attemptsBefore = getLongCounter("EcReconstructionTotal", getMetrics(metrics));
    long failuresBefore = getLongCounter("EcReconstructionFailsTotal", getMetrics(metrics));
    try (ECBlockInputStreamProxy stream = new ECBlockInputStreamProxy(repConfig, info, null, null,
        factory, conf.getObject(OzoneClientConfig.class))) {
      stream.seek(1024);
      assertThrows(EOFException.class, () -> stream.seek(-1));
      assertThrows(EOFException.class, () -> stream.seek(blockLength + 1));
      assertEquals(1024, stream.getPos());
      assertEquals(attemptsBefore, getLongCounter("EcReconstructionTotal", getMetrics(metrics)));
      assertEquals(failuresBefore, getLongCounter("EcReconstructionFailsTotal", getMetrics(metrics)));
    }
  }

  @Test
  void testFailoverAtZeroSkipsUnbufferAndSeek() throws IOException {
    BlockLocationInfo info = ECStreamTestUtil.createKeyInfo(repConfig, 5, 4096);
    BlockExtendedInputStream direct = mock(BlockExtendedInputStream.class);
    BlockExtendedInputStream replacement = mock(BlockExtendedInputStream.class);
    doThrow(new IOException("injected seek failure")).when(direct).seek(0);
    ECBlockInputStreamFactory factory = (reconstruct, failed, replication, block, xceiver, refresh, config) ->
        reconstruct ? replacement : direct;
    try (ECBlockInputStreamProxy stream = new ECBlockInputStreamProxy(repConfig, info, null, null,
        factory, conf.getObject(OzoneClientConfig.class))) {
      stream.seek(0);
      verify(direct, never()).unbuffer();
      verify(direct).close();
      verify(replacement, never()).seek(anyLong());
    }
    verify(replacement).close();
  }

  @Test
  void testUnbufferFailureDoesNotAttemptReconstruction() throws IOException {
    BlockLocationInfo info = ECStreamTestUtil.createKeyInfo(repConfig, 5, 4096);
    BlockExtendedInputStream direct = mock(BlockExtendedInputStream.class);
    doThrow(new IOException("injected seek failure")).when(direct).seek(1024);
    IllegalStateException failure = new IllegalStateException("injected unbuffer failure");
    doThrow(failure).when(direct).unbuffer();
    ECBlockInputStreamFactory factory = (reconstruct, failed, replication, block, xceiver, refresh, config) -> {
      if (reconstruct) {
        throw new AssertionError("Failed unbuffer should not create a reconstruction reader");
      }
      return direct;
    };
    XceiverClientMetrics metrics = XceiverClientManager.getXceiverClientMetrics();
    long attemptsBefore = getLongCounter("EcReconstructionTotal", getMetrics(metrics));
    long failuresBefore = getLongCounter("EcReconstructionFailsTotal", getMetrics(metrics));
    try (ECBlockInputStreamProxy stream = new ECBlockInputStreamProxy(repConfig, info, null, null,
        factory, conf.getObject(OzoneClientConfig.class))) {
      assertSame(failure, assertThrows(IllegalStateException.class, () -> stream.seek(1024)));
      verify(direct, never()).close();
      assertEquals(attemptsBefore, getLongCounter("EcReconstructionTotal", getMetrics(metrics)));
      assertEquals(failuresBefore, getLongCounter("EcReconstructionFailsTotal", getMetrics(metrics)));
    }
  }

  @Test
  void testCloseWaitsForFailoverSeek() throws Exception {
    byte[] data = generateData(4096).array();
    BlockLocationInfo info = ECStreamTestUtil.createKeyInfo(repConfig, data.length,
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5));
    ECStreamTestUtil.TestBlockInputStream direct = spy(
        new ECStreamTestUtil.TestBlockInputStream(info.getBlockID(), data.length, ByteBuffer.wrap(data)));
    direct.setShouldErrorOnSeek(true);
    BlockExtendedInputStream replacement = mock(BlockExtendedInputStream.class);
    CountDownLatch positioning = new CountDownLatch(1);
    CountDownLatch finishPositioning = new CountDownLatch(1);
    doAnswer(invocation -> {
      positioning.countDown();
      assertTrue(finishPositioning.await(10, TimeUnit.SECONDS));
      return null;
    }).when(replacement).seek(1024);
    ECBlockInputStreamFactory factory = (reconstruct, failed, replication, block, xceiver, refresh, config) ->
        reconstruct ? replacement : direct;
    ECBlockInputStreamProxy stream = new ECBlockInputStreamProxy(repConfig, info, null, null,
        factory, conf.getObject(OzoneClientConfig.class));
    ExecutorService executor = Executors.newSingleThreadExecutor();
    FutureTask<Void> close = new FutureTask<>(() -> {
      stream.close();
      return null;
    });
    Thread closingThread = new Thread(close, "close-ec-proxy");
    closingThread.setDaemon(true);
    try {
      Future<?> seek = executor.submit(() -> {
        stream.seek(1024);
        return null;
      });
      assertTrue(positioning.await(10, TimeUnit.SECONDS));
      verify(direct).unbuffer();
      verify(direct, never()).close();
      closingThread.start();
      GenericTestUtils.waitFor(() -> closingThread.getState() == Thread.State.BLOCKED || close.isDone(), 10, 10_000);
      finishPositioning.countDown();
      seek.get(10, TimeUnit.SECONDS);
      close.get(10, TimeUnit.SECONDS);
      verify(direct).close();
      verify(replacement).close();
    } finally {
      finishPositioning.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testCanSeekToNewPosition() throws IOException {
    int blockLength = 5 * ONEMB;
    generateData(blockLength);

    Map<DatanodeDetails, Integer> dnMap =
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5);
    BlockLocationInfo blockInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, blockLength, dnMap);

    ByteBuffer readBuffer = ByteBuffer.allocate(100);
    dataGenerator = new SplittableRandom(randomSeed);
    try (ECBlockInputStreamProxy bis = createBISProxy(repConfig, blockInfo)) {
      // Perform one read to get the stream created
      int read = bis.read(readBuffer);
      assertEquals(100, read);

      bis.seek(1024);
      readBuffer.clear();
      resetAndAdvanceDataGenerator(1024);
      bis.read(readBuffer);
      ECStreamTestUtil.assertBufferMatches(readBuffer, dataGenerator);
      assertEquals(1124, bis.getPos());

      // Set the non-reconstruction reader to thrown an exception on seek
      streamFactory.getStreams().get(false).setShouldErrorOnSeek(true);
      bis.seek(2048);
      readBuffer.clear();
      resetAndAdvanceDataGenerator(2048);
      bis.read(readBuffer);
      ECStreamTestUtil.assertBufferMatches(readBuffer, dataGenerator);

      // Finally, set the recon reader to fail on seek.
      streamFactory.getStreams().get(true).setShouldErrorOnSeek(true);
      assertThrows(IOException.class, () -> bis.seek(1024));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void positionedReadsRememberFailedLocations(boolean sequentialFirst) throws Exception {
    byte[] data = generateData(1024).array();
    BlockLocationInfo info = ECStreamTestUtil.createKeyInfo(repConfig, data.length,
        ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5));
    DatanodeDetails bad = info.getPipeline().getFirstNode();
    AtomicInteger failedAttempts = new AtomicInteger();
    ECBlockInputStreamFactory factory = (missing, failed, replication, block, xceiver, refresh, config) -> {
      if (missing) {
        assertThat(failed).containsExactly(bad);
      }
      return new ECStreamTestUtil.TestBlockInputStream(block.getBlockID(), block.getLength(), ByteBuffer.wrap(data)) {
        @Override
        public int read(ByteBuffer destination) throws IOException {
          failIfHealthy();
          return super.read(destination);
        }

        @Override
        protected int readPositioned(long position, ByteBuffer destination) throws IOException {
          failIfHealthy();
          return super.readPositioned(position, destination);
        }

        private void failIfHealthy() throws IOException {
          if (!missing) {
            failedAttempts.incrementAndGet();
            throw new BadDataLocationException(bad, "failed data replica");
          }
        }
      };
    };
    try (ECBlockInputStreamProxy stream = new ECBlockInputStreamProxy(repConfig, info, null, null,
        factory, conf.getObject(OzoneClientConfig.class))) {
      ByteBuffer first = ByteBuffer.allocate(10);
      assertEquals(10, sequentialFirst ? stream.read(first) : stream.read(0, first));
      for (int offset : new int[] {17, 203}) {
        ByteBuffer buffer = ByteBuffer.allocate(20);
        stream.readFully(offset, buffer);
        assertArrayEquals(Arrays.copyOfRange(data, offset, offset + 20), buffer.array());
      }
      assertEquals(1, failedAttempts.get());
      assertEquals(sequentialFirst ? 10 : 0, stream.getPos());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void emptyPositionedReadsDoNotCreateReaders(boolean missing) throws Exception {
    int length = 100;
    generateData(length);
    BlockLocationInfo info = ECStreamTestUtil.createKeyInfo(repConfig, length,
        missing ? ECStreamTestUtil.createIndexMap(2, 3, 4, 5) : ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5));
    try (ECBlockInputStreamProxy stream = createBISProxy(repConfig, info)) {
      BlockExtendedInputStream reader = streamFactory.getStreams().get(missing);
      ByteBuffer empty = ByteBuffer.allocate(0);
      for (long position : new long[] {0, length, length + 1}) {
        assertEquals(0, stream.readPositioned(position, empty));
        assertEquals(0, stream.read(position, empty));
      }
      assertThat(streamFactory.getStreams().get(missing)).isSameAs(reader);
      assertEquals(-1, stream.readPositioned(length, ByteBuffer.allocate(1)));
      assertEquals(-1, stream.readPositioned(length + 1, ByteBuffer.allocate(1)));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"healthy", "missing", "failover", "failure"})
  void positionedReadsOverlapAndCloseTheirReaders(String mode) throws Exception {
    byte[] data = generateData(1024).array();
    BlockLocationInfo info = ECStreamTestUtil.createKeyInfo(repConfig, data.length,
        "missing".equals(mode) ? ECStreamTestUtil.createIndexMap(2, 3, 4, 5)
            : ECStreamTestUtil.createIndexMap(1, 2, 3, 4, 5));
    CyclicBarrier reads = new CyclicBarrier(2);
    AtomicInteger opened = new AtomicInteger();
    AtomicInteger closed = new AtomicInteger();
    ECBlockInputStreamFactory factory = (missing, failed, replication, block, xceiver, refresh, config) -> {
      opened.incrementAndGet();
      return new ECStreamTestUtil.TestBlockInputStream(block.getBlockID(), block.getLength(), ByteBuffer.wrap(data)) {
        @Override
        public int read(ByteBuffer destination) throws IOException {
          beforeRead(destination);
          return super.read(destination);
        }

        @Override
        protected int readPositioned(long position, ByteBuffer destination) throws IOException {
          beforeRead(destination);
          return super.readPositioned(position, destination);
        }

        private void beforeRead(ByteBuffer destination) throws IOException {
          if ("failover".equals(mode) && !missing) {
            destination.put((byte) 0); // Retry must overwrite bytes from the failed attempt.
            throw new BadDataLocationException(info.getPipeline().getFirstNode(), "failed data replica");
          }
          try {
            reads.await(10, TimeUnit.SECONDS);
          } catch (Exception e) {
            throw new IOException("EC positioned reads did not overlap", e);
          }
          if ("failure".equals(mode)) {
            throw new IOException("injected failure");
          }
        }

        @Override
        public void close() {
          closed.incrementAndGet();
        }
      };
    };
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try (ECBlockInputStreamProxy stream = new ECBlockInputStreamProxy(repConfig, info, null, null,
        factory, conf.getObject(OzoneClientConfig.class))) {
      stream.seek(71);
      List<Future<?>> futures = new ArrayList<>();
      for (int offset : new int[] {17, 203}) {
        futures.add(pool.submit((Callable<Void>) () -> {
          ByteBuffer destination = ByteBuffer.allocateDirect(333);
          if ("failure".equals(mode)) {
            assertThrows(IOException.class, () -> stream.readFully(offset, destination));
          } else {
            stream.readFully(offset, destination);
            destination.flip();
            byte[] actual = new byte[destination.remaining()];
            destination.get(actual);
            assertArrayEquals(Arrays.copyOfRange(data, offset, offset + 333), actual);
          }
          return null;
        }));
      }
      for (Future<?> future : futures) {
        future.get(20, TimeUnit.SECONDS);
      }
      assertEquals(71, stream.getPos());
      assertEquals(opened.get() - 1, closed.get());
      if ("healthy".equals(mode)) {
        // healthy positioned reads use the sequential reader, without changing its position
        assertEquals(1, opened.get());
      }
      assertEquals(-1, stream.read(data.length, ByteBuffer.allocate(1)));
    } finally {
      pool.shutdownNow();
    }
    assertEquals(opened.get(), closed.get());
  }

  @ParameterizedTest
  @ValueSource(strings = {"missing", "failover", "seeked"})
  void spareReplicaReadsCurrentStripe(String mode) throws IOException {
    int chunkSize = 1024;
    ECReplicationConfig replication = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, chunkSize);
    int stripeSize = chunkSize * replication.getData();
    int blockLength = stripeSize * 3;
    byte[] expected = new byte[blockLength];
    ByteBuffer[] data = new ByteBuffer[replication.getData()];
    for (int index = 0; index < data.length; index++) {
      data[index] = ByteBuffer.allocate(chunkSize * 3);
      for (int stripe = 0; stripe < 3; stripe++) {
        for (int offset = 0; offset < chunkSize; offset++) {
          int position = stripe * stripeSize + index * chunkSize + offset;
          expected[position] = (byte) (position % 251);
          data[index].put(expected[position]);
        }
      }
    }
    List<ByteBuffer> replicas = new ArrayList<>(Arrays.asList(data));
    replicas.addAll(Arrays.asList(ECStreamTestUtil.generateParity(data, replication)));
    Map<DatanodeDetails, Integer> locations = new LinkedHashMap<>();
    int[] indexes = "failover".equals(mode) ? new int[] {1, 1, 2, 3, 4, 5} : new int[] {1, 1, 3, 4, 5};
    for (int index : indexes) {
      locations.put(MockDatanodeDetails.randomDatanodeDetails(), index);
    }
    BlockLocationInfo info = ECStreamTestUtil.createKeyInfo(replication, blockLength, locations);
    ECStreamTestUtil.TestBlockInputStreamFactory replicaFactory = new ECStreamTestUtil.TestBlockInputStreamFactory();
    replicaFactory.setCurrentPipeline(info.getPipeline());
    replicaFactory.setBlockStreamData(replicas);
    if ("failover".equals(mode)) {
      replicaFactory.setFailIndexes(2);
    }
    ExecutorService executor = Executors.newFixedThreadPool(5);
    ECBlockInputStreamFactory factory = ECBlockInputStreamFactoryImpl.getInstance(
        replicaFactory, new ElasticByteBufferPool(), () -> executor);
    try (ECBlockInputStreamProxy stream = new ECBlockInputStreamProxy(replication, info, null, null,
        factory, conf.getObject(OzoneClientConfig.class))) {
      if ("seeked".equals(mode)) {
        stream.seek(0);
      }
      byte[] actual = new byte[blockLength];
      assertEquals(stripeSize, stream.read(ByteBuffer.wrap(actual, 0, stripeSize)));
      replicaFactory.getBlockStream(1).setShouldError(true, chunkSize, new IOException("injected read failure"));
      ByteBuffer rest = ByteBuffer.wrap(actual, stripeSize, blockLength - stripeSize);
      while (rest.hasRemaining()) {
        assertThat(stream.read(rest)).isPositive();
      }
      assertEquals(blockLength, stream.getPos());
      assertArrayEquals(expected, actual);
      assertEquals(-1, stream.read(ByteBuffer.allocate(1)));
    } finally {
      executor.shutdownNow();
    }
  }

  private ByteBuffer generateData(int length) {
    ByteBuffer data = ByteBuffer.allocate(length);
    ECStreamTestUtil.randomFill(data, dataGenerator);
    streamFactory.setData(data);
    return data;
  }

  private void resetAndAdvanceDataGenerator(long position) {
    dataGenerator = new SplittableRandom(randomSeed);
    for (long i = 0; i < position; i++) {
      dataGenerator.nextInt(255);
    }
  }

  private ECBlockInputStreamProxy createBISProxy(ECReplicationConfig rConfig,
      BlockLocationInfo blockInfo) {
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    return new ECBlockInputStreamProxy(
        rConfig, blockInfo, null, null, streamFactory,
        clientConfig);
  }

  private static class TestECBlockInputStreamFactory
      implements ECBlockInputStreamFactory {

    private ByteBuffer data;

    private Map<Boolean, ECStreamTestUtil.TestBlockInputStream> streams
        = new HashMap<>();

    private List<DatanodeDetails> failedLocations;

    public void setData(ByteBuffer data) {
      this.data = data;
    }

    public Map<Boolean, ECStreamTestUtil.TestBlockInputStream> getStreams() {
      return streams;
    }

    public List<DatanodeDetails> getFailedLocations() {
      return failedLocations;
    }

    @Override
    public BlockExtendedInputStream create(boolean missingLocations,
        List<DatanodeDetails> failedDatanodes,
        ReplicationConfig repConfig, BlockLocationInfo blockInfo,
        XceiverClientFactory xceiverFactory,
        Function<BlockID, BlockLocationInfo> refreshFunction,
        OzoneClientConfig config) {
      this.failedLocations = failedDatanodes;
      ByteBuffer wrappedBuffer =
          ByteBuffer.wrap(data.array(), 0, data.capacity());
      ECStreamTestUtil.TestBlockInputStream is =
          new ECStreamTestUtil.TestBlockInputStream(blockInfo.getBlockID(),
              blockInfo.getLength(), wrappedBuffer);
      streams.put(missingLocations, is);
      return is;
    }
  }

}
