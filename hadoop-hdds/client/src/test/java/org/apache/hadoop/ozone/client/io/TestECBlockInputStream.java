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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.hadoop.fs.FSExceptionMessages;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.scm.storage.BlockExtendedInputStream;
import org.apache.hadoop.hdds.scm.storage.BlockLocationInfo;
import org.apache.hadoop.hdds.scm.storage.ByteReaderStrategy;
import org.apache.hadoop.hdds.security.token.OzoneBlockTokenIdentifier;
import org.apache.hadoop.security.token.Token;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for ECBlockInputStream, run with cells read one at a time and in parallel.
 */
@ParameterizedClass
@ValueSource(booleans = {false, true})
public class TestECBlockInputStream {

  @Parameter
  private boolean parallelRead;

  private static final int ONEMB = 1024 * 1024;

  private ECReplicationConfig repConfig;
  private TestBlockInputStreamFactory streamFactory;
  private OzoneConfiguration conf = new OzoneConfiguration();
  // counts the tasks handed to the parallel read executor
  private final AtomicInteger parallelReadTasks = new AtomicInteger();
  private ExecutorService parallelReadExecutor;

  @BeforeEach
  public void setup() {
    repConfig = new ECReplicationConfig(3, 2,
        ECReplicationConfig.EcCodec.RS, ONEMB);
    streamFactory = new TestBlockInputStreamFactory();
    // same shape as the client's pool: no queue, and the caller runs the task when it is saturated
    parallelReadExecutor = new ThreadPoolExecutor(0, 30, 60, TimeUnit.SECONDS, new SynchronousQueue<>(),
        new ThreadPoolExecutor.CallerRunsPolicy()) {
      @Override
      public void execute(Runnable command) {
        parallelReadTasks.incrementAndGet();
        super.execute(command);
      }
    };
  }

  @AfterEach
  public void teardown() {
    parallelReadExecutor.shutdownNow();
  }

  @Test
  public void testSufficientLocations() {
    // EC-3-2, 5MB block, so all 3 data locations are needed
    BlockLocationInfo keyInfo = ECStreamTestUtil
        .createKeyInfo(repConfig, 5, 5 * ONEMB);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = new ECBlockInputStream(repConfig,
        keyInfo, null, null, new TestBlockInputStreamFactory(),
        clientConfig)) {
      assertTrue(ecb.hasSufficientLocations());
    }

    // EC-3-2, very large block, so all 3 data locations are needed
    keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, 5000L * ONEMB);
    try (ECBlockInputStream ecb = new ECBlockInputStream(repConfig,
        keyInfo, null, null, new TestBlockInputStreamFactory(),
        clientConfig)) {
      assertTrue(ecb.hasSufficientLocations());
    }

    Map<DatanodeDetails, Integer> dnMap = new HashMap<>();

    // EC-3-2, 1 byte short of 1MB with 1 location
    dnMap.put(MockDatanodeDetails.randomDatanodeDetails(), 1);
    keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, ONEMB - 1, dnMap);
    try (ECBlockInputStream ecb = new ECBlockInputStream(repConfig,
        keyInfo, null, null, new TestBlockInputStreamFactory(),
        clientConfig)) {
      assertTrue(ecb.hasSufficientLocations());
    }

    // EC-3-2, 5MB blocks, only 2 locations passed so we do not have sufficient
    // locations.
    dnMap.clear();
    dnMap.put(MockDatanodeDetails.randomDatanodeDetails(), 1);
    keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5 * ONEMB, dnMap);
    try (ECBlockInputStream ecb = new ECBlockInputStream(repConfig,
        keyInfo, null, null, new TestBlockInputStreamFactory(),
        clientConfig)) {
      assertFalse(ecb.hasSufficientLocations());
    }

    // EC-3-2, 5MB blocks, only 1 data and 2 parity locations present. For now
    // this will fail as we don't support reconstruction reads yet.
    dnMap.clear();
    dnMap.put(MockDatanodeDetails.randomDatanodeDetails(), 1);
    dnMap.put(MockDatanodeDetails.randomDatanodeDetails(), 4);
    dnMap.put(MockDatanodeDetails.randomDatanodeDetails(), 5);
    keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5 * ONEMB, dnMap);
    try (ECBlockInputStream ecb = new ECBlockInputStream(repConfig,
        keyInfo, null, null, new TestBlockInputStreamFactory(),
        clientConfig)) {
      assertFalse(ecb.hasSufficientLocations());
    }
  }

  @Test
  public void testCorrectBlockSizePassedToBlockStreamLessThanCell()
      throws IOException {
    ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, ONEMB - 100);

    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      ecb.read(buf);
      // We expect only 1 block stream and it should have a length passed of
      // ONEMB - 100.
      List<TestBlockInputStream> streams = streamFactory.getBlockStreams();
      assertEquals(ONEMB - 100, streams.get(0).getLength());
    }
  }

  @Test
  public void testCorrectBlockSizePassedToBlockStreamTwoCells()
      throws IOException {
    ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, ONEMB + 100);

    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      ecb.read(buf);
      List<TestBlockInputStream> streams = streamFactory.getBlockStreams();
      assertEquals(ONEMB, streams.get(0).getLength());
      assertEquals(100, streams.get(1).getLength());
    }
  }

  @Test
  public void testCorrectBlockSizePassedToBlockStreamThreeCells()
      throws IOException {
    ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 2 * ONEMB + 100);

    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      ecb.read(buf);
      List<TestBlockInputStream> streams = streamFactory.getBlockStreams();
      assertEquals(ONEMB, streams.get(0).getLength());
      assertEquals(ONEMB, streams.get(1).getLength());
      assertEquals(100, streams.get(2).getLength());
    }
  }

  @Test
  public void testCorrectBlockSizePassedToBlockStreamThreeFullAndPartialStripe()
      throws IOException {
    ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 10 * ONEMB + 100);

    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      ecb.read(buf);
      List<TestBlockInputStream> streams = streamFactory.getBlockStreams();
      assertEquals(4 * ONEMB, streams.get(0).getLength());
      assertEquals(3 * ONEMB + 100, streams.get(1).getLength());
      assertEquals(3 * ONEMB, streams.get(2).getLength());
    }
  }

  @Test
  public void testCorrectBlockSizePassedToBlockStreamSingleFullCell()
      throws IOException {
    ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, ONEMB);

    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      ecb.read(buf);
      List<TestBlockInputStream> streams = streamFactory.getBlockStreams();
      assertEquals(ONEMB, streams.get(0).getLength());
    }
  }

  @Test
  public void testCorrectBlockSizePassedToBlockStreamSeveralFullCells()
      throws IOException {
    ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 9 * ONEMB);

    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      ecb.read(buf);
      List<TestBlockInputStream> streams = streamFactory.getBlockStreams();
      assertEquals(3 * ONEMB, streams.get(0).getLength());
      assertEquals(3 * ONEMB, streams.get(1).getLength());
      assertEquals(3 * ONEMB, streams.get(2).getLength());
    }
  }

  @Test
  public void testSimpleRead() throws IOException {
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 5 * ONEMB);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {

      ByteBuffer buf = ByteBuffer.allocate(100);

      int read = ecb.read(buf);
      assertEquals(100, read);
      validateBufferContents(buf, 0, 100, (byte) 0);
      assertEquals(100, ecb.getPos());
    }
    for (TestBlockInputStream s : streamFactory.getBlockStreams()) {
      assertTrue(s.isClosed());
    }
  }

  /**
   * This test is to ensure we can read a small key of 1 chunk or less when only
   * the first replica index is available.
   */
  @Test
  public void testSimpleReadUnderOneChunk() throws IOException {
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 1, ONEMB);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {

      ByteBuffer buf = ByteBuffer.allocate(100);

      int read = ecb.read(buf);
      assertEquals(100, read);
      validateBufferContents(buf, 0, 100, (byte) 0);
      assertEquals(100, ecb.getPos());
    }
    for (TestBlockInputStream s : streamFactory.getBlockStreams()) {
      assertTrue(s.isClosed());
    }
  }

  @Test
  public void testReadPastEOF() throws IOException {
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 50);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {

      ByteBuffer buf = ByteBuffer.allocate(100);

      int read = ecb.read(buf);
      assertEquals(50, read);
      read = ecb.read(buf);
      assertEquals(read, -1);
    }
  }

  @Test
  public void testReadCrossingMultipleECChunkBounds() throws IOException {
    // EC-3-2, 5MB block, so all 3 data locations are needed
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS,
        100);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 5 * ONEMB);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {

      // EC Chunk size is 100 and 3-2. Create a byte buffer to read 3.5 chunks,
      // so 350
      ByteBuffer buf = ByteBuffer.allocate(350);
      int read = ecb.read(buf);
      assertEquals(350, read);

      validateBufferContents(buf, 0, 100, (byte) 0);
      validateBufferContents(buf, 100, 200, (byte) 1);
      validateBufferContents(buf, 200, 300, (byte) 2);
      validateBufferContents(buf, 300, 350, (byte) 0);

      buf.clear();
      read = ecb.read(buf);
      assertEquals(350, read);

      validateBufferContents(buf, 0, 50, (byte) 0);
      validateBufferContents(buf, 50, 150, (byte) 1);
      validateBufferContents(buf, 150, 250, (byte) 2);
      validateBufferContents(buf, 250, 350, (byte) 0);

    }
    assertEquals(parallelRead, parallelReadTasks.get() > 0);
    for (TestBlockInputStream s : streamFactory.getBlockStreams()) {
      assertTrue(s.isClosed());
    }
  }

  @Test
  public void testSeekPastBlockLength() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS,
        ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 100);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      assertThrows(EOFException.class, () -> ecb.seek(1000));
    }
  }

  @Test
  public void testSeekToLength() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS,
        ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 100);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      // When seek more than the length, should throw EOFException.
      assertThrows(EOFException.class, () -> ecb.seek(101));
    }
  }

  @Test
  public void testSeekToLengthZeroLengthBlock() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS,
        ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 0);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      ecb.seek(0);
      assertEquals(0, ecb.getPos());
      assertEquals(0, ecb.getRemaining());
    }
  }

  @Test
  public void testSeekToValidPosition() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS,
        ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 5 * ONEMB);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      ecb.seek(ONEMB - 1);
      assertEquals(ONEMB - 1, ecb.getPos());
      assertEquals(ONEMB * 4 + 1, ecb.getRemaining());
      // First read should read the last byte of the first chunk
      assertEquals(0, ecb.read());
      assertEquals(ONEMB,
          streamFactory.getBlockStreams().get(0).position);
      // Second read should be the first byte of the second chunk.
      assertEquals(1, ecb.read());

      // Seek to the end of the file minus one byte
      ecb.seek(ONEMB * 5 - 1);
      assertEquals(1, ecb.read());
      assertEquals(ONEMB * 2,
          streamFactory.getBlockStreams().get(1).position);
      // Second read should be EOF as there is no data left
      assertEquals(-1, ecb.read());
      assertEquals(0, ecb.getRemaining());
    }
  }

  @Test
  public void testErrorReadingBlockReportsBadLocation() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS,
        ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 5 * ONEMB);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      // Read a full stripe to ensure all streams are created in the stream
      // factory
      ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
      int read = ecb.read(buf);
      assertEquals(3 * ONEMB, read);
      // Now make replication index 2 error on the next read
      streamFactory.getBlockStreams().get(1).setThrowException(true);
      buf.clear();
      BadDataLocationException e =
          assertThrows(BadDataLocationException.class, () -> ecb.read(buf));
      assertEquals(1, e.getFailedLocations().size());
      assertEquals(2,
          keyInfo.getPipeline().getReplicaIndex(e.getFailedLocations().get(0)));
    }
  }

  @Test
  public void testNoErrorIfSpareLocationToRead() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS,
        ONEMB);
    Map<DatanodeDetails, Integer> datanodes = new LinkedHashMap<>();
    for (int i = 1; i <= repConfig.getRequiredNodes(); i++) {
      datanodes.put(MockDatanodeDetails.randomDatanodeDetails(), i);
    }
    // Add a second index = 1
    datanodes.put(MockDatanodeDetails.randomDatanodeDetails(), 1);

    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 8 * ONEMB, datanodes);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      // Read a full stripe to ensure all streams are created in the stream
      // factory
      ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
      int read = ecb.read(buf);
      assertEquals(3 * ONEMB, read);
      // Now make replication index 1 error on the next read but as there is a
      // spare it should read from it with no errors
      streamFactory.getBlockStreams().get(0).setThrowException(true);
      buf.clear();
      read = ecb.read(buf);
      assertEquals(3 * ONEMB, read);

      // Now make the spare one error on the next read, and we should get an
      // error with two failed locations. As each stream is created, a new
      // stream will be created in the stream factory. Our read will read from
      // DNs with EC indexes 1 - 3 first, creating streams 0 to 2. Then when
      // stream(0) is failed for index=1 a new steam is created for the
      // alternative index=1 at stream(3). Hence, to make it error we set
      // stream(3) to throw as below.
      streamFactory.getBlockStreams().get(3).setThrowException(true);
      buf.clear();
      BadDataLocationException e =
          assertThrows(BadDataLocationException.class, () -> ecb.read(buf));
      List<DatanodeDetails> failed = e.getFailedLocations();
      // Expect 2 different DNs reported as failure
      assertEquals(2, failed.size());
      assertNotEquals(failed.get(0), failed.get(1));
      // Both failures should map to index = 1.
      for (DatanodeDetails dn : failed) {
        assertEquals(1, datanodes.get(dn));
      }
    }
  }

  @Test
  public void testEcPipelineRefreshFunction() {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS,
        ONEMB);
    BlockLocationInfo keyInfo =
        ECStreamTestUtil.createKeyInfo(repConfig, 5, 5 * ONEMB);

    BlockID blockID = new BlockID(1, 1);
    Map<DatanodeDetails, Integer> dnMap = new HashMap<>();
    for (int i = 1; i <= 5; i++) {
      dnMap.put(MockDatanodeDetails.randomDatanodeDetails(), i);
    }

    // Create a refreshFunction that returns a hard-coded EC pipeline.
    Function<BlockID, BlockLocationInfo> refreshFunction = blkID -> {
      Pipeline pipeline = Pipeline.newBuilder()
          .setReplicationConfig(repConfig)
          .setNodes(new ArrayList<>(dnMap.keySet()))
          .setReplicaIndexes(dnMap)
          .setState(Pipeline.PipelineState.CLOSED)
          .setId(PipelineID.randomId())
          .build();
      BlockLocationInfo blockLocation = new BlockLocationInfo.Builder()
          .setPipeline(pipeline)
          .build();
      return blockLocation;
    };

    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {
      Pipeline pipeline =
          ecb.ecPipelineRefreshFunction(3, refreshFunction)
              .apply(blockID)
              .getPipeline();
      // Check the pipeline is built with the correct Datanode
      // with right replicaIndex.
      assertEquals(HddsProtos.ReplicationType.STAND_ALONE,
          pipeline.getReplicationConfig().getReplicationType());
      assertEquals(1, pipeline.getNodes().size());
      assertEquals(3, dnMap.get(pipeline.getNodes().get(0)));
    }
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.SECONDS)
  public void testZeroByteReadThrowsBadDataLocationException() throws Exception {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, ONEMB);
    Map<DatanodeDetails, Integer> datanodes = new LinkedHashMap<>();
    for (int i = 1; i <= repConfig.getRequiredNodes(); i++) {
      datanodes.put(MockDatanodeDetails.randomDatanodeDetails(), i);
    }

    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 8 * ONEMB, datanodes);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setChecksumVerify(true);

    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, clientConfig)) {

      // Read a full stripe first to initialize and create streams in the factory
      ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
      int read = ecb.read(buf);
      assertEquals(3 * ONEMB, read);

      // Simulate the Bug: Force the underlying stream to return 0 bytes (Short Read).
      // Note: If the test stub `TestBlockInputStream` does not currently have
      // a method to simulate a 0-byte read, you should add a simple boolean flag
      // like `simulateZeroByteRead` to that stub class, making its read() return 0.
      streamFactory.getBlockStreams().get(0).setSimulateZeroByteRead(true);

      buf.clear();

      // Assert that instead of spinning infinitely, the short read (0 bytes)
      // immediately triggers the strict validation and throws BadDataLocationException.
      // This exception is essential for the Proxy to initiate the Failover to Reconstruction.
      BadDataLocationException e = assertThrows(BadDataLocationException.class, () -> ecb.read(buf));
      List<DatanodeDetails> failed = e.getFailedLocations();

      // Expect exactly 1 DN reported as failure due to the inconsistent read
      assertEquals(1, failed.size());
      // The failure should map to index = 1 (stream 0)
      assertEquals(1, datanodes.get(failed.get(0)));
    }
  }

  public static Stream<Arguments> parallelReadConfigs() {
    return Stream.of(
        Arguments.of(new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100)),
        Arguments.of(new ECReplicationConfig(6, 3, ECReplicationConfig.EcCodec.RS, 100)),
        Arguments.of(new ECReplicationConfig(10, 4, ECReplicationConfig.EcCodec.RS, 100)));
  }

  @ParameterizedTest
  @MethodSource("parallelReadConfigs")
  public void testParallelReadReturnsWrittenData(ECReplicationConfig ecConfig) throws IOException {
    repConfig = ecConfig;
    int chunk = ecConfig.getEcChunkSize();
    int stripe = chunk * ecConfig.getData();
    // two full stripes and a partial last stripe ending inside its second cell
    int blockLength = 2 * stripe + chunk + chunk / 2;
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(ecConfig, ecConfig.getRequiredNodes(), blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());

    int[][] ranges = {
        {10, 50},                          // within one cell
        {50, 100},                         // across two cells
        {stripe - 30, 60},                 // across a stripe boundary
        {0, blockLength},                  // the whole block
        {2 * stripe + 10, chunk + 40},     // into the partial last stripe
        {blockLength - 130, 500},          // past the end of the block
    };
    try (ECBlockInputStream ecb = createParallelStream(keyInfo, dataStreamFactory, true)) {
      for (int[] range : ranges) {
        ecb.seek(range[0]);
        ByteBuffer buf = ByteBuffer.allocate(range[1]);
        int expected = Math.min(range[1], blockLength - range[0]);
        assertEquals(expected, ecb.read(buf), "range " + Arrays.toString(range));
        assertDataMatches(buf, range[0], expected);
        assertEquals(range[0] + expected, ecb.getPos());
      }
      assertEquals(-1, ecb.read(ByteBuffer.allocate(10)));

      // sequential reads without a seek, through a byte array
      ecb.seek(0);
      byte[] all = new byte[blockLength];
      int offset = 0;
      int read;
      while ((read = ecb.read(all, offset, Math.min(stripe + chunk / 2, blockLength - offset))) > 0) {
        offset += read;
      }
      assertEquals(blockLength, offset);
      assertDataMatches(ByteBuffer.wrap(all), 0, blockLength);
    }
    assertThat(parallelReadTasks.get()).isPositive();
  }

  @Test
  public void testMultiCellReadReadsIndexesConcurrently() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100);
    int blockLength = 3 * 300;
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());
    // each read of the three data indexes blocks until all three are in flight, so a serial read times out
    dataStreamFactory.setReadBarrier(new CountDownLatch(3));

    try (ECBlockInputStream ecb = createParallelStream(keyInfo, dataStreamFactory, true)) {
      ByteBuffer buf = ByteBuffer.allocate(300);
      assertEquals(300, ecb.read(buf));
      assertDataMatches(buf, 0, 300);
    }
    // the calling thread reads the first index itself
    assertEquals(2, parallelReadTasks.get());
  }

  @Test
  public void testSingleCellReadAndDisabledFlagDoNotUseExecutor() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100);
    int blockLength = 3 * 300;
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, blockLength);

    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());
    try (ECBlockInputStream ecb = createParallelStream(keyInfo, dataStreamFactory, true)) {
      ecb.seek(120);
      ByteBuffer buf = ByteBuffer.allocate(80);
      assertEquals(80, ecb.read(buf));
      assertDataMatches(buf, 120, 80);
    }
    assertEquals(0, parallelReadTasks.get());

    dataStreamFactory = createDataStreamFactory(blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());
    try (ECBlockInputStream ecb = createParallelStream(keyInfo, dataStreamFactory, false)) {
      ByteBuffer buf = ByteBuffer.allocate(blockLength);
      assertEquals(blockLength, ecb.read(buf));
      assertDataMatches(buf, 0, blockLength);
    }
    assertEquals(0, parallelReadTasks.get());
  }

  @Test
  public void testParallelReadReportsAllFailedIndexes() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100);
    int blockLength = 3 * 300;
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, blockLength);
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());
    dataStreamFactory.setFailIndexes(2, 3);

    try (ECBlockInputStream ecb = createParallelStream(keyInfo, dataStreamFactory, true)) {
      ByteBuffer buf = ByteBuffer.allocate(300);
      BadDataLocationException e = assertThrows(BadDataLocationException.class, () -> ecb.read(buf));
      assertEquals(Arrays.asList(1, 2), e.getFailedLocationIndexes());
      assertEquals(2, e.getFailedLocations().size());
      for (DatanodeDetails dn : e.getFailedLocations()) {
        assertThat(keyInfo.getPipeline().getReplicaIndex(dn)).isIn(2, 3);
      }
      // the first cell was read, and the failure of the second must not be hidden by the third
      assertEquals(100, ecb.getPos());
      assertEquals(100, buf.position());
    }
  }

  @Test
  public void testReadAfterFailedParallelReadReturnsCorrectData() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100);
    int blockLength = 3 * 300;
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, blockLength);
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());
    dataStreamFactory.setFailIndexes(2);

    try (ECBlockInputStream ecb = createParallelStream(keyInfo, dataStreamFactory, true)) {
      assertThrows(BadDataLocationException.class, () -> ecb.read(ByteBuffer.allocate(300)));
      assertEquals(100, ecb.getPos());
      // index 3 has read its cell although the position stays before it, so the retry must seek its stream back
      dataStreamFactory.getBlockStream(2).setShouldError(false);
      ByteBuffer buf = ByteBuffer.allocate(200);
      assertEquals(200, ecb.read(buf));
      assertDataMatches(buf, 100, 200);
      assertEquals(300, ecb.getPos());
    }
  }

  @Test
  public void testParallelReadRetriesFailedIndexOnSpare() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100);
    int blockLength = 3 * 300;
    Map<DatanodeDetails, Integer> datanodes = new LinkedHashMap<>();
    for (int i = 1; i <= repConfig.getRequiredNodes(); i++) {
      datanodes.put(MockDatanodeDetails.randomDatanodeDetails(), i);
    }
    // a spare location for index 2
    datanodes.put(MockDatanodeDetails.randomDatanodeDetails(), 2);
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, blockLength, datanodes);
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());
    dataStreamFactory.setFailIndexes(2);

    try (ECBlockInputStream ecb = createParallelStream(keyInfo, dataStreamFactory, true)) {
      ecb.seek(50);
      ByteBuffer buf = ByteBuffer.allocate(600);
      assertEquals(600, ecb.read(buf));
      assertDataMatches(buf, 50, 600);
      assertEquals(650, ecb.getPos());
    }
  }

  @ParameterizedTest
  @MethodSource("parallelReadConfigs")
  public void testPositionedReadReturnsDataWithoutMovingPosition(ECReplicationConfig ecConfig) throws IOException {
    repConfig = ecConfig;
    int chunk = ecConfig.getEcChunkSize();
    int stripe = chunk * ecConfig.getData();
    int blockLength = 2 * stripe + chunk + chunk / 2;
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(ecConfig, ecConfig.getRequiredNodes(), blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());

    int[][] ranges = {
        {10, 50},                          // within one cell
        {50, 100},                         // across two cells
        {stripe - 30, 60},                 // across a stripe boundary
        {0, blockLength},                  // the whole block
        {2 * stripe + 10, chunk + 40},     // into the partial last stripe
        {blockLength - 130, 500},          // past the end of the block
    };
    try (ECBlockInputStream ecb = createStream(keyInfo, dataStreamFactory, conf.getObject(OzoneClientConfig.class))) {
      ecb.seek(37);
      for (int[] range : ranges) {
        ByteBuffer buf = ByteBuffer.allocate(range[1]);
        int expected = Math.min(range[1], blockLength - range[0]);
        assertEquals(expected, ecb.read(range[0], buf), "range " + Arrays.toString(range));
        assertEquals(expected, buf.position());
        assertDataMatches(buf, range[0], expected);
        assertEquals(37, ecb.getPos());
      }
      assertEquals(-1, ecb.read(blockLength, ByteBuffer.allocate(10)));
      assertEquals(ecConfig.getData(), dataStreamFactory.getBlockStreams().size());
      for (ECStreamTestUtil.TestBlockInputStream indexStream : dataStreamFactory.getBlockStreams()) {
        assertEquals(0, indexStream.getPos());
      }

      // the sequential read continues where it was
      ByteBuffer buf = ByteBuffer.allocate(stripe);
      assertEquals(stripe, ecb.read(buf));
      assertDataMatches(buf, 37, stripe);
      assertEquals(37 + stripe, ecb.getPos());
    }
    assertEquals(parallelRead, parallelReadTasks.get() > 0);
  }

  @Test
  public void testConcurrentPositionedAndSequentialReads() throws Exception {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100);
    int blockLength = 3 * 300 + 150;
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());

    ExecutorService readers = Executors.newFixedThreadPool(8);
    try (ECBlockInputStream ecb = createStream(keyInfo, dataStreamFactory, conf.getObject(OzoneClientConfig.class))) {
      List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < 8; t++) {
        long seed = t;
        futures.add(readers.submit((Callable<Void>) () -> {
          SplittableRandom random = new SplittableRandom(seed);
          for (int i = 0; i < 200; i++) {
            int offset = random.nextInt(blockLength);
            int length = Math.min(1 + random.nextInt(350), blockLength - offset);
            ByteBuffer buf = ByteBuffer.allocate(length);
            ecb.readFully(offset, buf);
            assertDataMatches(buf, offset, length);
          }
          return null;
        }));
      }
      ByteBuffer buf = ByteBuffer.allocate(70);
      for (long expectedPosition = 0; expectedPosition < blockLength;) {
        buf.clear();
        int read = ecb.read(buf);
        assertDataMatches(buf, expectedPosition, read);
        expectedPosition += read;
        assertEquals(expectedPosition, ecb.getPos());
      }
      for (Future<?> future : futures) {
        future.get(30, TimeUnit.SECONDS);
      }
      assertEquals(blockLength, ecb.getPos());
    } finally {
      readers.shutdownNow();
    }
  }

  @Test
  public void testFailedPositionedReadReportsIndexesWithoutChangingState() throws IOException {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100);
    int blockLength = 3 * 300;
    Map<DatanodeDetails, Integer> datanodes = new LinkedHashMap<>();
    for (int i = 1; i <= repConfig.getRequiredNodes(); i++) {
      datanodes.put(MockDatanodeDetails.randomDatanodeDetails(), i);
    }
    // a spare location for index 2, which a positioned read must not switch to
    DatanodeDetails spare = MockDatanodeDetails.randomDatanodeDetails();
    datanodes.put(spare, 2);
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, blockLength, datanodes);
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());
    dataStreamFactory.setFailIndexes(2, 3);

    try (ECBlockInputStream ecb = createStream(keyInfo, dataStreamFactory, conf.getObject(OzoneClientConfig.class))) {
      ecb.seek(50);
      ByteBuffer buf = ByteBuffer.allocate(300);
      BadDataLocationException e = assertThrows(BadDataLocationException.class, () -> ecb.read(0, buf));
      assertEquals(Arrays.asList(1, 2), e.getFailedLocationIndexes());
      assertThat(e.getFailedLocations()).doesNotContain(spare).hasSize(2);
      assertEquals(0, buf.position());
      assertEquals(50, ecb.getPos());

      // the failed streams were neither closed nor switched to the spare
      dataStreamFactory.getBlockStream(2).setShouldError(false);
      dataStreamFactory.getBlockStream(3).setShouldError(false);
      assertEquals(300, ecb.read(0, buf));
      assertDataMatches(buf, 0, 300);
      assertEquals(3, dataStreamFactory.getBlockStreams().size());
      assertEquals(50, ecb.getPos());
    }
  }

  /**
   * Another reader closes an index stream while a positioned read uses it, for example a sequential read that switches
   * the index to a spare, and the index may be reopened before the positioned read checks it.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testPositionedReadFailingOnConcurrentIndexCloseDoesNotReportLocations(boolean reopen) throws Exception {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100);
    int blockLength = 3 * 300;
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());
    // the positioned read waits in the index stream until the test has closed the stream
    CountDownLatch barrier = new CountDownLatch(2);
    dataStreamFactory.setReadBarrier(barrier);

    ExecutorService reader = Executors.newSingleThreadExecutor();
    try (ECBlockInputStream ecb = createStream(keyInfo, dataStreamFactory, conf.getObject(OzoneClientConfig.class))) {
      // the read only covers the first cell, of index 0
      Future<Integer> pread = reader.submit(() -> ecb.read(10, ByteBuffer.allocate(50)));
      GenericTestUtils.waitFor(() -> barrier.getCount() == 1, 10, 10_000);
      ECStreamTestUtil.TestBlockInputStream readStream = dataStreamFactory.getBlockStream(1);
      ecb.closeStream(0);
      if (reopen) {
        ecb.getOrOpenStream(0);
      }
      // the index stream was closed, so the read in progress fails
      readStream.setShouldError(true);
      barrier.countDown();

      ExecutionException e = assertThrows(ExecutionException.class, () -> pread.get(10, TimeUnit.SECONDS));
      // the location is not bad, so it must not be reported as failed
      assertThat(e.getCause()).isInstanceOf(IOException.class).isNotInstanceOf(BadDataLocationException.class);
    } finally {
      reader.shutdownNow();
    }
  }

  @Test
  public void testPositionedReadFailingOnConcurrentCloseDoesNotReportLocations() throws Exception {
    repConfig = new ECReplicationConfig(3, 2, ECReplicationConfig.EcCodec.RS, 100);
    int blockLength = 3 * 300;
    ECStreamTestUtil.TestBlockInputStreamFactory dataStreamFactory = createDataStreamFactory(blockLength);
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, blockLength);
    dataStreamFactory.setCurrentPipeline(keyInfo.getPipeline());
    // the positioned read waits in the index stream until the test has closed the stream
    CountDownLatch barrier = new CountDownLatch(2);
    dataStreamFactory.setReadBarrier(barrier);

    ExecutorService reader = Executors.newSingleThreadExecutor();
    try (ECBlockInputStream ecb = createStream(keyInfo, dataStreamFactory, conf.getObject(OzoneClientConfig.class))) {
      Future<Integer> pread = reader.submit(() -> ecb.read(10, ByteBuffer.allocate(50)));
      GenericTestUtils.waitFor(() -> barrier.getCount() == 1, 10, 10_000);
      ecb.close();
      // closing the stream closed the index stream, so the read in progress fails
      dataStreamFactory.getBlockStream(1).setShouldError(true);
      barrier.countDown();

      ExecutionException e = assertThrows(ExecutionException.class, () -> pread.get(10, TimeUnit.SECONDS));
      // the location is not bad, so it must not be reported as failed
      assertThat(e.getCause()).isInstanceOf(IOException.class).isNotInstanceOf(BadDataLocationException.class);
    } finally {
      reader.shutdownNow();
    }
  }

  @Test
  public void testPositionedReadRacingCloseOpensNoStreamAfterClose() throws IOException {
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, 5 * ONEMB);
    AtomicReference<ECBlockInputStream> stream = new AtomicReference<>();
    AtomicBoolean closeOnOpen = new AtomicBoolean(true);
    // close() runs while the positioned read opens its first index stream, that is between two indexes of the read
    BlockInputStreamFactory closingFactory = (rc, info, pipeline, token, clients, refresh, config) -> {
      BlockExtendedInputStream opened = streamFactory.create(rc, info, pipeline, token, clients, refresh, config);
      if (closeOnOpen.getAndSet(false)) {
        stream.get().close();
      }
      return opened;
    };
    stream.set(createStream(keyInfo, closingFactory, conf.getObject(OzoneClientConfig.class)));

    // the read covers the cells of two indexes
    ByteBuffer buf = ByteBuffer.allocate(repConfig.getEcChunkSize() + 100);
    IOException e = assertThrows(IOException.class, () -> stream.get().read(0, buf));
    // the location is not bad, so it must not be reported as failed
    assertThat(e).isNotInstanceOf(BadDataLocationException.class)
        .hasMessageContaining(FSExceptionMessages.STREAM_IS_CLOSED);
    // the second index stream is not opened after close(), where nothing would close it
    assertEquals(1, streamFactory.getBlockStreams().size());
  }

  @Test
  public void testEOFErrorMessageHasCorrectReplicaIndex() throws IOException {
    BlockLocationInfo keyInfo = ECStreamTestUtil.createKeyInfo(repConfig, 5, 8 * ONEMB);
    try (ECBlockInputStream ecb = createStream(keyInfo, streamFactory, conf.getObject(OzoneClientConfig.class))) {
      // Read the first stripe so that the streams of all data indexes are created
      ByteBuffer buf = ByteBuffer.allocate(3 * ONEMB);
      assertEquals(3 * ONEMB, ecb.read(buf));
      // the stream of replica index 3 ends before its expected length
      streamFactory.getBlockStreams().get(2).setSimulateEOF(true);
      buf.clear();
      BadDataLocationException e = assertThrows(BadDataLocationException.class, () -> ecb.read(buf));
      assertThat(e.getCause()).hasMessageContaining("but got EOF").hasMessageEndingWith(" index 3");
    }
  }

  /** Creates the stream under test, reading the cells in parallel if the class runs with parallelRead. */
  private ECBlockInputStream createStream(BlockLocationInfo keyInfo, BlockInputStreamFactory factory,
      OzoneClientConfig clientConfig) {
    clientConfig.setEcParallelReadEnabled(parallelRead);
    return new ECBlockInputStream(repConfig, keyInfo, null, null, factory, clientConfig, () -> parallelReadExecutor);
  }

  private ECBlockInputStream createParallelStream(BlockLocationInfo keyInfo,
      BlockInputStreamFactory factory, boolean parallelReadEnabled) {
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setEcParallelReadEnabled(parallelReadEnabled);
    return new ECBlockInputStream(repConfig, keyInfo, null, null, factory, clientConfig,
        () -> parallelReadExecutor);
  }

  /**
   * Creates a stream factory whose data index streams hold the block data, where the byte at block offset p is
   * {@link #dataAt(long)}.
   */
  private ECStreamTestUtil.TestBlockInputStreamFactory createDataStreamFactory(int blockLength) {
    List<ByteBuffer> indexData = new ArrayList<>();
    for (int i = 1; i <= repConfig.getRequiredNodes(); i++) {
      indexData.add(ByteBuffer.allocate((int) ECBlockInputStream.internalBlockLength(i, repConfig, blockLength)));
    }
    int chunk = repConfig.getEcChunkSize();
    for (long p = 0; p < blockLength; p++) {
      int index = (int) ((p / chunk) % repConfig.getData());
      indexData.get(index).put(dataAt(p));
    }
    ECStreamTestUtil.TestBlockInputStreamFactory factory = new ECStreamTestUtil.TestBlockInputStreamFactory();
    factory.setBlockStreamData(indexData);
    return factory;
  }

  private static byte dataAt(long blockOffset) {
    return (byte) (blockOffset * 31 + 7);
  }

  private static void assertDataMatches(ByteBuffer buf, long blockOffset, int length) {
    for (int i = 0; i < length; i++) {
      assertEquals(dataAt(blockOffset + i), buf.get(i), "byte " + i + " at block offset " + (blockOffset + i));
    }
  }

  private void validateBufferContents(ByteBuffer buf, int from, int to,
      byte val) {
    for (int i = from; i < to; i++) {
      assertEquals(val, buf.get(i));
    }
  }

  private static class TestBlockInputStreamFactory implements
      BlockInputStreamFactory {

    private List<TestBlockInputStream> blockStreams = new ArrayList<>();

    public synchronized List<TestBlockInputStream> getBlockStreams() {
      return blockStreams;
    }

    @Override
    public synchronized BlockExtendedInputStream create(
        ReplicationConfig repConfig, BlockLocationInfo blockInfo,
        Pipeline pipeline, Token<OzoneBlockTokenIdentifier> token,
        XceiverClientFactory xceiverFactory,
        Function<BlockID, BlockLocationInfo> refreshFunction,
        OzoneClientConfig config) {
      TestBlockInputStream stream = new TestBlockInputStream(
          blockInfo.getBlockID(), blockInfo.getLength(),
          (byte)blockStreams.size());
      blockStreams.add(stream);
      return stream;
    }
  }

  private static class TestBlockInputStream extends BlockExtendedInputStream {

    private long position = 0;
    private boolean closed = false;
    private byte dataVal = 1;
    private BlockID blockID;
    private long length;
    private boolean throwException = false;
    private boolean simulateZeroByteRead = false;
    private static final byte EOF = -1;
    private boolean simulateEOF = false;

    @SuppressWarnings("checkstyle:parameternumber")
    TestBlockInputStream(BlockID blockId, long blockLen, byte dataVal) {
      this.dataVal = dataVal;
      this.blockID = blockId;
      this.length = blockLen;
    }

    public boolean isClosed() {
      return closed;
    }

    public void setThrowException(boolean shouldThrow) {
      this.throwException = shouldThrow;
    }

    public void setSimulateZeroByteRead(boolean simulateZeroByteRead) {
      this.simulateZeroByteRead = simulateZeroByteRead;
    }

    public void setSimulateEOF(boolean simulateEOF) {
      this.simulateEOF = simulateEOF;
    }

    @Override
    protected int readPositioned(long offset, ByteBuffer buffer) {
      if (offset >= length) {
        return EOF;
      }
      int n = (int) Math.min(buffer.remaining(), length - offset);
      for (int i = 0; i < n; i++) {
        buffer.put(dataVal);
      }
      return n;
    }

    @Override
    public BlockID getBlockID() {
      return blockID;
    }

    @Override
    public long getLength() {
      return length;
    }

    @Override
    public int read(byte[] b, int off, int len)
        throws IOException {
      return read(ByteBuffer.wrap(b, off, len));
    }

    @Override
    public int read(ByteBuffer buf) throws IOException {
      if (getRemaining() == 0 || simulateEOF) {
        return EOF;
      }

      if (throwException) {
        throw new IOException("Simulated exception");
      }

      if (simulateZeroByteRead) {
        return 0;
      }

      int toRead = Math.min(buf.remaining(), (int)getRemaining());
      for (int i = 0; i < toRead; i++) {
        buf.put(dataVal);
      }
      position += toRead;
      return toRead;
    }

    @Override
    protected int readWithStrategy(ByteReaderStrategy strategy) throws
        IOException {
      throw new IOException("Should not be called");
    }

    @Override
    public void close() {
      closed = true;
    }

    @Override
    public void unbuffer() {
    }

    @Override
    public void seek(long pos) {
      this.position = pos;
    }

    @Override
    public long getPos() {
      return position;
    }
  }

}
