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

package org.apache.hadoop.ozone.client.rpc.read;

import static org.apache.hadoop.hdds.client.ECReplicationConfig.EcCodec.RS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.XceiverClientManager;
import org.apache.hadoop.hdds.scm.XceiverClientManager.ScmClientConfig;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.rpc.RpcClient;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Positioned streaming reads (ozone.client.stream.readblock.enable) that reuse their streams
 * (ozone.client.stream.read.pread.reuse.enabled, on by default), on an EC and a RATIS/THREE key.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestStreamPositionedReadReuse {

  private static final int MB = 1024 * 1024;
  private static final ReplicationConfig EC = new ECReplicationConfig(3, 2, RS, MB);
  private static final ReplicationConfig RATIS = RatisReplicationConfig.getInstance(ReplicationFactor.THREE);
  private static final int KEY_SIZE = 8 * MB;
  private static final String VOLUME = "preadvol";
  private static final String BUCKET = "preadbucket";

  private MiniOzoneCluster cluster;
  private byte[] data;

  @BeforeAll
  void init() throws Exception {
    cluster = MiniOzoneCluster.newBuilder(new OzoneConfiguration()).setNumDatanodes(5).build();
    cluster.waitForClusterToBeReady();
    data = new byte[KEY_SIZE];
    new Random(20261209L).nextBytes(data);
    try (OzoneClient client = cluster.newClient()) {
      client.getObjectStore().createVolume(VOLUME);
      client.getObjectStore().getVolume(VOLUME).createBucket(BUCKET);
      for (ReplicationConfig replication : new ReplicationConfig[] {EC, RATIS}) {
        try (OutputStream out = bucket(client).createKey(keyName(replication), KEY_SIZE, replication,
            Collections.emptyMap())) {
          out.write(data);
        }
      }
    }
  }

  @AfterAll
  void shutdown() {
    IOUtils.closeQuietly(cluster);
  }

  static Stream<ReplicationConfig> replications() {
    return Stream.of(EC, RATIS);
  }

  /** Concurrent positioned reads of random ranges, some across blocks or cells, return the key's data. */
  @ParameterizedTest
  @MethodSource("replications")
  void testConcurrentPositionedReads(ReplicationConfig replication) throws Exception {
    final int threads = 8;
    final int readsPerThread = 100;
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    try (OzoneClient client = OzoneClientFactory.getRpcClient(streamReadConf(cluster.getConf()));
         OzoneInputStream in = bucket(client).readKey(keyName(replication))) {
      List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        final SplittableRandom random = new SplittableRandom(t);
        futures.add(executor.submit(() -> {
          for (int i = 0; i < readsPerThread; i++) {
            int length = 1 + random.nextInt(256 * 1024);
            long position = random.nextLong(KEY_SIZE - length + 1);
            ByteBuffer buffer = ByteBuffer.allocate(length);
            in.readFully(position, buffer);
            assertArrayEquals(Arrays.copyOfRange(data, (int) position, (int) position + length), buffer.array(),
                "positioned read of " + length + " bytes at " + position);
          }
          return null;
        }));
      }
      for (Future<?> future : futures) {
        future.get(2, TimeUnit.MINUTES);
      }
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * Positioned reads served by an idle stream still use the datanode client of the client cache, so the cache does
   * not evict the client while it is in use, and no second client is created for the same pipeline.
   */
  @Test
  void testClientInUseIsNotEvicted() throws Exception {
    OzoneConfiguration conf = streamReadConf(cluster.getConf());
    ScmClientConfig scmClientConfig = conf.getObject(ScmClientConfig.class);
    scmClientConfig.setStaleThreshold(1000);
    conf.setFromObject(scmClientConfig);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    // idle streams outlive the client cache threshold
    clientConfig.setStreamReadPreadIdleTimeout(Duration.ofMinutes(1));
    conf.setFromObject(clientConfig);
    try (OzoneClient client = OzoneClientFactory.getRpcClient(conf);
         OzoneInputStream in = bucket(client).readKey(keyName(RATIS))) {
      XceiverClientManager manager = (XceiverClientManager) ((RpcClient) client.getProxy()).getXceiverClientManager();
      assertPositionedRead(in, 0, 4096);
      List<XceiverClientSpi> cached = new ArrayList<>(manager.getClientCache().asMap().values());
      assertEquals(1, cached.size(), "datanode clients after the first read");

      final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
      for (int i = 1; System.nanoTime() < end; i++) {
        assertPositionedRead(in, i * 4096L % (KEY_SIZE - 4096), 4096);
        Thread.sleep(200);
      }
      manager.getClientCache().cleanUp();
      List<XceiverClientSpi> after = new ArrayList<>(manager.getClientCache().asMap().values());
      assertEquals(1, after.size(), "datanode clients after reading for longer than the cache threshold");
      assertSame(cached.get(0), after.get(0), "the client in use must stay cached");
    }
  }

  private void assertPositionedRead(OzoneInputStream in, long position, int length) throws IOException {
    ByteBuffer buffer = ByteBuffer.allocate(length);
    in.readFully(position, buffer);
    assertArrayEquals(Arrays.copyOfRange(data, (int) position, (int) position + length), buffer.array());
  }

  private static OzoneConfiguration streamReadConf(OzoneConfiguration base) {
    OzoneConfiguration conf = new OzoneConfiguration(base);
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setStreamReadBlock(true);
    conf.setFromObject(clientConfig);
    return conf;
  }

  private static OzoneBucket bucket(OzoneClient client) throws IOException {
    return client.getObjectStore().getVolume(VOLUME).getBucket(BUCKET);
  }

  private static String keyName(ReplicationConfig replication) {
    return "key-" + replication.getReplication();
  }
}
