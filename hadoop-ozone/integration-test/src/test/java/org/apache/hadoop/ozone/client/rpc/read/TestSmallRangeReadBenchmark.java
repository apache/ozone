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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.ozone.container.common.helpers.ContainerMetrics.STORAGE_CONTAINER_METRICS;
import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Random;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.ozone.ClientConfigForTesting;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.om.BucketForTesting;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Measures ReadChunk data and GetBlock metadata per 4 KiB positioned read with checksum verification enabled. */
@Tag("benchmark")
class TestSmallRangeReadBenchmark {
  private static final Logger LOG = LoggerFactory.getLogger(TestSmallRangeReadBenchmark.class);
  private static final int KEY_SIZE_MB = 80;
  private static final int READ_SIZE = 4 * 1024;
  private static final int READS = 256;

  @Test
  void compareChecksumIntervals() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    ClientConfigForTesting.newBuilder(StorageUnit.MB).setChunkSize(4).setBlockSize(KEY_SIZE_MB).applyTo(conf);
    try (MiniOzoneCluster cluster = MiniOzoneCluster.newBuilder(conf).setNumDatanodes(1).build()) {
      cluster.waitForClusterToBeReady();
      byte[] data = new byte[KEY_SIZE_MB * 1024 * 1024];
      Random random = new Random(18032);
      random.nextBytes(data);
      int[] offsets = random.ints(READS, 0, data.length - READ_SIZE + 1).toArray();
      for (int interval : new int[] {16 * 1024, 8 * 1024}) {
        // The writer stores the checksum interval in each chunk.
        OzoneConfiguration clientConf = new OzoneConfiguration(cluster.getConf());
        OzoneClientConfig config = clientConf.getObject(OzoneClientConfig.class);
        config.setBytesPerChecksum(interval);
        config.setChecksumVerify(true);
        config.setStreamReadBlock(false);
        clientConf.setFromObject(config);
        try (OzoneClient client = OzoneClientFactory.getRpcClient(clientConf)) {
          BucketForTesting bucket = BucketForTesting.newBuilder(client).build();
          bucket.writeKey("key", RatisReplicationConfig.getInstance(ONE), data);
          measure(bucket, data, offsets, interval);
        }
      }
    }
  }

  private static void measure(BucketForTesting bucket, byte[] data, int[] offsets, int interval) throws IOException {
    byte[] buffer = new byte[READ_SIZE];
    MetricsRecordBuilder before = getMetrics(STORAGE_CONTAINER_METRICS);
    for (int offset : offsets) {
      // Reopen the key for each range to include the GetBlock cost of each S3 range GET.
      try (OzoneInputStream in = bucket.delegate().readKey("key")) {
        in.readFully(offset, buffer);
      }
      bucket.validateData(data, offset, buffer);
    }
    MetricsRecordBuilder after = getMetrics(STORAGE_CONTAINER_METRICS);
    assertEquals(offsets.length, getLongCounter("numGetBlock", after) - getLongCounter("numGetBlock", before));
    long metadata = getLongCounter("bytesGetBlock", after) - getLongCounter("bytesGetBlock", before);
    long payload = getLongCounter("bytesReadChunk", after) - getLongCounter("bytesReadChunk", before);
    assertTrue(payload >= (long) offsets.length * READ_SIZE);
    assertTrue(metadata > 0);
    LOG.info("BENCHRESULT bytes per checksum={}, average bytes per read for ReadChunk={}, GetBlock={}",
        interval, (double) payload / offsets.length, (double) metadata / offsets.length);
  }
}
