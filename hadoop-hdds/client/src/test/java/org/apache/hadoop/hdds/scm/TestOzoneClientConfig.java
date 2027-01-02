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

package org.apache.hadoop.hdds.scm;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_BYTES_PER_CHECKSUM_MIN_SIZE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Optional;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigurationReflectionUtil;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestOzoneClientConfig {

  @Test
  void missingSizeSuffix() {
    final int bytes = 1024;

    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt("ozone.client.bytes.per.checksum", bytes);

    OzoneClientConfig subject = conf.getObject(OzoneClientConfig.class);

    assertEquals(OZONE_CLIENT_BYTES_PER_CHECKSUM_MIN_SIZE, subject.getBytesPerChecksum());
  }

  @Test
  void nonPositiveEcParallelReadPoolLimit() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt("ozone.client.ec.parallel.read.pool.limit", 0);

    OzoneClientConfig subject = conf.getObject(OzoneClientConfig.class);

    assertEquals(1, subject.getEcParallelReadPoolLimit());
  }

  @Test
  void testClientHBaseEnhancementsAllowedTrue() {
    // When ozone.client.hbase.enhancements.allowed = true,
    // related client configs should be effective as-is.
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean("ozone.client.hbase.enhancements.allowed", true);

    // Note: ozone.fs.hsync.enabled is checked by OzoneFSUtils.canEnableHsync(), thus not checked here
    conf.setBoolean("ozone.client.incremental.chunk.list", true);
    conf.setBoolean("ozone.client.stream.putblock.piggybacking", true);
    conf.setInt("ozone.client.key.write.concurrency", -1);

    OzoneClientConfig subject = conf.getObject(OzoneClientConfig.class);

    assertTrue(subject.getIncrementalChunkList());
    assertTrue(subject.getEnablePutblockPiggybacking());
    assertEquals(-1, subject.getMaxConcurrentWritePerKey());
  }

  @Test
  void testClientHBaseEnhancementsAllowedFalse() {
    // When ozone.client.hbase.enhancements.allowed = false,
    // related client configs should be reverted back to default.
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean("ozone.client.hbase.enhancements.allowed", false);

    // Note: ozone.fs.hsync.enabled is checked by OzoneFSUtils.canEnableHsync(), thus not checked here
    conf.setBoolean("ozone.client.incremental.chunk.list", true);
    conf.setBoolean("ozone.client.stream.putblock.piggybacking", true);
    conf.setInt("ozone.client.key.write.concurrency", -1);

    OzoneClientConfig subject = conf.getObject(OzoneClientConfig.class);

    assertFalse(subject.getIncrementalChunkList());
    assertFalse(subject.getEnablePutblockPiggybacking());
    assertEquals(1, subject.getMaxConcurrentWritePerKey());
  }

  @Test
  public void testStreamReadConfigParsing() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("ozone.client.stream.read.pre-read-size", "67108864");
    conf.set("ozone.client.stream.read.response-data-size", "2097152");
    conf.set("ozone.client.stream.read.timeout", "5s");
    conf.set("ozone.client.stream.read.max-concurrent-streams", "12");

    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);

    assertEquals(64L << 20, clientConfig.getStreamReadMinPreReadSize());
    assertEquals(64L << 20, clientConfig.getStreamReadMaxPreReadSize());
    assertEquals(2 << 20, clientConfig.getStreamReadResponseDataSize());
    assertEquals(Duration.ofSeconds(5), clientConfig.getStreamReadTimeout());
    assertEquals(12, clientConfig.getStreamReadMaxConcurrentStreams());

    assertEquals(-1, new OzoneConfiguration().getObject(OzoneClientConfig.class).getStreamReadMaxConcurrentStreams());
  }

  @Test
  public void testStreamReadPreReadSizeMinMax() {
    OzoneClientConfig defaults = new OzoneConfiguration().getObject(OzoneClientConfig.class);
    assertEquals(128L << 10, defaults.getStreamReadMinPreReadSize());
    assertEquals(32L << 20, defaults.getStreamReadMaxPreReadSize());

    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("ozone.client.stream.read.pre-read-size", "65536, 1048576");
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    assertEquals(64L << 10, clientConfig.getStreamReadMinPreReadSize());
    assertEquals(1L << 20, clientConfig.getStreamReadMaxPreReadSize());
  }

  @ParameterizedTest
  @ValueSource(strings = {"1048576,65536", "0,65536", "1,2,3"})
  public void testInvalidStreamReadPreReadSize(String value) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("ozone.client.stream.read.pre-read-size", value);
    assertThrows(IllegalArgumentException.class, () -> conf.getObject(OzoneClientConfig.class));
  }

  @Test
  void invalidRatisStreamReadConfigResetsToDefault() {
    OzoneClientConfig defaults = new OzoneConfiguration().getObject(OzoneClientConfig.class);
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setLong("ozone.client.ratis.stream.read.window-size", -1);
    conf.setInt("ozone.client.ratis.stream.read.connections", 0);

    OzoneClientConfig subject = conf.getObject(OzoneClientConfig.class);

    assertEquals(defaults.getRatisStreamReadWindowSize(), subject.getRatisStreamReadWindowSize());
    assertEquals(defaults.getRatisStreamReadConnections(), subject.getRatisStreamReadConnections());
  }

  @Test
  void testDatastreamPutBlockWithoutRaftEnabledDefault() {
    OzoneClientConfig subject = new OzoneConfiguration()
        .getObject(OzoneClientConfig.class);
    assertFalse(subject.isDatastreamPutBlockWithoutRaftEnabled());
  }

  @Test
  void testDatastreamPutBlockWithoutRaftConfigParsing() {
    final String key = OzoneClientConfig.OZONE_CLIENT_DATASTREAM_PUTBLOCK_WITHOUT_RAFT_ENABLED;

    // assert experimental
    final Optional<Config> config = ConfigurationReflectionUtil.getConfigByKey(OzoneClientConfig.class, key);
    assertTrue(config.isPresent());
    assertTrue(config.get().experimental());

    // assert default
    OzoneConfiguration conf = new OzoneConfiguration();
    OzoneClientConfig subject = conf.getObject(OzoneClientConfig.class);
    assertFalse(subject.isDatastreamPutBlockWithoutRaftEnabled());

    // assert set conf
    conf.setBoolean(OzoneClientConfig.OZONE_CLIENT_DATASTREAM_PUTBLOCK_WITHOUT_RAFT_ENABLED, true);
    subject = conf.getObject(OzoneClientConfig.class);
    assertTrue(subject.isDatastreamPutBlockWithoutRaftEnabled());
  }

  @Test
  void testNettyWarmUpEnabledByDefault() {
    assertTrue(new OzoneConfiguration().getObject(OzoneClientConfig.class).isNettyWarmUpEnabled());

    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean("ozone.client.netty.warmup.enabled", false);
    assertFalse(conf.getObject(OzoneClientConfig.class).isNettyWarmUpEnabled());
  }

  @Test
  void testMetricsModeDefault() {
    OzoneClientConfig subject = new OzoneConfiguration().getObject(OzoneClientConfig.class);
    assertEquals(OzoneClientConfig.MetricsMode.AUTO, subject.getMetricsMode());
  }

  @ParameterizedTest
  @EnumSource(OzoneClientConfig.MetricsMode.class)
  void testMetricsModeParsing(OzoneClientConfig.MetricsMode mode) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("ozone.client.metrics.mode", mode.name());

    assertEquals(mode, conf.getObject(OzoneClientConfig.class).getMetricsMode());
  }

  @Test
  void testBadMetricsModeFallsBackToAuto() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("ozone.client.metrics.mode", "SOMETIMES");

    assertEquals(OzoneClientConfig.MetricsMode.AUTO, conf.getObject(OzoneClientConfig.class).getMetricsMode());
  }
}
