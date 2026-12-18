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

package org.apache.hadoop.ozone.freon;

import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.ozone.DataTestUtil;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.ozone.test.ClusterForTests;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import picocli.CommandLine;

/**
 * Tests the {@code --buffer} option of Freon ockv and ockrw, and ockv's {@code --skip-digest}, with MiniOzoneCluster.
 */
public abstract class TestOzoneClientKeyReadBuffer implements ClusterForTests.TestCase {

  private static final int KEYS = 5;
  private static final int KEY_SIZE = 10_000;
  private static final int BUFFER = 4096;

  private OzoneBucket bucket;

  @BeforeEach
  void createBucket() throws Exception {
    try (OzoneClient client = cluster().newClient()) {
      bucket = DataTestUtil.createVolumeAndBucket(client);
    }
  }

  @ParameterizedTest(name = "buffer={0}, skipDigest={1}")
  @CsvSource({"0, false", BUFFER + ", false", "0, true", BUFFER + ", true"})
  void ockvReadsEveryKey(int buffer, boolean skipDigest) throws Exception {
    byte[] content = DataTestUtil.createStringKey(bucket, "ockv/0", KEY_SIZE);
    for (int i = 1; i < KEYS; i++) {
      DataTestUtil.createKey(bucket, "ockv/" + i, content);
    }

    BaseFreonGenerator subject = run(0, ockv("ockv", KEYS, buffer, skipDigest));

    assertEquals(KEYS, subject.getSuccessCount());
    assertEquals(0, subject.getFailureCount());
    String used = skipDigest ? "key-read" : "key-validate";
    String unused = skipDigest ? "key-validate" : "key-read";
    assertEquals(KEYS, subject.getMetrics().timer(used).getCount());
    assertThat(subject.getMetrics().getTimers()).doesNotContainKey(unused);
  }

  @Test
  void ockvBufferStillValidatesDigest() throws Exception {
    byte[] content = DataTestUtil.createStringKey(bucket, "digest/0", KEY_SIZE);
    byte[] changed = Arrays.copyOf(content, KEY_SIZE);
    changed[KEY_SIZE - 1]++;
    DataTestUtil.createKey(bucket, "digest/1", changed);

    BaseFreonGenerator subject = run(1, ockv("digest", 2, BUFFER, false));

    assertEquals(1, subject.getFailureCount());
  }

  @ParameterizedTest(name = "buffer={0}")
  @ValueSource(ints = {0, BUFFER})
  void ockvSkipDigestFailsOnLengthMismatch(int buffer) throws Exception {
    byte[] content = DataTestUtil.createStringKey(bucket, "mismatch/0", KEY_SIZE);
    DataTestUtil.createKey(bucket, "mismatch/1", Arrays.copyOf(content, KEY_SIZE - 1));

    BaseFreonGenerator subject = run(1, ockv("mismatch", 2, buffer, true));

    assertEquals(1, subject.getFailureCount());
  }

  @ParameterizedTest(name = "buffer={0}")
  @ValueSource(ints = {0, BUFFER})
  void ockrwWritesAndReadsKeysOfSize(int buffer) throws Exception {
    String prefix = "ockrw" + buffer;
    BaseFreonGenerator writer = run(0, ockrw(prefix, buffer, KEY_SIZE, 0));

    assertEquals(KEYS, writer.getSuccessCount());
    assertEquals(KEYS, writer.getMetrics().timer("key-write").getCount());
    for (int i = 0; i < KEYS; i++) {
      assertEquals(KEY_SIZE, bucket.getKey(prefix + "/" + i).getDataSize());
    }

    // read less than each key holds: reads stop at --size
    BaseFreonGenerator reader = run(0, ockrw(prefix, buffer, KEY_SIZE / 2, 100));

    assertEquals(KEYS, reader.getSuccessCount());
    assertEquals(0, reader.getFailureCount());
    assertEquals(KEYS, reader.getMetrics().timer("key-read").getCount());
    assertEquals((long) KEYS * (KEY_SIZE / 2), reader.getMetrics().counter("read-bytes").getCount());

    // read more than each key holds: every read fails, with or without --buffer
    List<String> tooLong = new ArrayList<>(Arrays.asList(ockrw(prefix, buffer, KEY_SIZE + 1, 100)));
    tooLong.add("--fail-at-end");
    BaseFreonGenerator shortReader = run(1, tooLong.toArray(new String[0]));

    assertEquals(KEYS, shortReader.getFailureCount());
  }

  @ParameterizedTest(name = "buffer={0}")
  @ValueSource(ints = {0, BUFFER})
  void ockrwRejectsNegativeSize(int buffer) throws Exception {
    String prefix = "negative" + buffer;
    run(1, ockrw(prefix, buffer, -1, 0));

    assertFalse(bucket.listKeys(prefix).hasNext(), "no keys should be created");
  }

  private String[] ockv(String prefix, int keys, int buffer, boolean skipDigest) {
    List<String> args = new ArrayList<>(Arrays.asList("ockv", "-v", bucket.getVolumeName(), "-b", bucket.getName(),
        "-p", prefix, "-n", String.valueOf(keys), "-t", "1", "--buffer", String.valueOf(buffer)));
    if (skipDigest) {
      args.add("--skip-digest");
    }
    return args.toArray(new String[0]);
  }

  private String[] ockrw(String prefix, int buffer, int size, int percentageRead) {
    List<String> args = new ArrayList<>(Arrays.asList("ockrw", "-p", prefix, "-n", String.valueOf(KEYS),
        "-v", bucket.getVolumeName(), "-b", bucket.getName(), "--range", String.valueOf(KEYS),
        "--contiguous", "--linear", "--size", String.valueOf(size),
        "--percentage-read", String.valueOf(percentageRead)));
    if (buffer > 0) {
      args.add("--buffer");
      args.add(String.valueOf(buffer));
    }
    return args.toArray(new String[0]);
  }

  private BaseFreonGenerator run(int expectedExitCode, String... args) {
    List<String> all = new ArrayList<>(Arrays.asList("-D", OZONE_OM_ADDRESS_KEY + "=" + om()));
    all.addAll(Arrays.asList(args));
    CommandLine cmd = new Freon().getCmd();
    int exitCode = cmd.execute(all.toArray(new String[0]));
    if (expectedExitCode == 0) {
      assertEquals(0, exitCode, "Freon " + args[0] + " failed");
    } else {
      assertNotEquals(0, exitCode, "Freon " + args[0] + " should have failed");
    }
    return (BaseFreonGenerator) cmd.getParseResult().subcommand().commandSpec().userObject();
  }

  private String om() {
    return cluster().getConf().get(OZONE_OM_ADDRESS_KEY);
  }
}
