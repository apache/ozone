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

package org.apache.hadoop.ozone.shell;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.ozone.DataTestUtil;
import org.apache.hadoop.ozone.OzoneTestUtils;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.debug.OzoneDebug;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.ozone.test.ClusterForTests;
import org.apache.ozone.test.GenericTestUtils.SystemErrCapturer;
import org.apache.ozone.test.GenericTestUtils.SystemOutCapturer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Runs {@code ozone debug scm container export} and its {@code status} subcommand against a real SCM, to check
 * the whole path from the command line to the TAR file.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class TestOzoneDebugScmContainerExport implements ClusterForTests.TestCase {

  private static final Pattern SUBMITTED_JOB = Pattern.compile("Submitted container ID export job: (\\S+)");

  private OzoneDebug ozoneDebug;
  private OzoneClient client;

  @BeforeEach
  void init() throws Exception {
    ozoneDebug = new OzoneDebug();
    client = cluster().newClient();
  }

  @AfterEach
  void shutdown() {
    IOUtils.closeQuietly(client);
  }

  @Test
  void testExportOfClosedContainersWritesExactlyTheirIdsToTheTar() throws Exception {
    final long closedContainerId = writeKeyAndCloseItsContainer();
    final Set<Long> closedBefore = containerIds(LifeCycleState.CLOSED);

    final Result export = run("export", "--lifecycle-state", "CLOSED", "--watch", "1");
    assertEquals(0, export.exitCode, export.output);
    final Set<Long> closedAfter = containerIds(LifeCycleState.CLOSED);

    final Map<String, String> status = keyValues(export.out);
    assertEquals("SUCCEEDED", status.get("state"), export.output);
    final Set<Long> exported = idsInTar(status.get("tarPath"));
    assertThat(exported).contains(closedContainerId);
    // Other containers may close while the export runs, so it holds everything closed before and nothing never closed.
    assertThat(exported).containsAll(closedBefore);
    assertThat(closedAfter).containsAll(exported);
    assertEquals(String.valueOf(exported.size()), status.get("idsWritten"));

    // A separate status command, as an admin would run later, reports the same finished job.
    final Result later = run("export", "status", "--job-id", jobIdOf(export));
    assertEquals(0, later.exitCode, later.output);
    assertEquals("SUCCEEDED", keyValues(later.out).get("state"));
    assertEquals(status.get("tarPath"), keyValues(later.out).get("tarPath"));
  }

  /** Runs {@code ozone debug scm container <args>} against the cluster's SCM. */
  private Result run(String... args) {
    final String[] command = new String[args.length + 3];
    command[0] = String.format("--set=%s=%s", ScmConfigKeys.OZONE_SCM_CLIENT_ADDRESS_KEY,
        cluster().getConf().get(ScmConfigKeys.OZONE_SCM_CLIENT_ADDRESS_KEY));
    command[1] = "scm";
    command[2] = "container";
    System.arraycopy(args, 0, command, 3, args.length);
    try (SystemOutCapturer out = new SystemOutCapturer(); SystemErrCapturer err = new SystemErrCapturer()) {
      final int exitCode = ozoneDebug.execute(command);
      return new Result(exitCode, out.getOutput(), err.getOutput());
    }
  }

  private long writeKeyAndCloseItsContainer() throws Exception {
    final String volumeName = UUID.randomUUID().toString();
    final String bucketName = UUID.randomUUID().toString();
    final String keyName = UUID.randomUUID().toString();
    DataTestUtil.createVolumeAndBucket(client, volumeName, bucketName, BucketLayout.FILE_SYSTEM_OPTIMIZED);
    DataTestUtil.createKey(client.getObjectStore().getVolume(volumeName).getBucket(bucketName), keyName,
        ReplicationConfig.fromTypeAndFactor(ReplicationType.RATIS, ReplicationFactor.THREE),
        "test".getBytes(StandardCharsets.UTF_8));

    final OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName(volumeName).setBucketName(bucketName).setKeyName(keyName).build();
    final OmKeyLocationInfo location = cluster().getOzoneManager().lookupKey(keyArgs).getKeyLocationVersions()
        .get(0).getBlocksLatestVersionOnly().get(0);
    final StorageContainerManager scm = cluster().getStorageContainerManager();
    final ContainerInfo container = scm.getContainerManager()
        .getContainer(ContainerID.valueOf(location.getContainerID()));
    OzoneTestUtils.closeContainer(scm, container);
    return location.getContainerID();
  }

  private Set<Long> containerIds(LifeCycleState state) {
    return cluster().getStorageContainerManager().getContainerManager().getContainers(state).stream()
        .map(ContainerInfo::getContainerID)
        .collect(Collectors.toSet());
  }

  private static String jobIdOf(Result export) {
    final Matcher matcher = SUBMITTED_JOB.matcher(export.out);
    assertThat(matcher.find()).as(export.output).isTrue();
    return matcher.group(1);
  }

  /** Parses the {@code key=value} lines that the status output prints. */
  private static Map<String, String> keyValues(String output) {
    final Map<String, String> values = new HashMap<>();
    for (String line : output.split("\\R")) {
      final int eq = line.indexOf('=');
      if (eq > 0 && line.indexOf(' ') < 0) {
        values.put(line.substring(0, eq), line.substring(eq + 1));
      }
    }
    return values;
  }

  /** Reads the container IDs of every part file in a {@code .tar.gz} on the local disk. */
  private static Set<Long> idsInTar(String tarPath) throws IOException {
    assertThat(tarPath).as("tarPath").isNotNull().endsWith(".tar.gz");
    final Set<Long> ids = new HashSet<>();
    try (InputStream in = new GZIPInputStream(Files.newInputStream(Paths.get(tarPath)))) {
      final byte[] header = new byte[512];
      // A tar entry is a 512 byte header (name at 0, octal size at 124) and the content padded to 512 bytes.
      while (in.readNBytes(header, 0, header.length) == header.length && header[0] != 0) {
        final long size = Long.parseLong(cString(header, 124, 12), 8);
        final String content = new String(in.readNBytes((int) size), StandardCharsets.UTF_8);
        in.skipNBytes((512 - size % 512) % 512);
        // The type flag is at 156. 'x' and 'g' entries carry extended attributes such as timestamps, not part files.
        if (header[156] == 'x' || header[156] == 'g') {
          continue;
        }
        assertThat(cString(header, 0, 100)).endsWith(".txt");
        for (String line : content.split("\\R")) {
          if (!line.isEmpty() && !line.startsWith("#")) {
            ids.add(Long.parseLong(line.trim()));
          }
        }
      }
    }
    return ids;
  }

  private static String cString(byte[] bytes, int offset, int length) {
    int end = offset;
    while (end < offset + length && bytes[end] != 0) {
      end++;
    }
    return new String(bytes, offset, end - offset, StandardCharsets.UTF_8).trim();
  }

  private static final class Result {
    private final int exitCode;
    private final String out;
    private final String err;
    private final String output;

    private Result(int exitCode, String out, String err) {
      this.exitCode = exitCode;
      this.out = out;
      this.err = err;
      this.output = "stdout:\n" + out + "\nstderr:\n" + err;
    }
  }
}
