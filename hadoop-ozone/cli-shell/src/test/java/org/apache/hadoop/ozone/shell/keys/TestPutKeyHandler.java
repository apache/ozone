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

package org.apache.hadoop.ozone.shell.keys;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hadoop.hdds.client.OzoneStoragePolicy;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.client.protocol.CreateKeyOptions;
import org.apache.hadoop.ozone.shell.OzoneAddress;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import picocli.CommandLine;

/**
 * Unit tests for the {@code --storage-policy} option of PutKeyHandler.
 */
public class TestPutKeyHandler {

  private static final byte[] CONTENT = "put key content".getBytes(StandardCharsets.UTF_8);

  private PutKeyHandler cmd;
  private OzoneBucket bucket;
  private OzoneAddress address;
  private Path dataFile;
  private Path missingFile;
  private ByteArrayOutputStream written;

  @BeforeEach
  public void setup(@TempDir Path tempDir) throws Exception {
    // Override getConf() so execute() can be called directly without going
    // through Handler.call(), which normally sets the OzoneConfiguration.
    cmd = new PutKeyHandler() {
      @Override
      public OzoneConfiguration getConf() {
        return new OzoneConfiguration();
      }
    };
    address = new OzoneAddress("o3://ozone1/vol/bucket/key");
    dataFile = tempDir.resolve("data.txt");
    Files.write(dataFile, CONTENT);
    missingFile = tempDir.resolve("missing.txt");

    written = new ByteArrayOutputStream();
    bucket = mock(OzoneBucket.class);
    when(bucket.getMetadata()).thenReturn(ImmutableMap.of());
    when(bucket.createKey(anyString(), any(CreateKeyOptions.class)))
        .thenReturn(new OzoneOutputStream(written, null));
  }

  @ParameterizedTest
  @CsvSource({"HOT,HOT", "WARM,WARM", "COLD,COLD", "hot,HOT", "cold,COLD"})
  public void testStoragePolicyIsPassedToCreateKey(String argument, OzoneStoragePolicy expected) throws Exception {
    parseArgs("--storage-policy", argument);

    cmd.execute(buildClient(), address);

    CreateKeyOptions options = captureCreateKeyOptions();
    assertThat(options.getStoragePolicy()).isEqualTo(expected);
    assertThat(options.getSize()).isEqualTo(CONTENT.length);
    assertThat(written.toByteArray()).isEqualTo(CONTENT);
  }

  @Test
  public void testShortOptionName() throws Exception {
    parseArgs("-s", "COLD");

    cmd.execute(buildClient(), address);

    assertThat(captureCreateKeyOptions().getStoragePolicy()).isEqualTo(OzoneStoragePolicy.COLD);
  }

  @Test
  public void testNoStoragePolicyOptionLeavesPolicyUnset() throws Exception {
    parseArgs();

    cmd.execute(buildClient(), address);

    CreateKeyOptions options = captureCreateKeyOptions();
    assertThat(options.getStoragePolicy()).isNull();
    assertThat(options.getSize()).isEqualTo(CONTENT.length);
    assertThat(written.toByteArray()).isEqualTo(CONTENT);
  }

  @ParameterizedTest
  @ValueSource(strings = {"null", "NULL", "", " null ", "   "})
  public void testNullStoragePolicyLeavesPolicyUnset(String argument) throws Exception {
    parseArgs("--storage-policy", argument);

    cmd.execute(buildClient(), address);

    assertThat(captureCreateKeyOptions().getStoragePolicy()).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {" cold ", " COLD", "COLD "})
  public void testStoragePolicyIsTrimmed(String argument) throws Exception {
    parseArgs("--storage-policy", argument);

    cmd.execute(buildClient(), address);

    assertThat(captureCreateKeyOptions().getStoragePolicy()).isEqualTo(OzoneStoragePolicy.COLD);
  }

  @Test
  public void testInvalidStoragePolicyIsRejected() throws Exception {
    parseArgs("--storage-policy", "LUKEWARM");
    OzoneClient client = buildClient();

    assertThatThrownBy(() -> cmd.execute(client, address))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid storage policy: LUKEWARM. Allowed values are: HOT, WARM, COLD, or null.");

    verify(bucket, never()).createKey(anyString(), any(CreateKeyOptions.class));
  }

  @ParameterizedTest
  @CsvSource({"--stream, --stream", "--expected-generation=5, --expected-generation"})
  public void testUnsupportedCombinationIsRejected(String option, String optionName) throws Exception {
    parseArgs("--storage-policy", "COLD", option);
    OzoneClient client = buildClient();

    assertThatThrownBy(() -> cmd.execute(client, address))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("--storage-policy is not supported together with " + optionName);

    verifyNoInteractions(client, bucket);
  }

  @ParameterizedTest
  @CsvSource({"--stream, --stream", "--expected-generation=5, --expected-generation"})
  public void testUnsupportedCombinationIsRejectedBeforeInputFileIsOpened(String option, String optionName)
      throws Exception {
    parseArgs(missingFile, "--storage-policy", "COLD", option);
    OzoneClient client = buildClient();

    assertThatThrownBy(() -> cmd.execute(client, address))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(optionName);

    verifyNoInteractions(client, bucket);
  }

  private CreateKeyOptions captureCreateKeyOptions() throws Exception {
    ArgumentCaptor<CreateKeyOptions> captor = ArgumentCaptor.forClass(CreateKeyOptions.class);
    verify(bucket).createKey(eq("key"), captor.capture());
    return captor.getValue();
  }

  private void parseArgs(String... extra) {
    parseArgs(dataFile, extra);
  }

  private void parseArgs(Path file, String... extra) {
    // KeyHandler uses @Mixin KeyUri for index 0, PutKeyHandler uses
    // @Parameters index 1 for the local file path.
    String[] all = new String[extra.length + 2];
    all[0] = "o3://ozone1/vol/bucket/key";
    all[1] = file.toString();
    System.arraycopy(extra, 0, all, 2, extra.length);
    new CommandLine(cmd).parseArgs(all);
  }

  private OzoneClient buildClient() throws Exception {
    OzoneClient client = mock(OzoneClient.class);
    ObjectStore os = mock(ObjectStore.class);
    OzoneVolume vol = mock(OzoneVolume.class);
    when(client.getObjectStore()).thenReturn(os);
    when(os.getVolume(anyString())).thenReturn(vol);
    when(vol.getBucket(anyString())).thenReturn(bucket);
    return client;
  }
}
