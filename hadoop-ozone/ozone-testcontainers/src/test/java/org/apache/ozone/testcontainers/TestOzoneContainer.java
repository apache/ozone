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

package org.apache.ozone.testcontainers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.commons.io.IOUtils;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.io.OzoneDataStreamOutput;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/** Tests for OzoneContainer. Only the smoke tests require Docker. */
class TestOzoneContainer {

  private static final DockerImageName IMAGE = DockerImageName.parse("apache/ozone:2.2.1-all-in-one");
  private static final String BUCKET = "test-bucket";
  private static final String KEY = "hello.txt";
  private static final String BODY = "hello ozone";

  private static void requireDocker() {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
  }

  @ParameterizedTest
  @CsvSource({
      "localhost, localhost:32774",
      "127.0.0.1, 127.0.0.1:32774",
      "::1, [::1]:32774",
      "[::1], [::1]:32774"
  })
  void omEndpoint(String host, String expected) {
    try (OzoneContainer ozone = spy(new OzoneContainer(IMAGE))) {
      doReturn(host).when(ozone).getHost();
      doReturn(32774).when(ozone).getMappedPort(OzoneContainer.OM_PORT);

      assertEquals(expected, ozone.getOmEndpoint());
      assertThat(ozone.getConfiguration())
          .containsEntry("ozone.om.address", expected)
          .containsEntry("ozone.om.nodes", "");
    }
  }

  @Test
  void repeatedClientAccessKeepsDatanodePorts() {
    try (OzoneContainer ozone = new OzoneContainer(IMAGE).withOzoneClientAccess()) {
      List<String> ports = ozone.getPortBindings();
      assertThat(ports).hasSize(3);

      ozone.withOzoneClientAccess();
      assertThat(ozone.getPortBindings()).containsExactlyInAnyOrderElementsOf(ports);
    }
  }

  @Test
  void putGetThroughS3Gateway() {
    requireDocker();
    try (OzoneContainer ozone = new OzoneContainer(IMAGE)) {
      // Nothing in the image listens on this port, so it must not hold up readiness.
      ozone.addExposedPort(9999);
      ozone.start();

      try (S3Client s3 = newS3Client(ozone)) {
        s3.createBucket(b -> b.bucket(BUCKET));
        s3.putObject(b -> b.bucket(BUCKET).key(KEY), RequestBody.fromString(BODY));

        assertEquals(BODY, s3.getObjectAsBytes(b -> b.bucket(BUCKET).key(KEY)).asUtf8String());
      }
    }
  }

  @Test
  void clientAccessDoesNotSupportReuse() {
    requireDocker();
    try (OzoneContainer ozone = new OzoneContainer(IMAGE).withOzoneClientAccess().withReuse(true)) {
      assertThatThrownBy(ozone::start).hasRootCauseMessage("This container does not support reuse");
    }
  }

  @Test
  void writeReadThroughOzoneClientAndOfs() throws Exception {
    requireDocker();
    try (OzoneContainer ozone = new OzoneContainer(IMAGE).withOzoneClientAccess()) {
      ozone.start();
      assertThat(ozone.execInContainer("cat", "/var/log/hadoop/om.log").getStdout()).contains("STARTUP_MSG");

      OzoneConfiguration conf = new OzoneConfiguration();
      // An ozone-site.xml on the application's classpath may define another cluster.
      conf.set("ozone.om.service.ids", "other");
      ozone.getConfiguration().forEach(conf::set);
      byte[] content = BODY.getBytes(StandardCharsets.UTF_8);
      try (S3Client s3 = newS3Client(ozone);
           OzoneClient client = OzoneClientFactory.getRpcClient(conf)) {
        s3.createBucket(b -> b.bucket(BUCKET));
        OzoneBucket bucket = client.getObjectStore().getS3Bucket(BUCKET);
        try (OutputStream out = bucket.createKey(KEY, content.length)) {
          out.write(content);
        }

        try (InputStream in = bucket.readKey(KEY)) {
          assertEquals(BODY, IOUtils.toString(in, StandardCharsets.UTF_8));
        }
        assertEquals(BODY, s3.getObjectAsBytes(b -> b.bucket(BUCKET).key(KEY)).asUtf8String());

        try (OzoneDataStreamOutput out = bucket.createStreamKey("streamed.txt", content.length)) {
          out.write(ByteBuffer.wrap(content));
        }
        try (InputStream in = bucket.readKey("streamed.txt")) {
          assertEquals(BODY, IOUtils.toString(in, StandardCharsets.UTF_8));
        }
      }

      try (FileSystem fs = FileSystem.newInstance(URI.create("ofs://" + ozone.getOmEndpoint() + "/"), conf)) {
        Path file = new Path("/test-volume/" + BUCKET, KEY);
        fs.mkdirs(file.getParent());
        try (OutputStream out = fs.create(file)) {
          out.write(content);
        }

        try (InputStream in = fs.open(file)) {
          assertEquals(BODY, IOUtils.toString(in, StandardCharsets.UTF_8));
        }
      }
    }
  }

  private static S3Client newS3Client(OzoneContainer ozone) {
    return S3Client.builder()
        .endpointOverride(URI.create(ozone.getS3Endpoint()))
        .credentialsProvider(StaticCredentialsProvider.create(
            AwsBasicCredentials.create(ozone.getAccessKey(), ozone.getSecretKey())))
        .region(Region.of(ozone.getRegion()))
        .forcePathStyle(true)
        .overrideConfiguration(c -> c.retryStrategy(b -> b.maxAttempts(1)))
        .build();
  }
}
