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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.ContainerLaunchException;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** Tests the Kerberos option of {@link OzoneContainer}. The startup and S3 tests need Docker. */
class TestOzoneKerberos {
  private static final DockerImageName IMAGE = DockerImageName.parse("apache/ozone:2.2.1-all-in-one");

  @Test
  void noPlaceholderCredentialsBeforeStart() {
    try (OzoneContainer ozone = new OzoneContainer(IMAGE).withSecurityEnabled()) {
      assertThrows(IllegalStateException.class, ozone::getAccessKey);
      assertThrows(IllegalStateException.class, ozone::getSecretKey);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"awsSecret=unreported", "awsAccessKey=unreported", "awsAccessKey=unreported\nawsSecret=  "})
  void rejectsIncompleteCredentialsWithoutLoggingThem(String output) {
    ByteArrayInputStream input = new ByteArrayInputStream(output.getBytes(StandardCharsets.UTF_8));
    ContainerLaunchException error = assertThrows(ContainerLaunchException.class,
        () -> OzoneKerberos.readCredentials(input));
    assertThat(error).hasMessageNotContaining("unreported");
  }

  @Test
  void rejectsIncompatibleStartupOptionsBeforeStartingKdc() {
    try (OzoneContainer command = new OzoneContainer(IMAGE).withSecurityEnabled().withCommand("custom");
         OzoneContainer network = new OzoneContainer(IMAGE).withNetworkMode("none").withSecurityEnabled()) {
      assertThat(assertThrows(IllegalStateException.class, command::doStart)).hasMessageContaining("startup command");
      assertThat(assertThrows(IllegalStateException.class, network::doStart)).hasMessageContaining("withNetwork");
    }
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.MINUTES)
  void keepsKdcAcrossStartupAttempts() {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    try (OzoneContainer ozone = new OzoneContainer(IMAGE) {
      private boolean firstAttempt = true;

      @Override
      protected void waitUntilContainerStarted() {
        if (firstAttempt) {
          firstAttempt = false;
          throw new ContainerLaunchException("Simulated failure during the first startup attempt");
        }
        super.waitUntilContainerStarted();
      }
    }.withSecurityEnabled().withStartupAttempts(2)) {
      ozone.start();
      assertEquals("testuser@EXAMPLE.COM", ozone.getAccessKey());
    }
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.MINUTES)
  void verifiesS3Signatures() {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    OzoneContainer ozone = new OzoneContainer(IMAGE).withSecurityEnabled();
    try {
      ozone.start();
      try (S3Client s3 = S3Client.builder()
          .endpointOverride(URI.create(ozone.getS3Endpoint()))
          .credentialsProvider(credentials(ozone.getAccessKey(), ozone.getSecretKey()))
          .region(Region.of(ozone.getRegion()))
          .forcePathStyle(true)
          .overrideConfiguration(c -> c.retryStrategy(b -> b.maxAttempts(1)))
          .build()) {
        String bucket = "test-bucket";
        String key = "hello.txt";
        String body = "hello ozone";
        s3.createBucket(b -> b.bucket(bucket));
        s3.putObject(b -> b.bucket(bucket).key(key), RequestBody.fromString(body));
        assertEquals(body, s3.getObjectAsBytes(b -> b.bucket(bucket).key(key)).asUtf8String());

        StaticCredentialsProvider wrong = credentials(ozone.getAccessKey(), "wrong-secret");
        S3Exception denied = assertThrows(S3Exception.class, () -> s3.getObjectAsBytes(b -> b.bucket(bucket).key(key)
            .overrideConfiguration(c -> c.credentialsProvider(wrong))));
        assertEquals(403, denied.statusCode());
        assertEquals("AccessDenied", denied.awsErrorDetails().errorCode());
      }
    } finally {
      ozone.stop();
    }
    assertThrows(IllegalStateException.class, ozone::getAccessKey);
    assertThrows(IllegalStateException.class, ozone::getSecretKey);
  }

  private static StaticCredentialsProvider credentials(String accessKey, String secretKey) {
    return StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey));
  }
}
