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

package org.apache.hadoop.ozone.s3;

import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.logging.ConsoleHandler;
import java.util.logging.Handler;
import java.util.logging.LogManager;
import java.util.logging.Logger;
import javax.ws.rs.core.Response;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.s3.endpoint.BucketEndpoint;
import org.apache.hadoop.ozone.s3.endpoint.EndpointBuilder;
import org.apache.hadoop.ozone.s3.endpoint.S3LifecycleConfiguration;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Tests S3 Gateway startup behavior.
 */
public class TestGateway {

  private static final String BUCKET = "bucket1";
  private final Logger rootLogger = LogManager.getLogManager().getLogger("");
  private Handler[] originalHandlers;

  @BeforeEach
  void saveRootLoggerHandlers() {
    originalHandlers = rootLogger.getHandlers();
    removeRootLoggerHandlers();
  }

  @AfterEach
  void restoreRootLoggerHandlers() {
    removeRootLoggerHandlers();
    for (Handler handler : originalHandlers) {
      rootLogger.addHandler(handler);
    }
  }

  @Test
  void redirectsJulLogsToSlf4j() {
    Logger julLogger = Logger.getLogger(TestGateway.class.getName());
    LogCapturer logCapturer = LogCapturer.captureLogs(TestGateway.class);
    rootLogger.addHandler(new ConsoleHandler());

    try {
      Gateway.redirectJulToSlf4j();

      assertThat(rootLogger.getHandlers())
          .singleElement()
          .isInstanceOf(SLF4JBridgeHandler.class);

      String message = "JUL warning redirected to the S3 Gateway log";
      julLogger.warning(message);

      assertThat(logCapturer.getOutput()).contains(message);
    } finally {
      logCapturer.stopCapturing();
    }
  }

  /**
   * S3 Gateway validates lifecycle configuration before sending it to OM, so relaxed rules are accepted by
   * PutBucketLifecycleConfiguration only when the test mode is applied from S3 Gateway configuration.
   */
  @ParameterizedTest
  @ValueSource(strings = {"<Days>0</Days>", "<Date>2099-10-10T10:00:00Z</Date>"})
  void appliesLifecycleTestModeFromConfiguration(String expiration) throws Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createVolume("s3v");
    client.getObjectStore().getS3Volume().createBucket(BUCKET, BucketArgs.newBuilder().setOwner("owner").build());
    BucketEndpoint bucketEndpoint = EndpointBuilder.newBucketEndpointBuilder().setClient(client).build();
    bucketEndpoint.queryParamsForTest().set(S3Consts.QueryParams.LIFECYCLE, "");
    OzoneConfiguration conf = new OzoneConfiguration();
    try {
      conf.setBoolean(OmLCExpiration.TEST_ENABLED_KEY, false);
      Gateway.setLifecycleTestMode(conf);
      assertErrorResponse(INVALID_ARGUMENT, () -> bucketEndpoint.put(BUCKET, lifecycleWithExpiration(expiration)));

      conf.setBoolean(OmLCExpiration.TEST_ENABLED_KEY, true);
      Gateway.setLifecycleTestMode(conf);
      assertSucceeds(() -> bucketEndpoint.put(BUCKET, lifecycleWithExpiration(expiration)));
      try (Response response = bucketEndpoint.get(BUCKET)) {
        S3LifecycleConfiguration configuration = (S3LifecycleConfiguration) response.getEntity();
        assertThat(configuration.getRules()).singleElement()
            .satisfies(rule -> assertThat(rule.getId()).isEqualTo("test-mode"));
      }
    } finally {
      OmLCExpiration.setTest(false);
    }
  }

  private static InputStream lifecycleWithExpiration(String expiration) {
    String xml = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
        "<Rule><ID>test-mode</ID><Prefix>prefix/</Prefix><Status>Enabled</Status>" +
        "<Expiration>" + expiration + "</Expiration></Rule>" +
        "</LifecycleConfiguration>";
    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private void removeRootLoggerHandlers() {
    for (Handler handler : rootLogger.getHandlers()) {
      rootLogger.removeHandler(handler);
    }
  }
}
