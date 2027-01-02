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

package org.apache.hadoop.ozone.s3.endpoint;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.createObjectEndpoint;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BAD_DIGEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BUCKET_OWNER_MISMATCH;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.util.S3Consts.BYPASS_GOVERNANCE_RETENTION_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CHECKSUM_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Instant;
import java.util.Base64;
import java.util.concurrent.TimeUnit;
import javax.ws.rs.core.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.EventHold;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.om.protocol.S3Auth;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit;
import org.apache.hadoop.ozone.s3.metrics.S3GatewayMetrics;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/** Gateway tests for PutObjectRetention. */
class TestObjectRetentionPut {
  private static final String BUCKET = "bucket";
  private static final String KEY = "object";
  private static final String VOLUME = "s3Volume";
  private static final String MODE = "<Mode>GOVERNANCE</Mode>";
  private static final long RETAIN_UNTIL = Time.now() + TimeUnit.DAYS.toMillis(10);
  private static final String RETAIN_UNTIL_ELEMENT =
      "<RetainUntilDate>" + Instant.ofEpochMilli(RETAIN_UNTIL) + "</RetainUntilDate>";

  private ClientProtocol proxy;
  private ObjectEndpoint endpoint;

  @BeforeEach
  void setup() throws IOException {
    S3GatewayMetrics.create(new OzoneConfiguration());
    proxy = mock(ClientProtocol.class);
    endpoint = createObjectEndpoint(proxy, mock(OzoneVolume.class), BUCKET);
    endpoint.queryParamsForTest().set(QueryParams.RETENTION, "");
  }

  @Test
  void forwardsRetentionAndBypassToOm() throws Exception {
    String body = retention(MODE + RETAIN_UNTIL_ELEMENT
        + "<EventHold>ON</EventHold><EventHoldDuration><Days>2</Days></EventHoldDuration>");
    when(endpoint.getHeaders().getHeaderString(BYPASS_GOVERNANCE_RETENTION_HEADER)).thenReturn("true");
    when(endpoint.getHeaders().getHeaderString(CHECKSUM_HEADER))
        .thenReturn(Base64.getEncoder().encodeToString(DigestUtils.md5(body.getBytes(UTF_8))));

    assertSucceeds(() -> put(body));
    EventHold hold = new EventHold(true, new RetentionDuration(RetentionTimeUnit.DAYS, 2));
    verify(proxy).setObjectRetention(null, BUCKET, KEY,
        new ObjectRetention(RetentionMode.GOVERNANCE, RETAIN_UNTIL, hold), true);
  }

  @Test
  void forwardsAnEmptyRetentionAsARemoval() throws Exception {
    assertSucceeds(() -> put("<Retention/>"));
    verify(proxy).setObjectRetention(null, BUCKET, KEY, ObjectRetention.empty(), false);
    verify(endpoint.getClient().getObjectStore(), never()).getS3Volume();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "<Reteintion/>",
      "<Retention>clear</Retention>",
      "<Retention><Mdoe>GOVERNANCE</Mdoe></Retention>",
      "<Retention><Mode>GOVERNANCE</Mode><Mode>COMPLIANCE</Mode></Retention>",
      "<Retention><EventHoldDuration><Days>1</Days><Days>2</Days></EventHoldDuration></Retention>",
      "<Retention xmlns=\"urn:unknown\"/>"
  })
  void rejectsMalformedRetentionInsteadOfWriting(String body) throws Exception {
    assertErrorResponse(MALFORMED_XML, () -> put(body));
    verifyNoWrite();
  }

  @Test
  void validatesFieldsAndMapsOmTimeError() throws Exception {
    assertErrorResponse(MALFORMED_XML, () -> put(retention(RETAIN_UNTIL_ELEMENT)));
    assertErrorResponse(MALFORMED_XML, () -> put(retention(MODE + "<RetainUntilDate>tomorrow</RetainUntilDate>")));
    assertErrorResponse(INVALID_REQUEST,
        () -> put(retention(MODE + "<RetainUntilDate>1970-01-01T00:00:00Z</RetainUntilDate>")));
    assertErrorResponse(INVALID_REQUEST, () -> put(retention(MODE
        + "<EventHold>OFF</EventHold><EventHoldDuration><Days>1</Days></EventHoldDuration>")));
    String expired = "<RetainUntilDate>2000-01-01T00:00:00Z</RetainUntilDate>";
    String hold = "<EventHold>ON</EventHold><EventHoldDuration><Days>11</Days></EventHoldDuration>";
    assertErrorResponse(INVALID_REQUEST, () -> put(retention(MODE + expired)));
    assertErrorResponse(INVALID_REQUEST, () -> put(retention(MODE + expired + hold)));
    assertErrorResponse(INVALID_ARGUMENT, () -> put(retention(MODE + RETAIN_UNTIL_ELEMENT + hold)));
    verifyNoWrite();

    doThrow(new OMException("Retention expiration time must be in the future", OMException.ResultCodes.INVALID_REQUEST))
        .when(proxy).setObjectRetention(any(), any(), any(), any(), anyBoolean());
    assertErrorResponse(INVALID_REQUEST, () -> put(retention(MODE + RETAIN_UNTIL_ELEMENT)));
    verify(proxy).setObjectRetention(any(), any(), any(), any(), anyBoolean());
  }

  @Test
  void rejectsInvalidBypassHeader() throws Exception {
    when(endpoint.getHeaders().getHeaderString(BYPASS_GOVERNANCE_RETENTION_HEADER)).thenReturn("yes");
    assertErrorResponse(INVALID_ARGUMENT, () -> put("<Retention/>"));
    verifyNoWrite();
  }

  @Test
  void rejectsMismatchedMd5() throws Exception {
    when(endpoint.getHeaders().getHeaderString(CHECKSUM_HEADER))
        .thenReturn(Base64.getEncoder().encodeToString(DigestUtils.md5("<Retention />")));
    assertErrorResponse(BAD_DIGEST, () -> put("<Retention/>"));
    verifyNoWrite();
  }

  @Test
  void verifiesExpectedBucketOwner() throws Exception {
    OzoneBucket link = OzoneBucket.newBuilder(new OzoneConfiguration(), proxy)
        .setVolumeName(VOLUME)
        .setName(BUCKET)
        .setOwner("link-owner")
        .setSourceVolume("source-volume")
        .setSourceBucket("source-bucket")
        .build();
    ArgumentCaptor<S3Auth> auth = ArgumentCaptor.forClass(S3Auth.class);
    verify(proxy).setThreadLocalS3Auth(auth.capture());
    when(proxy.getBucketDetails(null, BUCKET)).thenAnswer(invocation -> {
      assertEquals("PutObjectRetention", auth.getValue().getS3Action());
      return link;
    });

    when(endpoint.getHeaders().getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("source-owner");
    assertErrorResponse(BUCKET_OWNER_MISMATCH, () -> put("<Retention/>"));
    verifyNoWrite();

    when(endpoint.getHeaders().getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("link-owner");
    assertSucceeds(() -> put("<Retention/>"));
    verify(proxy).setObjectRetention(VOLUME, BUCKET, KEY, ObjectRetention.empty(), false);
  }

  @Test
  void doesNotApplyRetentionToAnotherVersion() throws Exception {
    endpoint.queryParamsForTest().set(QueryParams.VERSION_ID, "another-version");
    assertErrorResponse(NOT_IMPLEMENTED, () -> put("<Retention/>"));
    verifyNoWrite();
  }

  private Response put(String body) throws IOException {
    return EndpointTestUtils.put(endpoint, BUCKET, KEY, body);
  }

  private static String retention(String content) {
    return "<Retention xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" + content + "</Retention>";
  }

  private void verifyNoWrite() throws IOException {
    verify(proxy, never()).setObjectRetention(any(), any(), any(), any(), anyBoolean());
  }
}
