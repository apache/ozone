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
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode.COMPLIANCE;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit.DAYS;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit.YEARS;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BAD_DIGEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BUCKET_OWNER_MISMATCH;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_DIGEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CHECKSUM_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_OBJECT_LOCK_MAX_BODY_SIZE;
import static org.apache.ozone.test.MetricsAsserts.assertCounter;
import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Base64;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.helpers.BucketRetention;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the S3 bucket Object Lock configuration endpoint.
 */
public class TestBucketObjectLockPut {

  private static final String BUCKET = "locked-bucket";
  private static final String ENABLED = "<ObjectLockEnabled>Enabled</ObjectLockEnabled>";

  private BucketEndpoint endpoint;
  private ClientProtocol proxy;
  private String volume;

  @BeforeEach
  void setUp() throws IOException {
    OzoneClient client = spy(new OzoneClientStub());
    client.getObjectStore().createS3Bucket(BUCKET);
    proxy = mock(ClientProtocol.class);
    doReturn(proxy).when(client).getProxy();
    volume = client.getObjectStore().getS3Volume().getName();
    endpoint = EndpointBuilder.newBucketEndpointBuilder().setClient(client).build();
    endpoint.queryParamsForTest().set(QueryParams.OBJECT_LOCK, "");
    when(endpoint.getContext().getMethod()).thenReturn(HttpMethod.PUT);
  }

  @Test
  void enablesObjectLockWithoutDefaultRetention() throws Exception {
    MetricsRecordBuilder before = getMetrics(endpoint.getMetrics());

    assertSucceeds(() -> put(configuration(ENABLED)));
    verify(proxy).setBucketObjectLockConfiguration(volume, BUCKET, BucketRetention.empty());
    verify(proxy, never()).getBucketDetails(any(), any());
    assertPutMetricsIncremented("PutBucketObjectLockConfigurationSuccess", before);
  }

  @Test
  void passesFixedRetentionAndDefaultEventHoldToTheClient() throws Exception {
    assertSucceeds(() -> put(configuration(ENABLED + defaultRetention(
        "<Mode>COMPLIANCE</Mode><Years>1</Years><DefaultEventHold><Days>30</Days></DefaultEventHold>"))));
    verify(proxy).setBucketObjectLockConfiguration(volume, BUCKET, new BucketRetention(COMPLIANCE,
        new RetentionDuration(YEARS, 1), new RetentionDuration(DAYS, 30)));
  }

  @Test
  void forwardsDurationForOmDateValidation() throws Exception {
    String rule = "<Mode>COMPLIANCE</Mode><Days>" + Long.MAX_VALUE + "</Days>";

    assertSucceeds(() -> put(configuration(ENABLED + defaultRetention(rule))));
    verify(proxy).setBucketObjectLockConfiguration(volume, BUCKET,
        new BucketRetention(COMPLIANCE, new RetentionDuration(DAYS, Long.MAX_VALUE), null));
  }

  @Test
  void rejectsMalformedXml() throws Exception {
    MetricsRecordBuilder before = getMetrics(endpoint.getMetrics());

    assertErrorResponse(MALFORMED_XML, () -> put("<ObjectLockConfiguration>"));
    verify(proxy, never()).setBucketObjectLockConfiguration(any(), any(), any());
    assertPutMetricsIncremented("PutBucketObjectLockConfigurationFailure", before);
  }

  @Test
  void rejectsMalformedRetentionFields() throws Exception {
    assertErrorResponse(MALFORMED_XML, () -> put(configuration("")));
    assertErrorResponse(MALFORMED_XML, () -> put(configuration("<ObjectLockEnabled>Disabled</ObjectLockEnabled>")));
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED + "<Rule/>")));
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED + defaultRetention("<Days>7</Days>"))));
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED +
        defaultRetention("<Mode>COMPLIANCE</Mode><DefaultEventHold/>"))));
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED +
        defaultRetention("<Mode>UNKNOWN</Mode><Days>7</Days>"))));
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED +
        defaultRetention("<Mode>GOVERNANCE</Mode><Days>7</Days><Years>1</Years>"))));
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED +
        defaultRetention("<Mode>COMPLIANCE</Mode><Days>abc</Days>"))));
    verify(proxy, never()).setBucketObjectLockConfiguration(any(), any(), any());
  }

  @Test
  void rejectsMissingOrNonPositiveRetentionDuration() throws Exception {
    assertErrorResponse(INVALID_ARGUMENT,
        () -> put(configuration(ENABLED + defaultRetention("<Mode>COMPLIANCE</Mode>"))));
    assertErrorResponse(INVALID_ARGUMENT,
        () -> put(configuration(ENABLED + defaultRetention("<Mode>COMPLIANCE</Mode><Days>0</Days>"))));
    verify(proxy, never()).setBucketObjectLockConfiguration(any(), any(), any());
  }

  @Test
  void rejectsDefaultEventHoldLongerThanRetention() throws Exception {
    OS3Exception error = assertErrorResponse(INVALID_REQUEST, () -> put(configuration(ENABLED + defaultRetention(
        "<Mode>COMPLIANCE</Mode><Days>30</Days><DefaultEventHold><Days>40</Days></DefaultEventHold>"))));
    assertEquals("Event hold duration must not exceed default retention duration", error.getErrorMessage());
    verify(proxy, never()).setBucketObjectLockConfiguration(any(), any(), any());
  }

  @Test
  void acceptsMatchingContentMD5() throws Exception {
    String xml = configuration(ENABLED) + "\r\n";
    String digest = Base64.getEncoder().encodeToString(DigestUtils.md5(xml.getBytes(UTF_8)));
    when(endpoint.getHeaders().getHeaderString(CHECKSUM_HEADER)).thenReturn(digest);

    assertSucceeds(() -> put(xml));
    verify(proxy).setBucketObjectLockConfiguration(volume, BUCKET, BucketRetention.empty());
  }

  @Test
  void rejectsInvalidAndMismatchedContentMD5() throws Exception {
    String xml = configuration(ENABLED);
    when(endpoint.getHeaders().getHeaderString(CHECKSUM_HEADER)).thenReturn("invalid!");
    assertErrorResponse(INVALID_DIGEST, () -> put(xml));

    String digest = Base64.getEncoder().encodeToString(DigestUtils.md5(xml.getBytes(UTF_8)));
    when(endpoint.getHeaders().getHeaderString(CHECKSUM_HEADER)).thenReturn(digest);
    assertErrorResponse(BAD_DIGEST, () -> put(xml + "\r\n"));
    verify(proxy, never()).setBucketObjectLockConfiguration(any(), any(), any());
  }

  @Test
  void acceptsExpectedOwnerOfTheLink() throws Exception {
    stubLinkedBucket();
    when(endpoint.getHeaders().getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("alice");

    assertSucceeds(() -> put(configuration(ENABLED)));
    verify(proxy).setBucketObjectLockConfiguration(volume, BUCKET, BucketRetention.empty());
  }

  @Test
  void rejectsExpectedOwnerThatDoesNotMatchTheLink() throws Exception {
    stubLinkedBucket();
    when(endpoint.getHeaders().getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("bob");

    assertErrorResponse(BUCKET_OWNER_MISMATCH, () -> put(configuration(ENABLED)));
    verify(proxy, never()).setBucketObjectLockConfiguration(any(), any(), any());
  }

  @Test
  void rejectsMisspelledRuleAndDuplicateDays() throws Exception {
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED + "<Ruel/>")));
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED +
        defaultRetention("<Mode>COMPLIANCE</Mode><Days>30</Days><Days>1</Days>"))));
    verify(proxy, never()).setBucketObjectLockConfiguration(any(), any(), any());
  }

  @Test
  void rejectsUnexpectedAttributesAndText() throws Exception {
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED + "<Rule unexpected='value'/>")));
    assertErrorResponse(MALFORMED_XML, () -> put(configuration(ENABLED + "unexpected")));
    verify(proxy, never()).setBucketObjectLockConfiguration(any(), any(), any());
  }

  @Test
  void acceptsXmlAtBodySizeLimit() throws Exception {
    assertSucceeds(() -> put(configurationWithSize(S3_OBJECT_LOCK_MAX_BODY_SIZE)));
    verify(proxy).setBucketObjectLockConfiguration(volume, BUCKET, BucketRetention.empty());
  }

  @Test
  void rejectsXmlOverBodySizeLimit() throws Exception {
    assertErrorResponse(PAYLOAD_TOO_LARGE, () -> put(configurationWithSize(S3_OBJECT_LOCK_MAX_BODY_SIZE + 1)));
    verify(proxy, never()).setBucketObjectLockConfiguration(any(), any(), any());
  }

  private void assertPutMetricsIncremented(String counter, MetricsRecordBuilder before) {
    MetricsRecordBuilder after = getMetrics(endpoint.getMetrics());
    String latencySamples = counter + "LatencyNsNumOps";
    assertCounter(counter, getLongCounter(counter, before) + 1, after);
    assertCounter(latencySamples, getLongCounter(latencySamples, before) + 1, after);
  }

  private void stubLinkedBucket() throws IOException {
    OzoneBucket link = OzoneBucket.newBuilder(new OzoneConfiguration(), proxy)
        .setVolumeName(volume)
        .setName(BUCKET)
        .setOwner("alice")
        .setSourceVolume("source-volume")
        .setSourceBucket("source-bucket")
        .build();
    when(proxy.getBucketDetails(null, BUCKET)).thenReturn(link);
  }

  private Response put(String xml) throws IOException {
    try (ByteArrayInputStream body = new ByteArrayInputStream(xml.getBytes(UTF_8))) {
      return endpoint.put(BUCKET, body);
    }
  }

  private static String configuration(String content) {
    return "<ObjectLockConfiguration xmlns='http://s3.amazonaws.com/doc/2006-03-01/'>"
        + content + "</ObjectLockConfiguration>";
  }

  private static String configurationWithSize(int size) {
    String xml = configuration(ENABLED);
    return xml + " ".repeat(size - xml.length());
  }

  private static String defaultRetention(String content) {
    return "<Rule><DefaultRetention>" + content + "</DefaultRetention></Rule>";
  }
}
