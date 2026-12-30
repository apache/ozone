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

import static java.net.HttpURLConnection.HTTP_OK;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.createObjectEndpoint;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.getRetention;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_BUCKET;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_KEY;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_OBJECT_LOCK_CONFIGURATION;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.StringWriter;
import java.time.Instant;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.xml.bind.JAXBContext;
import org.apache.hadoop.ozone.client.OzoneBucketStub;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.EventHold;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for GetObjectRetention.
 */
public class TestObjectRetentionGet {

  private static final String BUCKET_NAME = "b1";
  private static final String KEY_NAME = "key1";
  private static final long RETAIN_UNTIL = 1_800_000_000_000L;
  private ObjectEndpoint rest;
  private OzoneBucketStub bucket;

  @BeforeEach
  public void init() throws Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket(BUCKET_NAME);
    bucket = (OzoneBucketStub) client.getObjectStore().getS3Bucket(BUCKET_NAME);

    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");

    rest = EndpointBuilder.newObjectEndpointBuilder().setClient(client).setHeaders(headers).build();
    assertSucceeds(() -> put(rest, BUCKET_NAME, KEY_NAME, "0123456789"));
  }

  @Test
  public void testGetRetentionWithoutBucketLookup() throws Exception {
    OzoneVolume volume = mock(OzoneVolume.class);
    ClientProtocol protocol = mock(ClientProtocol.class);
    when(protocol.getObjectRetention(null, BUCKET_NAME, KEY_NAME))
        .thenReturn(new ObjectRetention(RetentionMode.GOVERNANCE, RETAIN_UNTIL, null));
    ObjectEndpoint endpoint = createObjectEndpoint(protocol, volume, BUCKET_NAME);

    getRetention(endpoint, BUCKET_NAME, KEY_NAME);

    verify(volume, never()).getName();
    verify(volume, never()).getBucket(anyString());
    verify(protocol, never()).getBucketDetails(any(), anyString());
    verify(protocol).getObjectRetention(null, BUCKET_NAME, KEY_NAME);
  }

  @Test
  public void testGetRetention() throws Exception {
    bucket.setObjectRetention(KEY_NAME, new ObjectRetention(RetentionMode.COMPLIANCE, RETAIN_UNTIL, null));

    S3ObjectRetention retention = getS3ObjectRetention();

    assertEquals("COMPLIANCE", retention.getMode());
    assertEquals(Instant.ofEpochMilli(RETAIN_UNTIL), retention.getRetainUntilDate());
    assertNull(retention.getEventHold());
    assertNull(retention.getEventHoldDuration());
    assertThat(toXml(retention))
        .contains("<Mode>COMPLIANCE</Mode><RetainUntilDate>2027-01-15T08:00:00.000Z</RetainUntilDate>")
        .doesNotContain("EventHold");
  }

  @Test
  public void testGetRetentionWithEventHold() throws Exception {
    bucket.setObjectRetention(KEY_NAME, new ObjectRetention(RetentionMode.GOVERNANCE, RETAIN_UNTIL,
        new EventHold(true, new RetentionDuration(RetentionTimeUnit.DAYS, 30))));

    S3ObjectRetention retention = getS3ObjectRetention();

    assertEquals("GOVERNANCE", retention.getMode());
    assertEquals(Instant.ofEpochMilli(RETAIN_UNTIL), retention.getRetainUntilDate());
    assertEquals("ON", retention.getEventHold());
    assertEquals(30L, retention.getEventHoldDuration().getDays());
    assertNull(retention.getEventHoldDuration().getYears());
    assertThat(toXml(retention))
        .contains("<EventHold>ON</EventHold><EventHoldDuration><Days>30</Days></EventHoldDuration>");
  }

  @Test
  public void testGetRetentionWithEventHoldInYears() throws Exception {
    bucket.setObjectRetention(KEY_NAME, new ObjectRetention(RetentionMode.GOVERNANCE, RETAIN_UNTIL,
        new EventHold(true, new RetentionDuration(RetentionTimeUnit.YEARS, 2))));

    S3ObjectRetention retention = getS3ObjectRetention();

    assertNull(retention.getEventHoldDuration().getDays());
    assertEquals(2L, retention.getEventHoldDuration().getYears());
    assertThat(toXml(retention))
        .contains("<EventHold>ON</EventHold><EventHoldDuration><Years>2</Years></EventHoldDuration>");
  }

  @Test
  public void testGetRetentionWithReleasedEventHold() throws Exception {
    bucket.setObjectRetention(KEY_NAME, new ObjectRetention(RetentionMode.GOVERNANCE, RETAIN_UNTIL,
        new EventHold(false, null)));

    S3ObjectRetention retention = getS3ObjectRetention();

    assertEquals("OFF", retention.getEventHold());
    assertNull(retention.getEventHoldDuration());
    assertThat(toXml(retention)).contains("<EventHold>OFF</EventHold>").doesNotContain("EventHoldDuration");
  }

  @Test
  public void testGetRetentionNoRetention() {
    assertErrorResponse(NO_SUCH_OBJECT_LOCK_CONFIGURATION, () -> getRetention(rest, BUCKET_NAME, KEY_NAME));
  }

  @Test
  public void testGetRetentionBucketWithoutObjectLock() throws Exception {
    ClientProtocol protocol = mock(ClientProtocol.class);
    when(protocol.getObjectRetention(null, BUCKET_NAME, KEY_NAME))
        .thenThrow(new OMException("Bucket is missing Object Lock Configuration", ResultCodes.INVALID_REQUEST));
    ObjectEndpoint endpoint = createObjectEndpoint(protocol, mock(OzoneVolume.class), BUCKET_NAME);

    assertErrorResponse(INVALID_REQUEST, () -> getRetention(endpoint, BUCKET_NAME, KEY_NAME));
  }

  @Test
  public void testGetRetentionNoKeyFound() {
    assertErrorResponse(NO_SUCH_KEY, () -> getRetention(rest, BUCKET_NAME, "nonexistent"));
  }

  @Test
  public void testGetRetentionNoBucketFound() {
    assertErrorResponse(NO_SUCH_BUCKET, () -> getRetention(rest, "nonexistent", "any"));
  }

  @Test
  public void testGetRetentionWithNonNullVersionIdIsNotImplemented() throws Exception {
    ClientProtocol protocol = mock(ClientProtocol.class);
    ObjectEndpoint endpoint = createObjectEndpoint(protocol, mock(OzoneVolume.class), BUCKET_NAME);
    endpoint.queryParamsForTest().set(S3Consts.QueryParams.VERSION_ID, "nonexistent");

    assertErrorResponse(NOT_IMPLEMENTED, () -> getRetention(endpoint, BUCKET_NAME, KEY_NAME));

    verify(protocol, never()).getObjectRetention(any(), anyString(), anyString());
  }

  @Test
  public void testGetRetentionWithNullVersionId() throws Exception {
    ClientProtocol protocol = mock(ClientProtocol.class);
    when(protocol.getObjectRetention(null, BUCKET_NAME, KEY_NAME))
        .thenReturn(new ObjectRetention(RetentionMode.GOVERNANCE, RETAIN_UNTIL, null));
    ObjectEndpoint endpoint = createObjectEndpoint(protocol, mock(OzoneVolume.class), BUCKET_NAME);
    endpoint.queryParamsForTest().set(S3Consts.QueryParams.VERSION_ID, S3Consts.NULL_VERSION_ID);

    Response response = getRetention(endpoint, BUCKET_NAME, KEY_NAME);

    assertEquals(HTTP_OK, response.getStatus());
    verify(protocol).getObjectRetention(null, BUCKET_NAME, KEY_NAME);
  }

  private S3ObjectRetention getS3ObjectRetention() throws Exception {
    Response response = getRetention(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(HTTP_OK, response.getStatus());
    return (S3ObjectRetention) response.getEntity();
  }

  private static String toXml(S3ObjectRetention retention) throws Exception {
    StringWriter writer = new StringWriter();
    JAXBContext.newInstance(S3ObjectRetention.class).createMarshaller().marshal(retention, writer);
    return writer.toString();
  }
}
