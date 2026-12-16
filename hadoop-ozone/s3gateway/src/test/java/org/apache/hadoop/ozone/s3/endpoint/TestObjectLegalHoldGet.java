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
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.getLegalHold;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_OBJECT_LOCK_CONFIGURATION;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.StringWriter;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.xml.bind.JAXBContext;
import org.apache.hadoop.ozone.client.OzoneBucketStub;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests for GetObjectLegalHold.
 */
public class TestObjectLegalHoldGet {

  private static final String BUCKET_NAME = "b1";
  private static final String KEY_NAME = "key1";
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
  public void testGetLegalHoldWithoutBucketLookup() throws Exception {
    OzoneVolume volume = mock(OzoneVolume.class);
    ClientProtocol protocol = mock(ClientProtocol.class);
    when(protocol.getObjectLegalHold(null, BUCKET_NAME, KEY_NAME)).thenReturn(true);
    ObjectEndpoint endpoint = createObjectEndpoint(protocol, volume, BUCKET_NAME);

    getLegalHold(endpoint, BUCKET_NAME, KEY_NAME);

    verify(volume, never()).getName();
    verify(volume, never()).getBucket(anyString());
    verify(protocol, never()).getBucketDetails(any(), anyString());
    verify(protocol).getObjectLegalHold(null, BUCKET_NAME, KEY_NAME);
  }

  @ParameterizedTest
  @CsvSource({"true, ON", "false, OFF"})
  public void testGetLegalHold(boolean legalHold, String status) throws Exception {
    bucket.setObjectLegalHold(KEY_NAME, legalHold);

    Response response = getLegalHold(rest, BUCKET_NAME, KEY_NAME);

    assertEquals(HTTP_OK, response.getStatus());
    S3LegalHold entity = (S3LegalHold) response.getEntity();
    assertEquals(status, entity.getStatus());
    assertThat(toXml(entity)).contains("<Status>" + status + "</Status>");
  }

  @Test
  public void testGetLegalHoldNeverSet() {
    assertErrorResponse(NO_SUCH_OBJECT_LOCK_CONFIGURATION, () -> getLegalHold(rest, BUCKET_NAME, KEY_NAME));
  }

  @Test
  public void testGetLegalHoldWithNonNullVersionIdIsNotImplemented() throws Exception {
    ClientProtocol protocol = mock(ClientProtocol.class);
    ObjectEndpoint endpoint = createObjectEndpoint(protocol, mock(OzoneVolume.class), BUCKET_NAME);
    endpoint.queryParamsForTest().set(S3Consts.QueryParams.VERSION_ID, "nonexistent");

    assertErrorResponse(NOT_IMPLEMENTED, () -> getLegalHold(endpoint, BUCKET_NAME, KEY_NAME));

    verify(protocol, never()).getObjectLegalHold(any(), anyString(), anyString());
  }

  @Test
  public void testGetLegalHoldWithNullVersionId() throws Exception {
    ClientProtocol protocol = mock(ClientProtocol.class);
    when(protocol.getObjectLegalHold(null, BUCKET_NAME, KEY_NAME)).thenReturn(true);
    ObjectEndpoint endpoint = createObjectEndpoint(protocol, mock(OzoneVolume.class), BUCKET_NAME);
    endpoint.queryParamsForTest().set(S3Consts.QueryParams.VERSION_ID, S3Consts.NULL_VERSION_ID);

    Response response = getLegalHold(endpoint, BUCKET_NAME, KEY_NAME);

    assertEquals("ON", ((S3LegalHold) response.getEntity()).getStatus());
    verify(protocol).getObjectLegalHold(null, BUCKET_NAME, KEY_NAME);
  }

  private static String toXml(S3LegalHold legalHold) throws Exception {
    StringWriter writer = new StringWriter();
    JAXBContext.newInstance(S3LegalHold.class).createMarshaller().marshal(legalHold, writer);
    return writer.toString();
  }
}
