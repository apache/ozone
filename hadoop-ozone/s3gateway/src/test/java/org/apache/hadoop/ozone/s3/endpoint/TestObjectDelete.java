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

import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.abortMultipartUpload;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertStatus;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.createObjectEndpoint;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.delete;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BUCKET_OWNER_MISMATCH;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_KEY;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_UPLOAD;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PRECOND_FAILED;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.IF_MATCH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.IF_MATCH_LAST_MODIFIED_TIME_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.metrics.S3GatewayMetrics;
import org.apache.hadoop.ozone.s3.util.RFC1123Util;
import org.apache.http.HttpStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Test delete object.
 */
public class TestObjectDelete {

  @BeforeEach
  void setupMetrics() {
    S3GatewayMetrics.create(new OzoneConfiguration());
  }

  @Test
  void testDeleteWithoutVolumeOrBucketLookup() throws Exception {
    OzoneVolume volume = mock(OzoneVolume.class);
    ClientProtocol protocol = mock(ClientProtocol.class);
    ObjectEndpoint endpoint = createObjectEndpoint(protocol, volume, "b1");

    assertStatus(HttpStatus.SC_NO_CONTENT, () -> delete(endpoint, "b1", "key"));

    verify(endpoint.getClient().getObjectStore(), never()).getS3Volume();
    verify(protocol, never()).getS3VolumeContext();
    verify(protocol, never()).getBucketDetails(any(), anyString());
    verify(protocol).deleteKey(null, "b1", "key", false, null, null);
  }

  @Test
  void testDeleteReusesVolumeForExpectedOwner() throws Exception {
    OzoneVolume volume = mock(OzoneVolume.class);
    ClientProtocol protocol = mock(ClientProtocol.class);
    ObjectEndpoint original = createObjectEndpoint(protocol, volume, "b1");
    OzoneBucket bucket = mock(OzoneBucket.class);
    when(protocol.getBucketDetails(null, "b1")).thenReturn(bucket);
    when(bucket.getOwner()).thenReturn("owner");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(bucket.getVolumeName()).thenReturn("tenant-volume");
    when(headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("owner");
    ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(original.getClient()).setHeaders(headers).build();

    assertStatus(HttpStatus.SC_NO_CONTENT, () -> delete(endpoint, "b1", "key"));

    verify(protocol).getBucketDetails(null, "b1");
    verify(endpoint.getClient().getObjectStore(), never()).getS3Volume();
    verify(protocol, never()).getS3VolumeContext();
    verify(protocol).deleteKey("tenant-volume", "b1", "key", false, null, null);
    verify(protocol, never()).deleteKey(isNull(), anyString(), anyString(), anyBoolean(), any(), any());
  }

  @Test
  void testDeleteRejectsUnexpectedOwner() throws Exception {
    OzoneVolume volume = mock(OzoneVolume.class);
    ClientProtocol protocol = mock(ClientProtocol.class);
    ObjectEndpoint original = createObjectEndpoint(protocol, volume, "b1");
    OzoneBucket bucket = mock(OzoneBucket.class);
    when(protocol.getBucketDetails(null, "b1")).thenReturn(bucket);
    when(bucket.getOwner()).thenReturn("owner");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("wrong-owner");
    ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(original.getClient()).setHeaders(headers).build();

    assertErrorResponse(BUCKET_OWNER_MISMATCH, () -> delete(endpoint, "b1", "key"));

    verify(protocol, never()).deleteKey(any(), anyString(), anyString(), anyBoolean(), any(), any());
  }

  @Test
  void testDeleteMissingKey() throws Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket("b1");
    ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder().setClient(client).build();

    assertStatus(HttpStatus.SC_NO_CONTENT, () -> delete(endpoint, "b1", "missing"));
  }

  @Test
  void testDelete() throws IOException, OS3Exception {
    //GIVEN
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket("b1");

    OzoneBucket bucket =
        client.getObjectStore().getS3Bucket("b1");

    bucket.createKey("key1", 0).close();

    ObjectEndpoint rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .build();

    //WHEN
    assertStatus(HttpStatus.SC_NO_CONTENT, () -> delete(rest, "b1", "key1"));

    //THEN
    assertFalse(bucket.listKeys("").hasNext(),
        "Bucket Should not contain any key after delete");
  }

  @Test
  void testDeleteIfMatchWithMatchingETag() throws IOException, OS3Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket("b1");

    OzoneBucket bucket =
        client.getObjectStore().getS3Bucket("b1");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256))
        .thenReturn("UNSIGNED-PAYLOAD");

    ObjectEndpoint rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();

    Response response = put(rest, "b1", "key1", "content");
    String eTag = response.getHeaderString(HttpHeaders.ETAG);
    assertNotNull(eTag);

    when(headers.getHeaderString(IF_MATCH_HEADER)).thenReturn(eTag);
    assertStatus(HttpStatus.SC_NO_CONTENT, () -> delete(rest, "b1", "key1"));

    assertFalse(bucket.listKeys("").hasNext(),
        "Bucket Should not contain any key after delete");
  }

  @Test
  void testDeleteIfMatchWithMismatchingETag() throws IOException, OS3Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket("b1");

    OzoneBucket bucket =
        client.getObjectStore().getS3Bucket("b1");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256))
        .thenReturn("UNSIGNED-PAYLOAD");

    ObjectEndpoint rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();

    assertStatus(HttpStatus.SC_OK, () -> put(rest, "b1", "key1", "content"));

    when(headers.getHeaderString(IF_MATCH_HEADER)).thenReturn("\"wrong-etag\"");
    assertErrorResponse(PRECOND_FAILED, () -> delete(rest, "b1", "key1"));

    assertNotNull(bucket.getKey("key1"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"*", "\"some-etag\""})
  void testDeleteIfMatchForMissingKey(String ifMatch) throws IOException {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket("b1");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(IF_MATCH_HEADER)).thenReturn(ifMatch);

    ObjectEndpoint rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();

    assertErrorResponse(NO_SUCH_KEY, () -> delete(rest, "b1", "missing"));
  }

  @Test
  void testDeleteIfMatchLastModifiedTimeWithMatchingTime() throws IOException, OS3Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket("b1");
    OzoneBucket bucket = client.getObjectStore().getS3Bucket("b1");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");
    ObjectEndpoint rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();
    assertStatus(HttpStatus.SC_OK, () -> put(rest, "b1", "key1", "content"));

    when(headers.getHeaderString(IF_MATCH_LAST_MODIFIED_TIME_HEADER))
        .thenReturn(httpDate(bucket.getKey("key1").getModificationTime()));
    assertStatus(HttpStatus.SC_NO_CONTENT, () -> delete(rest, "b1", "key1"));

    assertFalse(bucket.listKeys("").hasNext(), "Bucket should not contain any key after delete");
  }

  @Test
  void testDeleteIfMatchLastModifiedTimeWithMismatchingTime() throws IOException, OS3Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket("b1");
    OzoneBucket bucket = client.getObjectStore().getS3Bucket("b1");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");
    ObjectEndpoint rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();
    assertStatus(HttpStatus.SC_OK, () -> put(rest, "b1", "key1", "content"));

    when(headers.getHeaderString(IF_MATCH_LAST_MODIFIED_TIME_HEADER))
        .thenReturn(httpDate(bucket.getKey("key1").getModificationTime().plusSeconds(1)));
    assertErrorResponse(PRECOND_FAILED, () -> delete(rest, "b1", "key1"));

    assertNotNull(bucket.getKey("key1"));
  }

  @Test
  void testDeleteIfMatchLastModifiedTimeForMissingKey() throws IOException, OS3Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket("b1");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(IF_MATCH_LAST_MODIFIED_TIME_HEADER)).thenReturn("Tue, 14 Nov 2023 22:13:20 GMT");
    ObjectEndpoint rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();

    assertStatus(HttpStatus.SC_NO_CONTENT, () -> delete(rest, "b1", "missing"));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "",
      "2023-11-14T22:13:20Z",
      "Thu, 31 Nov 2023 22:13:20 GMT",
      "Tue, 14 Nov 2023 22:13 GMT",
      "Fri, 01 Jan 999999999 00:00:00 GMT",
      "Tue, 14 Nov 2023 22:13:20 GMT,Wed, 15 Nov 2023 22:13:20 GMT"
  })
  void testDeleteIfMatchLastModifiedTimeRejectsInvalidDate(String headerValue) throws Exception {
    ClientProtocol protocol = mock(ClientProtocol.class);
    ObjectEndpoint original = createObjectEndpoint(protocol, mock(OzoneVolume.class), "b1");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(IF_MATCH_LAST_MODIFIED_TIME_HEADER)).thenReturn(headerValue);
    ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(original.getClient()).setHeaders(headers).build();

    assertErrorResponse(INVALID_ARGUMENT, () -> delete(endpoint, "b1", "key"));

    verify(protocol, never()).deleteKey(any(), anyString(), anyString(), anyBoolean(), any(), any());
  }

  @ParameterizedTest
  @EnumSource(value = ResultCodes.class,
      names = {"NOT_SUPPORTED_OPERATION", "NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION"})
  void testDeleteIfMatchLastModifiedTimeNotSupportedByOM(ResultCodes resultCode) throws Exception {
    ClientProtocol protocol = mock(ClientProtocol.class);
    ObjectEndpoint original = createObjectEndpoint(protocol, mock(OzoneVolume.class), "b1");
    doThrow(new OMException("Not supported", resultCode)).when(protocol)
        .deleteKey(null, "b1", "key", false, null, Instant.parse("2023-11-14T22:13:20Z"));
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(IF_MATCH_LAST_MODIFIED_TIME_HEADER)).thenReturn("Tue, 14 Nov 2023 22:13:20 GMT");
    ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(original.getClient()).setHeaders(headers).build();

    assertErrorResponse(NOT_IMPLEMENTED, () -> delete(endpoint, "b1", "key"));
  }

  @Test
  void testDeleteWithEmptyUploadIdKeepsKey() throws IOException, OS3Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket("b1");

    OzoneBucket bucket = client.getObjectStore().getS3Bucket("b1");
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");

    ObjectEndpoint rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();

    assertStatus(HttpStatus.SC_OK, () -> put(rest, "b1", "key1", "content"));

    // DELETE ?uploadId= aborts an upload that does not exist; it must not delete the committed key.
    assertErrorResponse(NO_SUCH_UPLOAD, () -> abortMultipartUpload(rest, "b1", "key1", ""));

    assertNotNull(bucket.getKey("key1"));
  }

  private static String httpDate(Instant time) {
    return RFC1123Util.FORMAT.format(time.atZone(ZoneOffset.UTC));
  }
}
