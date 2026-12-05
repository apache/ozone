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

import static org.apache.hadoop.ozone.client.OzoneClientTestUtils.assertKeyContent;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.createObjectEndpoint;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.putLegalHold;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BAD_DIGEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_DIGEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_KEY;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Base64;
import java.util.stream.Stream;
import javax.ws.rs.core.HttpHeaders;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for PutObjectLegalHold.
 */
public class TestObjectLegalHoldPut {

  private static final String BUCKET_NAME = "b1";
  private static final String KEY_NAME = "key1";
  private static final String CONTENT = "content";
  private OzoneBucket bucket;
  private ObjectEndpoint rest;
  private ClientProtocol protocol;
  private OzoneVolume volume;
  private ObjectEndpoint mockedEndpoint;

  @BeforeEach
  public void init() throws Exception {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket(BUCKET_NAME);
    bucket = client.getObjectStore().getS3Bucket(BUCKET_NAME);

    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");

    rest = EndpointBuilder.newObjectEndpointBuilder().setClient(client).setHeaders(headers).build();
    assertSucceeds(() -> put(rest, BUCKET_NAME, KEY_NAME, CONTENT));

    protocol = mock(ClientProtocol.class);
    volume = mock(OzoneVolume.class);
    mockedEndpoint = createObjectEndpoint(protocol, volume, BUCKET_NAME);
  }

  @ParameterizedTest
  @CsvSource({"ON,true", "OFF,false"})
  public void testPutLegalHoldWithoutBucketLookup(String status, boolean legalHold) throws Exception {
    assertSucceeds(() -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME, legalHold(status)));

    verify(volume, never()).getName();
    verify(volume, never()).getBucket(anyString());
    verify(protocol, never()).getBucketDetails(any(), anyString());
    verify(protocol).setObjectLegalHold(null, BUCKET_NAME, KEY_NAME, legalHold);
  }

  @Test
  public void testPutLegalHoldWithoutNamespace() throws Exception {
    assertSucceeds(() -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME,
        "<LegalHold><Status>ON</Status></LegalHold>"));

    verify(protocol).setObjectLegalHold(null, BUCKET_NAME, KEY_NAME, true);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "",
      "<LegalHold><Status>FOO</Status></LegalHold>",
      "<LegalHold><Status>on</Status></LegalHold>",
      "<LegalHold></LegalHold>",
      "<LegalHold><Status>ON</Status></Lega"
  })
  public void testPutLegalHoldMalformedXml(String body) throws Exception {
    assertErrorResponse(MALFORMED_XML, () -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME, body));

    verifyLegalHoldNotSet();
  }

  @Test
  public void testPutLegalHoldPayloadTooLarge() throws Exception {
    String body = legalHold("ON") + StringUtils.repeat(' ', 64 * 1024);

    assertErrorResponse(PAYLOAD_TOO_LARGE, () -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME, body));

    verifyLegalHoldNotSet();
  }

  @Test
  public void testPutLegalHoldWithContentMD5() throws Exception {
    String body = legalHold("ON");
    setContentMD5(Base64.getEncoder().encodeToString(DigestUtils.md5(body)));

    assertSucceeds(() -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME, body));

    verify(protocol).setObjectLegalHold(null, BUCKET_NAME, KEY_NAME, true);
  }

  @Test
  public void testPutLegalHoldWithMismatchedContentMD5() throws Exception {
    setContentMD5(Base64.getEncoder().encodeToString(DigestUtils.md5(legalHold("OFF"))));

    assertErrorResponse(BAD_DIGEST, () -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME, legalHold("ON")));

    verifyLegalHoldNotSet();
  }

  @Test
  public void testPutLegalHoldWithInvalidContentMD5() throws Exception {
    setContentMD5("not a digest");

    assertErrorResponse(INVALID_DIGEST, () -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME, legalHold("ON")));

    verifyLegalHoldNotSet();
  }

  @Test
  public void testPutLegalHoldWithNonNullVersionIdIsNotImplemented() throws Exception {
    mockedEndpoint.queryParamsForTest().set(S3Consts.QueryParams.VERSION_ID, "nonexistent");

    assertErrorResponse(NOT_IMPLEMENTED, () -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME, legalHold("ON")));

    verifyLegalHoldNotSet();
  }

  @Test
  public void testPutLegalHoldWithNullVersionId() throws Exception {
    mockedEndpoint.queryParamsForTest().set(S3Consts.QueryParams.VERSION_ID, S3Consts.NULL_VERSION_ID);

    assertSucceeds(() -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME, legalHold("ON")));

    verify(protocol).setObjectLegalHold(null, BUCKET_NAME, KEY_NAME, true);
  }

  private static Stream<Arguments> omErrors() {
    return Stream.of(
        Arguments.of(ResultCodes.INVALID_REQUEST, S3ErrorTable.INVALID_REQUEST),
        Arguments.of(ResultCodes.KEY_NOT_FOUND, S3ErrorTable.NO_SUCH_KEY),
        Arguments.of(ResultCodes.PERMISSION_DENIED, S3ErrorTable.ACCESS_DENIED),
        Arguments.of(ResultCodes.NOT_SUPPORTED_OPERATION, S3ErrorTable.NOT_IMPLEMENTED));
  }

  @ParameterizedTest
  @MethodSource("omErrors")
  public void testPutLegalHoldOmError(ResultCodes result, S3ErrorTable expected) throws Exception {
    doThrow(new OMException("error", result)).when(protocol).setObjectLegalHold(null, BUCKET_NAME, KEY_NAME, true);

    assertErrorResponse(expected, () -> putLegalHold(mockedEndpoint, BUCKET_NAME, KEY_NAME, legalHold("ON")));
  }

  @Test
  public void testPutLegalHoldDoesNotOverwriteObject() throws Exception {
    assertSucceeds(() -> putLegalHold(rest, BUCKET_NAME, KEY_NAME, legalHold("ON")));

    assertKeyContent(bucket, KEY_NAME, CONTENT);
  }

  @Test
  public void testPutLegalHoldNoKeyFound() {
    assertErrorResponse(NO_SUCH_KEY, () -> putLegalHold(rest, BUCKET_NAME, "nonexistent", legalHold("ON")));
  }

  private void setContentMD5(String contentMD5) {
    when(mockedEndpoint.getHeaders().getHeaderString(S3Consts.CHECKSUM_HEADER)).thenReturn(contentMD5);
  }

  private void verifyLegalHoldNotSet() throws Exception {
    verify(protocol, never()).setObjectLegalHold(any(), anyString(), anyString(), anyBoolean());
  }

  private static String legalHold(String status) {
    return "<LegalHold xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\"><Status>" + status + "</Status></LegalHold>";
  }
}
