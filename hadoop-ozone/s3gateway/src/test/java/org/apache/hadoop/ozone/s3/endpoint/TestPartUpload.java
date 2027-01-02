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

import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.FailingInputStream;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.initiateMultipartUpload;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signatureInfo;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signedChunkedBody;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signedChunkedBodyWithTrailer;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signingKey;
import static org.apache.hadoop.ozone.s3.util.S3Consts.DECODED_CONTENT_LENGTH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STORAGE_CLASS_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_UNSIGNED_PAYLOAD_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Utils.parseETag;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Locale;
import java.util.UUID;
import java.util.stream.Stream;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.client.OzoneBucketStub;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneMultipartUploadPartListParts;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3StorageType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

/**
 * This class tests Upload part request.
 */
@ParameterizedClass
@ValueSource(booleans = {false, true})
public class TestPartUpload {

  private ObjectEndpoint rest;
  private OzoneClient client;

  private HttpHeaders headers;

  @Parameter
  private boolean enableDataStream;

  @BeforeEach
  public void setUp() throws Exception {
    client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket(OzoneConsts.S3_BUCKET);

    headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn(
        "STANDARD");
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256))
        .thenReturn("UNSIGNED-PAYLOAD");

    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATASTREAM_ENABLED, enableDataStream);

    rest = spy(EndpointBuilder.newObjectEndpointBuilder()
        .setHeaders(headers)
        .setClient(client)
        .setConfig(conf)
        .setSignatureInfo(signatureInfo())
        .build());
    assertEquals(enableDataStream, rest.isDatastreamEnabled());
  }

  @Test
  public void testPartUpload() throws Exception {
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY);

    String content = "Multipart Upload";
    String eTag;
    try (Response response = put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, content)) {
      eTag = response.getHeaderString(OzoneConsts.ETAG);
      assertNotNull(eTag);
    }
    assertContentLength(uploadID, OzoneConsts.KEY, content.length());

    // Upload part again with same part Number, the ETag should be changed.
    String newContent = "Multipart Upload Changed";
    try (Response response = put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, newContent)) {
      String newETag = response.getHeaderString(OzoneConsts.ETAG);
      assertNotNull(newETag);
      assertNotEquals(eTag, newETag);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 32, 64})
  void testContentSha256(int uppercaseLength) throws Exception {
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY);
    String content = "Multipart Upload";
    String hash = DigestUtils.sha256Hex(content);
    hash = hash.substring(0, uppercaseLength).toUpperCase(Locale.ROOT) + hash.substring(uppercaseLength);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(hash);

    assertSucceeds(() -> put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, content));
    assertContentLength(uploadID, OzoneConsts.KEY, content.length());
  }

  @Test
  public void testPartUploadWithContentSha256() throws Exception {
    String content = "Multipart Upload";
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(DigestUtils.sha256Hex(content));
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY);

    assertSucceeds(() -> put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, content));
    assertContentLength(uploadID, OzoneConsts.KEY, content.length());
  }

  @Test
  public void testPartUploadWithWrongContentSha256() throws Exception {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(DigestUtils.sha256Hex("expected"));
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY);

    assertErrorResponse(S3ErrorTable.X_AMZ_CONTENT_SHA256_MISMATCH,
        () -> put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, "different"));
    assertNoParts(uploadID, OzoneConsts.KEY);
  }

  @Test
  public void testPartUploadWithWrongContentSha256PreservesExistingPart() throws Exception {
    String content = "Multipart Upload";
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(DigestUtils.sha256Hex(content));
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY);
    String eTag;
    try (Response response = put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, content)) {
      eTag = response.getHeaderString(OzoneConsts.ETAG);
    }

    assertErrorResponse(S3ErrorTable.X_AMZ_CONTENT_SHA256_MISMATCH,
        () -> put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, "different"));
    assertContentLength(uploadID, OzoneConsts.KEY, content.length());
    OzoneMultipartUploadPartListParts parts = client.getObjectStore().getS3Bucket(OzoneConsts.S3_BUCKET)
        .listParts(OzoneConsts.KEY, uploadID, 0, 100);
    assertEquals(eTag, "\"" + parts.getPartInfoList().get(0).getETag() + "\"");
  }

  @Test
  public void testPartUploadWithStandardIA() throws Exception {
    when(headers.getHeaderString(STORAGE_CLASS_HEADER))
        .thenReturn(S3StorageType.STANDARD_IA.name(), (String)null);
    String keyName = UUID.randomUUID().toString();
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);

    String content = "Multipart Upload";
    try (Response response = put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, content)) {
      assertNotNull(response.getHeaderString(OzoneConsts.ETAG));
      assertEquals(200, response.getStatus());
    }
    assertContentLength(uploadID, keyName, content.length());
  }

  @Test
  public void testPartUploadWithIncorrectUploadID() {
    assertErrorResponse(S3ErrorTable.NO_SUCH_UPLOAD,
        () -> put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, "random", "any"));
  }

  @Test
  public void testPartUploadRejectsIncompleteBody() throws Exception {
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET,
        OzoneConsts.KEY);
    String content = "Multipart Upload";

    assertErrorResponse(S3ErrorTable.INVALID_REQUEST,
        () -> put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY,
            1, uploadID, content.length() + 1, content));
    OzoneMultipartUploadPartListParts parts =
        client.getObjectStore().getS3Bucket(OzoneConsts.S3_BUCKET)
            .listParts(OzoneConsts.KEY, uploadID, 0, 100);
    assertEquals(0, parts.getPartInfoList().size());
  }

  @Test
  public void testPartUploadStreamContentLength()
      throws IOException, OS3Exception {
    String keyName = UUID.randomUUID().toString();

    String content = "1234567890abcde";
    String chunkedContent = signedChunkedBody(content);
    configureSignedChunks(content.length());

    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);

    assertSucceeds(() -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, chunkedContent));
    assertContentLength(uploadID, keyName, content.length());
  }

  @Test
  void testEmptyPartConsumesSignedBody() throws Exception {
    String key = OzoneConsts.KEY;
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, key);
    configureSignedChunkHeaders(0);
    byte[] payload = signedChunkedBody("").getBytes(StandardCharsets.UTF_8);

    try (ByteArrayInputStream body = new ByteArrayInputStream(payload)) {
      assertSucceeds(() -> putPart(rest, OzoneConsts.S3_BUCKET, key, 1, uploadID, payload.length, body));
      assertThat(body.available()).isZero();
    }
    assertContentLength(uploadID, key, 0);
  }

  @Test
  public void testPartUploadRejectsTamperedSignedChunk() throws Exception {
    String keyName = UUID.randomUUID().toString();
    String content = "1234567890abcde";
    String chunkedContent = signedChunkedBody(content).replace(content, "1234567890abXde");
    configureSignedChunks(content.length());

    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);

    assertErrorResponse(S3ErrorTable.SIGNATURE_DOES_NOT_MATCH,
        () -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, chunkedContent));
    assertNoParts(uploadID, keyName);
  }

  @Test
  public void testPartUploadWithValidSignedTrailer() throws Exception {
    String keyName = UUID.randomUUID().toString();
    String content = "1234567890abcde";
    String chunkedContent = signedChunkedBodyWithTrailer(
        content, "x-amz-checksum-crc32c", "qYszzw==");
    configureSignedChunksWithTrailer(content.length());

    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);

    assertSucceeds(() -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, chunkedContent));
    assertContentLength(uploadID, keyName, content.length());
  }

  @Test
  public void testPartUploadRejectsTamperedTrailer() throws Exception {
    String keyName = UUID.randomUUID().toString();
    String content = "1234567890abcde";
    String chunkedContent = signedChunkedBodyWithTrailer(
        content, "x-amz-checksum-crc32c", "sOO8/Q==").replace("sOO8/Q==", "tampered");
    configureSignedChunksWithTrailer(content.length());

    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);

    assertErrorResponse(S3ErrorTable.SIGNATURE_DOES_NOT_MATCH,
        () -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, chunkedContent));
    assertNoParts(uploadID, keyName);
  }

  @Test
  public void testPartUploadRejectsMissingDerivedKeyInSecureMode() throws Exception {
    String keyName = UUID.randomUUID().toString();
    configureSignedChunkHeaders(0);
    rest.getOzoneConfiguration().setBoolean(OzoneConfigKeys.OZONE_SECURITY_ENABLED_KEY, true);

    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);

    assertErrorResponse(S3ErrorTable.INTERNAL_ERROR,
        () -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, signedChunkedBody("")));
    assertNoParts(uploadID, keyName);
  }

  @ParameterizedTest
  @ValueSource(strings = {STREAMING_AWS4_HMAC_SHA256_PAYLOAD, STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER})
  void testPartUploadRejectsUnsupportedOmBeforeOpeningKey(String algorithm) throws Exception {
    String keyName = UUID.randomUUID().toString();
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);
    rest.getOzoneConfiguration().setBoolean(OzoneConfigKeys.OZONE_SECURITY_ENABLED_KEY, true);
    configureSignedChunkHeaders(4);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(algorithm);
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32c");
    doReturn(0L).when(rest).getDatastreamMinLength();
    OzoneClient clientSpy = spy(client);
    ClientProtocol protocol = spy(clientSpy.getProxy());
    when(protocol.getOmVersion()).thenReturn(OzoneManagerVersion.LOOKUP_FILE_REJECTS_OBS);
    doReturn(protocol).when(clientSpy).getProxy();
    rest.setClient(clientSpy);
    // Rebuild the handler chain to use the spied endpoint and client.
    rest.init();
    String chunkedBody = STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER.equals(algorithm)
        ? signedChunkedBodyWithTrailer("data", "x-amz-checksum-crc32c", "AAAAAA==") : signedChunkedBody("data");
    byte[] payload = chunkedBody.getBytes(StandardCharsets.UTF_8);
    when(headers.getHeaderString(HttpHeaders.CONTENT_LENGTH)).thenReturn(String.valueOf(payload.length));
    when(rest.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    rest.queryParamsForTest().set(S3Consts.QueryParams.UPLOAD_ID, uploadID);
    rest.queryParamsForTest().setInt(S3Consts.QueryParams.PART_NUMBER, 1);

    try (MockedStatic<ObjectEndpointStreaming> streaming = mockStatic(ObjectEndpointStreaming.class);
         ByteArrayInputStream body = new ByteArrayInputStream(payload)) {
      long failures = rest.getMetrics().getCreateMultipartKeyFailure();
      long successes = rest.getMetrics().getCreateMultipartKeySuccess();
      assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> rest.put(OzoneConsts.S3_BUCKET, keyName, body));
      assertThat(rest.getMetrics().getCreateMultipartKeyFailure()).isEqualTo(failures + 1);
      assertThat(rest.getMetrics().getCreateMultipartKeySuccess()).isEqualTo(successes);
      assertThat(body.available()).isEqualTo(payload.length);
      verify(protocol).getOmVersion();
      verify(protocol, never()).createMultipartKey(anyString(), anyString(), anyString(), anyLong(), anyInt(),
          anyString(), anyBoolean());
      streaming.verifyNoInteractions();
      assertNoParts(uploadID, keyName);
    }
  }

  private void configureSignedChunks(int contentLength) throws IOException {
    OzoneBucketStub bucket = (OzoneBucketStub) client.getObjectStore()
        .getS3Bucket(OzoneConsts.S3_BUCKET);
    bucket.setDerivedKey(signingKey());
    configureSignedChunkHeaders(contentLength);
  }

  private void configureSignedChunksWithTrailer(int contentLength) throws IOException {
    configureSignedChunks(contentLength);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256))
        .thenReturn(STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER);
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32c");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "1234567890abcde"})
  void testPartUploadWithUnsignedTrailer(String content) throws Exception {
    String keyName = UUID.randomUUID().toString();
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);
    configureUnsignedTrailer(content.length());
    // The empty and multi-chunk bodies match botocore's CRC32 encoding.
    String body = content.isEmpty() ? "0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n"
        : "a\r\n1234567890\r\n5\r\nabcde\r\n0\r\nx-amz-checksum-crc32:HydN+w==\r\n\r\n";

    assertSucceeds(() -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, body));
    assertContentLength(uploadID, keyName, content.length());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "1234567890abcde"})
  void testPartUploadRejectsIncompleteUnsignedTrailer(String content) throws Exception {
    String keyName = UUID.randomUUID().toString();
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);
    configureUnsignedTrailer(content.length());
    String body = (content.isEmpty() ? "" : "f\r\n" + content + "\r\n")
        + "0\r\nx-amz-checksum-crc32:AAAAAA==\r\n";

    assertErrorResponse(S3ErrorTable.INCOMPLETE_BODY,
        () -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, body));
    assertNoParts(uploadID, keyName);
  }

  static Stream<Arguments> checksumTrailers() {
    // Independent checksums of "123456789", computed with AWS CRT and Python hashlib.
    return Stream.of(
        Arguments.of("crc32", "y/Q5Jg=="),
        Arguments.of("crc32c", "4waSgw=="),
        Arguments.of("crc64nvme", "rosUhgp5mIg="),
        Arguments.of("sha1", "98O8HYCOBHMq32eZZczDTKeuNEE="),
        Arguments.of("sha256", "FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU="))
        .flatMap(args -> Stream.of(false, true)
            .map(signed -> Arguments.of(args.get()[0], args.get()[1], signed)));
  }

  @ParameterizedTest
  @MethodSource("checksumTrailers")
  void testPartUploadRejectsWrongTrailerChecksum(String algorithm, String checksum, boolean signed) throws Exception {
    String keyName = UUID.randomUUID().toString();
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);
    String content = "1234567890abcde";
    String header = "x-amz-checksum-" + algorithm;
    configureUnsignedTrailer(content.length());
    if (signed) {
      configureSignedChunksWithTrailer(content.length());
    }
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn(header);
    String body = signed ? signedChunkedBodyWithTrailer(content, header, checksum)
        : "f\r\n" + content + "\r\n0\r\n" + header + ":" + checksum + "\r\n\r\n";

    assertErrorResponse(S3ErrorTable.BAD_DIGEST,
        () -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, body));
    assertNoParts(uploadID, keyName);

    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn("9");
    String validBody = signed ? signedChunkedBodyWithTrailer("123456789", header, checksum)
        : "9\r\n123456789\r\n0\r\n" + header + ":" + checksum + "\r\n\r\n";
    String eTag;
    try (Response response = put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, validBody)) {
      assertThat(response.getStatus()).isEqualTo(200);
      eTag = parseETag(response.getHeaderString(OzoneConsts.ETAG));
    }
    assertContentLength(uploadID, keyName, 9);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn(String.valueOf(content.length()));
    assertErrorResponse(S3ErrorTable.BAD_DIGEST,
        () -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, body));
    assertContentLength(uploadID, keyName, 9);
    assertThat(client.getObjectStore().getS3Bucket(OzoneConsts.S3_BUCKET).listParts(keyName, uploadID, 0, 100)
        .getPartInfoList().get(0).getETag()).isEqualTo(eTag);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testEmptyPartRejectsWrongTrailerChecksum(boolean signed) throws Exception {
    String keyName = UUID.randomUUID().toString();
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, keyName);
    configureUnsignedTrailer(0);
    if (signed) {
      configureSignedChunksWithTrailer(0);
    }
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32");
    String body = signed ? signedChunkedBodyWithTrailer("", "x-amz-checksum-crc32", "y/Q5Jg==")
        : "0\r\nx-amz-checksum-crc32:y/Q5Jg==\r\n\r\n";

    assertErrorResponse(S3ErrorTable.BAD_DIGEST,
        () -> put(rest, OzoneConsts.S3_BUCKET, keyName, 1, uploadID, body));
    assertNoParts(uploadID, keyName);
  }

  private void configureUnsignedTrailer(int contentLength) {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(STREAMING_UNSIGNED_PAYLOAD_TRAILER);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn(String.valueOf(contentLength));
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32");
  }

  private void configureSignedChunkHeaders(int contentLength) {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256))
        .thenReturn(STREAMING_AWS4_HMAC_SHA256_PAYLOAD);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER))
        .thenReturn(String.valueOf(contentLength));
  }

  @Test
  public void testRejectMalformedContentSha256BeforeReadingBody() throws Exception {
    String key = OzoneConsts.KEY;
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, key);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("invalid");
    InputStream body = spy(new ByteArrayInputStream(new byte[] {1}));

    assertErrorResponse(S3ErrorTable.INVALID_ARGUMENT,
        () -> putPart(rest, OzoneConsts.S3_BUCKET, key, 1, uploadID, 1, body));

    verifyNoInteractions(body);
    assertNoParts(uploadID, key);
  }

  @Test
  public void testPartUploadMessageDigestResetDuringException() throws IOException, OS3Exception {
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY);

    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(DigestUtils.sha256Hex("expected"));
    MessageDigest messageDigest = mock(MessageDigest.class);
    when(messageDigest.getAlgorithm()).thenReturn(OzoneConsts.MD5_HASH);
    MessageDigest sha256Digest = mock(MessageDigest.class);
    when(sha256Digest.getAlgorithm()).thenReturn(OzoneConsts.FILE_HASH);
    try (MockedStatic<EndpointBase> endpoint =
        mockStatic(EndpointBase.class, CALLS_REAL_METHODS)) {
      // Add the mocked methods only during part upload
      endpoint.when(EndpointBase::getMD5DigestInstance).thenReturn(messageDigest);
      endpoint.when(EndpointBase::getSha256DigestInstance).thenReturn(sha256Digest);

      String content = "Multipart Upload";
      try (InputStream body = new FailingInputStream(
          content.getBytes(StandardCharsets.UTF_8), 5)) {
        IOException ex = assertThrows(IOException.class,
            () -> putPart(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1,
                uploadID, content.length(), body).close());
        assertEquals("upload interrupted", ex.getMessage());
      }

      // Verify that the message digest is reset so that the instance can be reused for the
      // next request in the same thread
      verify(messageDigest, times(1)).reset();
      verify(sha256Digest, times(1)).reset();
    }
  }

  @Test
  public void testPartUploadNotCommittedOnErrorAfterBodyCopy() throws Exception {
    String uploadID = initiateMultipartUpload(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(DigestUtils.sha256Hex("other"));
    // Content-MD5 is read after copying the body, before the digest checks are registered.
    OutOfMemoryError failure = new OutOfMemoryError("after body copy");
    when(headers.getHeaderString("Content-MD5")).thenThrow(failure);

    assertThatThrownBy(() -> put(rest, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, "Multipart Upload"))
        .isSameAs(failure);
    assertNoParts(uploadID, OzoneConsts.KEY);
  }

  @Test
  public void testPartUploadWithContentMD5() throws Exception {
    String content = "Multipart Upload Part";
    byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);
    byte[] md5Bytes = MessageDigest.getInstance("MD5").digest(contentBytes);
    String md5Base64 = Base64.getEncoder().encodeToString(md5Bytes);

    HttpHeaders headersWithMD5 = mock(HttpHeaders.class);
    when(headersWithMD5.getHeaderString("Content-MD5")).thenReturn(md5Base64);
    when(headersWithMD5.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");
    when(headersWithMD5.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("STANDARD");

    ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder()
        .setHeaders(headersWithMD5)
        .setClient(client)
        .build();

    String uploadID = initiateMultipartUpload(endpoint, OzoneConsts.S3_BUCKET, OzoneConsts.KEY);

    try (Response response = put(endpoint, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, content)) {
      assertNotNull(response.getHeaderString(OzoneConsts.ETAG));
      assertEquals(200, response.getStatus());
    }

    assertContentLength(uploadID, OzoneConsts.KEY, content.length());
  }

  public static Stream<Arguments> wrongContentMD5Provider() throws NoSuchAlgorithmException {
    byte[] wrongContentBytes = "wrong".getBytes(StandardCharsets.UTF_8);
    byte[] wrongMd5Bytes = MessageDigest.getInstance("MD5").digest(wrongContentBytes);
    String wrongMd5Base64 = Base64.getEncoder().encodeToString(wrongMd5Bytes);
    return Stream.of(
        Arguments.arguments(wrongMd5Base64, S3ErrorTable.BAD_DIGEST),
        Arguments.arguments("invalid-base64", S3ErrorTable.INVALID_DIGEST)
    );
  }

  @ParameterizedTest
  @MethodSource("wrongContentMD5Provider")
  public void testPartUploadWithWrongContentMD5(String wrongContentMD5, S3ErrorTable s3Error) throws Exception {
    String content = "Multipart Upload Part";

    HttpHeaders headersWithWrongMD5 = mock(HttpHeaders.class);
    when(headersWithWrongMD5.getHeaderString("Content-MD5")).thenReturn(wrongContentMD5);
    when(headersWithWrongMD5.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");
    when(headersWithWrongMD5.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("STANDARD");

    ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder()
        .setHeaders(headersWithWrongMD5)
        .setClient(client)
        .build();

    String uploadID = initiateMultipartUpload(endpoint, OzoneConsts.S3_BUCKET, OzoneConsts.KEY);

    assertErrorResponse(s3Error,
        () -> put(endpoint, OzoneConsts.S3_BUCKET, OzoneConsts.KEY, 1, uploadID, content));
  }

  private void assertContentLength(String uploadID, String key,
      long contentLength) throws IOException {
    OzoneMultipartUploadPartListParts parts =
        client.getObjectStore().getS3Bucket(OzoneConsts.S3_BUCKET)
            .listParts(key, uploadID, 0, 100);
    assertEquals(1, parts.getPartInfoList().size());
    assertEquals(contentLength,
        parts.getPartInfoList().get(0).getSize());
  }

  private void assertNoParts(String uploadID, String key) throws IOException {
    OzoneMultipartUploadPartListParts parts = client.getObjectStore()
        .getS3Bucket(OzoneConsts.S3_BUCKET)
        .listParts(key, uploadID, 0, 100);
    assertThat(parts.getPartInfoList()).isEmpty();
  }

  private static Response putPart(ObjectEndpoint subject, String bucket,
      String key, int partNumber, String uploadID, long contentLength,
      InputStream body) throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.UPLOAD_ID, uploadID);
    subject.queryParamsForTest().setInt(S3Consts.QueryParams.PART_NUMBER,
        partNumber);
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    when(subject.getHeaders().getHeaderString(HttpHeaders.CONTENT_LENGTH))
        .thenReturn(String.valueOf(contentLength));
    return subject.put(bucket, key, body);
  }
}
