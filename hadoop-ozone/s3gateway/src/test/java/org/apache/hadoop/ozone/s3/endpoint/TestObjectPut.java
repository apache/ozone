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
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.FailingInputStream;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.putDir;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_TAG;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_BUCKET;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.SIGNATURE_DOES_NOT_MATCH;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signatureInfo;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signedChunkedBody;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signedChunkedBodyWithTrailer;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signingKey;
import static org.apache.hadoop.ozone.s3.util.S3Consts.COPY_SOURCE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CUSTOM_METADATA_COPY_DIRECTIVE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CUSTOM_METADATA_HEADER_PREFIX;
import static org.apache.hadoop.ozone.s3.util.S3Consts.DECODED_CONTENT_LENGTH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPIRATION_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STORAGE_CLASS_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_UNSIGNED_PAYLOAD_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_DIRECTIVE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_KEY_LENGTH_LIMIT;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_NUM_LIMIT;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_VALUE_LENGTH_LIMIT;
import static org.apache.hadoop.ozone.s3.util.S3Consts.UNSIGNED_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Utils.parseETag;
import static org.apache.hadoop.ozone.s3.util.S3Utils.urlEncode;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.anyMap;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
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
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MultivaluedHashMap;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.Response;
import javax.xml.bind.DatatypeConverter;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneBucketStub;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneKeyDetails;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.LifecycleExpirationInfo;
import org.apache.hadoop.ozone.s3.HeaderPreprocessor;
import org.apache.hadoop.ozone.s3.MultiDigestInputStream;
import org.apache.hadoop.ozone.s3.SignedChunksInputStream;
import org.apache.hadoop.ozone.s3.UnsignedChunksInputStream;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3StorageType;
import org.apache.http.HttpStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EmptySource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

/**
 * Test put object.
 */
class TestObjectPut {
  private static final String CONTENT = "0123456789";
  private static final String FSO_BUCKET_NAME = "fso-bucket";
  private static final String BUCKET_NAME = "b1";
  private static final String KEY_NAME = "key=value/1";
  private static final String DEST_BUCKET_NAME = "b2";
  private static final String DEST_KEY = "key=value/2";
  private static final String NONEXISTENT_BUCKET = "nonexist";
  private static final String MULTIPART_ETAG = "9b2cf535f27731c974343645a3985328-2";
  private static final Map<String, String> NEW_TAGS = Map.of("tag1", "new");

  private ObjectEndpoint objectEndpoint;
  private HttpHeaders headers;
  private OzoneBucket bucket;
  private OzoneBucket destBucket;
  private OzoneBucket fsoBucket;

  static Stream<Arguments> argumentsForPutObject() {
    ReplicationConfig ratis3 = RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE);
    ECReplicationConfig ec = new ECReplicationConfig("rs-3-2-1024K");
    return Stream.of(
        Arguments.of(0, ratis3),
        Arguments.of(10, ratis3),
        Arguments.of(0, ec),
        Arguments.of(10, ec)
    );
  }

  @BeforeEach
  void setup() throws IOException {
    headers = newMockHttpHeaders();
    objectEndpoint = spy(EndpointBuilder.newObjectEndpointBuilder()
        .setHeaders(headers)
        .setSignatureInfo(signatureInfo())
        .build());

    // Create buckets
    OzoneClient clientStub = objectEndpoint.getClient();
    clientStub.getObjectStore().createS3Bucket(BUCKET_NAME);
    bucket = clientStub.getObjectStore().getS3Bucket(BUCKET_NAME);
    clientStub.getObjectStore().createS3Bucket(DEST_BUCKET_NAME);
    destBucket = clientStub.getObjectStore().getS3Bucket(DEST_BUCKET_NAME);

    String volumeName = objectEndpoint.getOzoneConfiguration().get(OzoneConfigKeys.OZONE_S3_VOLUME_NAME,
        OzoneConfigKeys.OZONE_S3_VOLUME_NAME_DEFAULT);
    OzoneVolume volume = clientStub.getObjectStore().getVolume(volumeName);
    BucketArgs fsoBucketArgs = BucketArgs.newBuilder()
        .setBucketLayout(BucketLayout.FILE_SYSTEM_OPTIMIZED)
        .build();
    volume.createBucket(FSO_BUCKET_NAME, fsoBucketArgs);
    fsoBucket = volume.getBucket(FSO_BUCKET_NAME);
  }

  @ParameterizedTest
  @MethodSource("argumentsForPutObject")
  void testPutObject(int length, ReplicationConfig replication) throws Exception {
    //GIVEN
    final String content = RandomStringUtils.secure().nextAlphanumeric(length);
    bucket.setReplicationConfig(replication);

    //WHEN
    assertSucceeds(() -> putObject(content));

    //THEN
    OzoneKeyDetails keyDetails = assertKeyContent(bucket, KEY_NAME, content);
    assertEquals(content.length(), keyDetails.getDataSize());
    assertEquals(replication, keyDetails.getReplicationConfig());
    assertNotNull(keyDetails.getMetadata());
    assertThat(keyDetails.getMetadata().get(OzoneConsts.ETAG)).isNotEmpty();
    assertThat(keyDetails.getTags()).isEmpty();
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {"abc", "99999999999999999999", "0", "37"})
  void testNonStreamingPutIgnoresDecodedContentLength(String decodedLength) throws Exception {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(UNSIGNED_PAYLOAD);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn(decodedLength);

    assertSucceeds(() -> putObject(CONTENT));

    assertThat(assertKeyContent(bucket, KEY_NAME, CONTENT).getDataSize()).isEqualTo(CONTENT.length());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testRejectMalformedContentSha256BeforeReadingBody(boolean streaming) throws Exception {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("invalid");
    doReturn(streaming).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
    InputStream body = spy(new ByteArrayInputStream(CONTENT.getBytes(StandardCharsets.UTF_8)));
    when(objectEndpoint.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    when(headers.getHeaderString(HttpHeaders.CONTENT_LENGTH)).thenReturn(String.valueOf(CONTENT.length()));

    assertErrorResponse(INVALID_ARGUMENT, () -> objectEndpoint.put(BUCKET_NAME, KEY_NAME, body));

    verifyNoInteractions(body);
    assertKeyWasNotCommitted();
  }

  @ParameterizedTest
  @CsvSource({"false, 0", "false, 32", "false, 64", "true, 0", "true, 32", "true, 64"})
  void testContentSha256(boolean streaming, int uppercaseLength) throws Exception {
    doReturn(streaming).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
    String hash = DatatypeConverter.printHexBinary(
        MessageDigest.getInstance("SHA-256").digest(CONTENT.getBytes(StandardCharsets.UTF_8))).toLowerCase();
    hash = hash.substring(0, uppercaseLength).toUpperCase(Locale.ROOT) + hash.substring(uppercaseLength);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(hash);
    assertSucceeds(() -> putObject(CONTENT));
    assertKeyContent(bucket, KEY_NAME, CONTENT);

    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(StringUtils.repeat('0', 64));
    assertErrorResponse(S3ErrorTable.X_AMZ_CONTENT_SHA256_MISMATCH, () -> putObject(CONTENT));
    assertKeyContent(bucket, KEY_NAME, CONTENT);
  }

  @Test
  public void testPutObjectWithTags() throws Exception {
    when(headers.getHeaderString(TAG_HEADER)).thenReturn("tag1=value1&tag2=value2");

    assertSucceeds(() -> putObject(CONTENT));

    Map<String, String> tags = bucket.getKey(KEY_NAME).getTags();
    assertEquals(2, tags.size());
    assertEquals("value1", tags.get("tag1"));
    assertEquals("value2", tags.get("tag2"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPutObjectExpirationHeader(boolean streaming) throws Exception {
    doReturn(streaming).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
    // OM returns no expiration when no enabled lifecycle Expiration rule applies to the key.
    assertNull(putObject(CONTENT).getHeaderString(EXPIRATION_HEADER));

    ((OzoneBucketStub) bucket).setLifecycleExpiration(
        new LifecycleExpirationInfo(Instant.parse("2026-11-27T00:00:00Z"), "expire logs"));
    // As in AWS S3, the rule ID is URL-encoded.
    assertEquals("expiry-date=\"Fri, 27 Nov 2026 00:00:00 GMT\", rule-id=\"expire%20logs\"",
        putObject(CONTENT).getHeaderString(EXPIRATION_HEADER));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPutObjectOmitsExpirationHeaderForYearAfter9999(boolean streaming) throws Exception {
    doReturn(streaming).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
    // A rule like Days=9999999 is valid, but RFC 1123 dates only have four-digit years: the committed PUT succeeds.
    ((OzoneBucketStub) bucket).setLifecycleExpiration(
        new LifecycleExpirationInfo(Instant.parse("+10000-01-01T00:00:00Z"), "rule1"));
    Response response = putObject(CONTENT);
    assertEquals(HttpStatus.SC_OK, response.getStatus());
    assertNull(response.getHeaderString(EXPIRATION_HEADER));
  }

  static Stream<Arguments> onlyTagKeyCases() {
    return Stream.of(
        Arguments.of("tag1", Map.of("tag1", "")),
        Arguments.of("foo=bar&bar", Map.of("foo", "bar", "bar", ""))
    );
  }

  /**
   * Put Object with {@code x-amz-tagging} header where key with a null value is treated as
   * an empty string value (AWS), e.g. foo=bar&bar, here bar = " ".
   */
  @ParameterizedTest
  @MethodSource("onlyTagKeyCases")
  void testPutObjectWithOnlyTagKey(String tagHeader,
      Map<String, String> expectedTags) throws Exception {
    when(headers.getHeaderString(TAG_HEADER)).thenReturn(tagHeader);

    assertSucceeds(() -> putObject(CONTENT));

    assertThat(bucket.getKey(KEY_NAME).getTags())
        .containsExactlyInAnyOrderEntriesOf(expectedTags);
  }

  @Test
  public void testPutObjectWithDuplicateTagKey() {
    when(headers.getHeaderString(TAG_HEADER)).thenReturn("tag1=value1&tag1=value2");

    OS3Exception ex = assertErrorResponse(INVALID_TAG, () -> putObject(CONTENT));
    assertThat(ex.getErrorMessage()).contains("There are tags with duplicate tag keys");
  }

  @Test
  public void testPutObjectWithLongTagKey() {
    String longTagKey = StringUtils.repeat('k', TAG_KEY_LENGTH_LIMIT + 1);
    when(headers.getHeaderString(TAG_HEADER)).thenReturn(longTagKey + "=value1");

    OS3Exception ex = assertErrorResponse(INVALID_TAG, () -> putObject(CONTENT));
    assertThat(ex.getErrorMessage()).contains("The tag key exceeds the maximum length");
  }

  @Test
  public void testPutObjectWithLongTagValue() {
    String longTagValue = StringUtils.repeat('v', TAG_VALUE_LENGTH_LIMIT + 1);
    when(headers.getHeaderString(TAG_HEADER)).thenReturn("tag1=" + longTagValue);

    OS3Exception ex = assertErrorResponse(INVALID_TAG, () -> putObject(CONTENT));
    assertThat(ex.getErrorMessage()).contains("The tag value exceeds the maximum length");
  }

  @Test
  public void testPutObjectWithTooManyTags() {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < TAG_NUM_LIMIT + 1; i++) {
      sb.append(String.format("tag%d=value%d", i, i));
      if (i < TAG_NUM_LIMIT) {
        sb.append('&');
      }
    }
    when(headers.getHeaderString(TAG_HEADER)).thenReturn(sb.toString());

    OS3Exception ex = assertErrorResponse(INVALID_TAG, () -> putObject(CONTENT));
    assertThat(ex.getErrorMessage()).contains("exceeded the maximum number of tags");
  }

  @Test
  void testPutObjectWithValidSignedChunks() throws Exception {
    configureSignedChunks(CONTENT.length());

    assertSucceeds(() -> putObject(signedChunkedBody(CONTENT)));

    OzoneKeyDetails keyDetails = assertKeyContent(bucket, KEY_NAME, CONTENT);
    assertNotNull(keyDetails.getMetadata());
    assertThat(keyDetails.getMetadata().get(OzoneConsts.ETAG)).isNotEmpty();
    assertThat(keyDetails.getDataSize()).isEqualTo(CONTENT.length());
  }

  @ParameterizedTest
  @EmptySource
  @ValueSource(strings = CONTENT)
  void testPutObjectWithValidSignedChunksAndTrailer(String content) throws Exception {
    configureSignedChunksWithTrailer(content.length());

    assertSucceeds(() -> putObject(signedChunkedBodyWithTrailer(
        content, "x-amz-checksum-crc32c", content.isEmpty() ? "AAAAAA==" : "KAwGng==")));

    assertThat(assertKeyContent(bucket, KEY_NAME, content).getDataSize()).isEqualTo(content.length());
  }

  @ParameterizedTest
  @EmptySource
  @ValueSource(strings = CONTENT)
  void testPutObjectRejectsTamperedTrailer(String content) {
    configureSignedChunksWithTrailer(content.length());
    String body = signedChunkedBodyWithTrailer(content, "x-amz-checksum-crc32c", "sOO8/Q==")
        .replace("sOO8/Q==", "tampered");

    assertErrorResponse(SIGNATURE_DOES_NOT_MATCH, () -> putObject(body));
    assertKeyWasNotCommitted();
  }

  @Test
  void testPutObjectRejectsMissingTrailerFinalChunk() {
    configureSignedChunksWithTrailer(CONTENT.length());
    String body = withoutFinalChunk(signedChunkedBody(CONTENT));

    OS3Exception ex = assertErrorResponse(S3ErrorTable.INCOMPLETE_BODY,
        () -> putObject(body));
    assertThat(ex.getErrorMessage()).contains("Chunked stream ended before completion");
    assertKeyWasNotCommitted();
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {" ", "\t"})
  void testPutObjectRejectsMissingTrailerHeader(String trailerHeader) {
    ((OzoneBucketStub) bucket).setDerivedKey(signingKey());
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256))
        .thenReturn(STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn("0");
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn(trailerHeader);

    assertErrorResponse(S3ErrorTable.INVALID_ARGUMENT,
        () -> putObject(signedChunkedBodyWithTrailer("", "x-amz-checksum-crc32c", "sOO8/Q==")));
    assertKeyWasNotCommitted();
  }

  @ParameterizedTest
  @ValueSource(strings = {"x-amz-meta-test", "x-amz-checksum-crc32c,x-amz-checksum-sha256", "NONE"})
  void testPutObjectRejectsUnsupportedTrailerHeader(String trailerHeader) {
    configureSignedChunksWithTrailer(CONTENT.length());
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn(trailerHeader);

    assertErrorResponse(S3ErrorTable.INVALID_REQUEST,
        () -> putObject(signedChunkedBodyWithTrailer(CONTENT, "x-amz-checksum-crc32c", "sOO8/Q==")));
    assertKeyWasNotCommitted();
  }

  @Test
  void testPutObjectRejectsTamperedSignedChunk() {
    configureSignedChunks(CONTENT.length());

    assertErrorResponse(SIGNATURE_DOES_NOT_MATCH,
        () -> putObject(signedChunkedBody(CONTENT).replace(CONTENT, "1123456789")));

    assertKeyWasNotCommitted();
  }

  @Test
  void testPutObjectRejectsTamperedFinalChunkSignature() {
    configureSignedChunks(CONTENT.length());

    assertErrorResponse(SIGNATURE_DOES_NOT_MATCH,
        () -> putObject(tamperFinalSignature(signedChunkedBody(CONTENT))));

    assertKeyWasNotCommitted();
  }

  @Test
  void testPutObjectRejectsMissingFinalChunk() {
    configureSignedChunks(CONTENT.length());

    OS3Exception ex = assertErrorResponse(S3ErrorTable.INCOMPLETE_BODY,
        () -> putObject(withoutFinalChunk(signedChunkedBody(CONTENT))));
    assertThat(ex.getErrorMessage()).contains("Chunked stream ended before completion");
    assertKeyWasNotCommitted();
  }

  @Test
  void testPutObjectVerifiesEmptyFinalChunk() throws Exception {
    configureSignedChunks(0);

    assertSucceeds(() -> putObject(signedChunkedBody("")));

    assertKeyContent(bucket, KEY_NAME, "");
  }

  @Test
  void testPutObjectRejectsTamperedEmptyFinalChunkSignature() {
    configureSignedChunks(0);

    assertErrorResponse(SIGNATURE_DOES_NOT_MATCH,
        () -> putObject(tamperFinalSignature(signedChunkedBody(""))));

    assertKeyWasNotCommitted();
  }

  @Test
  void testPutObjectRejectsMissingDerivedKeyInSecureMode() {
    objectEndpoint.getOzoneConfiguration().setBoolean(OzoneConfigKeys.OZONE_SECURITY_ENABLED_KEY, true);
    configureSignedChunkHeaders(0);

    assertErrorResponse(S3ErrorTable.INTERNAL_ERROR, () -> putObject(signedChunkedBody("")));

    assertKeyWasNotCommitted();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPutObjectRejectsUnsupportedOmBeforeOpeningKey(boolean datastream) throws Exception {
    objectEndpoint.getOzoneConfiguration().setBoolean(OzoneConfigKeys.OZONE_SECURITY_ENABLED_KEY, true);
    configureSignedChunkHeaders(CONTENT.length());
    doReturn(datastream).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
    OzoneClient client = spy(objectEndpoint.getClient());
    ClientProtocol protocol = spy(client.getProxy());
    when(protocol.getOmVersion()).thenReturn(OzoneManagerVersion.LOOKUP_FILE_REJECTS_OBS);
    doReturn(protocol).when(client).getProxy();
    objectEndpoint.setClient(client);
    // Rebuild the handler chain to use the spied endpoint and client.
    objectEndpoint.init();
    byte[] payload = signedChunkedBody(CONTENT).getBytes(StandardCharsets.UTF_8);
    when(headers.getHeaderString(HttpHeaders.CONTENT_LENGTH)).thenReturn(String.valueOf(payload.length));
    when(objectEndpoint.getContext().getMethod()).thenReturn(HttpMethod.PUT);

    try (MockedStatic<ObjectEndpointStreaming> streaming = mockStatic(ObjectEndpointStreaming.class);
         ByteArrayInputStream body = new ByteArrayInputStream(payload)) {
      assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> objectEndpoint.put(BUCKET_NAME, KEY_NAME, body));
      assertThat(body.available()).isEqualTo(payload.length);
      verify(protocol).getOmVersion();
      verify(protocol, never()).createKey(anyString(), anyString(), anyString(), anyLong(), any(), anyMap(), anyMap(),
          anyBoolean());
      streaming.verifyNoInteractions();
      assertKeyWasNotCommitted();
    }
  }

  @Test
  void testPutObjectRejectsInvalidSignedChunkTerminator() {
    configureSignedChunks(CONTENT.length());
    String body = signedChunkedBody(CONTENT)
        .replace(CONTENT + "\r\n", CONTENT + "\n\n");

    OS3Exception ex = assertErrorResponse(S3ErrorTable.INVALID_REQUEST, () -> putObject(body));
    assertThat(ex.getErrorMessage()).contains("Invalid chunk data terminator");
    assertKeyWasNotCommitted();
  }

  @Test
  void testPutObjectRejectsMissingFinalChunkTerminator() {
    configureSignedChunks(CONTENT.length());
    String completeBody = signedChunkedBody(CONTENT);
    String body = completeBody.substring(0, completeBody.length() - 2);

    OS3Exception ex = assertErrorResponse(S3ErrorTable.INCOMPLETE_BODY, () -> putObject(body));
    assertThat(ex.getErrorMessage()).contains("Chunked stream ended before completion");
    assertKeyWasNotCommitted();
  }

  @Test
  void testPutObjectRejectsDecodedLengthEndingMidChunk() {
    configureSignedChunks(CONTENT.length() - 1);

    OS3Exception ex = assertErrorResponse(S3ErrorTable.INVALID_REQUEST,
        () -> putObject(signedChunkedBody(CONTENT)));
    assertThat(ex.getErrorMessage()).contains("Decoded content length ended before the chunked stream");
    assertKeyWasNotCommitted();
  }

  static Stream<Arguments> payloadClassificationCases() {
    return Stream.of(
        Arguments.of(STREAMING_AWS4_HMAC_SHA256_PAYLOAD, SignedChunksInputStream.class, false, true),
        Arguments.of(STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER, SignedChunksInputStream.class, false, true),
        Arguments.of(STREAMING_UNSIGNED_PAYLOAD_TRAILER, UnsignedChunksInputStream.class, false, false),
        Arguments.of("STREAMING-FUTURE-PAYLOAD", SignedChunksInputStream.class, false, false),
        Arguments.of("STREAMING", SignedChunksInputStream.class, false, false),
        Arguments.of("STREAMING-AWS4-HMAC-SHA256-PAYLOAD ", SignedChunksInputStream.class, false, false),
        Arguments.of(UNSIGNED_PAYLOAD, ByteArrayInputStream.class, false, false),
        Arguments.of("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ByteArrayInputStream.class, true, false));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "not-a-hash", "streaming-AWS4-HMAC-SHA256-PAYLOAD",
      " STREAMING-AWS4-HMAC-SHA256-PAYLOAD"})
  void testPayloadClassificationRejectsMalformedHash(String header) {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(header);
    for (boolean headerAuth : new boolean[]{true, false}) {
      objectEndpoint.setSignatureInfo(signatureInfo(headerAuth));
      ByteArrayInputStream body = new ByteArrayInputStream(new byte[0]);
      assertErrorResponse(INVALID_ARGUMENT,
          () -> objectEndpoint.getS3ChunkInputStreamInfo(body, 99, "37", KEY_NAME));
    }
  }

  @ParameterizedTest
  @MethodSource("payloadClassificationCases")
  void testPayloadClassification(String header, Class<? extends InputStream> streamType, boolean sha256,
      boolean hmacSignedStreaming) throws Exception {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(header);
    if (STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER.equals(header)
        || STREAMING_UNSIGNED_PAYLOAD_TRAILER.equals(header)) {
      when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32c");
    }
    for (boolean headerAuth : new boolean[]{true, false}) {
      objectEndpoint.setSignatureInfo(signatureInfo(headerAuth));
      try (ByteArrayInputStream body = new ByteArrayInputStream(new byte[0])) {
        EndpointBase.S3ChunkInputStreamInfo info = objectEndpoint.getS3ChunkInputStreamInfo(body, 99, "37", KEY_NAME);
        try (MultiDigestInputStream stream = info.getMultiDigestInputStream()) {
          assertThat(stream.getWrappedStream()).isInstanceOf(streamType);
          if (streamType == ByteArrayInputStream.class) {
            assertThat(stream.getWrappedStream()).isSameAs(body);
            assertThat(info.getEffectiveLength()).isEqualTo(99);
          } else {
            assertThat(info.getEffectiveLength()).isEqualTo(37);
          }
          assertThat(stream.getMessageDigest(OzoneConsts.MD5_HASH)).isNotNull();
          assertThat(stream.getMessageDigest(OzoneConsts.FILE_HASH) != null).isEqualTo(sha256);
          assertThat(info.isChunkSignatureVerificationRequired()).isEqualTo(headerAuth && hmacSignedStreaming);
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD,
      STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD_TRAILER})
  void testPutObjectRejectsEcdsaStreamingPayload(String header) throws Exception {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(header);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn(String.valueOf(CONTENT.length()));

    OS3Exception ex = assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> putObject(signedChunkedBody(CONTENT)));
    assertThat(ex.getErrorMessage()).contains("ECDSA streaming payload signatures are not supported");
    assertKeyWasNotCommitted();
  }

  @ParameterizedTest
  @ValueSource(strings = {STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD,
      STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD_TRAILER})
  void testEcdsaStreamingRejectedBeforeReadingBody(String header) {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(header);
    for (boolean headerAuth : new boolean[]{true, false}) {
      objectEndpoint.setSignatureInfo(signatureInfo(headerAuth));
      for (boolean opensKey : new boolean[]{true, false}) {
        ByteArrayInputStream body = new ByteArrayInputStream(new byte[]{1});
        OS3Exception ex = assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED,
            () -> objectEndpoint.getS3ChunkInputStreamInfo(body, 1, null, KEY_NAME, opensKey));
        assertThat(ex.getErrorMessage()).contains("ECDSA streaming payload signatures are not supported");
        assertThat(body.available()).isEqualTo(1);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testHmacTrailerValidationOrder(boolean headerAuth) {
    objectEndpoint.setSignatureInfo(signatureInfo(headerAuth));
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER);
    ByteArrayInputStream body = new ByteArrayInputStream(new byte[0]);

    OS3Exception missingLength = assertErrorResponse(INVALID_ARGUMENT,
        () -> objectEndpoint.getS3ChunkInputStreamInfo(body, 0, null, KEY_NAME));
    assertThat(missingLength.getErrorMessage()).contains(DECODED_CONTENT_LENGTH_HEADER);

    OS3Exception missingTrailer = assertErrorResponse(INVALID_ARGUMENT,
        () -> objectEndpoint.getS3ChunkInputStreamInfo(body, 0, "0", KEY_NAME));
    assertThat(missingTrailer.getErrorMessage()).contains(X_AMZ_TRAILER);

    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("unsupported-checksum");
    assertErrorResponse(INVALID_REQUEST, () -> objectEndpoint.getS3ChunkInputStreamInfo(body, 0, "0", KEY_NAME));
  }

  @Test
  void testMissingPayloadHeader() throws Exception {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(null);
    try (ByteArrayInputStream body = new ByteArrayInputStream(new byte[0])) {
      OS3Exception missingHeader = assertErrorResponse(INVALID_ARGUMENT,
          () -> objectEndpoint.getS3ChunkInputStreamInfo(body, 99, null, KEY_NAME));
      assertThat(missingHeader.getErrorMessage()).contains(X_AMZ_CONTENT_SHA256);

      objectEndpoint.setSignatureInfo(signatureInfo(false));
      EndpointBase.S3ChunkInputStreamInfo info = objectEndpoint.getS3ChunkInputStreamInfo(body, 99, null, KEY_NAME);
      try (MultiDigestInputStream stream = info.getMultiDigestInputStream()) {
        assertThat(stream.getWrappedStream()).isSameAs(body);
        assertThat(info.getEffectiveLength()).isEqualTo(99);
        assertThat(stream.getAllDigests()).containsOnlyKeys(OzoneConsts.MD5_HASH);
        assertThat(info.isChunkSignatureVerificationRequired()).isFalse();
      }
    }
  }

  @Test
  public void testPutObjectMessageDigestResetDuringException() {
    MessageDigest messageDigest = mock(MessageDigest.class);
    try (MockedStatic<EndpointBase> endpoint =
        mockStatic(EndpointBase.class, CALLS_REAL_METHODS)) {
      // For example, EOFException during put-object due to client cancelling the operation before it completes
      when(messageDigest.getAlgorithm()).thenReturn(OzoneConsts.MD5_HASH);
      endpoint.when(EndpointBase::getMD5DigestInstance).thenReturn(messageDigest);
      setPutRequestLength(CONTENT.length());

      IOException ex = assertThrows(IOException.class,
          () -> objectEndpoint.put(BUCKET_NAME, KEY_NAME,
              new FailingInputStream(CONTENT.getBytes(StandardCharsets.UTF_8), 5)).close());
      assertEquals("upload interrupted", ex.getMessage());
      assertThrows(IOException.class, () -> bucket.getKey(KEY_NAME));

      // Verify that the message digest is reset so that the instance can be reused for the
      // next request in the same thread
      verify(messageDigest, times(1)).reset();
    }
  }

  @Test
  void testCopyObject() throws Exception {
    // Put object in to source bucket

    // Add some custom metadata
    Map<String, String> customMetadata = Map.of(
        "custom-key-1", "custom-value-1",
        "custom-key-2", "custom-value-2");
    MultivaluedMap<String, String> metadataHeaders = new MultivaluedHashMap<>();
    customMetadata.forEach((k, v) -> metadataHeaders.putSingle(CUSTOM_METADATA_HEADER_PREFIX + k, v));
    when(headers.getRequestHeaders()).thenReturn(metadataHeaders);
    // Add COPY metadata directive (default)
    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER)).thenReturn("COPY");

    assertSucceeds(() -> putObject(CONTENT));

    OzoneKeyDetails keyDetails = assertKeyContent(bucket, KEY_NAME, CONTENT);
    assertNotNull(keyDetails.getMetadata());
    String sourceETag = keyDetails.getMetadata().get(OzoneConsts.ETAG);
    assertThat(sourceETag).isNotEmpty();
    assertThat(keyDetails.getMetadata()).containsAllEntriesOf(customMetadata);

    // This will be ignored since the copy directive is COPY
    metadataHeaders.putSingle(CUSTOM_METADATA_HEADER_PREFIX + "custom-key-3", "custom-value-3");

    // Add copy header, and then call put
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));

    // Check destination key and response
    OzoneKeyDetails destKeyDetails = assertKeyContent(destBucket, DEST_KEY, CONTENT);
    keyDetails = bucket.getKey(KEY_NAME);
    // Source key eTag should remain unchanged and the dest key should have
    // the same Etag since the key content is the same
    assertEquals(sourceETag, keyDetails.getMetadata().get(OzoneConsts.ETAG));
    assertEquals(sourceETag, destKeyDetails.getMetadata().get(OzoneConsts.ETAG));
    assertThat(destKeyDetails.getMetadata())
        .containsAllEntriesOf(customMetadata)
        .doesNotContainKey("custom-key-3");

    // Now use REPLACE metadata directive (default) and remove some custom metadata used in the source key
    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER)).thenReturn("REPLACE");
    metadataHeaders.remove(CUSTOM_METADATA_HEADER_PREFIX + "custom-key-1");
    metadataHeaders.remove(CUSTOM_METADATA_HEADER_PREFIX + "custom-key-2");

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));

    destKeyDetails = assertKeyContent(destBucket, DEST_KEY, CONTENT);
    assertNotNull(keyDetails.getMetadata());
    // Source key eTag should remain unchanged and the dest key should have
    // the same Etag since the key content is the same
    assertEquals(sourceETag, keyDetails.getMetadata().get(OzoneConsts.ETAG));
    assertEquals(sourceETag, destKeyDetails.getMetadata().get(OzoneConsts.ETAG));
    assertThat(destKeyDetails.getMetadata())
        .doesNotContainKeys("custom-key-1", "custom-key-2")
        .containsEntry("custom-key-3", "custom-value-3");


    // wrong copy metadata directive
    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER)).thenReturn("INVALID");
    OS3Exception e = assertErrorResponse(INVALID_ARGUMENT,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertThat(e.getErrorMessage()).contains("The metadata copy directive specified is invalid");

    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER)).thenReturn("COPY");

    // source and dest same
    e = assertErrorResponse(INVALID_REQUEST, () -> putObject(CONTENT));
    assertThat(e.getErrorMessage()).contains("This copy request is illegal");

    // source bucket not found
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        NONEXISTENT_BUCKET + "/"  + urlEncode(KEY_NAME));
    assertErrorResponse(NO_SUCH_BUCKET,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));

    // dest bucket not found
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    assertErrorResponse(NO_SUCH_BUCKET,
        () -> put(objectEndpoint, NONEXISTENT_BUCKET, DEST_KEY, CONTENT));

    //Both source and dest bucket not found
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        NONEXISTENT_BUCKET + "/" + urlEncode(KEY_NAME));
    assertErrorResponse(NO_SUCH_BUCKET,
        () -> put(objectEndpoint, NONEXISTENT_BUCKET, DEST_KEY, CONTENT));

    // source key not found
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(NONEXISTENT_BUCKET));
    assertErrorResponse(NO_SUCH_BUCKET,
        () -> put(objectEndpoint, "nonexistent", KEY_NAME, CONTENT));
  }

  @ParameterizedTest
  @ValueSource(strings = {S3Consts.COPY_SOURCE_IF_MATCH, S3Consts.IF_MATCH_HEADER})
  void testCopyObjectToSelfWithMismatchedETag(String header) throws Exception {
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("REDUCED_REDUNDANCY");
    assertSucceeds(() -> putObject(CONTENT));
    OzoneKeyDetails original = bucket.getKey(KEY_NAME);

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("STANDARD");
    when(headers.getHeaderString(header)).thenReturn("\"different-etag\"");
    assertErrorResponse(S3ErrorTable.PRECOND_FAILED, () -> putObject(CONTENT));

    OzoneKeyDetails current = assertKeyContent(bucket, KEY_NAME, CONTENT);
    assertThat(current.getGeneration()).isNotNull().isEqualTo(original.getGeneration());
    assertEquals(S3StorageType.REDUCED_REDUNDANCY.getReplicationConfig(), current.getReplicationConfig());
  }

  @Test
  void testCopyObjectToSelfWithMetadataReplace() throws Exception {
    // Put the source object with some custom metadata.
    Map<String, String> sourceMetadata = Map.of(
        "custom-key-1", "custom-value-1",
        "custom-key-2", "custom-value-2");
    MultivaluedMap<String, String> metadataHeaders = new MultivaluedHashMap<>();
    sourceMetadata.forEach((k, v) -> metadataHeaders.putSingle(CUSTOM_METADATA_HEADER_PREFIX + k, v));
    when(headers.getRequestHeaders()).thenReturn(metadataHeaders);
    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER)).thenReturn("COPY");
    assertSucceeds(() -> putObject(CONTENT));
    assertThat(bucket.getKey(KEY_NAME).getMetadata()).containsAllEntriesOf(sourceMetadata);

    // Copy the object onto itself with x-amz-metadata-directive: REPLACE and a
    // new metadata set. AWS allows this as an in-place metadata update.
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER)).thenReturn("REPLACE");
    metadataHeaders.clear();
    metadataHeaders.putSingle(CUSTOM_METADATA_HEADER_PREFIX + "custom-key-3", "custom-value-3");

    assertSucceeds(() -> putObject(CONTENT));

    OzoneKeyDetails keyDetails = assertKeyContent(bucket, KEY_NAME, CONTENT);
    assertThat(keyDetails.getMetadata())
        .containsEntry("custom-key-3", "custom-value-3")
        .doesNotContainKeys("custom-key-1", "custom-key-2");
  }

  @ParameterizedTest
  @CsvSource({"STANDARD, false", "STANDARD, true", "STANDARD_IA, true"})
  void testCopyObjectToSelfChangesStorageClass(String storageClass, boolean datastream) throws Exception {
    MultivaluedMap<String, String> metadataHeaders = new MultivaluedHashMap<>();
    metadataHeaders.putSingle(CUSTOM_METADATA_HEADER_PREFIX + "custom-key", "custom-value");
    when(headers.getRequestHeaders()).thenReturn(metadataHeaders);
    when(headers.getHeaderString(TAG_HEADER)).thenReturn("tag1=value1");
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("REDUCED_REDUNDANCY");
    assertSucceeds(() -> putObject(CONTENT));
    OzoneKeyDetails source = bucket.getKey(KEY_NAME);
    assertEquals(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE), source.getReplicationConfig());

    metadataHeaders.clear();
    when(headers.getHeaderString(TAG_HEADER)).thenReturn(null);
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn(storageClass);
    enableDatastream(datastream);
    assertSucceeds(() -> putObject(CONTENT));

    OzoneKeyDetails copied = assertKeyContent(bucket, KEY_NAME, CONTENT);
    assertEquals(S3StorageType.valueOf(storageClass).getReplicationConfig(), copied.getReplicationConfig());
    assertEquals(source.getMetadata(), copied.getMetadata());
    assertEquals(source.getTags(), copied.getTags());
  }

  @Test
  void testCopyObjectToSelfUsesNewContentAfterConcurrentPut() throws Exception {
    OzoneKeyDetails source = putSelfCopySource();
    assertSucceeds(() -> putObject("new"));
    copyFromSnapshot(source);

    assertSucceeds(() -> putObject(CONTENT));

    OzoneKeyDetails copied = assertKeyContent(bucket, KEY_NAME, "new");
    assertEquals(S3StorageType.STANDARD.getReplicationConfig(), copied.getReplicationConfig());
  }

  @Test
  void testCopyObjectToSelfRechecksSourceIfMatch() throws Exception {
    OzoneKeyDetails source = putSelfCopySource();
    String etag = source.getMetadata().get(OzoneConsts.ETAG);
    assertSucceeds(() -> putObject("new"));
    ClientProtocol protocol = copyFromSnapshot(source);
    when(headers.getHeaderString(S3Consts.COPY_SOURCE_IF_MATCH)).thenReturn(etag);

    assertErrorResponse(S3ErrorTable.PRECOND_FAILED, () -> putObject(CONTENT));
    verify(protocol, times(2)).getKeyDetails(any(), any(), any());

    OzoneKeyDetails current = assertKeyContent(bucket, KEY_NAME, "new");
    assertThat(current.getMetadata().get(OzoneConsts.ETAG)).isNotEqualTo(etag);
    assertEquals(S3StorageType.REDUCED_REDUNDANCY.getReplicationConfig(), current.getReplicationConfig());
  }

  @Test
  void testCopyObjectToSelfKeepsTagsChangedDuringStreaming() throws Exception {
    OzoneKeyDetails source = putSelfCopySource();
    changeTagsDuringCopy(source);
    copyFromSnapshot(source);
    doReturn(true).when(objectEndpoint).isDatastreamEnabled();

    assertSucceeds(() -> putObject(CONTENT));

    OzoneKeyDetails copied = assertKeyContent(bucket, KEY_NAME, CONTENT);
    assertEquals(NEW_TAGS, copied.getTags());
    assertEquals(S3StorageType.STANDARD.getReplicationConfig(), copied.getReplicationConfig());
  }

  @Test
  void testCopyObjectToSelfDoesNotRecreateDeletedKey() throws Exception {
    OzoneKeyDetails source = putSelfCopySource();
    bucket.deleteKey(KEY_NAME);
    ClientProtocol protocol = copyFromSnapshot(source);

    assertErrorResponse(S3ErrorTable.NO_SUCH_KEY, () -> putObject(CONTENT));
    verify(protocol, times(2)).getKeyDetails(any(), any(), any());
    assertThrows(OMException.class, () -> bucket.getKey(KEY_NAME));
  }

  @Test
  void testCopyObjectToSelfIfMatchFailsOnConcurrentPut() throws Exception {
    OzoneKeyDetails source = putSelfCopySource();
    assertSucceeds(() -> putObject("new"));
    copyFromSnapshot(source);
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn("*");

    assertErrorResponse(S3ErrorTable.CONDITIONAL_REQUEST_CONFLICT, () -> putObject(CONTENT));
    assertKeyContent(bucket, KEY_NAME, "new");
  }

  @Test
  void testCopyObjectToSelfIfNoneMatchFailsOnConcurrentTagging() throws Exception {
    OzoneKeyDetails source = putSelfCopySource();
    changeTagsDuringCopy(source);
    copyFromSnapshot(source);
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn(null);
    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER)).thenReturn("REPLACE");
    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn("\"different-etag\"");

    assertErrorResponse(S3ErrorTable.CONDITIONAL_REQUEST_CONFLICT, () -> putObject(CONTENT));
    assertEquals(NEW_TAGS, assertKeyContent(bucket, KEY_NAME, CONTENT).getTags());
  }

  @Test
  void testCopyObjectToSelfFailsAfterRepeatedChanges() throws Exception {
    OzoneKeyDetails source = putSelfCopySource();
    bucket.putObjectTagging(KEY_NAME, NEW_TAGS);
    ClientProtocol protocol = copyFromSnapshot(source);
    doReturn(source).when(protocol).getKeyDetails(any(), any(), any());

    assertErrorResponse(S3ErrorTable.CONDITIONAL_REQUEST_CONFLICT, () -> putObject(CONTENT));

    verify(protocol, times(3)).getKeyDetails(any(), any(), any());
    assertEquals(NEW_TAGS, assertKeyContent(bucket, KEY_NAME, CONTENT).getTags());
  }

  private OzoneKeyDetails putSelfCopySource() throws IOException {
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("REDUCED_REDUNDANCY");
    assertSucceeds(() -> putObject(CONTENT));
    // Capture the original bytes before another write changes the stub's backing map.
    OzoneKeyDetails source = spy(bucket.getKey(KEY_NAME));
    doReturn(source.getContent()).when(source).getContent();
    return source;
  }

  private ClientProtocol copyFromSnapshot(OzoneKeyDetails source) throws IOException {
    enableDatastream(false);
    ClientProtocol protocol = spy(objectEndpoint.getClientProtocol());
    doReturn(protocol).when(objectEndpoint).getClientProtocol();
    doReturn(source).doCallRealMethod().when(protocol).getKeyDetails(any(), any(), any());
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("STANDARD");
    return protocol;
  }

  private void changeTagsDuringCopy(OzoneKeyDetails source) throws IOException {
    OzoneInputStream input = spy(source.getContent());
    doAnswer(invocation -> {
      // The first read happens after the destination has been opened.
      bucket.putObjectTagging(KEY_NAME, NEW_TAGS);
      return invocation.callRealMethod();
    }).doCallRealMethod().when(input).read(any(byte[].class), anyInt(), anyInt());
    doReturn(input).when(source).getContent();
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = MULTIPART_ETAG)
  void testCopyObjectToSelfComputesETag(String sourceETag) throws Exception {
    createSourceKeyWithETag(KEY_NAME, sourceETag);
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("REDUCED_REDUNDANCY");

    assertSucceeds(() -> putObject(CONTENT));

    assertEquals(contentMd5Hex(), assertKeyContent(bucket, KEY_NAME, CONTENT).getMetadata().get(OzoneConsts.ETAG));
  }

  @Test
  void testCopyObjectToSelfWithWriteConditions() throws Exception {
    String etag = putObject(CONTENT).getHeaderString(HttpHeaders.ETAG);
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("REDUCED_REDUNDANCY");

    for (String ifMatch : new String[] {etag, "*"}) {
      when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(ifMatch);
      assertSucceeds(() -> putObject(CONTENT));
    }

    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(null);
    for (String ifNoneMatch : new String[] {etag, "*"}) {
      when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn(ifNoneMatch);
      assertErrorResponse(S3ErrorTable.PRECOND_FAILED, () -> putObject(CONTENT));
    }
    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn("\"different-etag\"");
    assertSucceeds(() -> putObject(CONTENT));

    // Same as for other writes, If-Match does not match an object without an ETag.
    createSourceKeyWithETag(KEY_NAME, null);
    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn(null);
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn("*");
    assertErrorResponse(S3ErrorTable.PRECOND_FAILED, () -> putObject(CONTENT));
  }

  @Test
  void testCopyObjectToSelfWithoutMetadataReplaceRejected() throws Exception {
    // Seed the source object.
    assertSucceeds(() -> putObject(CONTENT));

    // Self-copy without x-amz-metadata-directive: REPLACE (and no storage-class
    // change) is not a real update, so it stays InvalidRequest.
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));

    assertErrorResponse(INVALID_REQUEST, () -> putObject(CONTENT));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "COPY"})
  void testCopyDoesNotRetainCompletedMultipartUploadMetadata(String directive) throws Exception {
    Map<String, String> metadata = new HashMap<>();
    metadata.put("ozone-s3-internal-multipart-upload-id", "upload-id");
    metadata.put("ozone-s3-internal-multipart-parts", "parts-hash");
    metadata.put(EndpointBase.ETAG_CUSTOM, "user-etag");
    metadata.put("custom-key", "custom-value");
    try (OutputStream out = bucket.createKey(KEY_NAME, CONTENT.length(),
        RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE), metadata)) {
      out.write(CONTENT.getBytes(StandardCharsets.UTF_8));
    }
    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER)).thenReturn(directive);
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));

    Map<String, String> copied = destBucket.getKey(DEST_KEY).getMetadata();
    assertThat(copied).doesNotContainKeys("ozone-s3-internal-multipart-upload-id", "ozone-s3-internal-multipart-parts");
    assertEquals("user-etag", copied.get(EndpointBase.ETAG_CUSTOM));
    assertEquals("custom-value", copied.get("custom-key"));
    assertThat(bucket.getKey(KEY_NAME).getMetadata()).containsAllEntriesOf(metadata);
  }

  @Test
  void testContentTypeStoredAndCopied() throws Exception {
    // PUT with an explicit Content-Type (preserved by HeaderPreprocessor).
    when(headers.getHeaderString(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE))
        .thenReturn("audio/mpeg");

    assertSucceeds(() -> putObject(CONTENT));
    OzoneKeyDetails source = bucket.getKey(KEY_NAME);
    assertEquals("audio/mpeg",
        source.getMetadata().get(HttpHeaders.CONTENT_TYPE));

    // COPY directive: destination keeps the source Content-Type, ignoring the
    // Content-Type on the copy request.
    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER))
        .thenReturn("COPY");
    when(headers.getHeaderString(COPY_SOURCE_HEADER))
        .thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE))
        .thenReturn("text/plain");

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertEquals("audio/mpeg",
        destBucket.getKey(DEST_KEY).getMetadata().get(HttpHeaders.CONTENT_TYPE));

    // REPLACE directive: destination takes the Content-Type from the request.
    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER))
        .thenReturn("REPLACE");
    when(headers.getRequestHeaders()).thenReturn(new MultivaluedHashMap<>());
    when(headers.getHeaderString(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE))
        .thenReturn("application/json");

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertEquals("application/json",
        destBucket.getKey(DEST_KEY).getMetadata().get(HttpHeaders.CONTENT_TYPE));
  }

  @Test
  void testStandardObjectHeadersCopiedAndReplaced() throws Exception {
    when(headers.getHeaderString(HttpHeaders.CACHE_CONTROL)).thenReturn("no-cache");
    when(headers.getHeaderString(HttpHeaders.EXPIRES)).thenReturn("Wed, 21 Oct 2015 07:29:00 GMT");
    when(headers.getHeaderString(HttpHeaders.CONTENT_ENCODING)).thenReturn("gzip");
    when(headers.getHeaderString(HttpHeaders.CONTENT_LANGUAGE)).thenReturn("en-CA");
    when(headers.getHeaderString(HttpHeaders.CONTENT_DISPOSITION)).thenReturn("inline");
    when(headers.getHeaderString(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE))
        .thenReturn("audio/mpeg");

    assertSucceeds(() -> putObject(CONTENT));

    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER))
        .thenReturn("COPY");
    when(headers.getHeaderString(COPY_SOURCE_HEADER))
        .thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(HttpHeaders.CACHE_CONTROL)).thenReturn("max-age=0");
    when(headers.getHeaderString(HttpHeaders.CONTENT_ENCODING)).thenReturn("compress");

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    OzoneKeyDetails copied = destBucket.getKey(DEST_KEY);
    assertEquals("no-cache", copied.getMetadata().get(HttpHeaders.CACHE_CONTROL));
    assertEquals("gzip", copied.getMetadata().get(HttpHeaders.CONTENT_ENCODING));
    assertEquals("en-CA", copied.getMetadata().get(HttpHeaders.CONTENT_LANGUAGE));

    when(headers.getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER))
        .thenReturn("REPLACE");
    when(headers.getRequestHeaders()).thenReturn(new MultivaluedHashMap<>());
    when(headers.getHeaderString(HttpHeaders.CACHE_CONTROL)).thenReturn("private");
    when(headers.getHeaderString(HttpHeaders.EXPIRES)).thenReturn("Wed, 21 Oct 2015 07:28:00 GMT");
    when(headers.getHeaderString(HttpHeaders.CONTENT_ENCODING)).thenReturn("deflate");
    when(headers.getHeaderString(HttpHeaders.CONTENT_LANGUAGE)).thenReturn("de-DE");
    when(headers.getHeaderString(HttpHeaders.CONTENT_DISPOSITION)).thenReturn("attachment");

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    OzoneKeyDetails replaced = destBucket.getKey(DEST_KEY);
    assertEquals("private", replaced.getMetadata().get(HttpHeaders.CACHE_CONTROL));
    assertEquals("Wed, 21 Oct 2015 07:28:00 GMT",
        replaced.getMetadata().get(HttpHeaders.EXPIRES));
    assertEquals("deflate", replaced.getMetadata().get(HttpHeaders.CONTENT_ENCODING));
    assertEquals("de-DE", replaced.getMetadata().get(HttpHeaders.CONTENT_LANGUAGE));
    assertEquals("attachment",
        replaced.getMetadata().get(HttpHeaders.CONTENT_DISPOSITION));
  }

  @Test
  public void testCopyObjectMessageDigestResetDuringException() throws Exception {
    // A multipart-style "-N" source ETag keeps the copy on the digesting path
    createSourceKeyWithETag(KEY_NAME, MULTIPART_ETAG);

    MessageDigest messageDigest = mock(MessageDigest.class);
    try (MockedStatic<EndpointBase> endpoint =
        mockStatic(EndpointBase.class, CALLS_REAL_METHODS)) {
      // Add the mocked methods only during the copy request
      endpoint.when(EndpointBase::getMD5DigestInstance).thenReturn(messageDigest);
      doThrow(new RuntimeException("digest interrupted"))
          .when(messageDigest).update(any(byte[].class), anyInt(), anyInt());

      // Add copy header, and then call put
      when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
          BUCKET_NAME  + "/" + urlEncode(KEY_NAME));

      RuntimeException ex = assertThrows(RuntimeException.class,
          () -> putObject(DEST_BUCKET_NAME, DEST_KEY).close());
      assertEquals("digest interrupted", ex.getMessage());
      assertThrows(IOException.class, () -> destBucket.getKey(DEST_KEY));
      // Verify that the message digest is reset so that the instance can be reused for the
      // next request in the same thread
      verify(messageDigest, times(1)).reset();
    }
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void testCopyObjectReusesSourceKeyDetails(boolean streamingUpload, boolean streamingCopy) throws Exception {
    objectEndpoint.init();
    doReturn(streamingUpload).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
    assertSucceeds(() -> putObject(CONTENT));

    doReturn(streamingCopy).when(objectEndpoint).isDatastreamEnabled();
    ClientProtocol protocol = spy(objectEndpoint.getClientProtocol());
    doReturn(protocol).when(objectEndpoint).getClientProtocol();
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));

    try (Response response = put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT)) {
      assertThat(response.getStatus()).isEqualTo(HttpStatus.SC_OK);
      assertThat(((CopyObjectResponse) response.getEntity()).getETag()).isEqualTo("\"" + contentMd5Hex() + "\"");
    }
    assertKeyContent(destBucket, DEST_KEY, CONTENT);
    verify(protocol).getKeyDetails(bucket.getVolumeName(), BUCKET_NAME, KEY_NAME);
    verify(protocol, never()).getKey(bucket.getVolumeName(), BUCKET_NAME, KEY_NAME);
  }

  @Test
  void testStreamingCopyReusesDestinationBucket() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));
    objectEndpoint.init();
    ClientProtocol protocol = spy(objectEndpoint.getClientProtocol());
    doReturn(protocol).when(objectEndpoint).getClientProtocol();
    doReturn(true).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));

    try (Response response = put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT)) {
      assertThat(response.getStatus()).isEqualTo(HttpStatus.SC_OK);
      assertThat(((CopyObjectResponse) response.getEntity()).getETag()).isEqualTo("\"" + contentMd5Hex() + "\"");
    }
    assertKeyContent(destBucket, DEST_KEY, CONTENT);
    assertThat(destBucket.getKey(DEST_KEY).getMetadata().get(OzoneConsts.ETAG)).isEqualTo(contentMd5Hex());
    verify(protocol).getBucketDetails(null, DEST_BUCKET_NAME);
  }

  @Test
  void testCopyObjectReusesSourceETagWithoutRehashing() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));
    String sourceETag = bucket.getKey(KEY_NAME).getMetadata().get(OzoneConsts.ETAG);
    assertThat(sourceETag).isNotEmpty();

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));

    MessageDigest messageDigest = mock(MessageDigest.class);
    try (MockedStatic<EndpointBase> endpoint =
        mockStatic(EndpointBase.class, CALLS_REAL_METHODS)) {
      // The copy must reuse the source's plain MD5 ETag: fail loudly if it re-hashes the content
      endpoint.when(EndpointBase::getMD5DigestInstance).thenReturn(messageDigest);
      doThrow(new RuntimeException("digest should not be used"))
          .when(messageDigest).update(any(byte[].class), anyInt(), anyInt());

      Response response = put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT);
      assertEquals(HttpStatus.SC_OK, response.getStatus());
      CopyObjectResponse copyObjectResponse = (CopyObjectResponse) response.getEntity();
      assertEquals("\"" + sourceETag + "\"", copyObjectResponse.getETag());
    }

    OzoneKeyDetails destKeyDetails = assertKeyContent(destBucket, DEST_KEY, CONTENT);
    assertEquals(sourceETag, destKeyDetails.getMetadata().get(OzoneConsts.ETAG));
  }

  @Test
  void testCopyObjectRecomputesETagForMultipartSource() throws Exception {
    createSourceKeyWithETag(KEY_NAME, MULTIPART_ETAG);

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));

    // The aggregate "-N" ETag is not a content MD5, so the destination gets a fresh digest
    OzoneKeyDetails destKeyDetails = assertKeyContent(destBucket, DEST_KEY, CONTENT);
    assertEquals(contentMd5Hex(), destKeyDetails.getMetadata().get(OzoneConsts.ETAG));
  }

  @Test
  void testCopyObjectComputesETagWhenSourceHasNoETag() throws Exception {
    createSourceKeyWithETag(KEY_NAME, null);

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));

    OzoneKeyDetails destKeyDetails = assertKeyContent(destBucket, DEST_KEY, CONTENT);
    assertEquals(contentMd5Hex(), destKeyDetails.getMetadata().get(OzoneConsts.ETAG));
  }

  @Test
  public void testCopyObjectWithTags() throws Exception {
    // Put object in to source bucket
    HttpHeaders headersForPut = objectEndpoint.getHeaders();
    when(headersForPut.getHeaderString(TAG_HEADER)).thenReturn("tag1=value1&tag2=value2");

    String sourceKeyName = "sourceKey";

    assertSucceeds(() -> putObject(BUCKET_NAME, sourceKeyName));

    Map<String, String> tags = bucket.getKey(sourceKeyName).getTags();
    assertEquals(2, tags.size());
    assertEquals("value1", tags.get("tag1"));
    assertEquals("value2", tags.get("tag2"));

    // Copy object without x-amz-tagging-directive (default to COPY)
    String destKey = "key=value/2";
    HttpHeaders headersForCopy = objectEndpoint.getHeaders();
    when(headersForCopy.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME  + "/" + urlEncode(sourceKeyName));

    assertSucceeds(() -> putObject(DEST_BUCKET_NAME, destKey));

    OzoneKeyDetails destKeyDetails = destBucket.getKey(destKey);

    Map<String, String> destKeyTags = destKeyDetails.getTags();

    // Since the default directive is COPY, it will copy the source key's tags
    // to the destination key
    assertEquals(2, destKeyTags.size());
    assertEquals("value1", destKeyTags.get("tag1"));
    assertEquals("value2", destKeyTags.get("tag2"));

    // Copy object with x-amz-tagging-directive = COPY
    when(headersForCopy.getHeaderString(TAG_DIRECTIVE_HEADER)).thenReturn("COPY");

    // With x-amz-tagging-directive = COPY with a different x-amz-tagging
    when(headersForCopy.getHeaderString(TAG_HEADER)).thenReturn("tag3=value3");
    assertSucceeds(() -> putObject(DEST_BUCKET_NAME, destKey));

    destKeyDetails = destBucket.getKey(destKey);
    destKeyTags = destKeyDetails.getTags();

    // Since the x-amz-tagging-directive is COPY, we ignore the x-amz-tagging
    // header
    assertEquals(2, destKeyTags.size());
    assertEquals("value1", destKeyTags.get("tag1"));
    assertEquals("value2", destKeyTags.get("tag2"));

    // Copy object with x-amz-tagging-directive = REPLACE
    when(headersForCopy.getHeaderString(TAG_DIRECTIVE_HEADER)).thenReturn("REPLACE");
    assertSucceeds(() -> putObject(DEST_BUCKET_NAME, destKey));

    destKeyDetails = destBucket.getKey(destKey);
    destKeyTags = destKeyDetails.getTags();

    // Since the x-amz-tagging-directive is REPLACE, we replace the source key
    // tags with the one specified in the copy request
    assertEquals(1, destKeyTags.size());
    assertEquals("value3", destKeyTags.get("tag3"));
    assertThat(destKeyTags).doesNotContainKeys("tag1", "tag2");

    // Copy object with invalid x-amz-tagging-directive
    when(headersForCopy.getHeaderString(TAG_DIRECTIVE_HEADER)).thenReturn("INVALID");
    OS3Exception e = assertErrorResponse(INVALID_ARGUMENT,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, "somekey", CONTENT));
    assertThat(e.getErrorMessage()).contains("The tagging copy directive specified is invalid");
  }

  @Test
  void testCopyObjectWithSourceIfMatchSuccess() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));
    OzoneKeyDetails sourceKey = bucket.getKey(KEY_NAME);
    String sourceETag = sourceKey.getMetadata().get(OzoneConsts.ETAG);

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(S3Consts.COPY_SOURCE_IF_MATCH)).thenReturn("\"" + sourceETag + "\"");

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertKeyContent(destBucket, DEST_KEY, CONTENT);
  }

  @Test
  void testCopyObjectWithSourceIfMatchFails() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(S3Consts.COPY_SOURCE_IF_MATCH)).thenReturn("\"wrong-etag\"");

    assertErrorResponse(S3ErrorTable.PRECOND_FAILED,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
  }

  @Test
  void testCopyObjectWithSourceIfNoneMatchSuccess() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(S3Consts.COPY_SOURCE_IF_NONE_MATCH)).thenReturn("\"different-etag\"");

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertKeyContent(destBucket, DEST_KEY, CONTENT);
  }

  @Test
  void testCopyObjectWithSourceIfNoneMatchFails() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));
    OzoneKeyDetails sourceKey = bucket.getKey(KEY_NAME);
    String sourceETag = sourceKey.getMetadata().get(OzoneConsts.ETAG);

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(S3Consts.COPY_SOURCE_IF_NONE_MATCH)).thenReturn("\"" + sourceETag + "\"");

    assertErrorResponse(S3ErrorTable.PRECOND_FAILED,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
  }

  @Test
  void testCopyObjectWithDestinationIfNoneMatchSuccess() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn("*");

    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertKeyContent(destBucket, DEST_KEY, CONTENT);
  }

  @Test
  void testCopyObjectWithDestinationIfNoneMatchFails() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));

    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn("*");
    assertErrorResponse(S3ErrorTable.PRECOND_FAILED,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
  }

  @Test
  void testCopyObjectWithDestinationIfNoneMatchETag() throws Exception {
    String etag = putObject(CONTENT).getHeaderString(HttpHeaders.ETAG);
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn(etag);
    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));

    assertErrorResponse(S3ErrorTable.PRECOND_FAILED,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertKeyContent(destBucket, DEST_KEY, CONTENT);

    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn("\"different-etag\"");
    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertKeyContent(destBucket, DEST_KEY, CONTENT);
  }

  @Test
  void testCopyObjectWithDestinationIfMatchSuccess() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    OzoneKeyDetails destKey = destBucket.getKey(DEST_KEY);
    String destETag = destKey.getMetadata().get(OzoneConsts.ETAG);

    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn("\"" + destETag + "\"");
    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
  }

  @Test
  void testCopyObjectWithDestinationIfMatchFails() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    assertSucceeds(() -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));

    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn("\"wrong-etag\"");

    assertErrorResponse(S3ErrorTable.PRECOND_FAILED,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
  }

  @ParameterizedTest
  @ValueSource(strings = {"*", "\"some-etag\""})
  void testCopyObjectWithDestinationIfMatchKeyNotFound(String ifMatch) throws Exception {
    assertSucceeds(() -> putObject(CONTENT));

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(ifMatch);

    OS3Exception ex = assertErrorResponse(S3ErrorTable.NO_SUCH_KEY,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertEquals(DEST_KEY, ex.getResource());
  }

  @Test
  void testInvalidStorageType() {
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("random");

    OS3Exception e = assertErrorResponse(S3ErrorTable.INVALID_STORAGE_CLASS, () -> putObject(CONTENT));
    assertEquals("random", e.getResource());
  }

  @Test
  void testEmptyStorageType() throws Exception {
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("");

    assertSucceeds(() -> putObject(CONTENT));

    //default type is set
    assertEquals(
        RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE),
        bucket.getKey(KEY_NAME).getReplicationConfig());
  }

  @Test
  void testDirectoryCreation() throws Exception {
    // GIVEN
    final String path = "dir/";

    // WHEN
    assertSucceeds(() -> putDir(objectEndpoint, fsoBucket.getName(), path));

    // THEN
    OzoneKeyDetails key = fsoBucket.getKey(path);
    assertThat(key.isFile()).as("directory").isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD,
      STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD_TRAILER})
  void testDirectoryCreationRejectsEcdsaStreamingPayload(String header) {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(header);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn("0");

    assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED,
        () -> put(objectEndpoint, FSO_BUCKET_NAME, "dir/", signedChunkedBody("")));
    assertThatThrownBy(() -> fsoBucket.getKey("dir/")).isInstanceOf(IOException.class);
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void testDirectoryCreationWithTrailer(boolean signed, boolean hasContentLength) throws Exception {
    String body;
    if (signed) {
      configureSignedChunksWithTrailer(0);
      when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32");
      body = signedChunkedBodyWithTrailer("", "x-amz-checksum-crc32", "AAAAAA==");
    } else {
      configureUnsignedTrailer(0, false);
      body = "0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n";
    }
    when(objectEndpoint.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    when(headers.getHeaderString(HttpHeaders.CONTENT_LENGTH))
        .thenReturn(hasContentLength ? String.valueOf(body.length()) : null);

    try (InputStream input = new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8))) {
      assertSucceeds(() -> objectEndpoint.put(FSO_BUCKET_NAME, "dir/", input));
    }
    assertThat(fsoBucket.getKey("dir/").isFile()).isFalse();
  }

  @Test
  void testDirectoryCreationWithSignedTrailerOnOmWithoutDerivedKey() throws Exception {
    objectEndpoint.getOzoneConfiguration().setBoolean(OzoneConfigKeys.OZONE_SECURITY_ENABLED_KEY, true);
    configureSignedChunksWithTrailer(0);
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32");
    OzoneClient client = spy(objectEndpoint.getClient());
    ClientProtocol protocol = spy(client.getProxy());
    when(protocol.getOmVersion()).thenReturn(OzoneManagerVersion.LOOKUP_FILE_REJECTS_OBS);
    when(client.getProxy()).thenReturn(protocol);
    objectEndpoint.setClient(client);
    // Rebuild the handler chain to use the spied endpoint and client.
    objectEndpoint.init();

    assertSucceeds(() -> put(objectEndpoint, FSO_BUCKET_NAME, "dir/",
        signedChunkedBodyWithTrailer("", "x-amz-checksum-crc32", "AAAAAA==")));
    assertThat(fsoBucket.getKey("dir/").isFile()).isFalse();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPutNonEmptyObjectWithTrailingSlashWithoutContentLength(boolean signed) throws Exception {
    String content = "hello";
    String body;
    if (signed) {
      configureSignedChunksWithTrailer(content.length());
      ((OzoneBucketStub) fsoBucket).setDerivedKey(signingKey());
      when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32");
      body = signedChunkedBodyWithTrailer(content, "x-amz-checksum-crc32", "NhCmhg==");
    } else {
      configureUnsignedTrailer(content.length(), false);
      body = "5\r\nhello\r\n0\r\nx-amz-checksum-crc32:NhCmhg==\r\n\r\n";
    }
    when(objectEndpoint.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    when(headers.getHeaderString(HttpHeaders.CONTENT_LENGTH)).thenReturn(null);

    try (InputStream input = new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8))) {
      assertSucceeds(() -> objectEndpoint.put(FSO_BUCKET_NAME, "dir/", input));
    }

    OzoneKeyDetails key = fsoBucket.getKey("dir/");
    assertThat(key.isFile()).isTrue();
    assertThat(key.getDataSize()).isEqualTo(content.length());
    assertKeyContent(fsoBucket, "dir/", content);
  }

  @ParameterizedTest
  @CsvSource({"'',5", "hello,0"})
  void testPutWithTrailingSlashUsesContentLengthForNonStreamingPayload(String content, String decodedLength)
      throws Exception {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(UNSIGNED_PAYLOAD);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn(decodedLength);

    assertSucceeds(() -> put(objectEndpoint, FSO_BUCKET_NAME, "dir/", content));

    OzoneKeyDetails key = fsoBucket.getKey("dir/");
    assertThat(key.isFile()).isEqualTo(!content.isEmpty());
    assertThat(key.getDataSize()).isEqualTo(content.length());
    if (!content.isEmpty()) {
      assertKeyContent(fsoBucket, "dir/", content);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "0\r\n", "0\r\nx-amz-checksum-crc32:AAAAAA==\r\n"})
  void testDirectoryCreationRejectsIncompleteUnsignedTrailer(String body) {
    configureUnsignedTrailer(0, false);

    assertErrorResponse(S3ErrorTable.INCOMPLETE_BODY,
        () -> put(objectEndpoint, FSO_BUCKET_NAME, "dir/", body));
    assertThatThrownBy(() -> fsoBucket.getKey("dir/")).isInstanceOf(IOException.class);
  }

  @Test
  void testDirectoryCreationRequiresUnsignedTrailerDeclaration() {
    configureUnsignedTrailer(0, false);
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn(null);

    assertErrorResponse(S3ErrorTable.INVALID_ARGUMENT,
        () -> put(objectEndpoint, FSO_BUCKET_NAME, "dir/", "0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n"));
    assertThatThrownBy(() -> fsoBucket.getKey("dir/")).isInstanceOf(IOException.class);
  }

  @Test
  void testDirectoryCreationRejectsUnsignedDecodedLengthMismatch() {
    configureUnsignedTrailer(5, false);
    when(objectEndpoint.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    when(headers.getHeaderString(HttpHeaders.CONTENT_LENGTH)).thenReturn(null);
    byte[] body = "0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n".getBytes(StandardCharsets.UTF_8);

    assertErrorResponse(S3ErrorTable.INVALID_REQUEST,
        () -> objectEndpoint.put(FSO_BUCKET_NAME, "dir/", new ByteArrayInputStream(body)));
    assertThatThrownBy(() -> fsoBucket.getKey("dir/")).isInstanceOf(IOException.class);
  }

  @Test
  void testNonStreamingPutWithDecodedLengthZeroDoesNotCreateDirectory() throws Exception {
    String path = "dir/";
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(UNSIGNED_PAYLOAD);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn("0");

    assertSucceeds(() -> putObject(FSO_BUCKET_NAME, path));

    OzoneKeyDetails key = assertKeyContent(fsoBucket, path, CONTENT);
    assertThat(key.isFile()).isTrue();
  }

  @Test
  void testDirectoryCreationOverFile() throws Exception {
    // GIVEN
    final String path = "key";
    assertSucceeds(() -> putObject(FSO_BUCKET_NAME, path));

    assertErrorResponse(S3ErrorTable.NO_OVERWRITE,
        () -> putDir(objectEndpoint, FSO_BUCKET_NAME, path + "/"));
  }

  @Test
  public void testPutEmptyObject() throws Exception {
    assertSucceeds(() -> putObject(""));
    assertEquals(0, bucket.getKey(KEY_NAME).getDataSize());
  }

  @Test
  public void testPutObjectRejectsIncompleteBody() {
    assertErrorResponse(INVALID_REQUEST,
        () -> put(objectEndpoint, BUCKET_NAME, KEY_NAME, 0,
            null, CONTENT.length() + 1, CONTENT));
    assertThrows(IOException.class, () -> bucket.getKey(KEY_NAME));
  }

  @Test
  public void testPutObjectWithContentMD5() throws Exception {
    // GIVEN
    byte[] contentBytes = CONTENT.getBytes(StandardCharsets.UTF_8);
    byte[] md5Bytes = MessageDigest.getInstance("MD5").digest(contentBytes);
    String md5Base64 = Base64.getEncoder().encodeToString(md5Bytes);

    when(headers.getHeaderString("Content-MD5")).thenReturn(md5Base64);

    // WHEN
    assertSucceeds(() -> putObject(CONTENT));

    // THEN
    OzoneKeyDetails keyDetails = assertKeyContent(bucket, KEY_NAME, CONTENT);
    assertEquals(CONTENT.length(), keyDetails.getDataSize());
    assertNotNull(keyDetails.getMetadata());
    assertThat(keyDetails.getMetadata().get(OzoneConsts.ETAG)).isNotEmpty();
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
  public void testPutObjectWithWrongContentMD5(String wrongContentMD5, S3ErrorTable s3Error) throws Exception {

    // WHEN
    when(headers.getHeaderString("Content-MD5")).thenReturn(wrongContentMD5);

    // WHEN/THEN
    OS3Exception ex = assertErrorResponse(s3Error, () -> putObject(CONTENT));
    assertThat(ex.getErrorMessage()).contains(s3Error.getErrorMessage());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPutObjectNotCommittedOnErrorAfterBodyCopy(boolean datastream) throws Exception {
    assertSucceeds(() -> putObject("previous"));
    doReturn(datastream).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(DigestUtils.sha256Hex("other"));
    // Content-MD5 is read after copying the body, before the digest checks are registered.
    OutOfMemoryError failure = new OutOfMemoryError("after body copy");
    when(headers.getHeaderString("Content-MD5")).thenThrow(failure);

    assertThatThrownBy(() -> putObject(CONTENT)).isSameAs(failure);
    assertKeyContent(bucket, KEY_NAME, "previous");
  }

  private void enableDatastream(boolean enabled) {
    objectEndpoint.init();
    doReturn(enabled).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
  }

  private HttpHeaders newMockHttpHeaders() {
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    when(httpHeaders.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");
    return httpHeaders;
  }

  private void configureSignedChunks(long decodedLength) {
    byte[] signingKey = signingKey();
    ((OzoneBucketStub) bucket).setDerivedKey(signingKey);
    configureSignedChunkHeaders(decodedLength);
  }

  private void configureSignedChunksWithTrailer(long decodedLength) {
    configureSignedChunks(decodedLength);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256))
        .thenReturn(STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER);
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32c");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPutObjectWithUnsignedTrailer(boolean datastream) throws Exception {
    configureUnsignedTrailer(15, datastream);
    // Generated by botocore's AwsChunkedWrapper with CRC32 and a 10-byte chunk size.
    String body = "a\r\n1234567890\r\n5\r\nabcde\r\n0\r\nx-amz-checksum-crc32:HydN+w==\r\n\r\n";

    assertSucceeds(() -> putObject(body));
    assertKeyContent(bucket, KEY_NAME, "1234567890abcde");
  }

  @Test
  void testPutEmptyObjectWithUnsignedTrailer() throws Exception {
    configureUnsignedTrailer(0, false);

    assertSucceeds(() -> putObject("0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n"));
    assertKeyContent(bucket, KEY_NAME, "");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPutObjectRejectsIncompleteUnsignedTrailer(boolean datastream) {
    configureUnsignedTrailer(CONTENT.length(), datastream);

    assertErrorResponse(S3ErrorTable.INCOMPLETE_BODY,
        () -> putObject("a\r\n" + CONTENT + "\r\n0\r\nx-amz-checksum-crc32:AAAAAA==\r\n"));
    assertKeyWasNotCommitted();
  }

  @Test
  void testPutEmptyObjectRejectsMissingUnsignedTrailer() {
    configureUnsignedTrailer(0, false);

    assertErrorResponse(S3ErrorTable.INCOMPLETE_BODY, () -> putObject("0\r\n"));
    assertKeyWasNotCommitted();
  }

  @Test
  void testPutObjectRejectsMalformedTrailer() {
    configureUnsignedTrailer(CONTENT.length(), false);

    assertErrorResponse(S3ErrorTable.MALFORMED_TRAILER_ERROR,
        () -> putObject("a\r\n" + CONTENT + "\r\n0\r\nx-amz-checksum-crc32 AAAAAA==\r\n\r\n"));
    assertKeyWasNotCommitted();
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {" "})
  void testPutObjectRequiresUnsignedTrailerDeclaration(String declaration) {
    configureUnsignedTrailer(0, false);
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn(declaration);

    assertErrorResponse(S3ErrorTable.INVALID_ARGUMENT,
        () -> putObject("0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n"));
    assertKeyWasNotCommitted();
  }

  static Stream<Arguments> checksumTrailers() {
    // Independent checksums of "123456789", computed with AWS CRT and Python hashlib.
    return Stream.of(
        Arguments.of("crc32", "y/Q5Jg=="),
        Arguments.of("crc32c", "4waSgw=="),
        Arguments.of("crc64nvme", "rosUhgp5mIg="),
        Arguments.of("sha1", "98O8HYCOBHMq32eZZczDTKeuNEE="),
        Arguments.of("sha256", "FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU="))
        .flatMap(args -> Stream.of(false, true).flatMap(signed -> Stream.of(false, true)
            .map(datastream -> Arguments.of(args.get()[0], args.get()[1], signed, datastream))));
  }

  @ParameterizedTest
  @MethodSource("checksumTrailers")
  void testPutObjectRejectsWrongTrailerChecksum(String algorithm, String checksum, boolean signed, boolean datastream)
      throws Exception {
    String header = "x-amz-checksum-" + algorithm;
    configureUnsignedTrailer(CONTENT.length(), datastream);
    if (signed) {
      configureSignedChunksWithTrailer(CONTENT.length());
    }
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn(header);
    String body = signed ? signedChunkedBodyWithTrailer(CONTENT, header, checksum)
        : "a\r\n" + CONTENT + "\r\n0\r\n" + header + ":" + checksum + "\r\n\r\n";

    assertErrorResponse(S3ErrorTable.BAD_DIGEST, () -> putObject(body));
    assertKeyWasNotCommitted();

    // A valid upload still succeeds, and a rejected overwrite preserves it.
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn("9");
    String validBody = signed ? signedChunkedBodyWithTrailer("123456789", header, checksum)
        : "9\r\n123456789\r\n0\r\n" + header + ":" + checksum + "\r\n\r\n";
    assertSucceeds(() -> putObject(validBody));
    assertKeyContent(bucket, KEY_NAME, "123456789");
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn(String.valueOf(CONTENT.length()));
    assertErrorResponse(S3ErrorTable.BAD_DIGEST, () -> putObject(body));
    assertKeyContent(bucket, KEY_NAME, "123456789");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPutEmptyObjectRejectsWrongTrailerChecksum(boolean signed) {
    configureUnsignedTrailer(0, false);
    if (signed) {
      configureSignedChunksWithTrailer(0);
    }
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32");
    String body = signed ? signedChunkedBodyWithTrailer("", "x-amz-checksum-crc32", "y/Q5Jg==")
        : "0\r\nx-amz-checksum-crc32:y/Q5Jg==\r\n\r\n";

    assertErrorResponse(S3ErrorTable.BAD_DIGEST, () -> putObject(body));
    assertKeyWasNotCommitted();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDirectoryCreationRejectsWrongTrailerChecksum(boolean signed) {
    configureUnsignedTrailer(0, false);
    if (signed) {
      configureSignedChunksWithTrailer(0);
    }
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32");
    String body = signed ? signedChunkedBodyWithTrailer("", "x-amz-checksum-crc32", "y/Q5Jg==")
        : "0\r\nx-amz-checksum-crc32:y/Q5Jg==\r\n\r\n";

    assertErrorResponse(S3ErrorTable.BAD_DIGEST, () -> put(objectEndpoint, FSO_BUCKET_NAME, "dir/", body));
    assertThatThrownBy(() -> fsoBucket.getKey("dir/")).isInstanceOf(IOException.class);
  }

  private void configureUnsignedTrailer(long decodedLength, boolean datastream) {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(STREAMING_UNSIGNED_PAYLOAD_TRAILER);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn(String.valueOf(decodedLength));
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32");
    doReturn(datastream).when(objectEndpoint).isDatastreamEnabled();
    doReturn(0L).when(objectEndpoint).getDatastreamMinLength();
  }

  private void configureSignedChunkHeaders(long decodedLength) {
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(STREAMING_AWS4_HMAC_SHA256_PAYLOAD);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn(String.valueOf(decodedLength));
  }

  private static String tamperFinalSignature(String body) {
    int signatureOffset = body.lastIndexOf("chunk-signature=") + "chunk-signature=".length();
    char replacement = body.charAt(signatureOffset) == '0' ? '1' : '0';
    return body.substring(0, signatureOffset) + replacement + body.substring(signatureOffset + 1);
  }

  private static String withoutFinalChunk(String body) {
    return body.substring(0, body.lastIndexOf("0;chunk-signature="));
  }

  private void assertKeyWasNotCommitted() {
    assertThatThrownBy(() -> bucket.getKey(KEY_NAME)).isInstanceOf(IOException.class);
  }

  @Test
  void testHeaderAuthIgnoresQueryConditions() throws Exception {
    assertSucceeds(() -> putObject(CONTENT));
    objectEndpoint.queryParamsForTest().set(S3Consts.IF_NONE_MATCH_HEADER, "*");
    assertSucceeds(() -> putObject("replacement"));
    assertKeyContent(bucket, KEY_NAME, "replacement");
  }

  private void setPresignedPutCondition(String name, String value) {
    objectEndpoint.setSignatureInfo(signatureInfo(false));
    objectEndpoint.init();
    objectEndpoint.queryParamsForTest().set(name, value);
  }

  @Test
  void testPresignedPutWithMatchingHeaderAndQueryCondition() throws Exception {
    setPresignedPutCondition(S3Consts.IF_NONE_MATCH_HEADER, "*");
    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn("*");
    assertSucceeds(() -> putObject(CONTENT));
    assertErrorResponse(S3ErrorTable.PRECOND_FAILED, () -> putObject("replacement"));
    assertKeyContent(bucket, KEY_NAME, CONTENT);
  }

  @ParameterizedTest
  @ValueSource(strings = {S3Consts.IF_MATCH_HEADER, S3Consts.IF_NONE_MATCH_HEADER})
  void testPresignedPutRejectsConflictingHeader(String header) throws Exception {
    setPresignedPutCondition(S3Consts.IF_NONE_MATCH_HEADER, "*");
    when(headers.getHeaderString(header)).thenReturn("\"other\"");
    assertErrorResponse(INVALID_REQUEST, () -> putObject(CONTENT));
    assertKeyWasNotCommitted();
  }

  @ParameterizedTest
  @ValueSource(strings = {S3Consts.IF_MATCH_HEADER, S3Consts.IF_NONE_MATCH_HEADER})
  void testPresignedPutRejectsBlankOrRepeatedQueryCondition(String name) throws Exception {
    setPresignedPutCondition(name, " ");
    assertErrorResponse(INVALID_REQUEST, () -> putObject(CONTENT));

    objectEndpoint.queryParamsForTest().set(name, "*");
    objectEndpoint.getContext().getUriInfo().getQueryParameters().add(name, "\"other\"");
    assertErrorResponse(INVALID_REQUEST, () -> putObject(CONTENT));
    assertKeyWasNotCommitted();
  }

  @Test
  void testIfNoneMatchKeyDoesNotExistSuccess() throws Exception {
    when(headers.getHeaderString("If-None-Match")).thenReturn("*");

    assertSucceeds(() -> putObject(CONTENT));
    assertKeyContent(bucket, KEY_NAME, CONTENT);
  }

  @Test
  void testIfNoneMatchKeyExistsPreconditionFailed() throws Exception {
    // First create the key
    assertSucceeds(() -> putObject(CONTENT));

    // Now try to create again with If-None-Match: *
    when(headers.getHeaderString("If-None-Match")).thenReturn("*");

    OS3Exception ex = assertErrorResponse(
        S3ErrorTable.PRECOND_FAILED, () -> putObject(CONTENT));
    assertNotNull(ex);
  }

  @Test
  void testIfMatchETagMatchesSuccess() throws Exception {
    // First create the key to get an ETag
    Response response = putObject(CONTENT);
    String etag = response.getHeaderString(HttpHeaders.ETAG);
    assertNotNull(etag);

    // Now try to rewrite with matching ETag
    when(headers.getHeaderString("If-Match")).thenReturn(etag);

    assertSucceeds(() -> putObject("new-content"));
    assertKeyContent(bucket, KEY_NAME, "new-content");
  }

  @Test
  void testIfMatchETagMismatchPreconditionFailed() throws Exception {
    // First create the key
    assertSucceeds(() -> putObject(CONTENT));

    // Try to rewrite with wrong ETag
    when(headers.getHeaderString("If-Match")).thenReturn("\"wrong-etag\"");

    OS3Exception ex = assertErrorResponse(
        S3ErrorTable.PRECOND_FAILED, () -> putObject("new-content"));
    assertNotNull(ex);
  }

  @ParameterizedTest
  @ValueSource(strings = {"*", "\"some-etag\""})
  void testIfMatchKeyNotFound(String ifMatch) throws Exception {
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(ifMatch);

    OS3Exception ex = assertErrorResponse(S3ErrorTable.NO_SUCH_KEY, () -> putObject(CONTENT));
    assertEquals(KEY_NAME, ex.getResource());
    assertKeyWasNotCommitted();
  }

  @ParameterizedTest
  @ValueSource(strings = {"*", "\"some-etag\""})
  void testCopyObjectWithIfMatchSourceKeyNotFound(String ifMatch) throws Exception {
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(BUCKET_NAME + "/" + urlEncode(KEY_NAME));
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(ifMatch);

    OS3Exception ex = assertErrorResponse(S3ErrorTable.NO_SUCH_KEY,
        () -> put(objectEndpoint, DEST_BUCKET_NAME, DEST_KEY, CONTENT));
    assertEquals(KEY_NAME, ex.getResource());
  }

  @Test
  void testBothHeadersProvidedInvalidRequest() throws Exception {
    when(headers.getHeaderString("If-None-Match")).thenReturn("*");
    when(headers.getHeaderString("If-Match")).thenReturn("\"some-etag\"");

    OS3Exception ex = assertErrorResponse(
        INVALID_REQUEST, () -> putObject(CONTENT));
    assertNotNull(ex);
    assertThat(ex.getErrorMessage()).contains(
        "If-Match and If-None-Match cannot be specified together");
  }

  @Test
  void testBlankIfNoneMatchInvalidRequest() throws Exception {
    when(headers.getHeaderString("If-None-Match")).thenReturn(" ");

    OS3Exception ex = assertErrorResponse(
        INVALID_REQUEST, () -> putObject(CONTENT));
    assertThat(ex.getErrorMessage()).contains(
        "If-None-Match header cannot be empty");
  }

  @Test
  void testBlankIfMatchInvalidRequest() throws Exception {
    when(headers.getHeaderString("If-Match")).thenReturn(" ");

    OS3Exception ex = assertErrorResponse(
        INVALID_REQUEST, () -> putObject(CONTENT));
    assertThat(ex.getErrorMessage()).contains("If-Match header cannot be empty");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testIfNoneMatchETagMatchesPreconditionFailed(boolean quoted) throws Exception {
    String etag = putObject(CONTENT).getHeaderString(HttpHeaders.ETAG);
    when(headers.getHeaderString("If-None-Match")).thenReturn(quoted ? etag : parseETag(etag));

    assertErrorResponse(S3ErrorTable.PRECOND_FAILED, () -> putObject("new-content"));
    assertKeyContent(bucket, KEY_NAME, CONTENT);
  }

  @Test
  void testIfNoneMatchETagMismatchSuccess() throws Exception {
    putObject(CONTENT);
    when(headers.getHeaderString("If-None-Match")).thenReturn("\"different-etag\"");

    assertSucceeds(() -> putObject("new-content"));
    assertKeyContent(bucket, KEY_NAME, "new-content");
  }

  @Test
  void testIfNoneMatchETagKeyAbsentSuccess() throws Exception {
    when(headers.getHeaderString("If-None-Match")).thenReturn("\"etag\"");

    assertSucceeds(() -> putObject(CONTENT));
    assertKeyContent(bucket, KEY_NAME, CONTENT);
  }

  @Test
  void testIfNoneMatchETagKeyWithoutETagSuccess() throws Exception {
    createSourceKeyWithETag(KEY_NAME, null);
    when(headers.getHeaderString("If-None-Match")).thenReturn("\"etag\"");

    assertSucceeds(() -> putObject("new-content"));
    assertKeyContent(bucket, KEY_NAME, "new-content");
  }

  @Test
  void testParseETag() {
    assertEquals("abc123", parseETag("\"abc123\""));
    assertEquals("abc123", parseETag("abc123"));
    assertEquals("abc123", parseETag("  \"abc123\"  "));
    assertEquals(null, parseETag(null));
  }

  /**
   * Create {@code keyName} with pre-defined {@link #CONTENT} directly through the client stub,
   * with the given ETag stored in the key metadata ({@code null} for no ETag).
   */
  private void createSourceKeyWithETag(String keyName, String eTag) throws IOException {
    Map<String, String> metadata = new HashMap<>();
    if (eTag != null) {
      metadata.put(OzoneConsts.ETAG, eTag);
    }
    try (OutputStream out = bucket.createKey(keyName, CONTENT.length(),
        RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE), metadata)) {
      out.write(CONTENT.getBytes(StandardCharsets.UTF_8));
    }
  }

  private static String contentMd5Hex() throws NoSuchAlgorithmException {
    return DatatypeConverter.printHexBinary(
        MessageDigest.getInstance("MD5").digest(CONTENT.getBytes(StandardCharsets.UTF_8))).toLowerCase();
  }

  /** Put object at {@code bucketName}/{@code keyName} with pre-defined {@link #CONTENT}. */
  private Response putObject(String bucketName, String keyName) throws IOException, OS3Exception {
    return put(objectEndpoint, bucketName, keyName, CONTENT);
  }

  /** Put object at {@link #BUCKET_NAME}/{@link #KEY_NAME} with the specified content. */
  private Response putObject(String content) throws IOException, OS3Exception {
    return put(objectEndpoint, BUCKET_NAME, KEY_NAME, content);
  }

  private void setPutRequestLength(long length) {
    when(objectEndpoint.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    when(headers.getHeaderString(HttpHeaders.CONTENT_LENGTH))
        .thenReturn(String.valueOf(length));
  }
}
