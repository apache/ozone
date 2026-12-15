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
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_FS_DATASTREAM_AUTO_THRESHOLD;
import static org.apache.hadoop.ozone.client.OzoneClientTestUtils.assertKeyContent;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.FailingInputStream;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.initiateMultipartUpload;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signatureInfo;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signedChunkedBody;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signedChunkedBodyWithTrailer;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signingKey;
import static org.apache.hadoop.ozone.s3.util.S3Consts.COPY_SOURCE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.DECODED_CONTENT_LENGTH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STORAGE_CLASS_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_TRAILER;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.OutputStream;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.xml.bind.DatatypeConverter;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.metrics2.AbstractMetric;
import org.apache.hadoop.metrics2.MetricsRecord;
import org.apache.hadoop.metrics2.impl.MetricsCollectorImpl;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneBucketStub;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.s3.MultiDigestInputStream;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * This class tests Upload request.
 */
public class TestUploadWithStream {

  private static final String S3BUCKET = "streamb1";
  private static final String S3KEY = "testkey";
  private static final String S3_COPY_EXISTING_KEY = "test_copy_existing_key";
  private static final String S3_COPY_EXISTING_KEY_CONTENT =
      "test_copy_existing_key_content";

  private ObjectEndpoint rest;

  private OzoneClient client;
  private HttpHeaders headers;

  @BeforeEach
  public void setUp() throws Exception {
    client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket(S3BUCKET);

    headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("STANDARD");

    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATASTREAM_ENABLED,
        true);
    conf.setStorageSize(OZONE_FS_DATASTREAM_AUTO_THRESHOLD, 1,
        StorageUnit.BYTES);

    rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .setConfig(conf)
        .setSignatureInfo(signatureInfo())
        .build();
  }

  @Test
  public void testEnableStream() {
    assertTrue(rest.isDatastreamEnabled());
  }

  @Test
  public void testUpload() throws Exception {
    assertSucceeds(() -> put(rest, S3BUCKET, S3KEY, S3_COPY_EXISTING_KEY_CONTENT));
  }

  @ParameterizedTest
  @ValueSource(strings = {"*", "\"some-etag\""})
  public void testUploadIfMatchMissingKey(String ifMatch) throws Exception {
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(ifMatch);

    assertErrorResponse(S3ErrorTable.NO_SUCH_KEY,
        () -> put(rest, S3BUCKET, S3KEY, S3_COPY_EXISTING_KEY_CONTENT));
    OzoneBucket bucket = client.getObjectStore().getS3Bucket(S3BUCKET);
    assertThrows(IOException.class, () -> bucket.getKey(S3KEY));
  }

  @ParameterizedTest
  @ValueSource(strings = {"*", "\"some-etag\""})
  public void testCopyIfMatchMissingKey(String ifMatch) throws Exception {
    assertSucceeds(() -> put(rest, S3BUCKET, S3_COPY_EXISTING_KEY, S3_COPY_EXISTING_KEY_CONTENT));
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(S3BUCKET + "/" + S3_COPY_EXISTING_KEY);
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(ifMatch);

    assertErrorResponse(S3ErrorTable.NO_SUCH_KEY, () -> put(rest, S3BUCKET, S3KEY, null));
    OzoneBucket bucket = client.getObjectStore().getS3Bucket(S3BUCKET);
    assertKeyContent(bucket, S3_COPY_EXISTING_KEY, S3_COPY_EXISTING_KEY_CONTENT);
    assertThrows(IOException.class, () -> bucket.getKey(S3KEY));
  }

  @Test
  public void testUploadIfNoneMatchETag() throws Exception {
    when(headers.getHeaderString("If-None-Match")).thenReturn("\"different-etag\"");
    Response response = put(rest, S3BUCKET, S3KEY, S3_COPY_EXISTING_KEY_CONTENT);
    OzoneBucket bucket = client.getObjectStore().getS3Bucket(S3BUCKET);
    assertKeyContent(bucket, S3KEY, S3_COPY_EXISTING_KEY_CONTENT);

    when(headers.getHeaderString("If-None-Match")).thenReturn(response.getHeaderString(HttpHeaders.ETAG));
    assertErrorResponse(S3ErrorTable.PRECOND_FAILED, () -> put(rest, S3BUCKET, S3KEY, "new-content"));
    assertKeyContent(bucket, S3KEY, S3_COPY_EXISTING_KEY_CONTENT);

    when(headers.getHeaderString("If-None-Match")).thenReturn("\"different-etag\"");
    assertSucceeds(() -> put(rest, S3BUCKET, S3KEY, "new-content"));
    assertKeyContent(bucket, S3KEY, "new-content");
  }

  @Test
  public void testUploadWithValidSignedChunks() throws Exception {
    OzoneBucket bucket = configureSignedChunks(S3_COPY_EXISTING_KEY_CONTENT.length());

    assertSucceeds(() -> put(rest, S3BUCKET, S3KEY, signedChunkedBody(S3_COPY_EXISTING_KEY_CONTENT)));

    assertKeyContent(bucket, S3KEY, S3_COPY_EXISTING_KEY_CONTENT);
  }

  @Test
  public void testUploadRejectsTamperedSignedChunk() throws Exception {
    OzoneBucket bucket = configureSignedChunks(S3_COPY_EXISTING_KEY_CONTENT.length());
    String tamperedBody = signedChunkedBody(S3_COPY_EXISTING_KEY_CONTENT)
        .replace(S3_COPY_EXISTING_KEY_CONTENT, "X" + S3_COPY_EXISTING_KEY_CONTENT.substring(1));

    assertErrorResponse(S3ErrorTable.SIGNATURE_DOES_NOT_MATCH,
        () -> put(rest, S3BUCKET, S3KEY, tamperedBody));
    assertThatThrownBy(() -> bucket.getKey(S3KEY)).isInstanceOf(IOException.class);
  }

  @Test
  public void testUploadWithValidSignedTrailer() throws Exception {
    OzoneBucket bucket = configureSignedChunksWithTrailer(S3_COPY_EXISTING_KEY_CONTENT.length());
    String body = signedChunkedBodyWithTrailer(
        S3_COPY_EXISTING_KEY_CONTENT, "x-amz-checksum-crc32c", "toGW0A==");

    assertSucceeds(() -> put(rest, S3BUCKET, S3KEY, body));

    assertKeyContent(bucket, S3KEY, S3_COPY_EXISTING_KEY_CONTENT);
  }

  @Test
  public void testUploadRejectsTamperedTrailer() throws Exception {
    OzoneBucket bucket = configureSignedChunksWithTrailer(S3_COPY_EXISTING_KEY_CONTENT.length());
    String body = signedChunkedBodyWithTrailer(
        S3_COPY_EXISTING_KEY_CONTENT, "x-amz-checksum-crc32c", "sOO8/Q==")
        .replace("sOO8/Q==", "tampered");

    assertErrorResponse(S3ErrorTable.SIGNATURE_DOES_NOT_MATCH,
        () -> put(rest, S3BUCKET, S3KEY, body));
    assertThatThrownBy(() -> bucket.getKey(S3KEY)).isInstanceOf(IOException.class);
  }

  @Test
  public void testUploadDoesNotCommitWhenBodyReadFails() throws Exception {
    OzoneBucket bucket = client.getObjectStore().getS3Bucket(S3BUCKET);
    byte[] keyContent = S3_COPY_EXISTING_KEY_CONTENT.getBytes(UTF_8);
    try (FailingInputStream failing = new FailingInputStream(keyContent, 5);
        MultiDigestInputStream body = new MultiDigestInputStream(failing,
            Collections.singletonList(
                MessageDigest.getInstance(OzoneConsts.MD5_HASH)))) {

      IOException ex = assertThrows(IOException.class,
          () -> ObjectEndpointStreaming.put(bucket, S3KEY, keyContent.length,
              ReplicationConfig.fromTypeAndFactor(ReplicationType.RATIS,
                  ReplicationFactor.THREE), rest.getChunkSize(),
              new HashMap<>(), new HashMap<>(), body, rest.getHeaders(), true,
              new AuditLogger.PerformanceStringBuilder(),
              S3ConditionalRequest.parseWriteConditions(rest.getHeaders(),
                  S3KEY),
              false, derivedKey -> { }));
      assertEquals("upload interrupted", ex.getMessage());
      assertThrows(IOException.class, () -> bucket.getKey(S3KEY));
    }
  }

  @Test
  public void testUploadWithCopy() throws Exception {
    OzoneBucket bucket =
        client.getObjectStore().getS3Bucket(S3BUCKET);

    byte[] keyContent = S3_COPY_EXISTING_KEY_CONTENT.getBytes(UTF_8);
    try (OutputStream stream = bucket
        .createStreamKey(S3_COPY_EXISTING_KEY, keyContent.length,
            ReplicationConfig.fromTypeAndFactor(ReplicationType.RATIS,
                ReplicationFactor.THREE), new HashMap<>())) {
      stream.write(keyContent);
    }

    final long dataSize = bucket.getKey(S3_COPY_EXISTING_KEY).getDataSize();
    assertEquals(dataSize, keyContent.length);


    Map<String, String> additionalHeaders = new HashMap<>();
    additionalHeaders
        .put(COPY_SOURCE_HEADER, S3BUCKET + "/" + S3_COPY_EXISTING_KEY);

    HttpHeaders copyHeaders = mock(HttpHeaders.class);
    when(copyHeaders.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn(
        "STANDARD");

    additionalHeaders
        .forEach((k, v) -> when(copyHeaders.getHeaderString(k)).thenReturn(v));
    rest.setHeaders(copyHeaders);

    assertSucceeds(() -> put(rest, S3BUCKET, S3KEY, null));

    final long newDataSize = bucket.getKey(S3KEY).getDataSize();
    assertEquals(dataSize, newDataSize);
  }

  @Test
  public void testUploadWithCopyReusesSourceETag() throws Exception {
    // A deliberately fake plain (non-multipart) ETag: if the copy re-hashed the
    // content, the destination would get the real MD5 instead of this value
    String sourceETag = "00000000000000000000000000000000";
    createCopySourceKey(sourceETag);
    setCopyHeaders();

    assertSucceeds(() -> put(rest, S3BUCKET, S3KEY, null));

    OzoneBucket bucket = client.getObjectStore().getS3Bucket(S3BUCKET);
    assertEquals(sourceETag, bucket.getKey(S3KEY).getMetadata().get(OzoneConsts.ETAG));
  }

  @Test
  public void testUploadWithCopyRecomputesETagForMultipartSource() throws Exception {
    // An aggregate "-N" ETag of an MPU-created source is not a content MD5, so
    // the copy computes a fresh digest for the destination
    createCopySourceKey("9b2cf535f27731c974343645a3985328-2");
    setCopyHeaders();

    assertSucceeds(() -> put(rest, S3BUCKET, S3KEY, null));

    String expectedETag = DatatypeConverter.printHexBinary(
        MessageDigest.getInstance("MD5").digest(S3_COPY_EXISTING_KEY_CONTENT.getBytes(UTF_8))).toLowerCase();
    OzoneBucket bucket = client.getObjectStore().getS3Bucket(S3BUCKET);
    assertEquals(expectedETag, bucket.getKey(S3KEY).getMetadata().get(OzoneConsts.ETAG));
  }

  @Test
  public void testStreamingMultipartUploadMetrics() throws Exception {
    String uploadId = initiateMultipartUpload(rest, S3BUCKET, S3KEY);
    long oriSuccess = rest.getMetrics().getCreateMultipartKeySuccess();
    long oriBytes = getPutKeySuccessLength();

    assertSucceeds(() -> put(rest, S3BUCKET, S3KEY, 1, uploadId, S3_COPY_EXISTING_KEY_CONTENT));

    assertEquals(1L, rest.getMetrics().getCreateMultipartKeySuccess() - oriSuccess);
    assertEquals(S3_COPY_EXISTING_KEY_CONTENT.length(), getPutKeySuccessLength() - oriBytes);

    // Pre-commit digest failure must not count bytes as successful or bump createKeyFailure.
    long oriFailure = rest.getMetrics().getCreateMultipartKeyFailure();
    long oriCreateKeyFailure = rest.getMetrics().getCreateKeyFailure();
    long oriBytesBeforeFail = getPutKeySuccessLength();
    when(headers.getHeaderString(S3Consts.CHECKSUM_HEADER)).thenReturn("1B2M2Y8AsgTpgAmY7PhCfg==");

    assertErrorResponse(S3ErrorTable.BAD_DIGEST,
        () -> put(rest, S3BUCKET, S3KEY, 2, uploadId, S3_COPY_EXISTING_KEY_CONTENT));

    assertEquals(1L, rest.getMetrics().getCreateMultipartKeyFailure() - oriFailure);
    assertEquals(0L, rest.getMetrics().getCreateKeyFailure() - oriCreateKeyFailure);
    assertEquals(0L, getPutKeySuccessLength() - oriBytesBeforeFail);
  }

  private long getPutKeySuccessLength() {
    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    rest.getMetrics().getMetrics(collector, true);
    for (MetricsRecord record : collector.getRecords()) {
      for (AbstractMetric metric : record.metrics()) {
        if ("PutKeySuccessLength".equals(metric.name())) {
          return metric.value().longValue();
        }
      }
    }
    throw new AssertionError("PutKeySuccessLength metric not found");
  }

  private void createCopySourceKey(String eTag) throws IOException {
    OzoneBucket bucket = client.getObjectStore().getS3Bucket(S3BUCKET);
    byte[] keyContent = S3_COPY_EXISTING_KEY_CONTENT.getBytes(UTF_8);
    Map<String, String> metadata = new HashMap<>();
    metadata.put(OzoneConsts.ETAG, eTag);
    try (OutputStream stream = bucket
        .createStreamKey(S3_COPY_EXISTING_KEY, keyContent.length,
            ReplicationConfig.fromTypeAndFactor(ReplicationType.RATIS,
                ReplicationFactor.THREE), metadata)) {
      stream.write(keyContent);
    }
  }

  private void setCopyHeaders() {
    HttpHeaders copyHeaders = mock(HttpHeaders.class);
    when(copyHeaders.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("STANDARD");
    when(copyHeaders.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(S3BUCKET + "/" + S3_COPY_EXISTING_KEY);
    rest.setHeaders(copyHeaders);
  }

  private OzoneBucket configureSignedChunks(int decodedLength) throws IOException {
    OzoneBucket bucket = client.getObjectStore().getS3Bucket(S3BUCKET);
    ((OzoneBucketStub) bucket).setDerivedKey(signingKey());
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(STREAMING_AWS4_HMAC_SHA256_PAYLOAD);
    when(headers.getHeaderString(DECODED_CONTENT_LENGTH_HEADER)).thenReturn(String.valueOf(decodedLength));
    return bucket;
  }

  private OzoneBucket configureSignedChunksWithTrailer(int decodedLength) throws IOException {
    OzoneBucket bucket = configureSignedChunks(decodedLength);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256))
        .thenReturn(STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER);
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32c");
    return bucket;
  }
}
