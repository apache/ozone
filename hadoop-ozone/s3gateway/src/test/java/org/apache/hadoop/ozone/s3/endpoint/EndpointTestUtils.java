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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.http.HttpStatus;
import org.apache.ratis.util.function.CheckedRunnable;
import org.apache.ratis.util.function.CheckedSupplier;

/** Utilities for unit-testing S3 endpoints. */
public final class EndpointTestUtils {

  /** Create an object endpoint backed by the supplied protocol and volume mocks. */
  static ObjectEndpoint createObjectEndpoint(ClientProtocol protocol, OzoneVolume volume, String bucketName)
      throws IOException {
    OzoneClient mockClient = mock(OzoneClient.class);
    ObjectStore objectStore = mock(ObjectStore.class);
    when(mockClient.getObjectStore()).thenReturn(objectStore);
    when(mockClient.getProxy()).thenReturn(protocol);
    when(objectStore.getClientProxy()).thenReturn(protocol);
    when(objectStore.getS3Volume()).thenReturn(volume);
    when(volume.getName()).thenReturn("s3Volume");
    when(volume.getBucket(bucketName)).thenReturn(mock(OzoneBucket.class));
    return EndpointBuilder.newObjectEndpointBuilder().setClient(mockClient).build();
  }

  /** Get key content. */
  public static Response get(
      ObjectEndpoint subject,
      String bucket,
      String key
  ) throws IOException, OS3Exception {
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.GET);
    return subject.get(bucket, key);
  }

  /** Get key tags. */
  public static Response getTagging(
      ObjectEndpoint subject,
      String bucket,
      String key
  ) throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.TAGGING, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.GET);
    return subject.get(bucket, key);
  }

  /** Get key retention. */
  public static Response getRetention(ObjectEndpoint subject, String bucket, String key)
      throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.RETENTION, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.GET);
    return subject.get(bucket, key);
  }

  /** Get key legal hold. */
  public static Response getLegalHold(ObjectEndpoint subject, String bucket, String key)
      throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.LEGAL_HOLD, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.GET);
    return subject.get(bucket, key);
  }

  /** Get object attributes (?attributes). */
  public static Response getObjectAttributes(
      ObjectEndpoint subject,
      String bucket,
      String key,
      String attributesHeader
  ) throws IOException, OS3Exception {
    return getObjectAttributes(subject, bucket, key, attributesHeader, null, null);
  }

  /** Get object attributes (?attributes) with optional ObjectParts pagination headers. */
  public static Response getObjectAttributes(
      ObjectEndpoint subject,
      String bucket,
      String key,
      String attributesHeader,
      Integer maxParts,
      Integer partNumberMarker
  ) throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.ATTRIBUTES, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.GET);
    when(subject.getHeaders().getHeaderString(S3Consts.OBJECT_ATTRIBUTES_HEADER))
        .thenReturn(attributesHeader);
    if (maxParts != null) {
      when(subject.getHeaders().getHeaderString(S3Consts.MAX_PARTS_HEADER))
          .thenReturn(String.valueOf(maxParts));
    }
    if (partNumberMarker != null) {
      when(subject.getHeaders().getHeaderString(S3Consts.PART_NUMBER_MARKER_HEADER))
          .thenReturn(String.valueOf(partNumberMarker));
    }
    return subject.get(bucket, key);
  }

  /** List parts of MPU. */
  public static Response listParts(
      ObjectEndpoint subject,
      String bucket,
      String key,
      String uploadID,
      int maxParts,
      int nextPart
  ) throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.UPLOAD_ID, uploadID);
    subject.queryParamsForTest().setInt(S3Consts.QueryParams.MAX_PARTS, maxParts);
    subject.queryParamsForTest().setInt(S3Consts.QueryParams.PART_NUMBER_MARKER, nextPart);
    return subject.get(bucket, key);
  }

  /** Put without content. */
  public static Response putDir(
      ObjectEndpoint subject,
      String bucket,
      String key
  ) throws IOException, OS3Exception {
    return put(subject, bucket, key, 0, null, null);
  }

  /** Put with content. */
  public static Response put(
      ObjectEndpoint subject,
      String bucket,
      String key,
      String content
  ) throws IOException, OS3Exception {
    return put(subject, bucket, key, 0, null, content);
  }

  /** Add tagging on key. */
  public static Response putTagging(
      ObjectEndpoint subject,
      String bucket,
      String key,
      String content
  ) throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.TAGGING, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    setLengthHeader(subject, content);

    if (content == null) {
      return subject.put(bucket, key, null);
    } else {
      try (ByteArrayInputStream body = new ByteArrayInputStream(content.getBytes(UTF_8))) {
        return subject.put(bucket, key, body);
      }
    }
  }

  /** Put legal hold on key. */
  public static Response putLegalHold(ObjectEndpoint subject, String bucket, String key, String content)
      throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.LEGAL_HOLD, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    setLengthHeader(subject, content);

    try (ByteArrayInputStream body = new ByteArrayInputStream(content.getBytes(UTF_8))) {
      return subject.put(bucket, key, body);
    }
  }

  /** Put with content, part number, upload ID. */
  public static Response put(
      ObjectEndpoint subject,
      String bucket,
      String key,
      int partNumber,
      String uploadID,
      String content
  ) throws IOException, OS3Exception {
    return put(subject, bucket, key, partNumber, uploadID,
        contentLength(content), content);
  }

  /** Put with content, part number, upload ID, and explicit Content-Length. */
  public static Response put(
      ObjectEndpoint subject,
      String bucket,
      String key,
      int partNumber,
      String uploadID,
      long contentLength,
      String content
  ) throws IOException, OS3Exception {
    if (uploadID != null) {
      subject.queryParamsForTest().set(S3Consts.QueryParams.UPLOAD_ID, uploadID);
    }
    if (partNumber == 0 && uploadID == null) {
      subject.queryParamsForTest().unset(S3Consts.QueryParams.PART_NUMBER);
    } else {
      subject.queryParamsForTest().setInt(S3Consts.QueryParams.PART_NUMBER, partNumber);
    }
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    when(subject.getHeaders().getHeaderString(HttpHeaders.CONTENT_LENGTH))
        .thenReturn(String.valueOf(contentLength));

    if (content == null) {
      return subject.put(bucket, key, null);
    } else {
      try (ByteArrayInputStream body = new ByteArrayInputStream(content.getBytes(UTF_8))) {
        return subject.put(bucket, key, body);
      }
    }
  }

  /** Delete key. */
  public static Response delete(
      ObjectEndpoint subject,
      String bucket,
      String key
  ) throws IOException, OS3Exception {
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.DELETE);
    return subject.delete(bucket, key);
  }

  /** Delete key tags. */
  public static Response deleteTagging(
      ObjectEndpoint subject,
      String bucket,
      String key
  ) throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.TAGGING, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.DELETE);
    return subject.delete(bucket, key);
  }

  /**
   * Get bucket tags (?tagging).
   */
  public static Response getBucketTagging(
      BucketEndpoint subject,
      String bucket
  ) throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.TAGGING, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.GET);
    return subject.get(bucket);
  }

  /**
   * Add tagging on bucket (?tagging).
   */
  public static Response putBucketTagging(
      BucketEndpoint subject, String bucket, String content)
      throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.TAGGING, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.PUT);
    setLengthHeader(subject, content);

    if (content == null) {
      return subject.put(bucket, null);
    } else {
      try (ByteArrayInputStream body = new ByteArrayInputStream(content.getBytes(UTF_8))) {
        return subject.put(bucket, body);
      }
    }
  }

  /**
   * Delete bucket tags (?tagging).
   */
  public static Response deleteBucketTagging(
      BucketEndpoint subject, String bucket) throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.TAGGING, "");
    when(subject.getContext().getMethod()).thenReturn(HttpMethod.DELETE);
    return subject.delete(bucket);
  }

  /** Initiate multipart upload.
   * @return upload ID */
  public static String initiateMultipartUpload(ObjectEndpoint subject, String bucket, String key)
      throws IOException, OS3Exception {
    try (Response response = subject.initializeMultipartUpload(bucket, key)) {
      assertEquals(HttpStatus.SC_OK, response.getStatus());
      MultipartUploadInitiateResponse entity = (MultipartUploadInitiateResponse) response.getEntity();
      String uploadID = entity.getUploadID();
      assertNotNull(uploadID, "uploadID == null");
      return uploadID;
    }
  }

  /** Upload part of multipart key.
   * @return Part to be used for completion request */
  public static CompleteMultipartUploadRequest.Part uploadPart(
      ObjectEndpoint subject,
      String bucket,
      String key,
      int partNumber,
      String uploadID,
      String content
  ) throws IOException, OS3Exception {
    CompleteMultipartUploadRequest.Part part = new CompleteMultipartUploadRequest.Part();

    try (Response response = put(subject, bucket, key, partNumber, uploadID, content)) {
      assertEquals(HttpStatus.SC_OK, response.getStatus());
      String eTag = response.getHeaderString(OzoneConsts.ETAG);
      assertNotNull(eTag);
      part.setETag(eTag);
    }

    part.setPartNumber(partNumber);

    return part;
  }

  /** Complete multipart upload. */
  public static void completeMultipartUpload(
      ObjectEndpoint subject,
      String bucket,
      String key,
      String uploadID,
      List<CompleteMultipartUploadRequest.Part> parts
  ) throws IOException, OS3Exception {
    CompleteMultipartUploadRequest completeMultipartUploadRequest = new CompleteMultipartUploadRequest();
    completeMultipartUploadRequest.setPartList(parts);

    subject.queryParamsForTest().set(S3Consts.QueryParams.UPLOAD_ID, uploadID);

    try (Response response = subject.completeMultipartUpload(bucket, key, completeMultipartUploadRequest)) {
      assertEquals(HttpStatus.SC_OK, response.getStatus());

      CompleteMultipartUploadResponse completeMultipartUploadResponse =
          (CompleteMultipartUploadResponse) response.getEntity();

      assertEquals(bucket, completeMultipartUploadResponse.getBucket());
      assertEquals(key, completeMultipartUploadResponse.getKey());
      assertEquals(bucket, completeMultipartUploadResponse.getLocation());
      assertNotNull(completeMultipartUploadResponse.getETag());
    }
  }

  /** Abort multipart upload. */
  public static Response abortMultipartUpload(
      ObjectEndpoint subject,
      String bucket,
      String key,
      String uploadID
  ) throws IOException, OS3Exception {
    subject.queryParamsForTest().set(S3Consts.QueryParams.UPLOAD_ID, uploadID);
    return subject.delete(bucket, key);
  }

  /** Verify response is success for {@code request}. */
  public static <E extends Exception> void assertSucceeds(CheckedSupplier<Response, E> request) throws E {
    assertStatus(HttpStatus.SC_OK, request);
  }

  /** Verify response status for {@code request}. */
  public static <E extends Exception> void assertStatus(int status, CheckedSupplier<Response, E> request) throws E {
    try (Response response = request.get()) {
      assertEquals(status, response.getStatus());
    }
  }

  /** Verify error response for {@code request} matches {@code expected} {@link S3ErrorTable}. */
  public static OS3Exception assertErrorResponse(S3ErrorTable expected, CheckedRunnable<?> request) {
    OS3Exception actual = assertThrows(OS3Exception.class, request::run);
    assertEquals(expected.getCode(), actual.getCode());
    assertEquals(expected.getHttpCode(), actual.getHttpCode());
    return actual;
  }

  /** Verify error response for {@code request} matches {@code expected} {@link S3ErrorTable}. */
  public static OS3Exception assertErrorResponse(S3ErrorTable expected, CheckedSupplier<Response, ?> request) {
    OS3Exception actual = assertThrows(OS3Exception.class, () -> request.get().close());
    assertEquals(expected.getCode(), actual.getCode());
    assertEquals(expected.getHttpCode(), actual.getHttpCode());
    return actual;
  }

  private static void setLengthHeader(EndpointBase subject, String content) {
    when(subject.getHeaders().getHeaderString(HttpHeaders.CONTENT_LENGTH))
        .thenReturn(String.valueOf(contentLength(content)));
  }

  private static long contentLength(String content) {
    return content != null ? content.getBytes(UTF_8).length : 0;
  }

  static final class FailingInputStream extends InputStream {

    private final byte[] content;
    private final int failAfterBytes;
    private int position;

    FailingInputStream(byte[] content, int failAfterBytes) {
      this.content = content;
      this.failAfterBytes = failAfterBytes;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
      if (position >= failAfterBytes) {
        throw new IOException("upload interrupted");
      }

      int bytesToRead = Math.min(length, failAfterBytes - position);
      System.arraycopy(content, position, buffer, offset, bytesToRead);
      position += bytesToRead;
      return bytesToRead;
    }

    @Override
    public int read() throws IOException {
      if (position >= failAfterBytes) {
        throw new IOException("upload interrupted");
      }
      return content[position++];
    }
  }

  private EndpointTestUtils() {
    // no instances
  }
}
