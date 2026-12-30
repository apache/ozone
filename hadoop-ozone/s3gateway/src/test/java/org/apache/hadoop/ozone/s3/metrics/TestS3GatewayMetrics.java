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

package org.apache.hadoop.ozone.s3.metrics;

import static java.net.HttpURLConnection.HTTP_CONFLICT;
import static java.net.HttpURLConnection.HTTP_OK;
import static java.util.Collections.singletonList;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.abortMultipartUpload;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertStatus;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.completeMultipartUpload;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.delete;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.deleteBucketTagging;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.deleteTagging;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.get;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.getBucketTagging;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.getTagging;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.listParts;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.putBucketTagging;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.putTagging;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.uploadPart;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BUCKET_ALREADY_EXISTS;
import static org.apache.hadoop.ozone.s3.util.S3Consts.COPY_SOURCE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STORAGE_CLASS_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.apache.hadoop.ozone.s3.util.S3Utils.urlEncode;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import org.apache.hadoop.metrics2.impl.MetricsCollectorImpl;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.s3.endpoint.BucketEndpoint;
import org.apache.hadoop.ozone.s3.endpoint.CompleteMultipartUploadRequest.Part;
import org.apache.hadoop.ozone.s3.endpoint.EndpointBuilder;
import org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils;
import org.apache.hadoop.ozone.s3.endpoint.ObjectEndpoint;
import org.apache.hadoop.ozone.s3.endpoint.RootEndpoint;
import org.apache.hadoop.ozone.s3.endpoint.TestBucketAcl;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.http.HttpStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link S3GatewayMetrics}.
 */
public class TestS3GatewayMetrics {

  private String bucketName = OzoneConsts.BUCKET;
  private String keyName = OzoneConsts.KEY;
  private OzoneClient clientStub;
  private BucketEndpoint bucketEndpoint;
  private RootEndpoint rootEndpoint;
  private ObjectEndpoint keyEndpoint;
  private OzoneBucket bucket;
  private HttpHeaders headers;
  private static final String ACL_MARKER = "acl";
  private static final String CONTENT = "0123456789";
  private S3GatewayMetrics metrics;

  @BeforeEach
  public void setup() throws Exception {
    clientStub = new OzoneClientStub();
    clientStub.getObjectStore().createS3Bucket(bucketName);
    bucket = clientStub.getObjectStore().getS3Bucket(bucketName);
    bucket.createKey("file1", 0).close();

    headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn(
        "STANDARD");
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256))
        .thenReturn("UNSIGNED-PAYLOAD");


    bucketEndpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setHeaders(headers)
        .build();

    rootEndpoint = EndpointBuilder.newRootEndpointBuilder()
        .setClient(clientStub)
        .build();

    keyEndpoint = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(clientStub)
        .setHeaders(headers)
        .build();

    metrics = bucketEndpoint.getMetrics();
  }

  /**
   * Bucket Level Endpoints.
   */

  @Test
  public void testHeadBucketSuccess() throws Exception {

    long oriMetric = metrics.getHeadBucketSuccess();

    bucketEndpoint.head(bucketName);

    long curMetric = metrics.getHeadBucketSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testListBucketSuccess() throws Exception {

    long oriMetric = metrics.getListS3BucketsSuccess();

    rootEndpoint.get().getEntity();

    long curMetric = metrics.getListS3BucketsSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetBucketSuccess() throws Exception {
    long oriMetric = metrics.getGetBucketSuccess();

    bucketEndpoint.get(bucketName).getEntity();

    long curMetric = metrics.getGetBucketSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetBucketFailure() throws Exception {
    long oriMetric = metrics.getGetBucketFailure();

    // Searching for a bucket that does not exist
    OS3Exception e = assertThrows(OS3Exception.class, () -> bucketEndpoint.get("newBucket"));
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getCode(), e.getCode());
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getErrorMessage(),
        e.getErrorMessage());
    long curMetric = metrics.getGetBucketFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testCreateBucketSuccess() throws Exception {

    long oriMetric = metrics.getCreateBucketSuccess();
    assertDoesNotThrow(() -> bucketEndpoint.put("newBucket", null));
    long curMetric = metrics.getCreateBucketSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testCreateBucketFailure() throws Exception {
    long oriMetric = metrics.getCreateBucketFailure();

    // Creating an error by trying to create a bucket that already exists
    OS3Exception e = assertThrows(OS3Exception.class, () -> bucketEndpoint.put(
        bucketName, null));
    assertEquals(HTTP_CONFLICT, e.getHttpCode());
    assertEquals(BUCKET_ALREADY_EXISTS.getCode(), e.getCode());

    long curMetric = metrics.getCreateBucketFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testDeleteBucketSuccess() throws Exception {
    long oriMetric = metrics.getDeleteBucketSuccess();

    String newBucket = "new-bucket";
    clientStub.getObjectStore().createS3Bucket(newBucket);
    bucketEndpoint.delete(newBucket);

    long curMetric = metrics.getDeleteBucketSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testDeleteBucketFailure() {
    long oriMetric = metrics.getDeleteBucketFailure();

    // Deleting a bucket that does not exist will result in delete failure
    OS3Exception e = assertThrows(OS3Exception.class, () ->
        bucketEndpoint.delete("no-such-bucket"));
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getCode(), e.getCode());
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getErrorMessage(),
        e.getErrorMessage());

    long curMetric = metrics.getDeleteBucketFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetAclSuccess() throws Exception {
    long oriMetric = metrics.getGetAclSuccess();

    bucketEndpoint.queryParamsForTest().set(QueryParams.ACL, ACL_MARKER);
    Response response = bucketEndpoint.get(bucketName);
    long curMetric = metrics.getGetAclSuccess();
    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetAclFailure() throws Exception {
    long oriMetric = metrics.getGetAclFailure();

    bucketEndpoint.queryParamsForTest().set(QueryParams.ACL, ACL_MARKER);
    // Failing the getACL endpoint by applying ACL on a non-Existent Bucket
    OS3Exception e = assertThrows(OS3Exception.class, () -> bucketEndpoint.get("random_bucket"));
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getCode(), e.getCode());
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getErrorMessage(),
        e.getErrorMessage());
    long curMetric = metrics.getGetAclFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testPutAclSuccess() throws Exception {
    long oriMetric = metrics.getPutAclSuccess();

    clientStub.getObjectStore().createS3Bucket("b1");
    InputStream inputBody = TestBucketAcl.class.getClassLoader()
        .getResourceAsStream("userAccessControlList.xml");

    bucketEndpoint.queryParamsForTest().set(QueryParams.ACL, ACL_MARKER);
    bucketEndpoint.put("b1", inputBody);
    inputBody.close();
    long curMetric = metrics.getPutAclSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testPutAclFailure() throws Exception {
    // Failing the putACL endpoint by applying ACL on a non-Existent Bucket
    long oriMetric = metrics.getPutAclFailure();

    InputStream inputBody = TestBucketAcl.class.getClassLoader()
        .getResourceAsStream("userAccessControlList.xml");
    bucketEndpoint.queryParamsForTest().set(QueryParams.ACL, ACL_MARKER);
    try {
      assertThrows(OS3Exception.class, () -> bucketEndpoint.put("unknown_bucket", inputBody));
    } finally {
      inputBody.close();
    }
    long curMetric = metrics.getPutAclFailure();
    assertEquals(1L, curMetric - oriMetric);
  }


  /**
   * Object Level Endpoints.
   */

  @Test
  public void testHeadKeySuccess() throws Exception {
    bucket.createKey(keyName, 0).close();

    long oriMetric = metrics.getHeadKeySuccess();

    keyEndpoint.head(bucketName, keyName);

    long curMetric = metrics.getHeadKeySuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testHeadKeyFailure() throws Exception {
    long oriMetric = metrics.getHeadKeyFailure();

    keyEndpoint.head(bucketName, "unknownKey");

    long curMetric = metrics.getHeadKeyFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testCreateKeySuccess() throws Exception {
    long oriMetric = metrics.getCreateKeySuccess();
    assertSucceeds(() -> put(keyEndpoint, bucketName, keyName, CONTENT));
    long curMetric = metrics.getCreateKeySuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testCreateKeyFailure() {
    long oriMetric = metrics.getCreateKeyFailure();

    // Create the file in a bucket that does not exist
    assertErrorResponse(S3ErrorTable.NO_SUCH_BUCKET, () -> put(keyEndpoint, "unknownBucket", keyName, CONTENT));
    long curMetric = metrics.getCreateKeyFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testDeleteKeySuccess() throws Exception {
    long oriMetric = metrics.getDeleteKeySuccess();
    bucket.createKey(keyName, 0).close();
    assertStatus(HttpStatus.SC_NO_CONTENT, () -> delete(keyEndpoint, bucketName, keyName));
    long curMetric = metrics.getDeleteKeySuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testDeleteKeyFailure() {
    long oriMetric = metrics.getDeleteKeyFailure();
    assertErrorResponse(S3ErrorTable.NO_SUCH_BUCKET, () -> delete(keyEndpoint, "unknownBucket", keyName));
    long curMetric = metrics.getDeleteKeyFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetKeySuccess() throws Exception {
    long oriMetric = metrics.getGetKeySuccess();

    // Create the file
    assertSucceeds(() -> put(keyEndpoint, bucketName, keyName, CONTENT));
    // GET the key from the bucket
    Response response = get(keyEndpoint, bucketName, keyName);
    StreamingOutput stream = (StreamingOutput) response.getEntity();
    stream.write(new ByteArrayOutputStream());
    long curMetric = metrics.getGetKeySuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetKeyFailure() {
    long oriMetric = metrics.getGetKeyFailure();

    // Fetching a non-existent key
    assertErrorResponse(S3ErrorTable.NO_SUCH_KEY,
        () -> get(keyEndpoint, bucketName, "unknownKey"));
    long curMetric = metrics.getGetKeyFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testInitMultiPartUploadSuccess() throws Exception {

    long oriMetric = metrics.getInitMultiPartUploadSuccess();
    EndpointTestUtils.initiateMultipartUpload(keyEndpoint, bucketName, keyName);
    long curMetric = metrics.getInitMultiPartUploadSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testInitMultiPartUploadFailure() {
    long oriMetric = metrics.getInitMultiPartUploadFailure();
    assertErrorResponse(S3ErrorTable.NO_SUCH_BUCKET,
        () -> keyEndpoint.initializeMultipartUpload("unknownBucket", keyName));
    long curMetric = metrics.getInitMultiPartUploadFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testAbortMultiPartUploadSuccess() throws Exception {

    // Initiate the Upload and fetch the upload ID
    String uploadID = initiateMultipartUpload(bucketName, keyName);

    long oriMetric = metrics.getAbortMultiPartUploadSuccess();

    // Abort the Upload Successfully by deleting the key using the Upload-Id
    abortMultipartUpload(keyEndpoint, bucketName, keyName, uploadID);

    long curMetric = metrics.getAbortMultiPartUploadSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testAbortMultiPartUploadFailure() {
    long oriMetric = metrics.getAbortMultiPartUploadFailure();

    // Fail the Abort Method by providing wrong uploadID
    assertErrorResponse(S3ErrorTable.NO_SUCH_UPLOAD,
        () -> abortMultipartUpload(keyEndpoint, bucketName, keyName, "wrongId"));
    long curMetric = metrics.getAbortMultiPartUploadFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testCompleteMultiPartUploadSuccess() throws Exception {
    long oriMetric = metrics.getCompleteMultiPartUploadSuccess();
    String uploadID = initiateMultipartUpload(bucketName, keyName);
    Part part = uploadPart(keyEndpoint, bucketName, keyName, 1, uploadID, CONTENT);

    completeMultipartUpload(keyEndpoint, bucketName, keyName, uploadID, singletonList(part));

    long curMetric = metrics.getCompleteMultiPartUploadSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testCompleteMultiPartUploadFailure() {
    long oriMetric = metrics.getCompleteMultiPartUploadFailure();

    Part part = new Part();
    part.setPartNumber(1);
    part.setETag("etag");
    assertErrorResponse(S3ErrorTable.NO_SUCH_UPLOAD,
        () -> completeMultipartUpload(keyEndpoint, bucketName, "key2", "random", singletonList(part)));

    long curMetric = metrics.getCompleteMultiPartUploadFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testCreateMultipartKeySuccess() throws Exception {
    String uploadID = initiateMultipartUpload(bucketName, keyName);
    long oriMetric = metrics.getCreateMultipartKeySuccess();
    assertSucceeds(() -> put(keyEndpoint, bucketName, keyName, 1, uploadID, CONTENT));
    long curMetric = metrics.getCreateMultipartKeySuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testCreateMultipartKeyFailure() {
    long oriMetric = metrics.getCreateMultipartKeyFailure();
    long oriCreateKeyFailure = metrics.getCreateKeyFailure();

    assertErrorResponse(S3ErrorTable.NO_SUCH_UPLOAD, () -> put(keyEndpoint, bucketName, keyName, 1, "random", CONTENT));

    long curMetric = metrics.getCreateMultipartKeyFailure();
    assertEquals(1L, curMetric - oriMetric);
    assertEquals(0L, metrics.getCreateKeyFailure() - oriCreateKeyFailure);
  }

  @Test
  public void testUploadPartCopyFailureMetrics() throws Exception {
    String uploadID = initiateMultipartUpload(bucketName, "dest");
    long oriCopyFailure = metrics.getCopyObjectFailure();
    long oriCreateKeyFailure = metrics.getCreateKeyFailure();
    long oriMpuFailure = metrics.getCreateMultipartKeyFailure();

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(bucketName + "/" + urlEncode(keyName));
    assertErrorResponse(S3ErrorTable.NO_SUCH_KEY, () -> put(keyEndpoint, bucketName, "dest", 1, uploadID, ""));

    assertEquals(1L, metrics.getCopyObjectFailure() - oriCopyFailure);
    assertEquals(0L, metrics.getCreateKeyFailure() - oriCreateKeyFailure);
    assertEquals(0L, metrics.getCreateMultipartKeyFailure() - oriMpuFailure);
  }

  @Test
  public void testCreateMultipartKeyFailureMissingBucket() {
    long oriMpuFailure = metrics.getCreateMultipartKeyFailure();
    long oriCreateKeyFailure = metrics.getCreateKeyFailure();
    long oriCopyFailure = metrics.getCopyObjectFailure();

    assertErrorResponse(S3ErrorTable.NO_SUCH_BUCKET,
        () -> put(keyEndpoint, "missing-bucket", keyName, 1, "upload-id", CONTENT));

    assertEquals(1L, metrics.getCreateMultipartKeyFailure() - oriMpuFailure);
    assertEquals(0L, metrics.getCreateKeyFailure() - oriCreateKeyFailure);
    assertEquals(0L, metrics.getCopyObjectFailure() - oriCopyFailure);
  }

  @Test
  public void testUploadPartCopyEarlyValidationFailureMetrics() throws Exception {
    String uploadID = initiateMultipartUpload(bucketName, "dest");
    long oriCopyFailure = metrics.getCopyObjectFailure();
    long oriCreateKeyFailure = metrics.getCreateKeyFailure();
    long oriMpuFailure = metrics.getCreateMultipartKeyFailure();

    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(bucketName + "/" + urlEncode(keyName));
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD);
    assertErrorResponse(S3ErrorTable.INVALID_ARGUMENT, () -> put(keyEndpoint, bucketName, "dest", 1, uploadID, ""));

    assertEquals(1L, metrics.getCopyObjectFailure() - oriCopyFailure);
    assertEquals(0L, metrics.getCreateKeyFailure() - oriCreateKeyFailure);
    assertEquals(0L, metrics.getCreateMultipartKeyFailure() - oriMpuFailure);
  }

  @Test
  public void testCreateMultipartKeyFailureInvalidPartNumber() throws Exception {
    String uploadID = initiateMultipartUpload(bucketName, keyName);
    long oriMpuFailure = metrics.getCreateMultipartKeyFailure();
    long oriCreateKeyFailure = metrics.getCreateKeyFailure();
    long oriCopyFailure = metrics.getCopyObjectFailure();

    keyEndpoint.queryParamsForTest().set(QueryParams.UPLOAD_ID, uploadID);
    keyEndpoint.queryParamsForTest().set(QueryParams.PART_NUMBER, "abc");
    assertErrorResponse(S3ErrorTable.INVALID_ARGUMENT, () -> keyEndpoint.put(
        bucketName, keyName, new ByteArrayInputStream(CONTENT.getBytes(StandardCharsets.UTF_8))));

    assertEquals(1L, metrics.getCreateMultipartKeyFailure() - oriMpuFailure);
    assertEquals(0L, metrics.getCreateKeyFailure() - oriCreateKeyFailure);
    assertEquals(0L, metrics.getCopyObjectFailure() - oriCopyFailure);
  }

  @Test
  public void testListPartsSuccess() throws Exception {
    long oriMetric = metrics.getListPartsSuccess();
    String uploadID = initiateMultipartUpload(bucketName, keyName);

    assertSucceeds(() -> listParts(keyEndpoint, bucketName, keyName, uploadID, 3, 0));

    long curMetric = metrics.getListPartsSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testListPartsFailure() {
    long oriMetric = metrics.getListPartsFailure();

    assertErrorResponse(S3ErrorTable.NO_SUCH_UPLOAD,
        () -> listParts(keyEndpoint, bucketName, keyName, "wrong_id", 3, 0));

    long curMetric = metrics.getListPartsFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testCopyObject() throws Exception {

    String destBucket = "b2";
    String destKey = "key2";

    // Create bucket
    clientStub.getObjectStore().createS3Bucket(destBucket);

    // Test for Success of CopyObjectSuccess Metric
    long oriMetric = metrics.getCopyObjectSuccess();

    assertSucceeds(() -> put(keyEndpoint, bucketName, keyName, CONTENT));

    // Add copy header, and then call put
    when(headers.getHeaderString(COPY_SOURCE_HEADER)).thenReturn(
        bucketName + "/" + urlEncode(keyName));

    assertSucceeds(() -> put(keyEndpoint, destBucket, destKey, CONTENT));

    long curMetric = metrics.getCopyObjectSuccess();
    assertEquals(1L, curMetric - oriMetric);

    // Test for Failure of CopyObjectFailure Metric
    oriMetric = metrics.getCopyObjectFailure();

    when(headers.getHeaderString(STORAGE_CLASS_HEADER)).thenReturn("");
    OS3Exception e = assertErrorResponse(S3ErrorTable.INVALID_REQUEST,
        () -> put(keyEndpoint, bucketName, keyName, CONTENT));
    assertThat(e.getErrorMessage()).contains("This copy request is illegal");
    curMetric = metrics.getCopyObjectFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testPutObjectTaggingSuccess() throws Exception {
    long oriMetric = metrics.getPutObjectTaggingSuccess();
    assertSucceeds(() -> put(keyEndpoint, bucketName, keyName, CONTENT));

    assertSucceeds(() -> putTagging(keyEndpoint, bucketName, keyName, getPutTaggingBody()));

    long curMetric = metrics.getPutObjectTaggingSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testPutObjectTaggingFailure() {
    long oriMetric = metrics.getPutObjectTaggingFailure();

    // Put object tagging for nonexistent key
    assertErrorResponse(S3ErrorTable.NO_SUCH_KEY,
        () -> putTagging(keyEndpoint, bucketName, "nonexistent", getPutTaggingBody()));

    long curMetric = metrics.getPutObjectTaggingFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetObjectTaggingSuccess() throws Exception {
    long oriMetric = metrics.getGetObjectTaggingSuccess();
    assertSucceeds(() -> put(keyEndpoint, bucketName, keyName, CONTENT));
    assertSucceeds(() -> putTagging(keyEndpoint, bucketName, keyName, getPutTaggingBody()));
    assertSucceeds(() -> getTagging(keyEndpoint, bucketName, keyName));

    long curMetric = metrics.getGetObjectTaggingSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetObjectTaggingFailure() {
    long oriMetric = metrics.getGetObjectTaggingFailure();

    assertErrorResponse(S3ErrorTable.NO_SUCH_KEY, () -> getTagging(keyEndpoint, bucketName, "nonexistent"));

    long curMetric = metrics.getGetObjectTaggingFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testDeleteObjectTaggingSuccess() throws Exception {
    long oriMetric = metrics.getDeleteObjectTaggingSuccess();
    assertSucceeds(() -> put(keyEndpoint, bucketName, keyName, CONTENT));
    assertSucceeds(() -> putTagging(keyEndpoint, bucketName, keyName, getPutTaggingBody()));
    deleteTagging(keyEndpoint, bucketName, keyName);

    long curMetric = metrics.getDeleteObjectTaggingSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testDeleteObjectTaggingFailure() {
    long oriMetric = metrics.getDeleteObjectTaggingFailure();

    assertErrorResponse(S3ErrorTable.NO_SUCH_KEY, () -> deleteTagging(keyEndpoint, bucketName, "nonexistent"));

    long curMetric = metrics.getDeleteObjectTaggingFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testPutBucketTaggingSuccess() throws Exception {
    long oriMetric = metrics.getPutBucketTaggingSuccess();
    assertSucceeds(() -> putBucketTagging(bucketEndpoint, bucketName, getPutBucketTaggingBody()));

    long curMetric = metrics.getPutBucketTaggingSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testPutBucketTaggingFailure() {
    long oriMetric = metrics.getPutBucketTaggingFailure();

    assertErrorResponse(S3ErrorTable.NO_SUCH_BUCKET,
        () -> putBucketTagging(bucketEndpoint, "nonexistent", getPutBucketTaggingBody()));

    long curMetric = metrics.getPutBucketTaggingFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetBucketTaggingSuccess() throws Exception {
    long oriMetric = metrics.getGetBucketTaggingSuccess();
    assertSucceeds(() -> putBucketTagging(bucketEndpoint, bucketName, getPutBucketTaggingBody()));
    assertSucceeds(() -> getBucketTagging(bucketEndpoint, bucketName));

    long curMetric = metrics.getGetBucketTaggingSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testGetBucketTaggingFailure() {
    long oriMetric = metrics.getGetBucketTaggingFailure();

    assertErrorResponse(S3ErrorTable.NO_SUCH_TAG_SET,
        () -> getBucketTagging(bucketEndpoint, bucketName));

    long curMetric = metrics.getGetBucketTaggingFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testDeleteBucketTaggingSuccess() throws Exception {
    long oriMetric = metrics.getDeleteBucketTaggingSuccess();
    assertSucceeds(() -> putBucketTagging(bucketEndpoint, bucketName, getPutBucketTaggingBody()));
    deleteBucketTagging(bucketEndpoint, bucketName);

    long curMetric = metrics.getDeleteBucketTaggingSuccess();
    assertEquals(1L, curMetric - oriMetric);
  }

  @Test
  public void testDeleteBucketTaggingFailure() {
    long oriMetric = metrics.getDeleteBucketTaggingFailure();

    assertErrorResponse(S3ErrorTable.NO_SUCH_BUCKET,
        () -> deleteBucketTagging(bucketEndpoint, "nonexistent"));

    long curMetric = metrics.getDeleteBucketTaggingFailure();
    assertEquals(1L, curMetric - oriMetric);
  }

  private String initiateMultipartUpload(String bktName, String key) throws IOException, OS3Exception {
    return EndpointTestUtils.initiateMultipartUpload(keyEndpoint, bktName, key);
  }

  private static String getPutTaggingBody() {
    return
        "<Tagging xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\">" +
            "   <TagSet>" +
            "      <Tag>" +
            "         <Key>tag1</Key>" +
            "         <Value>val1</Value>" +
            "      </Tag>" +
            "   </TagSet>" +
            "</Tagging>";
  }

  private static String getPutBucketTaggingBody() {
    return getPutTaggingBody();
  }

  @Test
  public void testPutObjectAclLatencyMetricsSnapshot() {
    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    metrics.getMetrics(collector, true);
    String metricsString = collector.getRecords().toString();
    assertThat(metricsString)
        .contains("PutObjectAclSuccessLatencyNs")
        .contains("PutObjectAclFailureLatencyNs");
  }
}
