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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.X_AMZ_CONTENT_SHA256_MISMATCH;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import java.io.IOException;
import java.io.InputStream;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.io.input.BoundedInputStream;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.hadoop.ozone.s3.util.S3ContentSha256Type;
import org.apache.hadoop.ozone.s3.util.S3Utils;
import org.apache.http.HttpStatus;

/**
 * Handler for default bucket CRUD operations.
 * Implements PUT (create bucket) and DELETE operations when no
 * subresource query parameters are present.
 *
 * This handler processes bucket-level requests that do not target
 * specific subresources (such as {@code ?acl}, {@code ?uploads},
 * {@code ?delete} or {@code ?tagging}), which are handled by dedicated handlers.
 *
 * This handler extends EndpointBase to inherit all required functionality
 * (configuration, headers, request context, audit logging, metrics, etc.).
 */
public class BucketCrudHandler extends BucketOperationHandler {

  // Fits a CreateBucketConfiguration including Location, Bucket, and up to 50 bucket tags with XML escaping.
  static final int MAX_CREATE_BUCKET_BODY_SIZE = 128 * 1024;
  private static final byte[] EMPTY_BODY = new byte[0];

  /**
   * Handle only plain PUT bucket (create bucket), not subresources.
   */
  private boolean shouldHandle() {
    return queryParams().get(QueryParams.ACL) == null
        && queryParams().get(QueryParams.UPLOADS) == null
        && queryParams().get(QueryParams.DELETE) == null
        && queryParams().get(QueryParams.TAGGING) == null
        && queryParams().get(QueryParams.LIFECYCLE) == null;
  }

  /**
   * Handle PUT /{bucket} for bucket creation.
   */
  @Override
  Response handlePutRequest(S3RequestContext context, String bucketName, InputStream body)
      throws IOException, OS3Exception {

    if (!shouldHandle()) {
      return null;
    }

    context.setAction(S3GAction.CREATE_BUCKET);

    try {
      if (isDirectoryBucketRequest(bucketName, body)) {
        try {
          getClient().getObjectStore().createS3Bucket(bucketName, BucketLayout.FILE_SYSTEM_OPTIMIZED);
        } catch (OMException ex) {
          if (ex.getResult() == OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION) {
            throw newError(NOT_IMPLEMENTED, bucketName, ex)
                .withMessage("Directory buckets require bucket layout support to be finalized.");
          }
          throw ex;
        }
      } else {
        getClient().getObjectStore().createS3Bucket(bucketName);
      }
      getMetrics().updateCreateBucketSuccessStats(context.getStartNanos());
      return Response.status(HttpStatus.SC_OK)
          .header(HttpHeaders.LOCATION, "/" + bucketName)
          .build();
    } catch (Exception e) {
      getMetrics().updateCreateBucketFailureStats(context.getStartNanos());
      throw e;
    }
  }

  /**
   * Read and validate the CreateBucket request body, and return whether it asks for a directory bucket.
   */
  private boolean isDirectoryBucketRequest(String bucketName, InputStream body) throws OS3Exception {
    byte[] bytes = readRequestBody(bucketName, body);
    validateBodyDigests(bucketName, bytes);
    if (bytes.length == 0) {
      return false;
    }
    return CreateBucketConfiguration.isDirectoryBucket(bytes, bucketName);
  }

  private static byte[] readRequestBody(String bucketName, InputStream body) throws OS3Exception {
    if (body == null) {
      return EMPTY_BODY;
    }
    final byte[] bytes;
    try {
      bytes = IOUtils.toByteArray(BoundedInputStream.builder()
          .setInputStream(body)
          .setMaxCount(MAX_CREATE_BUCKET_BODY_SIZE + 1L)
          .setPropagateClose(false)
          .get());
    } catch (IOException ex) {
      throw newError(INVALID_REQUEST, bucketName, ex)
          .withMessage(StringUtils.defaultIfEmpty(ex.getMessage(), INVALID_REQUEST.getErrorMessage()));
    }
    if (bytes.length > MAX_CREATE_BUCKET_BODY_SIZE) {
      throw newError(PAYLOAD_TOO_LARGE, bucketName);
    }
    return bytes;
  }

  private void validateBodyDigests(String bucketName, byte[] bytes) throws OS3Exception {
    HttpHeaders headers = getHeaders();
    if (headers == null) {
      return;
    }
    String expectedSha256 = headers.getHeaderString(S3Consts.X_AMZ_CONTENT_SHA256);
    if (expectedSha256 != null) {
      S3ContentSha256Type payloadType = S3ContentSha256Type.fromHeaderValue(expectedSha256);
      if (payloadType.isStreaming()) {
        throw newError(INVALID_ARGUMENT, bucketName)
            .withMessage("Streaming payload is not supported for CreateBucket.");
      }
      if (!payloadType.isUnsigned()) {
        S3Utils.validateSignatureHeader(headers, bucketName, true);
        if (!expectedSha256.equalsIgnoreCase(DigestUtils.sha256Hex(bytes))) {
          throw newError(X_AMZ_CONTENT_SHA256_MISMATCH, bucketName);
        }
      }
    }
    String clientContentMD5 = headers.getHeaderString(S3Consts.CHECKSUM_HEADER);
    if (clientContentMD5 != null) {
      S3Utils.validateContentMD5(clientContentMD5, DigestUtils.md5Hex(bytes), bucketName);
    }
  }

  /**
   * Handle DELETE /{bucket} for bucket deletion.
   */
  @Override
  Response handleDeleteRequest(S3RequestContext context, String bucketName)
      throws IOException, OS3Exception {

    if (!shouldHandle()) {
      return null;
    }

    context.setAction(S3GAction.DELETE_BUCKET);

    try {
      if (S3Owner.hasBucketOwnershipVerificationConditions(getHeaders())) {
        OzoneBucket bucket = context.getBucket(bucketName);
        S3Owner.verifyBucketOwnerCondition(getHeaders(), bucketName, bucket.getOwner());
      }
      getClientProtocol().deleteBucket(context.getVolumeName(), bucketName);
    } catch (Exception ex) {
      getMetrics().updateDeleteBucketFailureStats(context.getStartNanos());
      throw ex;
    }

    getMetrics().updateDeleteBucketSuccessStats(context.getStartNanos());
    return Response
        .status(HttpStatus.SC_NO_CONTENT)
        .build();
  }
}
