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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.util.function.Supplier;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.http.HttpStatus;
import org.apache.ratis.util.MemoizedSupplier;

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

  private static final String DIRECTORY_BUCKET_TYPE = "Directory";

  private static final Supplier<MessageUnmarshaller<CreateBucketConfiguration>> UNMARSHALLER =
      MemoizedSupplier.valueOf(() -> new MessageUnmarshaller<>(CreateBucketConfiguration.class));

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
        getClient().getObjectStore().createS3Bucket(bucketName, BucketLayout.FILE_SYSTEM_OPTIMIZED);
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
   * Check whether the CreateBucketConfiguration in the request body, if any, asks for a directory bucket.
   */
  private static boolean isDirectoryBucketRequest(String bucketName, InputStream body)
      throws IOException, OS3Exception {
    if (body == null) {
      return false;
    }
    // Read one byte to detect an empty body: InputStream#available() may return 0 before the body is buffered.
    PushbackInputStream configuration = new PushbackInputStream(body);
    int firstByte = configuration.read();
    if (firstByte == -1) {
      return false;
    }
    configuration.unread(firstByte);

    String bucketType;
    try {
      bucketType = UNMARSHALLER.get().readFrom(configuration).getBucketType();
    } catch (WebApplicationException ex) {
      throw newError(MALFORMED_XML, bucketName, ex);
    }
    if (bucketType == null) {
      return false;
    }
    if (!DIRECTORY_BUCKET_TYPE.equals(bucketType)) {
      throw newError(MALFORMED_XML, bucketName);
    }
    return true;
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
