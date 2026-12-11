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
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_BUCKET_NUM_LIMIT;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.io.IOUtils;
import org.apache.commons.io.input.BoundedInputStream;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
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

  // Fits a CreateBucketConfiguration including Location, Bucket, and up to 50 bucket tags with XML escaping.
  static final int MAX_CREATE_BUCKET_BODY_SIZE = 128 * 1024;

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
      CreateBucketConfiguration configuration = readConfiguration(bucketName, body);
      String bucketType;
      List<S3Tagging.Tag> tagList;
      try {
        bucketType = configuration.getBucketType();
        tagList = configuration.getTags();
      } catch (IllegalArgumentException ex) {
        throw newError(MALFORMED_XML, bucketName, ex);
      }
      boolean directoryBucket = isDirectoryBucketRequest(bucketName, bucketType);
      Map<String, String> tags =
          validateAndGetTagging(tagList, S3Tagging.Tag::getKey, S3Tagging.Tag::getValue, TAG_BUCKET_NUM_LIMIT);

      if (directoryBucket) {
        try {
          getClient().getObjectStore().createS3Bucket(bucketName, BucketLayout.FILE_SYSTEM_OPTIMIZED, tags);
        } catch (OMException ex) {
          if (ex.getResult() == OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION) {
            throw newError(NOT_IMPLEMENTED, bucketName, ex)
                .withMessage("Directory buckets require bucket layout support to be finalized.");
          }
          throw ex;
        }
      } else {
        getClient().getObjectStore().createS3Bucket(bucketName, tags);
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
   * Read the CreateBucketConfiguration in the request body, or an empty one if there is no body.
   */
  private static CreateBucketConfiguration readConfiguration(String bucketName, InputStream body)
      throws IOException, OS3Exception {
    if (body == null) {
      return new CreateBucketConfiguration();
    }
    byte[] configuration = IOUtils.toByteArray(BoundedInputStream.builder()
        .setInputStream(body)
        .setMaxCount(MAX_CREATE_BUCKET_BODY_SIZE + 1L)
        .setPropagateClose(false)
        .get());
    if (configuration.length > MAX_CREATE_BUCKET_BODY_SIZE) {
      throw newError(PAYLOAD_TOO_LARGE, bucketName);
    }
    if (configuration.length == 0) {
      return new CreateBucketConfiguration();
    }

    try {
      return UNMARSHALLER.get().readFrom(new ByteArrayInputStream(configuration));
    } catch (WebApplicationException | IllegalArgumentException ex) {
      throw newError(MALFORMED_XML, bucketName, ex);
    }
  }

  /**
   * Check whether the requested bucket type, if any, is a directory bucket.
   */
  private static boolean isDirectoryBucketRequest(String bucketName, String bucketType) throws OS3Exception {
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
