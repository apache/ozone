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
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CHECKSUM_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_OBJECT_LOCK_MAX_BODY_SIZE;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.function.Supplier;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketRetention;
import org.apache.hadoop.ozone.om.helpers.RetentionUtil;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.hadoop.ozone.s3.util.S3Utils;
import org.apache.ratis.util.MemoizedSupplier;

/**
 * Handles GET and PUT requests for the bucket Object Lock subresource.
 */
class BucketObjectLockHandler extends BucketOperationHandler {

  private static final Supplier<MessageUnmarshaller<ObjectLockConfiguration>> UNMARSHALLER =
      MemoizedSupplier.valueOf(() -> new MessageUnmarshaller<ObjectLockConfiguration>(ObjectLockConfiguration.class) {
        @Override
        protected XmlNamespaceFilter createNamespaceFilter() {
          return new ObjectLockNamespaceFilter();
        }
      });

  @Override
  Response handleGetRequest(S3RequestContext context, String bucketName) throws IOException {
    if (!queryParams().containsKey(QueryParams.OBJECT_LOCK)) {
      return null;
    }
    context.setAction(S3GAction.GET_BUCKET_OBJECT_LOCK_CONFIGURATION);

    Response response;
    try {
      verifyExpectedBucketOwner(context, bucketName, getHeaders());
      BucketRetention retention =
          getClientProtocol().getBucketObjectLockConfiguration(context.getVolumeName(), bucketName);
      response = Response.ok(ObjectLockConfiguration.fromBucketRetention(retention), MediaType.APPLICATION_XML_TYPE)
          .build();
    } catch (IOException | RuntimeException e) {
      getMetrics().updateGetBucketObjectLockConfigurationFailureStats(context.getStartNanos());
      throw e;
    }
    getMetrics().updateGetBucketObjectLockConfigurationSuccessStats(context.getStartNanos());
    return response;
  }

  @Override
  Response handlePutRequest(S3RequestContext context, String bucketName, InputStream body) throws IOException {
    if (!queryParams().containsKey(QueryParams.OBJECT_LOCK)) {
      return null;
    }
    context.setAction(S3GAction.PUT_BUCKET_OBJECT_LOCK_CONFIGURATION);

    try {
      putObjectLockConfiguration(context, bucketName, body);
    } catch (IOException | RuntimeException e) {
      getMetrics().updatePutBucketObjectLockConfigurationFailureStats(context.getStartNanos());
      throw e;
    }
    getMetrics().updatePutBucketObjectLockConfigurationSuccessStats(context.getStartNanos());
    return Response.ok().build();
  }

  private void putObjectLockConfiguration(S3RequestContext context, String bucketName, InputStream body)
      throws IOException {
    HttpHeaders headers = getHeaders();
    ObjectLockConfiguration configuration;
    try {
      byte[] xml = body.readNBytes(S3_OBJECT_LOCK_MAX_BODY_SIZE + 1);
      if (xml.length > S3_OBJECT_LOCK_MAX_BODY_SIZE) {
        throw newError(PAYLOAD_TOO_LARGE, bucketName);
      }
      String contentMD5 = headers == null ? null : headers.getHeaderString(CHECKSUM_HEADER);
      if (contentMD5 != null) {
        S3Utils.validateContentMD5(contentMD5, DigestUtils.md5Hex(xml), bucketName);
      }
      configuration = UNMARSHALLER.get().readFrom(new ByteArrayInputStream(xml));
    } catch (IOException | WebApplicationException e) {
      throw newError(MALFORMED_XML, bucketName, e);
    }

    BucketRetention defaultRetention = configuration.toBucketRetention(bucketName);
    if (!defaultRetention.isEmpty()) {
      try {
        RetentionUtil.validateBucketRetention(defaultRetention);
      } catch (OMException e) {
        throw newError(bucketName, e).withMessage(e.getMessage());
      } catch (IllegalArgumentException e) {
        throw newError(INVALID_ARGUMENT, bucketName, e).withMessage(e.getMessage());
      }
    }

    verifyExpectedBucketOwner(context, bucketName, headers);
    getClientProtocol().setBucketObjectLockConfiguration(context.getVolumeName(), bucketName, defaultRetention);
  }

  private void verifyExpectedBucketOwner(S3RequestContext context, String bucketName, HttpHeaders headers)
      throws IOException {
    String expectedBucketOwner = headers == null ? null : headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER);
    if (expectedBucketOwner != null && !expectedBucketOwner.isEmpty()) {
      S3Owner.verifyBucketOwnerCondition(headers, bucketName, context.getBucket(bucketName).getOwner());
    }
  }
}
