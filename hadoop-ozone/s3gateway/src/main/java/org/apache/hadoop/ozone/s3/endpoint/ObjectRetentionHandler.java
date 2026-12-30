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
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.BYPASS_GOVERNANCE_RETENTION_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CHECKSUM_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.s3.endpoint.ObjectEndpoint.ObjectRequestContext;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Utils;

/** Handle requests for object retention. */
class ObjectRetentionHandler extends ObjectOperationHandler {
  private static final int MAX_BODY_BYTES = 64 * 1024;

  @Override
  Response handleGetRequest(ObjectRequestContext context, String keyName) throws IOException, OS3Exception {
    if (context.ignore(getAction())) {
      return null;
    }
    try {
      // Versioning is not implemented; ignoring versionId would return the retention of the current object.
      if (isUnsupportedVersionId(queryParams().get(S3Consts.QueryParams.VERSION_ID))) {
        throw newError(NOT_IMPLEMENTED, keyName);
      }
      ObjectRetention retention = getClientProtocol().getObjectRetention(null, context.getBucketName(), keyName);
      getMetrics().updateGetObjectRetentionSuccessStats(context.getStartNanos());
      return Response.ok(S3ObjectRetention.fromObjectRetention(retention), MediaType.APPLICATION_XML_TYPE).build();
    } catch (Exception e) {
      getMetrics().updateGetObjectRetentionFailureStats(context.getStartNanos());
      throw e;
    }
  }

  @Override
  Response handlePutRequest(ObjectRequestContext context, String keyName, InputStream body) throws IOException {
    if (context.ignore(getAction())) {
      return null;
    }
    try {
      HttpHeaders headers = getHeaders();
      String bucket = context.getBucketName();
      if (StringUtils.isNotEmpty(headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER))) {
        S3Owner.verifyBucketOwnerCondition(headers, bucket, context.getBucket().getOwner());
      }
      String volume = context.getCachedVolumeName();
      if (isUnsupportedVersionId(queryParams().get(S3Consts.QueryParams.VERSION_ID))) {
        throw newError(NOT_IMPLEMENTED, keyName);
      }
      byte[] xml = body.readNBytes(MAX_BODY_BYTES + 1);
      if (xml.length > MAX_BODY_BYTES) {
        throw newError(PAYLOAD_TOO_LARGE, keyName);
      }
      String contentMD5 = headers.getHeaderString(CHECKSUM_HEADER);
      if (contentMD5 != null) {
        S3Utils.validateContentMD5(contentMD5, DigestUtils.md5Hex(xml), keyName);
      }
      ObjectRetention retention = PutObjectRetentionRequest.read(new ByteArrayInputStream(xml), keyName);
      boolean bypass = readBypassHeader(headers, keyName);
      getClientProtocol().setObjectRetention(volume, bucket, keyName, retention, bypass);
      getMetrics().updatePutObjectRetentionSuccessStats(context.getStartNanos());
      return Response.ok().build();
    } catch (IOException | RuntimeException e) {
      getMetrics().updatePutObjectRetentionFailureStats(context.getStartNanos());
      throw e;
    }
  }

  private static boolean readBypassHeader(HttpHeaders headers, String keyName) {
    String value = headers.getHeaderString(BYPASS_GOVERNANCE_RETENTION_HEADER);
    if (value == null || "false".equalsIgnoreCase(value)) {
      return false;
    }
    if ("true".equalsIgnoreCase(value)) {
      return true;
    }
    throw newError(INVALID_ARGUMENT, keyName)
        .withMessage(BYPASS_GOVERNANCE_RETENTION_HEADER + " must be true or false");
  }

  @Override
  S3GAction getAction() {
    if (queryParams().get(S3Consts.QueryParams.RETENTION) == null) {
      return null;
    }
    switch (getContext().getMethod()) {
    case HttpMethod.GET:
      return S3GAction.GET_OBJECT_RETENTION;
    case HttpMethod.PUT:
      return S3GAction.PUT_OBJECT_RETENTION;
    default:
      return S3GAction.NOT_IMPLEMENTED;
    }
  }
}
