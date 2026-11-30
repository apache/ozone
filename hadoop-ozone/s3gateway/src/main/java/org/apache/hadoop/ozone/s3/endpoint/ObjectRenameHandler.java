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

import static org.apache.hadoop.ozone.OzoneConsts.OZONE_URI_DELIMITER;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Utils.parseETag;
import static org.apache.hadoop.ozone.s3.util.S3Utils.urlDecode;

import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.List;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.protocol.RenameObjectOptions;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.s3.endpoint.ObjectEndpoint.ObjectRequestContext;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;

/**
 * Handles RenameObject: {@code PUT /{key}?renameObject} renames the object named by {@code x-amz-rename-source} to
 * the key of the request, within the bucket and without copying its data. OM decides whether the bucket supports it.
 */
class ObjectRenameHandler extends ObjectOperationHandler {

  /** Conditions that are evaluated against the current state of the source or the destination. */
  private static final List<String> UNSUPPORTED_CONDITIONS = Arrays.asList(
      S3Consts.IF_MATCH_HEADER, S3Consts.IF_MODIFIED_SINCE_HEADER, S3Consts.IF_UNMODIFIED_SINCE_HEADER,
      S3Consts.RENAME_SOURCE_IF_NONE_MATCH, S3Consts.RENAME_SOURCE_IF_MODIFIED_SINCE,
      S3Consts.RENAME_SOURCE_IF_UNMODIFIED_SINCE);

  @Override
  Response handlePutRequest(ObjectRequestContext context, String keyName, InputStream body)
      throws IOException, OS3Exception {
    if (context.ignore(getAction())) {
      return null;
    }

    String sourceKey = null;
    try {
      sourceKey = parseSourceKey(keyName);
      if (keyName.endsWith(OZONE_URI_DELIMITER) || sourceKey.endsWith(OZONE_URI_DELIMITER)) {
        throw invalidRequest(keyName, "RenameObject does not support keys that end with '/'.");
      }

      getClientProtocol().renameObject(context.getCachedVolumeName(), context.getBucketName(), sourceKey, keyName,
          parseConditions(keyName));

      getMetrics().updateRenameObjectSuccessStats(context.getStartNanos());
      return Response.ok().build();
    } catch (OMException ex) {
      getMetrics().updateRenameObjectFailureStats(context.getStartNanos());
      switch (ex.getResult()) {
      case KEY_NOT_FOUND:
        throw newError(S3ErrorTable.NO_SUCH_KEY, sourceKey, ex);
      case ETAG_MISMATCH:
      case ETAG_NOT_AVAILABLE:
        // The only ETag condition is the one on the source.
        throw newError(S3ErrorTable.PRECOND_FAILED, sourceKey, ex);
      case NOT_A_FILE:
        throw invalidRequest(keyName, "The destination is a directory, or its path contains a file.");
      case INVALID_KEY_NAME:
        throw invalidRequest(keyName, ex.getMessage());
      case RENAME_OPEN_FILE:
        // The source or the destination is still open for write.
        throw newError(S3ErrorTable.CONDITIONAL_REQUEST_CONFLICT, keyName, ex);
      default:
        throw ex;
      }
    } catch (IOException | RuntimeException ex) {
      getMetrics().updateRenameObjectFailureStats(context.getStartNanos());
      throw ex;
    }
  }

  /**
   * Returns the source key named by {@code x-amz-rename-source}: a URL-encoded key of the same bucket, with an
   * optional leading slash. A plus sign is kept, as only form encoding uses it for a space.
   */
  private String parseSourceKey(String keyName) {
    String source = getHeaders().getHeaderString(S3Consts.RENAME_SOURCE_HEADER);
    if (source != null && source.startsWith(OZONE_URI_DELIMITER)) {
      source = source.substring(1);
    }
    if (source == null || source.isEmpty()) {
      throw invalidRequest(keyName, "The " + S3Consts.RENAME_SOURCE_HEADER + " header must name the source key.");
    }
    try {
      return urlDecode(source.replace("+", "%2B"));
    } catch (IOException | IllegalArgumentException ex) {
      throw invalidRequest(keyName, "The " + S3Consts.RENAME_SOURCE_HEADER + " header could not be URL-decoded.");
    }
  }

  /**
   * Returns the conditions that OM checks as part of the rename: {@code x-amz-rename-source-if-match} and
   * {@code If-None-Match: *}. Rejects the other conditions instead of ignoring them.
   */
  private RenameObjectOptions parseConditions(String keyName) {
    for (String header : UNSUPPORTED_CONDITIONS) {
      if (getHeaders().getHeaderString(header) != null) {
        throw newError(S3ErrorTable.NOT_IMPLEMENTED, keyName);
      }
    }
    RenameObjectOptions.Builder conditions = RenameObjectOptions.newBuilder();
    String sourceIfMatch = parseCondition(S3Consts.RENAME_SOURCE_IF_MATCH, keyName);
    // Any source matches "*", and the source has to exist anyway.
    if (sourceIfMatch != null && !"*".equals(sourceIfMatch)) {
      conditions.setExpectedSourceETag(sourceIfMatch);
    }
    String ifNoneMatch = parseCondition(S3Consts.IF_NONE_MATCH_HEADER, keyName);
    if (ifNoneMatch != null) {
      if (!"*".equals(ifNoneMatch)) {
        throw newError(S3ErrorTable.NOT_IMPLEMENTED, keyName);
      }
      conditions.setExpectedDestinationGeneration(OzoneConsts.EXPECTED_GEN_CREATE_IF_ABSENT);
    }
    return conditions.build();
  }

  /** Returns the ETag or "*" of the conditional header, null without the header. */
  private String parseCondition(String header, String keyName) {
    String value = getHeaders().getHeaderString(header);
    if (value != null && StringUtils.isBlank(value)) {
      throw invalidRequest(keyName, header + " header cannot be empty.");
    }
    return parseETag(value);
  }

  private static OS3Exception invalidRequest(String keyName, String message) {
    OS3Exception ex = newError(S3ErrorTable.INVALID_REQUEST, keyName);
    ex.setErrorMessage(message);
    return ex;
  }

  @Override
  S3GAction getAction() {
    if (queryParams().get(QueryParams.RENAME_OBJECT) == null) {
      return null;
    }
    return HttpMethod.PUT.equals(getContext().getMethod()) ? S3GAction.RENAME_OBJECT : S3GAction.NOT_IMPLEMENTED;
  }
}
