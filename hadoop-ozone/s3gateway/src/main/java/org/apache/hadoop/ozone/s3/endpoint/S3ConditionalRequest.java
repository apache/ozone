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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.ACCESS_DENIED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.CONDITIONAL_REQUEST_CONFLICT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PRECOND_FAILED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Utils.parseETag;
import static org.apache.hadoop.ozone.s3.util.S3Utils.wrapInQuotes;

import java.text.ParseException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.ResponseBuilder;
import javax.ws.rs.core.Response.Status;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.web.utils.OzoneUtils;

/**
 * Shared parsing and evaluation for S3 conditional requests.
 */
final class S3ConditionalRequest {

  private S3ConditionalRequest() {
  }

  /**
   * Context for evaluating preconditions, defining which headers to check
   * and how to handle cache validation scenarios.
   */
  enum PreconditionContext {
    /**
     * For GET/HEAD requests. Returns 304 Not Modified when If-None-Match
     * matches or If-Modified-Since is not satisfied (cache validation).
     */
    READ(
        S3Consts.IF_MATCH_HEADER,
        S3Consts.IF_NONE_MATCH_HEADER,
        S3Consts.IF_MODIFIED_SINCE_HEADER,
        S3Consts.IF_UNMODIFIED_SINCE_HEADER),

    /**
     * For CopyObject and UploadPartCopy source validation. Always throws 412 Precondition Failed
     * when any condition is not met (no 304 responses).
     */
    COPY_SOURCE(
        S3Consts.COPY_SOURCE_IF_MATCH,
        S3Consts.COPY_SOURCE_IF_NONE_MATCH,
        S3Consts.COPY_SOURCE_IF_MODIFIED_SINCE,
        S3Consts.COPY_SOURCE_IF_UNMODIFIED_SINCE);

    private final String ifMatchHeader;
    private final String ifNoneMatchHeader;
    private final String ifModifiedSinceHeader;
    private final String ifUnmodifiedSinceHeader;

    PreconditionContext(String ifMatchHeader, String ifNoneMatchHeader,
        String ifModifiedSinceHeader, String ifUnmodifiedSinceHeader) {
      this.ifMatchHeader = ifMatchHeader;
      this.ifNoneMatchHeader = ifNoneMatchHeader;
      this.ifModifiedSinceHeader = ifModifiedSinceHeader;
      this.ifUnmodifiedSinceHeader = ifUnmodifiedSinceHeader;
    }

    String conditionName(String header) {
      return this == COPY_SOURCE ? S3Consts.COPY_SOURCE_HEADER + "-" + header : header;
    }
  }

  /**
   * Evaluates preconditions based on the given context.
   *
   * @param headers HTTP headers containing the conditional headers
   * @param keyPath path of the key for error messages
   * @param key the key metadata
   * @param context determines which headers to check and response behavior
   * @return Response with 304 status for READ context cache hits, null otherwise
   * @throws OS3Exception with 412 Precondition Failed if conditions are not met
   */
  static Response evaluatePreconditions(HttpHeaders headers,
      String keyPath, OzoneKey key, PreconditionContext context) throws OS3Exception {
    String currentETag = key.getMetadata().get(OzoneConsts.ETAG);

    String ifMatch = headers.getHeaderString(context.ifMatchHeader);
    if (ifMatch != null && !eTagMatches(ifMatch, currentETag)) {
      throw newError(PRECOND_FAILED, keyPath).withCondition(context.conditionName(S3Consts.IF_MATCH_HEADER));
    }

    String ifUnmodifiedSince = headers.getHeaderString(context.ifUnmodifiedSinceHeader);
    if (ifMatch == null && ifUnmodifiedSince != null
        && !matchesIfUnmodifiedSince(key, ifUnmodifiedSince)) {
      throw newError(PRECOND_FAILED, keyPath).withCondition(context.conditionName(S3Consts.IF_UNMODIFIED_SINCE_HEADER));
    }

    String ifNoneMatch = headers.getHeaderString(context.ifNoneMatchHeader);
    if (ifNoneMatch != null) {
      if (eTagMatches(ifNoneMatch, currentETag)) {
        if (context == PreconditionContext.COPY_SOURCE) {
          throw newError(PRECOND_FAILED, keyPath).withCondition(context.conditionName(S3Consts.IF_NONE_MATCH_HEADER));
        }
        return buildNotModifiedResponse(key);
      }
      return null;
    }

    String ifModifiedSince = headers.getHeaderString(context.ifModifiedSinceHeader);
    if (ifModifiedSince != null && !matchesIfModifiedSince(key, ifModifiedSince)) {
      if (context == PreconditionContext.COPY_SOURCE) {
        throw newError(PRECOND_FAILED, keyPath).withCondition(context.conditionName(S3Consts.IF_MODIFIED_SINCE_HEADER));
      }
      return buildNotModifiedResponse(key);
    }

    return null;
  }

  static OS3Exception withWriteCondition(OS3Exception error, HttpHeaders headers) {
    return withWriteCondition(error, headers.getHeaderString(S3Consts.IF_MATCH_HEADER) != null,
        headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER) != null);
  }

  static OS3Exception withWriteCondition(OS3Exception error, WriteConditions conditions) {
    return withWriteCondition(error, conditions.hasIfMatch(), conditions.hasIfNoneMatch());
  }

  private static OS3Exception withWriteCondition(OS3Exception error, boolean ifMatch, boolean ifNoneMatch) {
    if (PRECOND_FAILED.getCode().equals(error.getCode())
        || CONDITIONAL_REQUEST_CONFLICT.getCode().equals(error.getCode())) {
      if (ifMatch) {
        error.withCondition(S3Consts.IF_MATCH_HEADER);
      } else if (ifNoneMatch) {
        error.withCondition(S3Consts.IF_NONE_MATCH_HEADER);
      }
    }
    return error;
  }

  /**
   * Evaluates If-Range for a GET or HEAD request, see RFC 9110, section 13.1.5. The Range header applies only if
   * If-Range is absent, or exactly the current ETag of the key, or exactly its Last-Modified if the key has no ETag.
   *
   * @return true if the Range header applies, false if it must be ignored
   * @throws OS3Exception with 403 Access Denied if the request has a signed Range, but an unsigned If-Range
   */
  static boolean evaluateIfRange(HttpHeaders headers, SignatureInfo signatureInfo, OzoneKey key) throws OS3Exception {
    String ifRange = headers.getHeaderString(S3Consts.IF_RANGE_HEADER);
    if (ifRange == null) {
      return true;
    }

    // Like in S3, If-Range must be signed if Range is signed. Otherwise, a presigned URL for a part of an object could
    // be used to get the full object.
    String[] signedHeaders = StringUtils.split(signatureInfo.getSignedHeaders(), ';');
    if (Strings.CI.equalsAny(S3Consts.RANGE_HEADER, signedHeaders)
        && !Strings.CI.equalsAny(S3Consts.IF_RANGE_HEADER, signedHeaders)) {
      throw newError(ACCESS_DENIED, key.getName())
          .withMessage("There were headers present in the request which were not signed: " + S3Consts.IF_RANGE_HEADER);
    }

    // S3 also accepts a weak ETag or a date, but those do not guarantee the same bytes: two versions of a key can have
    // the same Last-Modified. It counts only for keys without an ETag, e.g. written through ofs. Chrome can add it to
    // range requests for them, and PDF.js can fail if it gets the whole file instead.
    String eTag = key.getMetadata().get(OzoneConsts.ETAG);
    return ifRange.equals(StringUtils.isEmpty(eTag) ? ObjectEndpoint.formatLastModified(key) : wrapInQuotes(eTag));
  }

  static WriteConditions parseWriteConditions(HttpHeaders headers,
      String keyPath) throws OS3Exception {
    return parseWriteConditions(headers, keyPath, Map.of());
  }

  static WriteConditions parseWriteConditions(HttpHeaders headers, String keyPath,
      Map<String, List<String>> signedQuery) throws OS3Exception {
    String ifNoneMatch = writeCondition(headers, signedQuery, S3Consts.IF_NONE_MATCH_HEADER, keyPath);
    String ifMatch = writeCondition(headers, signedQuery, S3Consts.IF_MATCH_HEADER, keyPath);
    if (ifNoneMatch != null && ifMatch != null) {
      OS3Exception ex = newError(INVALID_REQUEST, keyPath);
      ex.setErrorMessage(
          "If-Match and If-None-Match cannot be specified together.");
      throw ex;
    }

    return new WriteConditions(ifNoneMatch, ifMatch);
  }

  private static String writeCondition(HttpHeaders headers, Map<String, List<String>> signedQuery, String name,
      String keyPath) throws OS3Exception {
    String header = headers.getHeaderString(name);
    if (header != null && StringUtils.isBlank(header)) {
      if (S3Consts.IF_MATCH_HEADER.equals(name)) {
        throw emptyIfMatchError(headers, signedQuery, keyPath);
      }
      throw newError(INVALID_REQUEST, keyPath).withMessage(name + " header cannot be empty.");
    }
    List<String> values = signedQuery.get(name);
    if (values == null) {
      return StringUtils.trim(header);
    }
    if (values.size() != 1 || StringUtils.isBlank(values.get(0))) {
      throw newError(INVALID_REQUEST, keyPath).withMessage(name + " must have exactly one non-empty query value.");
    }
    String value = values.get(0).trim();
    if (header != null && !header.trim().equals(value)) {
      throw newError(INVALID_REQUEST, keyPath).withMessage(name + " header and query parameter must match.");
    }
    return value;
  }

  private static OS3Exception emptyIfMatchError(HttpHeaders headers, Map<String, List<String>> signedQuery,
      String keyPath) {
    boolean hasOtherCondition = headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER) != null
        || headers.getHeaderString(S3Consts.IF_MODIFIED_SINCE_HEADER) != null
        || headers.getHeaderString(S3Consts.IF_UNMODIFIED_SINCE_HEADER) != null
        || headers.getHeaderString("x-amz-if-match-size") != null
        || headers.getHeaderString("x-amz-if-match-last-modified-time") != null
        || signedQuery.containsKey(S3Consts.IF_MATCH_HEADER)
        || signedQuery.containsKey(S3Consts.IF_NONE_MATCH_HEADER);
    return newError(hasOtherCondition ? INVALID_REQUEST : INVALID_ARGUMENT, keyPath)
        .withArgumentName(S3Consts.IF_MATCH_HEADER).withMessage("If-Match header cannot be empty.");
  }

  static DeleteCondition parseDeleteCondition(HttpHeaders headers, String keyPath)
      throws OS3Exception {
    String ifMatch = headers.getHeaderString(S3Consts.IF_MATCH_HEADER);
    if (ifMatch != null && StringUtils.isBlank(ifMatch)) {
      throw emptyIfMatchError(headers, Map.of(), keyPath);
    }
    return new DeleteCondition(ifMatch);
  }

  /**
   * Creates the condition for one object of a DeleteObjects request.
   *
   * @param eTag the ETag given for the object, null to delete it unconditionally
   */
  static DeleteCondition parseDeleteCondition(String eTag) {
    return new DeleteCondition(eTag);
  }

  private static Response buildNotModifiedResponse(OzoneKey key) {
    ResponseBuilder responseBuilder = Response.status(Status.NOT_MODIFIED);
    ObjectEndpoint.addEntityTagHeader(responseBuilder, key);
    ObjectEndpoint.addLastModifiedDate(responseBuilder, key);
    return responseBuilder.build();
  }

  private static boolean eTagMatches(String headerValue, String currentETag) {
    if (headerValue == null) {
      return false;
    }

    // RFC 9110 define: "If the field value is a list of entity tags, the condition is true if any of the listed tags
    // match the entity tag of the selected representation.". // Not sure if AWS S3 allow it, keep flexibility first.
    for (String candidate : headerValue.split(",")) {
      String parsedCandidate = parseETag(candidate);
      if ("*".equals(parsedCandidate)) {
        return true;
      }
      if (currentETag != null
          && currentETag.equals(parsedCandidate)) {
        return true;
      }
    }
    return false;
  }

  private static boolean matchesIfModifiedSince(OzoneKey key, String headerValue) {
    Instant since = parseConditionalInstant(headerValue);
    if (since == null) {
      return true;
    }
    Instant lastModified = key.getModificationTime()
        .truncatedTo(ChronoUnit.SECONDS);
    return lastModified.isAfter(since);
  }

  private static boolean matchesIfUnmodifiedSince(OzoneKey key, String headerValue) {
    Instant since = parseConditionalInstant(headerValue);
    if (since == null) {
      return true;
    }
    Instant lastModified = key.getModificationTime().truncatedTo(ChronoUnit.SECONDS);
    return !lastModified.isAfter(since);
  }

  private static Instant parseConditionalInstant(String headerValue) {
    if (headerValue == null) {
      return null;
    }
    try {
      Instant since = Instant.ofEpochMilli(OzoneUtils.formatDate(headerValue));
      if (since.isAfter(Instant.now())) {
        return null;
      }
      return since.truncatedTo(ChronoUnit.SECONDS);
    } catch (IllegalArgumentException | ParseException ex) {
      return null;
    }
  }

  static final class WriteConditions {
    private final String ifNoneMatch;
    private final String ifMatch;

    private WriteConditions(String ifNoneMatch, String ifMatch) {
      this.ifNoneMatch = ifNoneMatch;
      this.ifMatch = ifMatch;
    }

    boolean hasIfNoneMatch() {
      return ifNoneMatch != null;
    }

    boolean isCreateIfAbsent() {
      return "*".equals(parseETag(ifNoneMatch));
    }

    String getExcludedETag() {
      return isCreateIfAbsent() ? null : parseETag(ifNoneMatch);
    }

    boolean hasIfMatch() {
      return ifMatch != null;
    }

    String getExpectedETag() {
      return parseETag(ifMatch);
    }
  }

  static final class DeleteCondition {
    private final String ifMatch;

    private DeleteCondition(String ifMatch) {
      this.ifMatch = ifMatch;
    }

    boolean hasIfMatch() {
      return ifMatch != null;
    }

    String getExpectedETag() {
      return parseETag(ifMatch);
    }
  }
}
