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

import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Collections;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.s3.endpoint.S3ConditionalRequest.PreconditionContext;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.web.utils.OzoneUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests shared conditional request handling.
 */
class TestS3ConditionalRequest {

  @ParameterizedTest
  @EnumSource(PreconditionContext.class)
  void testFutureDatesAreIgnored(PreconditionContext context) throws Exception {
    Instant future = Instant.now().plusSeconds(86400);
    HttpHeaders headers = mock(HttpHeaders.class);
    OzoneKey key = mock(OzoneKey.class);
    when(key.getMetadata()).thenReturn(Collections.emptyMap());
    String modifiedHeader = context == PreconditionContext.READ
        ? S3Consts.IF_MODIFIED_SINCE_HEADER : S3Consts.COPY_SOURCE_IF_MODIFIED_SINCE;
    String unmodifiedHeader = context == PreconditionContext.READ
        ? S3Consts.IF_UNMODIFIED_SINCE_HEADER : S3Consts.COPY_SOURCE_IF_UNMODIFIED_SINCE;
    when(headers.getHeaderString(modifiedHeader)).thenReturn(OzoneUtils.formatTime(future.toEpochMilli()));
    when(key.getModificationTime()).thenReturn(future.minusSeconds(172800));
    assertNull(S3ConditionalRequest.evaluatePreconditions(headers, "key", key, context));

    when(headers.getHeaderString(modifiedHeader)).thenReturn(null);
    when(headers.getHeaderString(unmodifiedHeader)).thenReturn(OzoneUtils.formatTime(future.toEpochMilli()));
    when(key.getModificationTime()).thenReturn(future.plusSeconds(86400));
    assertNull(S3ConditionalRequest.evaluatePreconditions(headers, "key", key, context));
  }

  @ParameterizedTest
  @CsvSource({
      "etag, '\"etag\"', true",
      "etag, etag, false",
      "etag, 'W/\"etag\"', false",
      "etag, '\"other\", \"etag\"', false",
      "etag, *, false",
      "etag, '', false",
      "etag, 'Wed, 01 Jan 2020 00:00:00 GMT', false",
      "'', '', false",
      ", 'Tue, 31 Dec 2019 23:59:59 GMT', false",
      ", 'Wed, 01 Jan 2020 00:00:00 GMT', true",
      ", 'Wed, 01 Jan 2020 00:00:01 GMT', false"
  })
  void testIfRange(String eTag, String ifRange, boolean rangeApplies) {
    assertEquals(rangeApplies, evaluateIfRange(eTag, ifRange, "host"));
  }

  @Test
  void testIfRangeMustBeSignedIfRangeIsSigned() {
    assertErrorResponse(S3ErrorTable.ACCESS_DENIED, () -> evaluateIfRange("etag", "\"etag\"", "host;range"));
    assertTrue(evaluateIfRange("etag", "\"etag\"", "host;if-range;range"));
  }

  private static boolean evaluateIfRange(String eTag, String ifRange, String signedHeaders) {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(S3Consts.IF_RANGE_HEADER)).thenReturn(ifRange);
    SignatureInfo signatureInfo = new SignatureInfo.Builder(SignatureInfo.Version.V4)
        .setSignedHeaders(signedHeaders)
        .build();
    OzoneKey key = mock(OzoneKey.class);
    when(key.getMetadata()).thenReturn(
        eTag == null ? Collections.emptyMap() : Collections.singletonMap(OzoneConsts.ETAG, eTag));
    when(key.getModificationTime()).thenReturn(Instant.parse("2020-01-01T00:00:00.500Z"));

    return S3ConditionalRequest.evaluateIfRange(headers, signatureInfo, key);
  }

  @ParameterizedTest
  @CsvSource({"READ, 0", "READ, 500", "COPY_SOURCE, 0", "COPY_SOURCE, 500"})
  void testSameSecondDateConditions(PreconditionContext context, long millis) throws Exception {
    Instant since = Instant.parse("2020-01-01T00:00:00Z");
    HttpHeaders headers = mock(HttpHeaders.class);
    OzoneKey key = mock(OzoneKey.class);
    when(key.getMetadata()).thenReturn(Collections.emptyMap());
    when(key.getModificationTime()).thenReturn(since.plusMillis(millis));
    String modifiedHeader = context == PreconditionContext.READ
        ? S3Consts.IF_MODIFIED_SINCE_HEADER : S3Consts.COPY_SOURCE_IF_MODIFIED_SINCE;
    String unmodifiedHeader = context == PreconditionContext.READ
        ? S3Consts.IF_UNMODIFIED_SINCE_HEADER : S3Consts.COPY_SOURCE_IF_UNMODIFIED_SINCE;
    when(headers.getHeaderString(modifiedHeader)).thenReturn(OzoneUtils.formatTime(since.toEpochMilli()));
    if (context == PreconditionContext.READ) {
      try (Response response = S3ConditionalRequest.evaluatePreconditions(headers, "key", key, context)) {
        assertEquals(304, response.getStatus());
      }
    } else {
      OS3Exception ex = assertThrows(OS3Exception.class,
          () -> S3ConditionalRequest.evaluatePreconditions(headers, "key", key, context));
      assertEquals(412, ex.getHttpCode());
    }

    when(headers.getHeaderString(modifiedHeader)).thenReturn(null);
    when(headers.getHeaderString(unmodifiedHeader)).thenReturn(OzoneUtils.formatTime(since.toEpochMilli()));
    assertNull(S3ConditionalRequest.evaluatePreconditions(headers, "key", key, context));
  }

  @ParameterizedTest
  @CsvSource({
      "READ, If-Match, wrong, If-Match",
      "COPY_SOURCE, x-amz-copy-source-if-match, wrong, x-amz-copy-source-If-Match",
      "COPY_SOURCE, x-amz-copy-source-if-none-match, etag, x-amz-copy-source-If-None-Match"
  })
  void testFailedETagConditionXml(PreconditionContext context, String header, String value, String condition) {
    HttpHeaders headers = mock(HttpHeaders.class);
    OzoneKey key = mock(OzoneKey.class);
    when(key.getMetadata()).thenReturn(Collections.singletonMap(OzoneConsts.ETAG, "etag"));
    when(headers.getHeaderString(header)).thenReturn(value);

    OS3Exception error = assertThrows(OS3Exception.class,
        () -> S3ConditionalRequest.evaluatePreconditions(headers, "key", key, context));
    assertEquals(412, error.getHttpCode());
    assertEquals("PreconditionFailed", error.getCode());
    assertThat(error.toXml()).contains("<Condition>" + condition + "</Condition>");
  }

  @ParameterizedTest
  @CsvSource({
      "READ, If-Unmodified-Since, -1, If-Unmodified-Since",
      "COPY_SOURCE, x-amz-copy-source-if-modified-since, 1, x-amz-copy-source-If-Modified-Since",
      "COPY_SOURCE, x-amz-copy-source-if-unmodified-since, -1, x-amz-copy-source-If-Unmodified-Since"
  })
  void testFailedDateConditionXml(PreconditionContext context, String header, long offset, String condition) {
    HttpHeaders headers = mock(HttpHeaders.class);
    OzoneKey key = mock(OzoneKey.class);
    Instant modified = Instant.parse("2020-01-02T00:00:00Z");
    when(key.getMetadata()).thenReturn(Collections.emptyMap());
    when(key.getModificationTime()).thenReturn(modified);
    when(headers.getHeaderString(header))
        .thenReturn(OzoneUtils.formatTime(modified.plusSeconds(offset).toEpochMilli()));

    OS3Exception error = assertThrows(OS3Exception.class,
        () -> S3ConditionalRequest.evaluatePreconditions(headers, "key", key, context));
    assertEquals(412, error.getHttpCode());
    assertEquals("PreconditionFailed", error.getCode());
    assertThat(error.toXml()).contains("<Condition>" + condition + "</Condition>");
  }

  @ParameterizedTest
  @CsvSource({
      "If-None-Match, *",
      "If-Modified-Since, 'Wed, 01 Jan 2020 00:00:00 GMT'",
      "If-Unmodified-Since, 'Wed, 01 Jan 2020 00:00:00 GMT'"
  })
  void testEmptyWriteIfMatchWithAnotherCondition(String name, String value) {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(" ");
    when(headers.getHeaderString(name)).thenReturn(value);
    OS3Exception error = assertThrows(OS3Exception.class,
        () -> S3ConditionalRequest.parseWriteConditions(headers, "key"));
    assertEmptyIfMatchWithAnotherCondition(error);
  }

  @ParameterizedTest
  @CsvSource({
      "If-None-Match, *",
      "x-amz-if-match-size, 1",
      "x-amz-if-match-last-modified-time, 'Wed, 01 Jan 2020 00:00:00 GMT'"
  })
  void testEmptyDeleteIfMatchWithAnotherCondition(String name, String value) {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(" ");
    when(headers.getHeaderString(name)).thenReturn(value);
    OS3Exception error = assertThrows(OS3Exception.class,
        () -> S3ConditionalRequest.parseDeleteCondition(headers, "key"));
    assertEmptyIfMatchWithAnotherCondition(error);
  }

  private static void assertEmptyIfMatchWithAnotherCondition(OS3Exception error) {
    assertEquals("InvalidRequest", error.getCode());
    assertEquals("If-Match header cannot be empty.", error.getErrorMessage());
    assertThat(error.toXml()).contains("<ArgumentName>If-Match</ArgumentName>");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " "})
  void testEmptyWriteIfMatchNamesArgument(String value) {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(value);
    OS3Exception error = assertThrows(OS3Exception.class,
        () -> S3ConditionalRequest.parseWriteConditions(headers, "key"));
    assertEquals(400, error.getHttpCode());
    assertEquals("InvalidArgument", error.getCode());
    assertThat(error.toXml()).contains("<ArgumentName>If-Match</ArgumentName>");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " "})
  void testEmptyDeleteIfMatchNamesArgument(String value) {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn(value);
    OS3Exception error = assertThrows(OS3Exception.class,
        () -> S3ConditionalRequest.parseDeleteCondition(headers, "key"));
    assertEquals(400, error.getHttpCode());
    assertEquals("InvalidArgument", error.getCode());
    assertThat(error.toXml()).contains("<ArgumentName>If-Match</ArgumentName>");
  }

  @ParameterizedTest
  @EnumSource(value = S3ErrorTable.class, names = {"NO_OVERWRITE", "NO_SUCH_KEY", "INVALID_REQUEST"})
  void testUnrelatedWriteErrorsDoNotNameCondition(S3ErrorTable code) {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(S3Consts.IF_MATCH_HEADER)).thenReturn("*");
    OS3Exception error = S3ErrorTable.newError(code, "key");

    assertThat(S3ConditionalRequest.withWriteCondition(error, headers)).isSameAs(error);
    assertEquals(code.getHttpCode(), error.getHttpCode());
    assertEquals(code.getCode(), error.getCode());
    assertThat(error.toXml()).doesNotContain("<Condition");
  }
}
