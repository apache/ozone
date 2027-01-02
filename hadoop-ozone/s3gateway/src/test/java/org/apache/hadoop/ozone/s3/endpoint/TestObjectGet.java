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

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_CLIENT_BUFFER_SIZE_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_FSO_DIRECTORY_CREATION_ENABLED;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.get;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_RANGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_URI;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_KEY;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PRECOND_FAILED;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CUSTOM_METADATA_HEADER_PREFIX;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPIRATION_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.IF_MATCH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.IF_MODIFIED_SINCE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.IF_NONE_MATCH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.IF_RANGE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.IF_UNMODIFIED_SINCE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.RANGE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_COUNT_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MultivaluedHashMap;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import org.apache.hadoop.fs.ByteBufferPositionedReadable;
import org.apache.hadoop.fs.Seekable;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneClientTestUtils;
import org.apache.hadoop.ozone.client.OzoneKeyDetails;
import org.apache.hadoop.ozone.client.S3KeyReadResult;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.helpers.LifecycleExpirationInfo;
import org.apache.hadoop.ozone.s3.HeaderPreprocessor;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.util.RFC1123Util;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Test get object.
 */
public class TestObjectGet {

  private static final String CONTENT = "0123456789";
  private static final String BUCKET_NAME = "b1";
  private static final String KEY_NAME = "key1";
  private static final String KEY_WITH_TAG = "keyWithTag";
  public static final String CONTENT_TYPE1 = "video/mp4";
  public static final String CONTENT_TYPE2 = "text/html; charset=UTF-8";
  public static final String CONTENT_LANGUAGE1 = "en-CA";
  public static final String CONTENT_LANGUAGE2 = "de-DE, en-CA";
  public static final String EXPIRES1 = "Wed, 21 Oct 2015 07:29:00 GMT";
  public static final String EXPIRES2 = "Wed, 21 Oct 2015 07:28:00 GMT";
  public static final String CACHE_CONTROL1 = "no-cache";
  public static final String CACHE_CONTROL2 = "max-age=604800";
  public static final String CONTENT_DISPOSITION1 = "inline";
  public static final String CONTENT_DISPOSITION2 = "attachment; "
      + "filename=\"filename.jpg\"";
  public static final String CONTENT_ENCODING1 = "gzip";
  public static final String CONTENT_ENCODING2 = "compress";

  private HttpHeaders headers;
  private ObjectEndpoint rest;
  private OzoneBucket bucket;

  @BeforeEach
  public void init() throws OS3Exception, IOException {
    //GIVEN
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket(BUCKET_NAME);
    bucket = client.getObjectStore().getS3Bucket(BUCKET_NAME);

    headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");

    rest = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();

    assertSucceeds(() -> put(rest, BUCKET_NAME, KEY_NAME, CONTENT));

    // Create a key with object tags
    when(headers.getHeaderString(TAG_HEADER)).thenReturn("tag1=value1&tag2=value2");
    assertSucceeds(() -> put(rest, BUCKET_NAME, KEY_WITH_TAG, CONTENT));
  }

  @Test
  public void testGetObjectExpiration() throws Exception {
    assertNull(get(rest, BUCKET_NAME, KEY_NAME).getHeaderString(EXPIRATION_HEADER));

    OzoneClient client = spy(rest.getClient());
    ClientProtocol proxy = spy(client.getProxy());
    doReturn(proxy).when(client).getProxy();
    doAnswer(invocation -> {
      S3KeyReadResult<?> result = (S3KeyReadResult<?>) invocation.callRealMethod();
      return new S3KeyReadResult<>(result.getKey(),
          new LifecycleExpirationInfo(Instant.parse("2026-11-27T00:00:00Z"), "rule1"));
    }).when(proxy).getS3KeyDetailsWithExpiration(anyString(), anyString());
    ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();

    assertEquals("expiry-date=\"Fri, 27 Nov 2026 00:00:00 GMT\", rule-id=\"rule1\"",
        get(endpoint, BUCKET_NAME, KEY_NAME).getHeaderString(EXPIRATION_HEADER));
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0})
  public void testGetWithNonPositivePartNumber(int partNumber) {
    rest.queryParamsForTest().setInt(S3Consts.QueryParams.PART_NUMBER, partNumber);
    long failureBefore = rest.getMetrics().getGetKeyFailure();

    assertErrorResponse(INVALID_ARGUMENT, () -> get(rest, BUCKET_NAME, KEY_NAME));

    assertThat(rest.getMetrics().getGetKeyFailure() - failureBefore).isEqualTo(1);
  }

  @ParameterizedTest
  @CsvSource({
      "1, bytes=100-200",
      "1, ''",
      "0, bytes=0-4",
      "-1, bytes=0-4",
      "abc, bytes=0-4",
      "'', bytes=0-4"
  })
  public void testGetWithPartNumberAndRange(String partNumber, String range) {
    rest.queryParamsForTest().set(S3Consts.QueryParams.PART_NUMBER, partNumber);
    when(headers.getHeaderString(RANGE_HEADER)).thenReturn(range);
    long failureBefore = rest.getMetrics().getGetKeyFailure();

    OS3Exception exception = assertErrorResponse(INVALID_REQUEST, () -> get(rest, BUCKET_NAME, KEY_NAME));

    assertThat(exception.getErrorMessage())
        .isEqualTo("Cannot specify both Range header and partNumber query parameter");
    assertThat(rest.getMetrics().getGetKeyFailure() - failureBefore).isEqualTo(1);
  }

  @Test
  public void testGetUnreadableKey() {
    String unreadableKey = new String(new byte[] {(byte) 0xae, (byte) 0x8a, '-'}, ISO_8859_1);
    assertErrorResponse(INVALID_URI, () -> get(rest, BUCKET_NAME, unreadableKey));

    String malformedUtf8Key = new String(new byte[] {(byte) 0xff}, UTF_8);
    assertErrorResponse(INVALID_URI, () -> get(rest, BUCKET_NAME, malformedUtf8Key));
  }

  @Test
  public void testGetValidUnicodeKey() throws Exception {
    String unicodeKey = "café.txt";
    assertSucceeds(() -> put(rest, BUCKET_NAME, unicodeKey, CONTENT));
    Response response = get(rest, BUCKET_NAME, unicodeKey);
    assertEquals(String.valueOf(CONTENT.length()),
        response.getHeaderString("Content-Length"));
  }

  @Test
  public void testGet() throws IOException, OS3Exception {
    //WHEN
    Response response = get(rest, BUCKET_NAME, KEY_NAME);

    //THEN
    OzoneClientTestUtils.assertKeyContent(bucket, KEY_NAME, CONTENT);
    assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    assertEquals(String.valueOf(CONTENT.length()),
        response.getHeaderString("Content-Length"));

    try (ByteArrayOutputStream output = new ByteArrayOutputStream()) {
      ((StreamingOutput) response.getEntity()).write(output);
      assertThat(output.toByteArray()).isEqualTo(CONTENT.getBytes(UTF_8));
    }

    DateTimeFormatter.RFC_1123_DATE_TIME
        .parse(response.getHeaderString("Last-Modified"));

    assertNull(response.getHeaderString(TAG_COUNT_HEADER));
  }

  @Test
  public void testGetIfMatch() throws IOException, OS3Exception {
    Response response = get(rest, BUCKET_NAME, KEY_NAME);
    String eTag = response.getHeaderString(HttpHeaders.ETAG);
    assertNotNull(eTag);

    when(headers.getHeaderString(IF_MATCH_HEADER)).thenReturn(eTag);

    response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
  }

  @Test
  public void testGetIfMatchFailure() throws IOException {
    when(headers.getHeaderString(IF_MATCH_HEADER)).thenReturn("\"wrong-etag\"");

    assertErrorResponse(PRECOND_FAILED, () -> get(rest, BUCKET_NAME, KEY_NAME));
  }

  @Test
  public void testGetIfNoneMatchReturnsNotModified() throws IOException, OS3Exception {
    Response response = get(rest, BUCKET_NAME, KEY_NAME);
    String eTag = response.getHeaderString(HttpHeaders.ETAG);
    assertNotNull(eTag);

    when(headers.getHeaderString(IF_NONE_MATCH_HEADER)).thenReturn(eTag);

    response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(Response.Status.NOT_MODIFIED.getStatusCode(),
        response.getStatus());
  }

  @Test
  public void testGetIfModifiedSinceReturnsNotModified()
      throws IOException, OS3Exception {
    when(headers.getHeaderString(IF_MODIFIED_SINCE_HEADER))
        .thenReturn(formatHttpDate(bucket.getKey(KEY_NAME)
            .getModificationTime()));

    Response response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(Response.Status.NOT_MODIFIED.getStatusCode(),
        response.getStatus());
  }

  @Test
  public void testGetIgnoresIfUnmodifiedSinceAfterMatchingIfMatch()
      throws IOException, OS3Exception {
    Response response = get(rest, BUCKET_NAME, KEY_NAME);
    String eTag = response.getHeaderString(HttpHeaders.ETAG);
    assertNotNull(eTag);

    when(headers.getHeaderString(IF_MATCH_HEADER)).thenReturn(eTag);
    when(headers.getHeaderString(IF_UNMODIFIED_SINCE_HEADER))
        .thenReturn(formatHttpDate(bucket.getKey(KEY_NAME)
            .getModificationTime().minusSeconds(60)));

    response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
  }

  @Test
  public void testGetIgnoresIfModifiedSinceWhenIfNoneMatchPresent()
      throws IOException, OS3Exception {
    when(headers.getHeaderString(IF_NONE_MATCH_HEADER))
        .thenReturn("\"different-etag\"");
    when(headers.getHeaderString(IF_MODIFIED_SINCE_HEADER))
        .thenReturn(formatHttpDate(bucket.getKey(KEY_NAME)
            .getModificationTime().plusSeconds(60)));

    Response response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
  }

  @Test
  public void getKeyWithCustomMetadata() throws IOException, OS3Exception {
    final String keyName = "key-with-meta";
    final String metaValue = "mymeta";
    MultivaluedMap<String, String> requestHeaders = new MultivaluedHashMap<>();
    requestHeaders.putSingle(CUSTOM_METADATA_HEADER_PREFIX + "meta1", metaValue);
    when(headers.getRequestHeaders()).thenReturn(requestHeaders);

    assertSucceeds(() -> put(rest, BUCKET_NAME, keyName, CONTENT));

    Response response = get(rest, BUCKET_NAME, keyName);
    assertEquals(metaValue,
        response.getHeaderString(CUSTOM_METADATA_HEADER_PREFIX + "meta1"));
  }

  @Test
  public void getKeyWithTag() throws IOException, OS3Exception {
    //WHEN
    Response response = get(rest, BUCKET_NAME, KEY_WITH_TAG);

    //THEN
    OzoneClientTestUtils.assertKeyContent(bucket, KEY_WITH_TAG, CONTENT);
    assertEquals(String.valueOf(CONTENT.length()),
        response.getHeaderString("Content-Length"));

    DateTimeFormatter.RFC_1123_DATE_TIME
        .parse(response.getHeaderString("Last-Modified"));
    assertEquals("2", response.getHeaderString(TAG_COUNT_HEADER));
  }

  @Test
  public void storedObjectHeadersOnGetAndHead() throws IOException, OS3Exception {
    setDefaultHeader();
    assertSucceeds(() -> put(rest, BUCKET_NAME, KEY_NAME, CONTENT));
    clearRequestHeaderMocks();

    Response response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals("binary/octet-stream",
        response.getHeaderString("Content-Type"));
    assertEquals(CONTENT_LANGUAGE1,
        response.getHeaderString("Content-Language"));
    assertEquals(EXPIRES1,
        response.getHeaderString("Expires"));
    assertEquals(CACHE_CONTROL1,
        response.getHeaderString("Cache-Control"));
    assertEquals(CONTENT_DISPOSITION1,
        response.getHeaderString("Content-Disposition"));
    assertEquals(CONTENT_ENCODING1,
        response.getHeaderString("Content-Encoding"));

    assertEquals(CONTENT_ENCODING1,
        rest.head(BUCKET_NAME, KEY_NAME).getHeaderString("Content-Encoding"));
  }

  @Test
  public void overrideResponseHeader() throws IOException, OS3Exception {
    setDefaultHeader();
    assertSucceeds(() -> put(rest, BUCKET_NAME, KEY_NAME, CONTENT));
    clearRequestHeaderMocks();

    MultivaluedMap<String, String> queryParameter = rest.getContext().getUriInfo().getQueryParameters();
    // overrider request header
    queryParameter.putSingle("response-content-type", CONTENT_TYPE2);
    queryParameter.putSingle("response-content-language", CONTENT_LANGUAGE2);
    queryParameter.putSingle("response-expires", EXPIRES2);
    queryParameter.putSingle("response-cache-control", CACHE_CONTROL2);
    queryParameter.putSingle("response-content-disposition",
        CONTENT_DISPOSITION2);
    queryParameter.putSingle("response-content-encoding", CONTENT_ENCODING2);

    Response response = get(rest, BUCKET_NAME, KEY_NAME);

    assertEquals(CONTENT_TYPE2,
        response.getHeaderString("Content-Type"));
    assertEquals(CONTENT_LANGUAGE2,
        response.getHeaderString("Content-Language"));
    assertEquals(EXPIRES2,
        response.getHeaderString("Expires"));
    assertEquals(CACHE_CONTROL2,
        response.getHeaderString("Cache-Control"));
    assertEquals(CONTENT_DISPOSITION2,
        response.getHeaderString("Content-Disposition"));
    assertEquals(CONTENT_ENCODING2,
        response.getHeaderString("Content-Encoding"));
  }

  @Test
  public void getRangeHeader() throws IOException, OS3Exception {
    Response response;
    when(headers.getHeaderString(RANGE_HEADER)).thenReturn("bytes=0-0");

    response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals("1", response.getHeaderString("Content-Length"));
    assertEquals(String.format("bytes 0-0/%s", CONTENT.length()),
        response.getHeaderString("Content-Range"));

    when(headers.getHeaderString(RANGE_HEADER)).thenReturn("bytes=0-");
    response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(String.valueOf(CONTENT.length()),
        response.getHeaderString("Content-Length"));
    assertEquals(
        String.format("bytes 0-%s/%s", CONTENT.length() - 1, CONTENT.length()),
        response.getHeaderString("Content-Range"));

    assertNull(response.getHeaderString(TAG_COUNT_HEADER));
  }

  @ParameterizedTest
  @ValueSource(strings = {"abcdefghij", "abc"})
  public void getReplacedKeyWithIfRange(String replacement) throws IOException, OS3Exception {
    String eTag = get(rest, BUCKET_NAME, KEY_NAME).getHeaderString(HttpHeaders.ETAG);
    when(headers.getHeaderString(RANGE_HEADER)).thenReturn("bytes=5-");
    when(headers.getHeaderString(IF_RANGE_HEADER)).thenReturn(eTag);
    assertEquals("bytes 5-9/10", get(rest, BUCKET_NAME, KEY_NAME).getHeaderString("Content-Range"));

    assertSucceeds(() -> put(rest, BUCKET_NAME, KEY_NAME, replacement));
    Response response = get(rest, BUCKET_NAME, KEY_NAME);

    assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    assertNull(response.getHeaderString("Content-Range"));
    assertEquals(String.valueOf(replacement.length()), response.getHeaderString("Content-Length"));
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    ((StreamingOutput) response.getEntity()).write(output);
    assertEquals(replacement, output.toString(UTF_8));
  }

  @Test
  public void getKeyReplacedInSameSecondWithIfRange() throws IOException, OS3Exception {
    OzoneKeyDetails original = spy(bucket.getKey(KEY_NAME));
    doReturn(Instant.parse("2020-01-01T00:00:00.100Z")).when(original).getModificationTime();
    assertSucceeds(() -> put(rest, BUCKET_NAME, KEY_NAME, "abcdefghij"));
    OzoneKeyDetails replacement = spy(bucket.getKey(KEY_NAME));
    doReturn(Instant.parse("2020-01-01T00:00:00.900Z")).when(replacement).getModificationTime();
    ClientProtocol proxy = mock(ClientProtocol.class);
    when(proxy.getS3KeyDetailsWithExpiration(BUCKET_NAME, KEY_NAME))
        .thenReturn(new S3KeyReadResult<>(original, null), new S3KeyReadResult<>(replacement, null));

    try (OzoneClient client = new OzoneClient(new OzoneConfiguration(), proxy)) {
      ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder()
          .setClient(client)
          .setHeaders(headers)
          .build();
      String lastModified = get(endpoint, BUCKET_NAME, KEY_NAME).getHeaderString(HttpHeaders.LAST_MODIFIED);
      when(headers.getHeaderString(RANGE_HEADER)).thenReturn("bytes=5-");
      when(headers.getHeaderString(IF_RANGE_HEADER)).thenReturn(lastModified);
      Response response = get(endpoint, BUCKET_NAME, KEY_NAME);

      assertEquals(lastModified, response.getHeaderString(HttpHeaders.LAST_MODIFIED));
      assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
      assertNull(response.getHeaderString("Content-Range"));
      ByteArrayOutputStream output = new ByteArrayOutputStream();
      ((StreamingOutput) response.getEntity()).write(output);
      assertEquals("abcdefghij", output.toString(UTF_8));
    }
  }

  @Test
  public void getRangeWithPositionedRead() throws IOException, OS3Exception {
    PositionedStreamForTesting stream = new PositionedStreamForTesting(CONTENT);

    assertEquals("2345", getRange("bytes=2-5", stream));
    assertThat(stream.positionedReads()).containsExactly("2+4");
    assertThat(stream.seeks()).isEmpty();
  }

  @Test
  public void getRangeLargerThanBuffer() throws IOException, OS3Exception {
    PositionedStreamForTesting stream = new PositionedStreamForTesting(CONTENT);
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_S3G_CLIENT_BUFFER_SIZE_KEY, "3B");

    assertEquals("2345", getRange("bytes=2-5", stream, conf));
    assertThat(stream.seeks()).containsExactly(2L);
    assertThat(stream.positionedReads()).isEmpty();
  }

  @Test
  public void getRangeWithoutPositionedRead() throws IOException, OS3Exception {
    SeekableStreamForTesting stream = new SeekableStreamForTesting(CONTENT);

    assertEquals("2345", getRange("bytes=2-5", stream));
    assertThat(stream.seeks()).containsExactly(2L);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void getOpenEndedRangeStopsOnDisconnect(boolean streaming) throws Exception {
    PositionedStreamForTesting stream = new PositionedStreamForTesting(CONTENT.repeat(450_000));
    OutputStream dest = mock(OutputStream.class);
    doNothing().doThrow(new IOException("client disconnected")).when(dest).write(any(byte[].class), anyInt(), anyInt());

    OzoneInputStream key = spy(new OzoneInputStream(stream));
    doReturn(streaming).when(key).setPreReadWindow(5L + 2 * 65536 + 3 * 512 * 1024, 2 * 1024 * 1024);
    assertThrows(IOException.class, () -> writeRange("bytes=5-", key, new OzoneConfiguration(), dest));
    if (streaming) {
      assertThat(stream.positionedReads()).isEmpty();
      assertEquals(5 + 2 * 65536, stream.getPos());
    } else {
      assertThat(stream.positionedReads()).containsExactly("5+65536", "65541+65536");
      assertThat(stream.seeks()).isEmpty();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"64KB", "2MB"})
  void getOpenEndedRangeWithSmallBuffer(String bufferSize) throws Exception {
    String data = CONTENT.repeat(220_000);
    PositionedStreamForTesting stream = new PositionedStreamForTesting(data);
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_S3G_CLIENT_BUFFER_SIZE_KEY, bufferSize);

    assertEquals(data.substring(5), getRange("bytes=5-", stream, conf));
    assertThat(stream.positionedReads()).isEmpty();
    assertThat(stream.seeks()).containsExactly(5L);
  }

  @ParameterizedTest
  @ValueSource(ints = {2097151, 2097152, 2097153})
  void getOpenEndedRangeNearInitialReadBoundary(int length) throws Exception {
    String data = CONTENT.repeat(220_000);
    PositionedStreamForTesting stream = new PositionedStreamForTesting(data);
    int start = data.length() - length;
    assertEquals(data.substring(start), getRange("bytes=" + start + "-", stream));
    assertThat(stream.seeks()).isEmpty();
    if (length <= 2 * 1024 * 1024) {
      assertThat(stream.positionedReads()).containsExactly(start + "+" + length);
    } else {
      assertThat(stream.positionedReads()).containsExactly(start + "+65536", (start + 65536) + "+65536",
          (start + 131072) + "+" + (length - 131072));
    }
  }

  @Test
  void getOpenEndedRangeSwitchesToSequentialRead() throws Exception {
    String data = CONTENT.repeat(1_800_000);
    PositionedStreamForTesting stream = spy(new PositionedStreamForTesting(data));

    assertEquals(data.substring(5), getRange("bytes=5-", stream));
    assertThat(stream.positionedReads()).containsExactly("5+65536", "65541+65536");
    assertThat(stream.seeks()).containsExactly(131077L);
    int step = 2 * 1024 * 1024;
    verify(stream, times(5)).read(any(byte[].class), eq(0), eq(step));
    verify(stream).read(any(byte[].class), eq(0), eq(step - 131077));
    verify(stream).read(any(byte[].class), eq(0), eq(2 * step));
  }

  @ParameterizedTest
  @CsvSource({"300000, 5", "450000, 8"})
  void getOpenEndedRangeWithStreamingPreRead(int repeats, int copies) throws Exception {
    String data = CONTENT.repeat(repeats);
    PositionedStreamForTesting stream = spy(new PositionedStreamForTesting(data));
    OzoneInputStream key = spy(new OzoneInputStream(stream));
    long preReadStart = 5L + 2 * 65536 + 3 * 512 * 1024;
    doReturn(true).when(key).setPreReadWindow(preReadStart, 2 * 1024 * 1024);
    ByteArrayOutputStream output = new ByteArrayOutputStream();

    writeRange("bytes=5-", key, new OzoneConfiguration(), output);

    assertEquals(data.substring(5), output.toString(UTF_8));
    assertThat(stream.positionedReads()).isEmpty();
    assertThat(stream.seeks()).containsExactly(5L);
    verify(stream, times(2)).read(any(byte[].class), eq(0), eq(65536));
    verify(stream, times(copies)).read(any(byte[].class), eq(0), eq(512 * 1024));
  }

  @ParameterizedTest
  @ValueSource(strings = {"bytes=5-2199999", "bytes=-2199995"})
  void getBoundedRangeEndingAtEof(String range) throws Exception {
    String data = CONTENT.repeat(220_000);
    PositionedStreamForTesting stream = new PositionedStreamForTesting(data);
    assertEquals(data.substring(5), getRange(range, stream));
    assertThat(stream.positionedReads()).containsExactly("5+2199995");
  }

  @Test
  void getOpenEndedRangeWithoutPositionedRead() throws Exception {
    String data = CONTENT.repeat(220_000);
    SeekableStreamForTesting stream = spy(new SeekableStreamForTesting(data));
    assertEquals(data.substring(5), getRange("bytes=5-", stream));
    assertThat(stream.seeks()).containsExactly(5L);
    verify(stream).read(any(byte[].class), eq(0), eq(data.length() - 5));
  }

  private String getRange(String range, ByteArrayInputStream stream) throws IOException, OS3Exception {
    return getRange(range, stream, new OzoneConfiguration());
  }

  private String getRange(String range, ByteArrayInputStream stream, OzoneConfiguration conf)
      throws IOException, OS3Exception {
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    writeRange(range, new OzoneInputStream(stream), conf, output);
    return output.toString(UTF_8);
  }

  private void writeRange(String range, OzoneInputStream stream, OzoneConfiguration conf, OutputStream output)
      throws IOException, OS3Exception {
    OzoneKeyDetails keyDetails = spy(bucket.getKey(KEY_NAME));
    doReturn(stream).when(keyDetails).getContent();
    doReturn((long) stream.available()).when(keyDetails).getDataSize();
    ClientProtocol proxy = mock(ClientProtocol.class);
    when(proxy.getS3KeyDetailsWithExpiration(BUCKET_NAME, KEY_NAME))
        .thenReturn(new S3KeyReadResult<>(keyDetails, null));
    when(headers.getHeaderString(RANGE_HEADER)).thenReturn(range);

    try (OzoneClient client = new OzoneClient(conf, proxy)) {
      ObjectEndpoint endpoint = EndpointBuilder.newObjectEndpointBuilder()
          .setClient(client)
          .setHeaders(headers)
          .setConfig(conf)
          .build();
      ((StreamingOutput) get(endpoint, BUCKET_NAME, KEY_NAME).getEntity()).write(output);
    }
  }

  /** Key stream that records seek positions. */
  private static class SeekableStreamForTesting extends ByteArrayInputStream implements Seekable {
    private final List<Long> seeks = new ArrayList<>();

    SeekableStreamForTesting(String content) {
      super(content.getBytes(UTF_8));
    }

    List<Long> seeks() {
      return seeks;
    }

    @Override
    public synchronized void seek(long newPos) {
      seeks.add(newPos);
      pos = (int) newPos;
    }

    @Override
    public synchronized long getPos() {
      return pos;
    }

    @Override
    public boolean seekToNewSource(long targetPos) {
      return false;
    }
  }

  /** Key stream with positioned reads, recorded as {@code offset+length}. */
  private static final class PositionedStreamForTesting extends SeekableStreamForTesting
      implements ByteBufferPositionedReadable {
    private final List<String> positionedReads = new ArrayList<>();

    PositionedStreamForTesting(String content) {
      super(content);
    }

    List<String> positionedReads() {
      return positionedReads;
    }

    @Override
    public synchronized int read(long position, ByteBuffer dst) {
      positionedReads.add(position + "+" + dst.remaining());
      int length = Math.min(dst.remaining(), count - (int) position);
      dst.put(buf, (int) position, length);
      return length;
    }

    @Override
    public void readFully(long position, ByteBuffer dst) {
      read(position, dst);
    }
  }

  @Test
  public void getUnsatisfiableOrMalformedRange() throws IOException, OS3Exception {
    when(headers.getHeaderString(RANGE_HEADER)).thenReturn("bytes=10-");
    assertErrorResponse(INVALID_RANGE, () -> get(rest, BUCKET_NAME, KEY_NAME));

    when(headers.getHeaderString(RANGE_HEADER)).thenReturn("bytes=-0");
    assertErrorResponse(INVALID_RANGE, () -> get(rest, BUCKET_NAME, KEY_NAME));

    // A range with neither a start nor a suffix length is ignored.
    when(headers.getHeaderString(RANGE_HEADER)).thenReturn("bytes=-");
    Response response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    assertEquals(String.valueOf(CONTENT.length()), response.getHeaderString("Content-Length"));
    assertNull(response.getHeaderString("Content-Range"));
  }

  @Test
  public void getRangeHeaderWithLongMaxValue() throws IOException, OS3Exception {
    when(headers.getHeaderString(RANGE_HEADER)).thenReturn("bytes=0-" + Long.MAX_VALUE);

    Response response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(Response.Status.PARTIAL_CONTENT.getStatusCode(), response.getStatus());
    assertEquals(String.valueOf(CONTENT.length()), response.getHeaderString("Content-Length"));
    assertEquals(String.format("bytes 0-%s/%s", CONTENT.length() - 1, CONTENT.length()),
        response.getHeaderString("Content-Range"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"bytes=0-9223372036854775808", "bytes=0-99999999999999999999"})
  public void getRangeHeaderOverflowingLongIsIgnored(String range) throws IOException, OS3Exception {
    when(headers.getHeaderString(RANGE_HEADER)).thenReturn(range);

    Response response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    assertEquals(String.valueOf(CONTENT.length()), response.getHeaderString("Content-Length"));
    assertNull(response.getHeaderString("Content-Range"));
  }

  @Test
  public void getStatusCode() throws IOException, OS3Exception {
    Response response;
    response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(response.getStatus(),
        Response.Status.OK.getStatusCode());

    // https://www.rfc-editor.org/rfc/rfc7233#section-4.1
    // The 206 (Partial Content) status code indicates that the server is
    //   successfully fulfilling a range request for the target resource
    when(headers.getHeaderString(RANGE_HEADER)).thenReturn("bytes=0-1");
    response = get(rest, BUCKET_NAME, KEY_NAME);
    assertEquals(response.getStatus(),
        Response.Status.PARTIAL_CONTENT.getStatusCode());
    assertNull(response.getHeaderString(TAG_COUNT_HEADER));
  }

  @Test
  public void getAndHeadReturnStoredContentType()
      throws IOException, OS3Exception {
    // Store a Content-Type, then read with no request Content-Type.
    when(headers.getHeaderString(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE))
        .thenReturn(CONTENT_TYPE1);
    assertSucceeds(() -> put(rest, BUCKET_NAME, "typed-key", CONTENT));
    when(headers.getHeaderString(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE))
        .thenReturn(null);

    // GET and HEAD return the stored Content-Type.
    assertEquals(CONTENT_TYPE1,
        get(rest, BUCKET_NAME, "typed-key").getHeaderString("Content-Type"));
    assertEquals(CONTENT_TYPE1,
        rest.head(BUCKET_NAME, "typed-key").getHeaderString("Content-Type"));

    // An object stored without a Content-Type falls back to the default.
    assertEquals("binary/octet-stream",
        get(rest, BUCKET_NAME, KEY_NAME).getHeaderString("Content-Type"));
    assertEquals("binary/octet-stream",
        rest.head(BUCKET_NAME, KEY_NAME).getHeaderString("Content-Type"));
  }

  @Test
  public void getIgnoresRequestContentTypeUsesStored()
      throws IOException, OS3Exception {
    when(headers.getHeaderString(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE))
        .thenReturn(CONTENT_TYPE1);
    assertSucceeds(() -> put(rest, BUCKET_NAME, "typed-key", CONTENT));
    when(headers.getHeaderString(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE))
        .thenReturn(null);

    // A request Content-Type is ignored; the stored value is returned.
    doReturn(CONTENT_TYPE2).when(headers).getHeaderString("Content-Type");
    assertEquals(CONTENT_TYPE1,
        get(rest, BUCKET_NAME, "typed-key").getHeaderString("Content-Type"));

    // No stored Content-Type: request still ignored, default returned.
    assertEquals("binary/octet-stream",
        get(rest, BUCKET_NAME, KEY_NAME).getHeaderString("Content-Type"));

    // response-content-type still overrides.
    MultivaluedMap<String, String> queryParameter =
        rest.getContext().getUriInfo().getQueryParameters();
    queryParameter.putSingle("response-content-type", CONTENT_TYPE2);
    assertEquals(CONTENT_TYPE2,
        get(rest, BUCKET_NAME, "typed-key").getHeaderString("Content-Type"));
  }

  private void setDefaultHeader() {
    doReturn(CONTENT_TYPE1)
        .when(headers).getHeaderString("Content-Type");
    doReturn(CONTENT_LANGUAGE1)
        .when(headers).getHeaderString("Content-Language");
    doReturn(EXPIRES1)
        .when(headers).getHeaderString("Expires");
    doReturn(CACHE_CONTROL1)
        .when(headers).getHeaderString("Cache-Control");
    doReturn(CONTENT_DISPOSITION1)
        .when(headers).getHeaderString("Content-Disposition");
    doReturn(CONTENT_ENCODING1)
        .when(headers).getHeaderString("Content-Encoding");
  }

  private void clearRequestHeaderMocks() {
    doReturn(null).when(headers).getHeaderString("Content-Type");
    doReturn(null).when(headers).getHeaderString("Content-Language");
    doReturn(null).when(headers).getHeaderString("Expires");
    doReturn(null).when(headers).getHeaderString("Cache-Control");
    doReturn(null).when(headers).getHeaderString("Content-Disposition");
    doReturn(null).when(headers).getHeaderString("Content-Encoding");
  }

  @Test
  public void testGetWhenKeyIsDirectoryAndDoesNotEndWithASlash()
      throws IOException {
    final String keyPath = "keyDir";
    OzoneConfiguration config = new OzoneConfiguration();
    config.set(OZONE_S3G_FSO_DIRECTORY_CREATION_ENABLED, "true");
    rest.setOzoneConfiguration(config);
    bucket.createDirectory(keyPath);

    assertErrorResponse(NO_SUCH_KEY, () -> get(rest, BUCKET_NAME, keyPath));
  }

  @Test
  public void testGetWhenKeyIsDirectoryAndEndsWithASlash()
      throws IOException, OS3Exception {
    final String keyPath = "keyDir/";
    OzoneConfiguration config = new OzoneConfiguration();
    config.set(OZONE_S3G_FSO_DIRECTORY_CREATION_ENABLED, "true");
    rest.setOzoneConfiguration(config);
    bucket.createDirectory(keyPath);

    Response response = get(rest, BUCKET_NAME, keyPath);
    assertEquals(200, response.getStatus());
    assertEquals("application/x-directory", response.getHeaderString("Content-Type"));
  }

  private static String formatHttpDate(Instant instant) {
    return RFC1123Util.FORMAT.format(
        instant.atZone(ZoneId.of(OzoneConsts.OZONE_TIME_ZONE)));
  }
}
