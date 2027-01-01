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

import static java.net.HttpURLConnection.HTTP_BAD_REQUEST;
import static java.net.HttpURLConnection.HTTP_FORBIDDEN;
import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_NOT_IMPLEMENTED;
import static java.net.HttpURLConnection.HTTP_OK;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.ACCESS_DENIED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INTERNAL_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_BUCKET;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.QUOTA_EXCEEDED;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;
import java.util.stream.Stream;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.xml.bind.JAXBContext;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.util.XMLUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.w3c.dom.Document;

/**
 * Testing for PutBucketLifecycleConfiguration.
 */
public class TestS3LifecycleConfigurationPut {

  private BucketEndpoint bucketEndpoint;
  private HttpHeaders headers;

  @BeforeEach
  public void setup() throws Exception {
    OzoneClient clientStub = new OzoneClientStub();
    headers = Mockito.mock(HttpHeaders.class);
    bucketEndpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setHeaders(headers)
        .build();
    ObjectStore objectStore = clientStub.getObjectStore();
    BucketArgs bucketArgs = BucketArgs.newBuilder().setOwner("owner").build();
    objectStore.createVolume("s3v");
    objectStore.getS3Volume().createBucket("bucket1", bucketArgs);
    bucketEndpoint.queryParamsForTest().set(S3Consts.QueryParams.LIFECYCLE, "");
  }

  @Test
  public void testLifecycleConfigurationFailWithEmptyBody() throws Exception {
    try {
      bucketEndpoint.put("bucket1", null);
      fail();
    } catch (OS3Exception ex) {
      assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
      assertEquals(MALFORMED_XML.getCode(), ex.getCode());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"<Key>a</Key>", "<Value>b</Value>", ""})
  public void testMissingTagFieldsPreserveConfiguration(String fields) throws Exception {
    bucketEndpoint.put("bucket1", onePrefix());
    for (String filter : new String[] {"<Tag>" + fields + "</Tag>",
        "<And><Prefix>prefix/</Prefix><Tag>" + fields + "</Tag></And>"}) {
      OS3Exception exception = assertErrorResponse(MALFORMED_XML,
          () -> bucketEndpoint.put("bucket1", lifecycleWithFilter(filter)));
      assertEquals(HTTP_BAD_REQUEST, exception.getHttpCode());

      // make sure the bucket keeps its current configuration
      try (Response response = bucketEndpoint.get("bucket1")) {
        S3LifecycleConfiguration configuration = (S3LifecycleConfiguration) response.getEntity();
        assertThat(configuration.getRules()).hasSize(1);
        assertThat(configuration.getRules().get(0).getId()).isEqualTo("remove logs after 30 days");
        assertThat(configuration.getRules().get(0).getPrefix()).isEqualTo("prefix/");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testEmptyTagValue(boolean and) throws Exception {
    String tagString = "<Tag><Key>a</Key><Value/></Tag>";
    String filterString = and ? "<And><Prefix>prefix/</Prefix>" + tagString + "</And>" : tagString;
    try (Response response = bucketEndpoint.put("bucket1", lifecycleWithFilter(filterString))) {
      assertThat(response.getStatus()).isEqualTo(HTTP_OK);
    }

    // Verify the empty tag value is preserved.
    try (Response response = bucketEndpoint.get("bucket1")) {
      S3LifecycleConfiguration configuration = (S3LifecycleConfiguration) response.getEntity();
      S3LifecycleConfiguration.Filter filter = configuration.getRules().get(0).getFilter();
      S3LifecycleConfiguration.Tag tag = and ? filter.getAndOperator().getTags().get(0) : filter.getTag();
      assertThat(tag.getKey()).isEqualTo("a");
      assertThat(tag.getValue()).isEmpty();
    }
  }

  private static InputStream lifecycleWithFilter(String filter) {
    String xml = "<LifecycleConfiguration><Rule><ID>rule</ID><Filter>" + filter
        + "</Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>";
    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  public void testLifecycleConfigurationFailWithNonExistentBucket()
      throws Exception {
    try {
      bucketEndpoint.put("nonexistentbucket", onePrefix());
      fail();
    } catch (OS3Exception ex) {
      assertEquals(HTTP_NOT_FOUND, ex.getHttpCode());
      assertEquals(NO_SUCH_BUCKET.getCode(), ex.getCode());
    }
  }

  @Test
  public void testPutInvalidLifecycleConfiguration() throws Exception {
    testInvalidLifecycleConfiguration(TestS3LifecycleConfigurationPut::withoutAction,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(TestS3LifecycleConfigurationPut::withoutFilter,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(this::useDuplicateTagInAndOperator,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(this::usePrefixTagWithoutAndOperatorInFilter,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(this::usePrefixAndOperatorCoExistInFilter,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(this::usePrefixFilterCoExist,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(this::useAndOperatorOnlyOnePrefix,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(this::useAndOperatorOnlyOneTag,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(this::useEmptyAndOperator,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(TestS3LifecycleConfigurationPut::withExpirationZeroDays,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(TestS3LifecycleConfigurationPut::withExpirationDaysAndDate,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
    testInvalidLifecycleConfiguration(TestS3LifecycleConfigurationPut::withEmptyFilterAndInvalidDate,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
  }

  @Test
  public void testPutLifecycleConfigurationPropagatesOmInvalidRequest()
      throws Exception {
    // OM also raises INVALID_REQUEST for conditions that are not rejected rule values, such as the
    // bucket layout mismatch in OMLifecycleConfigurationSetRequest. Those keep reporting
    // InvalidRequest instead of being remapped to InvalidArgument, and OM's message is surfaced.
    OMException omException = new OMException("Bucket layout mismatch", OMException.ResultCodes.INVALID_REQUEST);
    OS3Exception ex = putLifecycleConfigurationThrowingOm(omException);
    assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
    assertEquals(INVALID_REQUEST.getCode(), ex.getCode());
    assertEquals(omException.getMessage(), ex.getErrorMessage(),
        "OM's detailed message should be surfaced for server-side INVALID_REQUEST");
  }

  @Test
  public void testPutLifecycleConfigurationWithoutStatus() throws Exception {
    try {
      bucketEndpoint.put("bucket1", withoutStatus());
      fail("Expected an OS3Exception to be thrown");
    } catch (OS3Exception ex) {
      assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
      assertEquals(MALFORMED_XML.getCode(), ex.getCode());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"enabled", "disabled", "invalid"})
  public void testPutLifecycleConfigurationWithInvalidStatus(String status)
      throws Exception {
    OS3Exception ex = assertThrows(OS3Exception.class,
        () -> bucketEndpoint.put("bucket1", withStatus(status)));
    assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
    assertEquals(MALFORMED_XML.getCode(), ex.getCode());
  }

  private void testInvalidLifecycleConfiguration(Supplier<InputStream> inputStream,
      int expectedHttpCode, String expectedErrorCode) throws Exception {
    try {
      bucketEndpoint.put("bucket1", inputStream.get());
      fail("Expected an OS3Exception to be thrown");
    } catch (OS3Exception ex) {
      assertEquals(expectedHttpCode, ex.getHttpCode());
      assertEquals(expectedErrorCode, ex.getCode());
    }
  }

  @Test
  public void testPutInvalidExpirationDateLCC() throws Exception {
    try {
      String xml = ("<LifecycleConfiguration xmlns=\"http://s3.amazonaws" +
          ".com/doc/2006-03-01/\">" +
          "<Rule>" +
          "<ID>remove logs after 30 days</ID>" +
          "<Prefix>prefix/</Prefix>" +
          "<Status>Enabled</Status>" +
          "<Expiration><Date>2023-03-03</Date></Expiration>" +
          "</Rule>" +
          "</LifecycleConfiguration>");
      bucketEndpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
      fail();
    } catch (OS3Exception ex) {
      assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
      assertEquals(INVALID_ARGUMENT.getCode(), ex.getCode());
    }
  }

  @Test
  public void testPutValidLifecycleConfiguration() throws Exception {
    assertEquals(HTTP_OK, bucketEndpoint.put("bucket1", withStatus("Enabled")).getStatus());
    assertEquals(HTTP_OK, bucketEndpoint.put("bucket1", withStatus("Disabled")).getStatus());
    assertEquals(HTTP_OK, bucketEndpoint.put("bucket1", emptyPrefix()).getStatus());
    assertEquals(HTTP_OK, bucketEndpoint.put("bucket1", oneTag()).getStatus());
    assertEquals(HTTP_OK, bucketEndpoint.put("bucket1", twoTagsInAndOperator()).getStatus());
    assertEquals(HTTP_OK, bucketEndpoint.put("bucket1", onePrefixTwoTagsInAndOperator()).getStatus());
    assertEquals(HTTP_OK, bucketEndpoint.put("bucket1", onePrefixTwoTags()).getStatus());
  }

  @Test
  public void testPutLifecycleConfigurationFailsWithNonBucketOwner()
      throws Exception {
    when(headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("anotheruser");

    try {
      bucketEndpoint.put("bucket1", onePrefix());
      verify(headers).getHeaderString(EXPECTED_BUCKET_OWNER_HEADER);
      fail();
    } catch (OS3Exception ex) {
      assertEquals(HTTP_FORBIDDEN, ex.getHttpCode());
      assertEquals(ACCESS_DENIED.getCode(), ex.getCode());
    }
  }

  @Test
  public void testPutLifecycleConfigurationPropagatesQuotaExceeded()
      throws Exception {
    // QUOTA_EXCEEDED is not explicitly handled by putBucketLifecycleConfiguration.
    // It must still surface as an OS3Exception instead of a false HTTP 200.
    assertUnhandledOMExceptionPropagated(
        new OMException("Quota exceeded", OMException.ResultCodes.QUOTA_EXCEEDED),
        HTTP_FORBIDDEN, QUOTA_EXCEEDED.getCode());
  }

  @Test
  public void testPutLifecycleConfigurationPropagatesInternalError()
      throws Exception {
    // An unexpected internal OM failure must be reported as InternalError (HTTP 500),
    // not swallowed into a false HTTP 200 success.
    OMException omException = new OMException("boom", OMException.ResultCodes.INTERNAL_ERROR);
    OS3Exception ex = putLifecycleConfigurationThrowingOm(omException);
    assertEquals(HTTP_INTERNAL_ERROR, ex.getHttpCode());
    assertEquals(INTERNAL_ERROR.getCode(), ex.getCode());
    assertEquals(INTERNAL_ERROR.getErrorMessage(), ex.getErrorMessage());
  }

  private void assertUnhandledOMExceptionPropagated(OMException omException,
      int expectedHttpCode, String expectedErrorCode) throws Exception {
    OS3Exception ex = putLifecycleConfigurationThrowingOm(omException);
    assertEquals(expectedHttpCode, ex.getHttpCode());
    assertEquals(expectedErrorCode, ex.getCode());
  }

  private OS3Exception putLifecycleConfigurationThrowingOm(OMException omException) throws Exception {
    OzoneClient mockClient = mock(OzoneClient.class);
    ObjectStore mockObjectStore = mock(ObjectStore.class);
    OzoneBucket mockBucket = mock(OzoneBucket.class);
    when(mockBucket.getVolumeName()).thenReturn("s3v");
    when(mockBucket.getName()).thenReturn("bucket1");
    when(mockBucket.getBucketLayout()).thenReturn(BucketLayout.OBJECT_STORE);
    doThrow(omException).when(mockBucket).setLifecycleConfiguration(any());
    ClientProtocol clientProtocol = mock(ClientProtocol.class);
    when(mockClient.getObjectStore()).thenReturn(mockObjectStore);
    when(mockClient.getProxy()).thenReturn(clientProtocol);
    when(mockObjectStore.getClientProxy()).thenReturn(clientProtocol);
    when(clientProtocol.getBucketDetails(null, "bucket1")).thenReturn(mockBucket);

    BucketEndpoint endpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(mockClient)
        .build();
    endpoint.queryParamsForTest().set(S3Consts.QueryParams.LIFECYCLE, "");

    return assertThrows(OS3Exception.class, () -> endpoint.put("bucket1", onePrefix()));
  }

  @Test
  public void testPutLifecycleConfigurationWithPastExpirationDateReturnsDetailedMessage() throws Exception {
    OMException omException = assertThrows(OMException.class,
        () -> new OmLCExpiration.Builder().setDate("2020-01-01T00:00:00Z").build()
            .valid(System.currentTimeMillis()));
    assertTrue(omException.getMessage().contains("must be in the future"),
        "Precondition: OM's real validation message should explain the date is in the past, got: "
            + omException.getMessage());

    OS3Exception ex = putLifecycleConfigurationThrowingOm(omException);
    assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
    assertEquals(INVALID_REQUEST.getCode(), ex.getCode());
    assertEquals(omException.getMessage(), ex.getErrorMessage(),
        "The client should receive OM's detailed message explaining the date is in the past");
  }

  @Test
  public void testPutLifecycleWithAbortIncompleteMultipartUpload() throws Exception {
    assertEquals(HTTP_OK, bucketEndpoint.put("bucket1", withAbortIncompleteMultipartUpload()).getStatus());
  }

  @Test
  public void testPutLifecycleWithBothExpirationAndAbort() throws Exception {
    assertEquals(HTTP_OK, bucketEndpoint.put("bucket1", withBothExpirationAndAbort()).getStatus());
  }

  @Test
  public void testPutInvalidAbortIncompleteMultipartUploadConfig() throws Exception {
    // Test with zero days - should fail
    testInvalidLifecycleConfiguration(
        TestS3LifecycleConfigurationPut::withAbortZeroDays,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());

    // Test with negative days - should fail
    testInvalidLifecycleConfiguration(
        TestS3LifecycleConfigurationPut::withAbortNegativeDays,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
  }

  @Test
  public void testPutLifecycleConfigurationWithExpirationDaysOverflowReportsSpecificMessage() throws Exception {
    // A day count that overflows a 32-bit int must be rejected, not silently wrapped to an
    // unrelated positive value that then gets persisted.
    OS3Exception ex = assertThrows(OS3Exception.class,
        () -> bucketEndpoint.put("bucket1", withExpirationDaysOverflow()));
    assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
    assertEquals(INVALID_ARGUMENT.getCode(), ex.getCode());
    assertEquals("Invalid lifecycle configuration: Days value "
        + "'3323232323232323232323232323232323232323232' is not a valid integer", ex.getErrorMessage());
  }

  @Test
  public void testPutLifecycleConfigurationWithExpirationDateBeyondEpochMilliRange() throws Exception {
    // java.time can parse this Date, but it cannot be represented as epoch milliseconds.
    OS3Exception ex = assertThrows(OS3Exception.class,
        () -> bucketEndpoint.put("bucket1", withExpirationDateBeyondEpochMilliRange()));
    assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
    assertEquals(INVALID_ARGUMENT.getCode(), ex.getCode());
    assertEquals("Invalid lifecycle configuration: Date value "
        + "'+300000000-01-01T00:00:00Z' is out of the supported range", ex.getErrorMessage());
  }

  @Test
  public void testPutLifecycleConfigurationWithAbortDaysAfterInitiationOverflow() throws Exception {
    testInvalidLifecycleConfiguration(TestS3LifecycleConfigurationPut::withAbortDaysAfterInitiationOverflow,
        HTTP_BAD_REQUEST, INVALID_ARGUMENT.getCode());
  }

  @Test
  public void testPutLifecycleConfigurationRejectsTransition() throws Exception {
    // Ozone does not support lifecycle Transition actions. A rule containing one must be
    // rejected instead of returning HTTP 200 for a rule Ozone can never enforce.
    OS3Exception ex = assertThrows(OS3Exception.class,
        () -> bucketEndpoint.put("bucket1", withTransition()));
    assertEquals(HTTP_NOT_IMPLEMENTED, ex.getHttpCode());
    assertEquals(NOT_IMPLEMENTED.getCode(), ex.getCode());
    assertTrue(ex.getErrorMessage().contains("EC"));
  }

  private static InputStream onePrefix() {
    String xml = ("<LifecycleConfiguration xmlns=\"http://s3.amazonaws" +
        ".com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>remove logs after 30 days</ID>" +
        "<Prefix>prefix/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<Expiration><Days>30</Days></Expiration>" +
        "</Rule>" +
        "</LifecycleConfiguration>");

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withoutAction() {
    String xml = (
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws" +
        ".com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>remove logs after 30 days</ID>" +
        "<Prefix>prefix/</Prefix>" +
        "<Status>Enabled</Status>" +
        "</Rule>" +
        "</LifecycleConfiguration>");
    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withExpirationZeroDays() {
    String xml = (
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws" +
        ".com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>zero-days</ID>" +
        "<Prefix>prefix/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<Expiration><Days>0</Days></Expiration>" +
        "</Rule>" +
        "</LifecycleConfiguration>");
    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withExpirationDaysAndDate() {
    String xml = (
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws" +
        ".com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>days-and-date</ID>" +
        "<Prefix>prefix/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<Expiration><Days>30</Days><Date>2044-01-19T00:00:00+00:00</Date></Expiration>" +
        "</Rule>" +
        "</LifecycleConfiguration>");
    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withEmptyFilterAndInvalidDate() {
    String xml = (
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws" +
        ".com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>empty-filter-invalid-date</ID>" +
        "<Filter></Filter>" +
        "<Status>Enabled</Status>" +
        "<Expiration><Date>2023-03-03</Date></Expiration>" +
        "</Rule>" +
        "</LifecycleConfiguration>");
    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withoutStatus() {
    String xml = (
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws" +
        ".com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>remove logs after 30 days</ID>" +
        "<Prefix>prefix/</Prefix>" +
        "<Expiration><Days>30</Days></Expiration>" +
        "</Rule>" +
        "</LifecycleConfiguration>");
    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withStatus(String status) {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "<Rule>" +
            "<ID>remove logs after 30 days</ID>" +
            "<Prefix>prefix/</Prefix>" +
            "<Status>" + status + "</Status>" +
            "<Expiration><Days>30</Days></Expiration>" +
            "</Rule>" +
            "</LifecycleConfiguration>";
    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withoutFilter() {
    String xml =
            "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream twoTagsInAndOperator() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <And>" +
            "                 <Tag>" +
            "                     <Key>key1</Key>" +
            "                     <Value>value1</Value>" +
            "                 </Tag>" +
            "                 <Tag>" +
            "                     <Key>key2</Key>" +
            "                     <Value>value1</Value>" +
            "                 </Tag>" +
            "             </And>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream onePrefixTwoTagsInAndOperator() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <And>" +
            "                 <Prefix></Prefix>" +
            "                 <Tag>" +
            "                     <Key>key1</Key>" +
            "                     <Value>value1</Value>" +
            "                 </Tag>" +
            "                 <Tag>" +
            "                     <Key>key2</Key>" +
            "                     <Value>value1</Value>" +
            "                 </Tag>" +
            "             </And>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream onePrefixTwoTags() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <And>" +
            "                 <Prefix>key-prefix</Prefix>" +
            "                 <Tag>" +
            "                     <Key>key1</Key>" +
            "                     <Value>value1</Value>" +
            "                 </Tag>" +
            "                 <Tag>" +
            "                     <Key>key2</Key>" +
            "                     <Value>value1</Value>" +
            "                 </Tag>" +
            "             </And>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream emptyPrefix() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <Prefix></Prefix>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream oneTag() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <Tag>" +
            "                 <Key>key1</Key>" +
            "                 <Value>value1</Value>" +
            "             </Tag>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private InputStream usePrefixTagWithoutAndOperatorInFilter() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <Prefix>key-prefix</Prefix>" +
            "             <Tag>" +
            "                 <Key>key2</Key>" +
            "                 <Value>value1</Value>" +
            "             </Tag>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private InputStream usePrefixAndOperatorCoExistInFilter() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <Prefix>key-prefix</Prefix>" +
            "             <And>" +
                "             <Prefix>key-prefix</Prefix>" +
            "                 <Tag>" +
            "                     <Key>key2</Key>" +
            "                     <Value>value1</Value>" +
            "                 </Tag>" +
            "             </And>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private InputStream useAndOperatorOnlyOnePrefix() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <And>" +
            "                 <Prefix>key-prefix</Prefix>" +
            "             </And>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private InputStream useAndOperatorOnlyOneTag() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <And>" +
            "                 <Tag>" +
            "                     <Key>key2</Key>" +
            "                     <Value>value1</Value>" +
            "                 </Tag>" +
            "             </And>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private InputStream useEmptyAndOperator() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <And>" +
            "             </And>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private InputStream usePrefixFilterCoExist() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Prefix>key-prefix</Prefix>" +
            "         <Filter>" +
            "             <Tag>" +
            "                 <Key>key1</Key>" +
            "                 <Value>value1</Value>" +
            "             </Tag>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private InputStream useDuplicateTagInAndOperator() {
    String xml =
        "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
            "     <Rule>" +
            "         <Expiration>" +
            "             <Date>2044-01-19T00:00:00+00:00</Date>" +
            "         </Expiration>" +
            "         <ID>12334</ID>" +
            "         <Filter>" +
            "             <And>" +
            "                 <Prefix>key-prefix</Prefix>" +
            "                 <Tag>" +
            "                     <Key>key1</Key>" +
            "                     <Value>value1</Value>" +
            "                 </Tag>" +
            "                 <Tag>" +
            "                     <Key>key1</Key>" +
            "                     <Value>value2</Value>" +
            "                 </Tag>" +
            "             </And>" +
            "         </Filter>" +
            "         <Status>Enabled</Status>" +
            "     </Rule>" +
            "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withAbortIncompleteMultipartUpload() {
    String xml = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>abort-incomplete-uploads</ID>" +
        "<Prefix>uploads/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<AbortIncompleteMultipartUpload>" +
        "<DaysAfterInitiation>7</DaysAfterInitiation>" +
        "</AbortIncompleteMultipartUpload>" +
        "</Rule>" +
        "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withBothExpirationAndAbort() {
    String xml = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>cleanup-rule</ID>" +
        "<Prefix>temp/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<Expiration>" +
        "<Days>30</Days>" +
        "</Expiration>" +
        "<AbortIncompleteMultipartUpload>" +
        "<DaysAfterInitiation>7</DaysAfterInitiation>" +
        "</AbortIncompleteMultipartUpload>" +
        "</Rule>" +
        "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withAbortZeroDays() {
    String xml = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>invalid-abort</ID>" +
        "<Prefix>uploads/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<AbortIncompleteMultipartUpload>" +
        "<DaysAfterInitiation>0</DaysAfterInitiation>" +
        "</AbortIncompleteMultipartUpload>" +
        "</Rule>" +
        "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withAbortNegativeDays() {
    String xml = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>invalid-abort</ID>" +
        "<Prefix>uploads/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<AbortIncompleteMultipartUpload>" +
        "<DaysAfterInitiation>-1</DaysAfterInitiation>" +
        "</AbortIncompleteMultipartUpload>" +
        "</Rule>" +
        "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withExpirationDaysOverflow() {
    String xml = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>overflow-days</ID>" +
        "<Prefix>prefix/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<Expiration><Days>3323232323232323232323232323232323232323232</Days></Expiration>" +
        "</Rule>" +
        "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withTransition() {
    String xml = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>unsupported-transition</ID>" +
        "<Prefix></Prefix>" +
        "<Status>Enabled</Status>" +
        "<Expiration><Date>2044-01-19T00:00:00Z</Date></Expiration>" +
        "<Transition><Days>1</Days><StorageClass>EC</StorageClass></Transition>" +
        "</Rule>" +
        "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withExpirationDateBeyondEpochMilliRange() {
    String xml = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>overflow-date</ID>" +
        "<Prefix>prefix/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<Expiration><Date>+300000000-01-01T00:00:00Z</Date></Expiration>" +
        "</Rule>" +
        "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static InputStream withAbortDaysAfterInitiationOverflow() {
    String xml = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>overflow-abort</ID>" +
        "<Prefix>uploads/</Prefix>" +
        "<Status>Enabled</Status>" +
        "<AbortIncompleteMultipartUpload>" +
        "<DaysAfterInitiation>3323232323232323232323232323232323232323232</DaysAfterInitiation>" +
        "</AbortIncompleteMultipartUpload>" +
        "</Rule>" +
        "</LifecycleConfiguration>";

    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  @ParameterizedTest
  @CsvSource({", OBJECT_STORE", "'', OBJECT_STORE", "owner, OBJECT_STORE",
      ", FILE_SYSTEM_OPTIMIZED", "owner, FILE_SYSTEM_OPTIMIZED"})
  public void testPutLifecycleReusesBucket(String expectedOwner, BucketLayout layout) throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    HttpHeaders requestHeaders = mock(HttpHeaders.class);
    when(requestHeaders.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn(expectedOwner);
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, requestHeaders, layout);

    try (Response response = endpoint.put("bucket1", onePrefix())) {
      assertThat(response.getStatus()).isEqualTo(HTTP_OK);
    }

    verify(proxy).getBucketDetails(null, "bucket1");
    ArgumentCaptor<OmLifecycleConfiguration> config = ArgumentCaptor.forClass(OmLifecycleConfiguration.class);
    verify(proxy).setLifecycleConfiguration(config.capture());
    assertThat(config.getValue().getVolume()).isEqualTo("volume1");
    assertThat(config.getValue().getBucket()).isEqualTo("bucket1");
    assertThat(config.getValue().getBucketLayout()).isEqualTo(layout);
  }

  @Test
  public void testPutLifecycleOwnerMismatchPrecedesXmlValidation() throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    HttpHeaders requestHeaders = mock(HttpHeaders.class);
    when(requestHeaders.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("other-owner");
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, requestHeaders, BucketLayout.OBJECT_STORE);
    assertErrorResponse(ACCESS_DENIED, () -> endpoint.put("bucket1", null));
    verify(proxy, never()).setLifecycleConfiguration(any());
  }

  @ParameterizedTest
  @CsvSource({", BUCKET_NOT_FOUND, NO_SUCH_BUCKET", "owner, BUCKET_NOT_FOUND, ACCESS_DENIED",
      ", INTERNAL_ERROR, INTERNAL_ERROR", "owner, INTERNAL_ERROR, ACCESS_DENIED",
      ", PERMISSION_DENIED, ACCESS_DENIED", "owner, PERMISSION_DENIED, ACCESS_DENIED",
      "'', PERMISSION_DENIED, ACCESS_DENIED", ", VOLUME_NOT_FOUND, NO_SUCH_BUCKET",
      "owner, VOLUME_NOT_FOUND, ACCESS_DENIED"})
  public void testPutLifecycleLookupFailurePrecedesXmlValidation(
      String expectedOwner, ResultCodes code, S3ErrorTable expected) throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    HttpHeaders requestHeaders = mock(HttpHeaders.class);
    when(requestHeaders.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn(expectedOwner);
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, requestHeaders, BucketLayout.OBJECT_STORE);
    when(proxy.getBucketDetails(null, "bucket1")).thenThrow(new OMException("Lookup failed", code));
    assertErrorResponse(expected, () -> endpoint.put("bucket1", null));
    verify(proxy, never()).setLifecycleConfiguration(any());
  }

  @Test
  public void testPutLifecycleMatchingOwnerStillValidatesXml() throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    HttpHeaders requestHeaders = mock(HttpHeaders.class);
    when(requestHeaders.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("owner");
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, requestHeaders, BucketLayout.OBJECT_STORE);
    assertErrorResponse(MALFORMED_XML, () -> endpoint.put("bucket1", null));
    verify(proxy, never()).setLifecycleConfiguration(any());
  }

  @ParameterizedTest
  @MethodSource("versioningActions")
  public void testRejectVersioningActions(
      String action, String status, boolean namespace, String expectedElement) throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, headers, BucketLayout.OBJECT_STORE);
    String xml = "<LifecycleConfiguration" + (namespace ? " xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\"" : "")
        + "><Rule><ID>versioning</ID><Prefix>prefix/</Prefix><Status>" + status + "</Status>"
        + "<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation>"
        + "</AbortIncompleteMultipartUpload>" + action + "</Rule></LifecycleConfiguration>";
    OS3Exception exception = assertErrorResponse(MALFORMED_XML,
        () -> endpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
    assertThat(exception.getErrorMessage()).contains(expectedElement);
    verify(proxy, never()).setLifecycleConfiguration(any());
  }

  private static Stream<Arguments> versioningActions() {
    String transition = "<NoncurrentVersionTransition><NoncurrentDays>1</NoncurrentDays>"
        + "<StorageClass>GLACIER</StorageClass></NoncurrentVersionTransition>";
    return Stream.of(
        Arguments.of("<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>",
            "NoncurrentVersionExpiration"),
        Arguments.of("<NoncurrentVersionExpiration/>", "NoncurrentVersionExpiration"),
        Arguments.of(
            "<NoncurrentVersionExpiration xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:nil=\"true\"/>",
            "NoncurrentVersionExpiration"),
        Arguments.of("<NoncurrentVersionTransition/>", "NoncurrentVersionTransition"),
        Arguments.of(
            "<NoncurrentVersionTransition xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:nil=\"true\"/>",
            "NoncurrentVersionTransition"),
        Arguments.of(transition, "NoncurrentVersionTransition"),
        Arguments.of(transition + transition, "NoncurrentVersionTransition"),
        Arguments.of(
            "<Expiration><Days>30</Days><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>",
            "ExpiredObjectDeleteMarker"),
        Arguments.of(
            "<Expiration><Days>30</Days><ExpiredObjectDeleteMarker>false</ExpiredObjectDeleteMarker></Expiration>",
            "ExpiredObjectDeleteMarker"),
        Arguments.of("<Expiration><Days>30</Days><ExpiredObjectDeleteMarker/></Expiration>",
            "ExpiredObjectDeleteMarker"),
        Arguments.of("<Expiration><Days>30</Days><ExpiredObjectDeleteMarker "
            + "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:nil=\"true\"/></Expiration>",
            "ExpiredObjectDeleteMarker"),
        Arguments.of("<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>",
            "ExpiredObjectDeleteMarker"))
        .flatMap(action -> Stream.of("Enabled", "Disabled")
            .flatMap(status -> Stream.of(true, false)
                .map(namespace -> Arguments.of(action.get()[0], status, namespace, action.get()[1]))));
  }

  @Test
  public void testRejectedVersioningConfigurationPreservesExistingRules() throws Exception {
    bucketEndpoint.put("bucket1", onePrefix());
    String xml = "<LifecycleConfiguration><Rule><ID>replacement</ID><Prefix>replacement/</Prefix>"
        + "<Status>Enabled</Status>"
        + "<Expiration><Days>1</Days></Expiration></Rule><Rule><ID>unsupported</ID><Prefix>prefix/</Prefix>"
        + "<Status>Enabled</Status>"
        + "<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>"
        + "</Rule></LifecycleConfiguration>";
    OS3Exception exception = assertErrorResponse(MALFORMED_XML,
        () -> bucketEndpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
    assertThat(exception.getErrorMessage()).contains("NoncurrentVersionExpiration");
    try (Response response = bucketEndpoint.get("bucket1")) {
      S3LifecycleConfiguration configuration = (S3LifecycleConfiguration) response.getEntity();
      assertThat(configuration.getRules()).hasSize(1);
      S3LifecycleConfiguration.Rule rule = configuration.getRules().get(0);
      assertThat(rule.getId()).isEqualTo("remove logs after 30 days");
      assertThat(rule.getPrefix()).isEqualTo("prefix/");
      assertThat(rule.getExpiration().getDays()).isEqualTo(30);
      StringWriter xmlOutput = new StringWriter();
      JAXBContext.newInstance(S3LifecycleConfiguration.class).createMarshaller().marshal(configuration, xmlOutput);
      assertThat(xmlOutput.toString()).doesNotContain("NoncurrentVersion", "ExpiredObjectDeleteMarker");
    }
  }

  @Test
  public void testVersioningNamesInTextRemainSupported() throws Exception {
    String xml = "<LifecycleConfiguration><Rule><ID>NoncurrentVersionExpiration</ID>"
        + "<Prefix>NoncurrentVersionTransition/ExpiredObjectDeleteMarker/</Prefix><Status>Enabled</Status>"
        + "<Expiration><Days>30</Days></Expiration>"
        + "</Rule></LifecycleConfiguration>";
    try (Response response = bucketEndpoint.put("bucket1",
        new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)))) {
      assertThat(response.getStatus()).isEqualTo(HTTP_OK);
    }
  }

  @Test
  public void testVersioningRuleStillChecksStatusAndOwner() throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, headers, BucketLayout.OBJECT_STORE);
    String xml = "<LifecycleConfiguration><Rule><Status>invalid</Status>"
        + "<NoncurrentVersionExpiration/></Rule></LifecycleConfiguration>";
    OS3Exception exception = assertErrorResponse(MALFORMED_XML,
        () -> endpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
    assertThat(exception.getErrorMessage()).contains("NoncurrentVersionExpiration");
    when(headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("other-owner");
    assertErrorResponse(ACCESS_DENIED,
        () -> endpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
    verify(proxy, never()).setLifecycleConfiguration(any());
  }

  @ParameterizedTest
  @MethodSource("unsupportedLifecycleElements")
  public void testRejectUnsupportedLifecycleElements(
      String elements, boolean namespace, String expectedElement) throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, headers, BucketLayout.OBJECT_STORE);
    String xml = "<LifecycleConfiguration" + (namespace ? " xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\"" : "")
        + "><Rule><ID>unsupported</ID><Status>Enabled</Status>"
        + elements + "</Rule></LifecycleConfiguration>";
    OS3Exception exception = assertErrorResponse(MALFORMED_XML,
        () -> endpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
    assertThat(exception.getErrorMessage()).contains(expectedElement);
    verify(proxy, never()).setLifecycleConfiguration(any());
  }

  private static Stream<Arguments> unsupportedLifecycleElements() {
    String prefix = "<Prefix>prefix/</Prefix>";
    String expiration = "<Expiration><Days>30</Days></Expiration>";
    return Stream.of(
        Arguments.of(prefix + expiration + "<UnknownElement/>", "UnknownElement"),
        Arguments.of(prefix + "<Expiration><Days>30</Days><UnknownElement/></Expiration>", "UnknownElement"),
        Arguments.of(prefix + "<Expiration><Days>30<UnknownElement/></Days></Expiration>", "UnknownElement"),
        Arguments.of(prefix + "<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation>"
            + "<UnknownElement/></AbortIncompleteMultipartUpload>", "UnknownElement"),
        Arguments.of(
            expiration + "<Filter><Prefix>prefix/</Prefix><ObjectSizeGreaterThan>1</ObjectSizeGreaterThan></Filter>",
            "ObjectSizeGreaterThan"),
        Arguments.of(
            expiration + "<Filter><Prefix>prefix/</Prefix><ObjectSizeLessThan>1000</ObjectSizeLessThan></Filter>",
            "ObjectSizeLessThan"),
        Arguments.of(expiration + "<Filter><And><Prefix>prefix/</Prefix><Tag><Key>key</Key><Value>value</Value></Tag>"
            + "<ObjectSizeGreaterThan>1</ObjectSizeGreaterThan></And></Filter>", "ObjectSizeGreaterThan"),
        Arguments.of(expiration + "<Filter><Tag><Key>key</Key><Value>value</Value><UnknownElement/></Tag></Filter>",
            "UnknownElement"),
        Arguments.of(prefix + "<Expiration><Days>30</Days><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker>"
            + "</Expiration>" + expiration, "ExpiredObjectDeleteMarker"),
        Arguments.of(prefix + "<Expiration><Days>30</Days><Tag><Key>key</Key><Value>value</Value></Tag></Expiration>",
            "Tag"),
        Arguments.of(
            prefix + "<Transition><Days>30</Days><StorageClass>GLACIER</StorageClass><UnknownElement/></Transition>",
            "UnknownElement"))
        .flatMap(elements -> Stream.of(
            Arguments.of(elements.get()[0], false, elements.get()[1]),
            Arguments.of(elements.get()[0], true, elements.get()[1])));
  }

  @ParameterizedTest
  @CsvSource({"<UnknownElement/>, UnknownElement", "<Prefix>prefix/</Prefix>, Prefix"})
  public void testRejectUnsupportedRootElements(String element, String expectedElement) throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, headers, BucketLayout.OBJECT_STORE);
    String xml = "<LifecycleConfiguration>" + element
        + "<Rule><Prefix>prefix/</Prefix><Status>Enabled</Status><Expiration><Days>30</Days></Expiration>"
        + "</Rule></LifecycleConfiguration>";
    OS3Exception exception = assertErrorResponse(MALFORMED_XML,
        () -> endpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
    assertThat(exception.getErrorMessage()).contains(expectedElement);
    verify(proxy, never()).setLifecycleConfiguration(any());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "<Rule xsi:nil=\"true\"><Prefix>prefix/</Prefix><Status>Enabled</Status>"
          + "<Expiration><Days>30</Days></Expiration><UnknownElement/></Rule>",
      "<Rule><Prefix>prefix/</Prefix><Status>Enabled</Status>"
          + "<Expiration xsi:nil=\"true\"><Days>30</Days><UnknownElement/></Expiration></Rule>",
      "<Rule><Prefix>prefix/</Prefix><Status>Enabled</Status>"
          + "<Expiration xsi:type=\"xs:string\"><Days>30</Days><UnknownElement/></Expiration></Rule>"
  })
  public void testRejectUnsupportedElementsWithXmlTypeOverrides(String rule) throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, headers, BucketLayout.OBJECT_STORE);
    String xml = "<LifecycleConfiguration xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\""
        + " xmlns:xs=\"http://www.w3.org/2001/XMLSchema\">" + rule + "</LifecycleConfiguration>";
    OS3Exception exception = assertErrorResponse(MALFORMED_XML,
        () -> endpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
    assertThat(exception.getErrorMessage()).contains("UnknownElement");
    verify(proxy, never()).setLifecycleConfiguration(any());
  }

  @ParameterizedTest
  @CsvSource({"Rule, false", "Rule, true", "lifecycleConfiguration, false", "lifecycleConfiguration, true"})
  public void testRejectUnexpectedLifecycleRoot(String root, boolean namespace) throws Exception {
    ClientProtocol proxy = mock(ClientProtocol.class);
    BucketEndpoint endpoint = newProtocolEndpoint(proxy, headers, BucketLayout.OBJECT_STORE);
    String xml = "<" + root + (namespace ? " xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\"" : "")
        + "></" + root + ">";
    OS3Exception exception = assertErrorResponse(MALFORMED_XML,
        () -> endpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
    String message = "Unsupported or invalid lifecycle element: " + root;
    assertThat(exception.getErrorMessage()).isEqualTo(message);
    assertThat(exception.toXml()).contains("<Message>" + message + "</Message>");
    verify(proxy, never()).setLifecycleConfiguration(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testSupportedLifecycleElementPaths(boolean namespace) throws Exception {
    String xml = "<LifecycleConfiguration" + (namespace ? " xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\"" : "")
        + "><Rule><ID>and</ID><Status>Enabled</Status><Expiration><Days>30</Days></Expiration>"
        + "<Filter><And><Prefix>prefix/</Prefix><Tag><Key>key</Key><Value>value</Value></Tag></And></Filter></Rule>"
        + "<Rule><ID>prefix</ID><Status>Disabled</Status><Expiration><Date>2044-01-19T00:00:00Z</Date></Expiration>"
        + "<Filter><Prefix>prefix/</Prefix></Filter></Rule>"
        + "<Rule><ID>tag</ID><Status>Enabled</Status><Expiration><Days>60</Days></Expiration>"
        + "<Filter><Tag><Key>key</Key><Value>value</Value></Tag></Filter></Rule>"
        + "<Rule><ID>abort</ID><Status>Enabled</Status><Prefix>prefix/</Prefix>"
        + "<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation>"
        + "</AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>";
    try (Response response = bucketEndpoint.put("bucket1",
        new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)))) {
      assertEquals(HTTP_OK, response.getStatus());
    }
    try (Response response = bucketEndpoint.get("bucket1")) {
      S3LifecycleConfiguration result = (S3LifecycleConfiguration) response.getEntity();
      assertEquals(4, result.getRules().size());
      assertEquals("value", result.getRules().get(0).getFilter().getAndOperator().getTags().get(0).getValue());
      assertEquals("2044-01-19T00:00:00Z", result.getRules().get(1).getExpiration().getDate());
      assertEquals("key", result.getRules().get(2).getFilter().getTag().getKey());
      assertEquals(1, result.getRules().get(3).getAbortIncompleteMultipartUpload().getDaysAfterInitiation());
    }
  }

  @Test
  public void testLifecycleParserFailureWithoutMessage() throws Exception {
    InputStream body = new InputStream() {
      @Override
      public int read() throws IOException {
        throw new IOException();
      }
    };
    OS3Exception exception = assertErrorResponse(MALFORMED_XML, () -> bucketEndpoint.put("bucket1", body));
    assertThat(exception.getErrorMessage()).isEqualTo(MALFORMED_XML.getErrorMessage());
    assertThat(exception.getResource()).isEqualTo("bucket1");
  }

  @Test
  public void testMalformedLifecycleErrorMessageIsEscaped() throws Exception {
    String xml = "<LifecycleConfiguration><Rule></LifecycleConfiguration>";
    OS3Exception exception = assertErrorResponse(MALFORMED_XML,
        () -> bucketEndpoint.put("bucket1", new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
    assertThat(exception.getErrorMessage()).contains("</Rule>");
    Document error = XMLUtils.newSecureDocumentBuilderFactory().newDocumentBuilder()
        .parse(new ByteArrayInputStream(exception.toXml().getBytes(StandardCharsets.UTF_8)));
    assertThat(error.getElementsByTagName("Message").item(0).getTextContent()).isEqualTo(exception.getErrorMessage());
  }

  private BucketEndpoint newProtocolEndpoint(ClientProtocol proxy, HttpHeaders requestHeaders, BucketLayout layout)
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    OzoneBucket bucket = OzoneBucket.newBuilder(conf, proxy)
        .setVolumeName("volume1").setName("bucket1").setOwner("owner").setBucketLayout(layout).build();
    when(proxy.getBucketDetails(null, "bucket1")).thenReturn(bucket);
    ObjectStore store = mock(ObjectStore.class);
    // The bucket lookup resolves the volume, so no separate S3 volume lookup is expected.
    when(store.getS3Volume()).thenThrow(new AssertionError("Unexpected S3 volume lookup"));
    when(store.getClientProxy()).thenReturn(proxy);
    OzoneClient client = mock(OzoneClient.class);
    when(client.getObjectStore()).thenReturn(store);
    when(client.getProxy()).thenReturn(proxy);
    BucketEndpoint endpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client).setHeaders(requestHeaders).build();
    endpoint.queryParamsForTest().set(S3Consts.QueryParams.LIFECYCLE, "");
    return endpoint;
  }

}
