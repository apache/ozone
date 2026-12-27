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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.client.OzoneClientTestUtils.assertKeyContent;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertSucceeds;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.createObjectEndpoint;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.put;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.rename;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import javax.ws.rs.core.HttpHeaders;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests for RenameObject. */
public class TestObjectRename {

  private static final String BUCKET_NAME = "b1";
  private static final String SOURCE_KEY = "dir/source";
  private static final String DESTINATION_KEY = "other/destination";
  private static final String CONTENT = "content";
  private OzoneBucket bucket;
  private HttpHeaders headers;
  private ObjectEndpoint objectEndpoint;

  @BeforeEach
  public void setup() throws IOException {
    OzoneClient client = new OzoneClientStub();
    client.getObjectStore().createS3Bucket(BUCKET_NAME);
    bucket = client.getObjectStore().getS3Bucket(BUCKET_NAME);

    headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn("UNSIGNED-PAYLOAD");

    objectEndpoint = EndpointBuilder.newObjectEndpointBuilder()
        .setClient(client)
        .setHeaders(headers)
        .build();
    assertSucceeds(() -> put(objectEndpoint, BUCKET_NAME, SOURCE_KEY, CONTENT));
  }

  @Test
  public void ifNoneMatchAnyRenamesWhenDestinationIsAbsent() throws IOException {
    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn("*");

    assertSucceeds(() -> rename(objectEndpoint, BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));

    assertKeyContent(bucket, DESTINATION_KEY, CONTENT);
    assertSourceIsGone();
  }

  @Test
  public void replacesExistingDestination() throws IOException {
    assertSucceeds(() -> put(objectEndpoint, BUCKET_NAME, DESTINATION_KEY, "other"));

    assertSucceeds(() -> rename(objectEndpoint, BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));

    assertKeyContent(bucket, DESTINATION_KEY, CONTENT);
    assertSourceIsGone();
  }

  @Test
  public void ifNoneMatchAnyFailsWhenDestinationExists() throws IOException {
    assertSucceeds(() -> put(objectEndpoint, BUCKET_NAME, DESTINATION_KEY, "other"));
    when(headers.getHeaderString(S3Consts.IF_NONE_MATCH_HEADER)).thenReturn("*");

    assertErrorResponse(S3ErrorTable.PRECOND_FAILED,
        () -> rename(objectEndpoint, BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));
  }

  @Test
  public void sourceIfMatchComparesSourceETag() throws IOException {
    String eTag = bucket.getKey(SOURCE_KEY).getMetadata().get(OzoneConsts.ETAG);

    when(headers.getHeaderString(S3Consts.RENAME_SOURCE_IF_MATCH)).thenReturn("\"other\"");
    OS3Exception e = assertErrorResponse(S3ErrorTable.PRECOND_FAILED,
        () -> rename(objectEndpoint, BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));
    assertEquals(SOURCE_KEY, e.getResource());

    when(headers.getHeaderString(S3Consts.RENAME_SOURCE_IF_MATCH)).thenReturn("\"" + eTag + "\"");
    assertSucceeds(() -> rename(objectEndpoint, BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));
    assertKeyContent(bucket, DESTINATION_KEY, CONTENT);
  }

  /** Any source matches "*", even one without an ETag, so it is not an ETag to compare. */
  @Test
  public void sourceIfMatchAnyRenamesExistingSource() throws IOException {
    String sourceKey = "without-etag";
    try (OzoneOutputStream out = bucket.createKey(sourceKey, CONTENT.length())) {
      out.write(CONTENT.getBytes(UTF_8));
    }
    when(headers.getHeaderString(S3Consts.RENAME_SOURCE_IF_MATCH)).thenReturn("*");

    assertSucceeds(() -> rename(objectEndpoint, BUCKET_NAME, sourceKey, DESTINATION_KEY));

    assertKeyContent(bucket, DESTINATION_KEY, CONTENT);
  }

  @ParameterizedTest
  @ValueSource(strings = {S3Consts.IF_NONE_MATCH_HEADER, S3Consts.RENAME_SOURCE_IF_MATCH})
  public void emptyConditionIsInvalidRequest(String header) {
    when(headers.getHeaderString(header)).thenReturn(" ");

    assertErrorResponse(S3ErrorTable.INVALID_REQUEST,
        () -> rename(objectEndpoint, BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));
  }

  /** The source is a URL-encoded key with an optional leading slash; a plus sign is not a space. */
  @ParameterizedTest
  @CsvSource({"/dir/source,dir/source", "dir/my%20source,dir/my source", "a+b,a+b"})
  public void decodesSourceKey(String source, String sourceKey) throws IOException {
    assertSucceeds(() -> put(objectEndpoint, BUCKET_NAME, sourceKey, CONTENT));

    assertSucceeds(() -> rename(objectEndpoint, BUCKET_NAME, source, DESTINATION_KEY));

    assertKeyContent(bucket, DESTINATION_KEY, CONTENT);
  }

  @Test
  public void missingSourceIsNoSuchKey() {
    OS3Exception e = assertErrorResponse(S3ErrorTable.NO_SUCH_KEY,
        () -> rename(objectEndpoint, BUCKET_NAME, "nonexistent", DESTINATION_KEY));

    assertEquals("nonexistent", e.getResource());
  }

  @ParameterizedTest
  @CsvSource(value = {"NULL,other/destination", "/,other/destination", "%zz,other/destination",
      "dir/source/,other/destination", "dir/source,other/destination/"}, nullValues = "NULL")
  public void invalidSourceOrDestinationIsInvalidRequest(String source, String destinationKey) {
    assertErrorResponse(S3ErrorTable.INVALID_REQUEST,
        () -> rename(objectEndpoint, BUCKET_NAME, source, destinationKey));
  }

  /** These conditions are not checked yet, so they are rejected instead of ignored. */
  @ParameterizedTest
  @ValueSource(strings = {S3Consts.IF_MATCH_HEADER, S3Consts.IF_NONE_MATCH_HEADER, S3Consts.IF_MODIFIED_SINCE_HEADER,
      S3Consts.IF_UNMODIFIED_SINCE_HEADER, S3Consts.RENAME_SOURCE_IF_NONE_MATCH,
      S3Consts.RENAME_SOURCE_IF_MODIFIED_SINCE, S3Consts.RENAME_SOURCE_IF_UNMODIFIED_SINCE})
  public void otherConditionsAreNotImplemented(String header) {
    when(headers.getHeaderString(header)).thenReturn("\"value\"");

    assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED,
        () -> rename(objectEndpoint, BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));
  }

  /** Not the message of PutObject, which the endpoint gives for this result otherwise. */
  @Test
  public void notAFileIsReportedForDestination() {
    OS3Exception e = assertErrorResponse(S3ErrorTable.INVALID_REQUEST,
        () -> rename(failingWith(ResultCodes.NOT_A_FILE), BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));

    assertThat(e.getErrorMessage()).contains("destination");
  }

  @ParameterizedTest
  @CsvSource({"INVALID_KEY_NAME,INVALID_REQUEST", "RENAME_OPEN_FILE,CONDITIONAL_REQUEST_CONFLICT"})
  public void mapsOmError(ResultCodes resultCode, S3ErrorTable expected) {
    assertErrorResponse(expected, () -> rename(failingWith(resultCode), BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));
  }

  /** The source has no ETag to compare, so the error names the source like a mismatch does. */
  @Test
  public void etagNotAvailableIsReportedForSource() {
    OS3Exception e = assertErrorResponse(S3ErrorTable.PRECOND_FAILED,
        () -> rename(failingWith(ResultCodes.ETAG_NOT_AVAILABLE), BUCKET_NAME, SOURCE_KEY, DESTINATION_KEY));

    assertEquals(SOURCE_KEY, e.getResource());
  }

  /** Returns an endpoint whose OM rejects the rename with {@code resultCode}. */
  private static ObjectEndpoint failingWith(ResultCodes resultCode) throws IOException {
    ClientProtocol protocol = mock(ClientProtocol.class);
    doThrow(new OMException(resultCode)).when(protocol)
        .renameObject(any(), anyString(), anyString(), anyString(), any());
    return createObjectEndpoint(protocol, mock(OzoneVolume.class), BUCKET_NAME);
  }

  private void assertSourceIsGone() {
    OMException e = assertThrows(OMException.class, () -> bucket.getKey(SOURCE_KEY));
    assertEquals(ResultCodes.KEY_NOT_FOUND, e.getResult());
  }
}
