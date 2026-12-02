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

import static java.net.HttpURLConnection.HTTP_OK;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BAD_DIGEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BUCKET_ALREADY_EXISTS;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BUCKET_ALREADY_OWNED_BY_YOU;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_DIGEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_BUCKET;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.X_AMZ_CONTENT_SHA256_MISMATCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.stream.Stream;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.ObjectStoreStub;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

/**
 * This class test Create Bucket functionality.
 */
public class TestBucketPut {

  private static final String BUCKET_OWNER = "my-s3-owner";
  private static final String OTHER_BUCKET_OWNER = "other-s3-owner";
  private static final String DIRECTORY_BUCKET_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Location><Type>AvailabilityZone</Type><Name>usw2-az1</Name></Location>"
          + "<Bucket><DataRedundancy>SingleAvailabilityZone</DataRedundancy><Type>Directory</Type></Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String DIRECTORY_BUCKET_NO_NAMESPACE_CONFIGURATION =
      "<CreateBucketConfiguration><Bucket><Type>Directory</Type></Bucket></CreateBucketConfiguration>";
  private static final String PREFIXED_CHILDREN_DIRECTORY_BUCKET_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\" "
          + "xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<s3:Bucket><s3:Type>Directory</s3:Type></s3:Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String PREFIXED_ROOT_DIRECTORY_BUCKET_CONFIGURATION =
      "<s3:CreateBucketConfiguration xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<s3:Bucket><s3:Type>Directory</s3:Type></s3:Bucket>"
          + "</s3:CreateBucketConfiguration>";
  private static final String GENERAL_PURPOSE_BUCKET_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<LocationConstraint>us-west-2</LocationConstraint>"
          + "</CreateBucketConfiguration>";
  private static final String EMPTY_BUCKET_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket/>"
          + "</CreateBucketConfiguration>";
  private static final String UNKNOWN_BUCKET_TYPE_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><Type>Unknown</Type></Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String EMPTY_BUCKET_TYPE_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><Type></Type></Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String NESTED_ELEMENT_IN_TYPE_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><Type><Other/>Directory</Type></Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String DUPLICATE_BUCKET_TYPE_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><Type>Unknown</Type><Type>Directory</Type></Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String MIXED_PREFIX_DUPLICATE_TYPE_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\" "
          + "xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><s3:Type>Unknown</s3:Type><Type>Directory</Type></Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String DUPLICATE_BUCKET_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket/><Bucket><Type>Directory</Type></Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String WRONG_ROOT_BUCKET_CONFIGURATION =
      "<Bucket xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Type>Directory</Type></Bucket>";
  private static final String UNRELATED_NAMESPACE_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://example.com/\">"
          + "<Bucket><Type>Directory</Type></Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String MISMATCHED_CHILD_NAMESPACE_CONFIGURATION =
      "<s3:CreateBucketConfiguration xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><Type>Directory</Type></Bucket>"
          + "</s3:CreateBucketConfiguration>";

  private String bucketName = OzoneConsts.BUCKET;
  private BucketEndpoint bucketEndpoint;
  private OzoneClient clientStub;

  @BeforeEach
  public void setup() throws Exception {
    clientStub = new OzoneClientStub();

    bucketEndpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .build();
  }

  @Test
  public void testCreateBucketAndFailOnDuplicateWithSameOwner() throws Exception {
    BucketEndpoint endpoint = newBucketEndpointWithRequestOwner(BUCKET_OWNER);
    clientStub.getObjectStore().createVolume(OzoneConfigKeys.OZONE_S3_VOLUME_NAME_DEFAULT);
    clientStub.getObjectStore().getS3Volume().createBucket(bucketName,
        BucketArgs.newBuilder().setOwner(BUCKET_OWNER).build());

    assertErrorResponse(BUCKET_ALREADY_OWNED_BY_YOU,
        () -> endpoint.put(bucketName, null));
  }

  @Test
  public void testCreateBucketAndFailOnDuplicateWithUnknownRequestOwner() throws Exception {
    clientStub.getObjectStore().createVolume(OzoneConfigKeys.OZONE_S3_VOLUME_NAME_DEFAULT);
    clientStub.getObjectStore().getS3Volume().createBucket(bucketName);

    assertErrorResponse(BUCKET_ALREADY_EXISTS,
        () -> bucketEndpoint.put(bucketName, null));
  }

  @Test
  public void testCreateBucketAndFailOnDuplicateWithDifferentOwner() throws Exception {
    BucketEndpoint endpoint = newBucketEndpointWithRequestOwner(BUCKET_OWNER);
    clientStub.getObjectStore().createVolume(OzoneConfigKeys.OZONE_S3_VOLUME_NAME_DEFAULT);
    clientStub.getObjectStore().getS3Volume().createBucket(bucketName,
        BucketArgs.newBuilder().setOwner(OTHER_BUCKET_OWNER).build());

    assertErrorResponse(BUCKET_ALREADY_EXISTS,
        () -> endpoint.put(bucketName, null));
  }

  @Test
  public void testCreateBucketSuccess() throws Exception {
    Response response = bucketEndpoint.put(bucketName, null);
    assertEquals(HTTP_OK, response.getStatus());
    assertNotNull(response.getLocation());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      DIRECTORY_BUCKET_CONFIGURATION,
      DIRECTORY_BUCKET_NO_NAMESPACE_CONFIGURATION,
      PREFIXED_CHILDREN_DIRECTORY_BUCKET_CONFIGURATION,
      PREFIXED_ROOT_DIRECTORY_BUCKET_CONFIGURATION
  })
  public void testCreateDirectoryBucket(String body) throws Exception {
    Response response = bucketEndpoint.put(bucketName, toInputStream(body));

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(BucketLayout.FILE_SYSTEM_OPTIMIZED,
        clientStub.getObjectStore().getS3Bucket(bucketName).getBucketLayout());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", GENERAL_PURPOSE_BUCKET_CONFIGURATION, EMPTY_BUCKET_CONFIGURATION})
  public void testCreateBucketWithoutBucketType(String body) throws Exception {
    Response response = bucketEndpoint.put(bucketName, toInputStream(body));

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(BucketLayout.OBJECT_STORE,
        clientStub.getObjectStore().getS3Bucket(bucketName).getBucketLayout());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", GENERAL_PURPOSE_BUCKET_CONFIGURATION})
  public void testCreateBucketUsesConfiguredFsoDefaultLayout(String body) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_S3G_DEFAULT_BUCKET_LAYOUT_KEY, BucketLayout.FILE_SYSTEM_OPTIMIZED.name());
    OzoneClient client = new OzoneClientStub(new ObjectStoreStub(conf, mock(ClientProtocol.class)));
    BucketEndpoint endpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setConfig(conf)
        .setClient(client)
        .build();

    Response response = endpoint.put(bucketName, toInputStream(body));

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(BucketLayout.FILE_SYSTEM_OPTIMIZED,
        client.getObjectStore().getS3Bucket(bucketName).getBucketLayout());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "<CreateBucketConfiguration>",
      WRONG_ROOT_BUCKET_CONFIGURATION,
      UNRELATED_NAMESPACE_CONFIGURATION,
      MISMATCHED_CHILD_NAMESPACE_CONFIGURATION,
      UNKNOWN_BUCKET_TYPE_CONFIGURATION,
      EMPTY_BUCKET_TYPE_CONFIGURATION,
      NESTED_ELEMENT_IN_TYPE_CONFIGURATION,
      DUPLICATE_BUCKET_TYPE_CONFIGURATION,
      MIXED_PREFIX_DUPLICATE_TYPE_CONFIGURATION,
      DUPLICATE_BUCKET_CONFIGURATION
  })
  public void testCreateBucketWithInvalidConfiguration(String body) throws Exception {
    assertErrorResponse(MALFORMED_XML, () -> bucketEndpoint.put(bucketName, toInputStream(body)));

    assertErrorResponse(NO_SUCH_BUCKET, () -> bucketEndpoint.head(bucketName));
  }

  @Test
  public void testCreateBucketAtMaxBodySize() throws Exception {
    byte[] xml = DIRECTORY_BUCKET_CONFIGURATION.getBytes(StandardCharsets.UTF_8);
    byte[] padded = Arrays.copyOf(xml, BucketCrudHandler.MAX_CREATE_BUCKET_BODY_SIZE);
    Arrays.fill(padded, xml.length, padded.length, (byte) ' ');

    Response response = bucketEndpoint.put(bucketName, new ByteArrayInputStream(padded));

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(BucketLayout.FILE_SYSTEM_OPTIMIZED,
        clientStub.getObjectStore().getS3Bucket(bucketName).getBucketLayout());
  }

  @Test
  public void testCreateBucketRejectsOversizedBody() throws Exception {
    InputStream oversized = new InputStream() {
      private final int limit = BucketCrudHandler.MAX_CREATE_BUCKET_BODY_SIZE + 1;
      private int bytesRead;

      @Override
      public int read() {
        if (bytesRead >= limit) {
          throw new AssertionError("Read past body size limit");
        }
        bytesRead++;
        return ' ';
      }

      @Override
      public int read(byte[] b, int off, int len) {
        if (len == 0) {
          return 0;
        }
        if (bytesRead >= limit) {
          throw new AssertionError("Read past body size limit");
        }
        int toRead = Math.min(len, limit - bytesRead);
        Arrays.fill(b, off, off + toRead, (byte) ' ');
        bytesRead += toRead;
        return toRead;
      }
    };

    assertErrorResponse(PAYLOAD_TOO_LARGE, () -> bucketEndpoint.put(bucketName, oversized));

    assertErrorResponse(NO_SUCH_BUCKET, () -> bucketEndpoint.head(bucketName));
  }

  @Test
  public void testCreateBucketBodyReadFailure() throws Exception {
    InputStream failing = new EndpointTestUtils.FailingInputStream(new byte[0], 0);

    OS3Exception ex = assertErrorResponse(INVALID_REQUEST, () -> bucketEndpoint.put(bucketName, failing));
    assertEquals("upload interrupted", ex.getErrorMessage());
    assertErrorResponse(NO_SUCH_BUCKET, () -> bucketEndpoint.head(bucketName));
  }

  @Test
  public void testCreateBucketWithMatchingDigests() throws Exception {
    byte[] bytes = DIRECTORY_BUCKET_CONFIGURATION.getBytes(StandardCharsets.UTF_8);
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(S3Consts.X_AMZ_CONTENT_SHA256)).thenReturn(DigestUtils.sha256Hex(bytes));
    when(headers.getHeaderString(S3Consts.CHECKSUM_HEADER))
        .thenReturn(Base64.getEncoder().encodeToString(DigestUtils.md5(bytes)));
    BucketEndpoint endpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setHeaders(headers)
        .build();

    Response response = endpoint.put(bucketName, new ByteArrayInputStream(bytes));

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(BucketLayout.FILE_SYSTEM_OPTIMIZED,
        clientStub.getObjectStore().getS3Bucket(bucketName).getBucketLayout());
  }

  @ParameterizedTest
  @MethodSource("invalidDigestCases")
  public void testCreateBucketWithInvalidDigests(String body, String sha256, String contentMd5,
      S3ErrorTable expected) throws Exception {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(S3Consts.X_AMZ_CONTENT_SHA256)).thenReturn(sha256);
    when(headers.getHeaderString(S3Consts.CHECKSUM_HEADER)).thenReturn(contentMd5);
    BucketEndpoint endpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setHeaders(headers)
        .build();

    InputStream stream = body == null ? null : toInputStream(body);
    assertErrorResponse(expected, () -> endpoint.put(bucketName, stream));
    assertErrorResponse(NO_SUCH_BUCKET, () -> endpoint.head(bucketName));
  }

  static Stream<Arguments> invalidDigestCases() {
    String wrongSha256 = DigestUtils.sha256Hex("other");
    String wrongMd5 = Base64.getEncoder().encodeToString(DigestUtils.md5("other"));
    return Stream.of(
        Arguments.of(null, wrongSha256, null, X_AMZ_CONTENT_SHA256_MISMATCH),
        Arguments.of(DIRECTORY_BUCKET_CONFIGURATION, wrongSha256, null, X_AMZ_CONTENT_SHA256_MISMATCH),
        Arguments.of(DIRECTORY_BUCKET_CONFIGURATION, S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD, null,
            INVALID_ARGUMENT),
        Arguments.of(DIRECTORY_BUCKET_CONFIGURATION, "not-a-sha256", null, INVALID_ARGUMENT),
        Arguments.of(DIRECTORY_BUCKET_CONFIGURATION, null, wrongMd5, BAD_DIGEST),
        Arguments.of(DIRECTORY_BUCKET_CONFIGURATION, null, "not-base64!", INVALID_DIGEST)
    );
  }

  @Test
  public void testCreateDirectoryBucketFailsPriorFinalization() throws Exception {
    ObjectStoreStub preFinalizedStore = new ObjectStoreStub() {
      @Override
      public OzoneVolume getS3Volume() throws IOException {
        OzoneVolume volume = Mockito.spy(super.getS3Volume());
        Mockito.doAnswer(invocation -> {
          BucketArgs args = invocation.getArgument(1);
          if (args.getBucketLayout() != null && !args.getBucketLayout().isLegacy()) {
            throw new OMException("Cluster is pre-finalized", ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION);
          }
          return invocation.callRealMethod();
        }).when(volume).createBucket(Mockito.anyString(), Mockito.any(BucketArgs.class));
        return volume;
      }
    };
    OzoneClient client = new OzoneClientStub(preFinalizedStore);
    BucketEndpoint endpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    OS3Exception ex = assertErrorResponse(NOT_IMPLEMENTED,
        () -> endpoint.put(bucketName, toInputStream(DIRECTORY_BUCKET_CONFIGURATION)));
    assertThat(ex.getErrorMessage()).contains("finalized");
    assertErrorResponse(NO_SUCH_BUCKET, () -> endpoint.head(bucketName));
  }

  private static InputStream toInputStream(String body) {
    return new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8));
  }

  private BucketEndpoint newBucketEndpointWithRequestOwner(String requestOwner) {
    SignatureInfo signatureInfo = mock(SignatureInfo.class);
    when(signatureInfo.isSignPayload()).thenReturn(true);
    when(signatureInfo.getAwsAccessId()).thenReturn(requestOwner);
    when(signatureInfo.getStringToSign()).thenReturn("");
    when(signatureInfo.getSignature()).thenReturn("");

    return EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setSignatureInfo(signatureInfo)
        .build();
  }
}
