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
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BUCKET_ALREADY_EXISTS;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BUCKET_ALREADY_OWNED_BY_YOU;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_TAG;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_BUCKET;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_BUCKET_NUM_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.ws.rs.core.Response;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.ObjectStoreStub;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.protocol.S3Auth;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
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
  private static final String DIRECTORY_BUCKET_CONFIGURATION_NO_NAMESPACE =
      "<CreateBucketConfiguration><Bucket><Type>Directory</Type></Bucket></CreateBucketConfiguration>";
  private static final String GENERAL_PURPOSE_BUCKET_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<LocationConstraint>us-west-2</LocationConstraint>"
          + "</CreateBucketConfiguration>";
  private static final String EMPTY_BUCKET_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket/>"
          + "</CreateBucketConfiguration>";
  private static final String EMPTY_BUCKET_TYPE_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><Type/></Bucket>"
          + "</CreateBucketConfiguration>";
  private static final String UNKNOWN_BUCKET_TYPE_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><Type>Unknown</Type></Bucket>"
          + "</CreateBucketConfiguration>";

  private static final String TAGGED_BUCKET_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<LocationConstraint>us-west-2</LocationConstraint>"
          + "<Tags><Tag><Key>team</Key><Value>data-eng</Value></Tag>"
          + "<Tag><Key>cost-center</Key><Value>1234</Value></Tag></Tags>"
          + "</CreateBucketConfiguration>";
  private static final String TAGGED_DIRECTORY_BUCKET_CONFIGURATION =
      "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><Type>Directory</Type></Bucket>"
          + "<Tags><Tag><Key>team</Key><Value>data-eng</Value></Tag></Tags>"
          + "</CreateBucketConfiguration>";

  private String bucketName = OzoneConsts.BUCKET;
  private BucketEndpoint bucketEndpoint;
  private OzoneClient clientStub;

  @BeforeEach
  public void setup() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_S3G_DEFAULT_BUCKET_LAYOUT_KEY, BucketLayout.OBJECT_STORE.name());
    clientStub = new OzoneClientStub(new ObjectStoreStub(conf, mock(ClientProtocol.class)));

    bucketEndpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setConfig(conf)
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
  public void testCreateBucketUsesResolvedRequestPrincipalForDuplicateOwner() throws Exception {
    final String accessId = "access-id";
    final String resolvedPrincipal = "resolved-bucket-owner";
    final BucketEndpoint endpoint = newBucketEndpointWithRequestOwner(accessId, resolvedPrincipal);
    clientStub.getObjectStore().createVolume(OzoneConfigKeys.OZONE_S3_VOLUME_NAME_DEFAULT);
    clientStub.getObjectStore().getS3Volume().createBucket(
        bucketName, BucketArgs.newBuilder().setOwner(resolvedPrincipal).build());

    assertErrorResponse(BUCKET_ALREADY_OWNED_BY_YOU, () -> endpoint.put(bucketName, null));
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
  @ValueSource(strings = {DIRECTORY_BUCKET_CONFIGURATION, DIRECTORY_BUCKET_CONFIGURATION_NO_NAMESPACE})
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
      "   ",
      "<CreateBucketConfiguration>",
      EMPTY_BUCKET_TYPE_CONFIGURATION,
      UNKNOWN_BUCKET_TYPE_CONFIGURATION
  })
  public void testCreateBucketWithInvalidConfiguration(String body) throws Exception {
    assertErrorResponse(MALFORMED_XML, () -> bucketEndpoint.put(bucketName, toInputStream(body)));

    assertErrorResponse(NO_SUCH_BUCKET, () -> bucketEndpoint.head(bucketName));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", GENERAL_PURPOSE_BUCKET_CONFIGURATION, DIRECTORY_BUCKET_CONFIGURATION})
  public void testCreateBucketWithoutTags(String body) throws Exception {
    Response response = bucketEndpoint.put(bucketName, toInputStream(body));

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(Collections.emptyMap(), clientStub.getObjectStore().getS3Bucket(bucketName).getBucketTagging());
  }

  @Test
  public void testCreateBucketWithTags() throws Exception {
    Response response = bucketEndpoint.put(bucketName, toInputStream(TAGGED_BUCKET_CONFIGURATION));

    assertEquals(HTTP_OK, response.getStatus());
    OzoneBucket bucket = clientStub.getObjectStore().getS3Bucket(bucketName);
    assertEquals(BucketLayout.OBJECT_STORE, bucket.getBucketLayout());
    assertEquals(ImmutableMap.of("team", "data-eng", "cost-center", "1234"), bucket.getBucketTagging());
  }

  @Test
  public void testCreateDirectoryBucketWithTags() throws Exception {
    Response response = bucketEndpoint.put(bucketName, toInputStream(TAGGED_DIRECTORY_BUCKET_CONFIGURATION));

    assertEquals(HTTP_OK, response.getStatus());
    OzoneBucket bucket = clientStub.getObjectStore().getS3Bucket(bucketName);
    assertEquals(BucketLayout.FILE_SYSTEM_OPTIMIZED, bucket.getBucketLayout());
    assertEquals(ImmutableMap.of("team", "data-eng"), bucket.getBucketTagging());
  }

  @Test
  public void testCreateBucketWithMaxTags() throws Exception {
    Map<String, String> tags = IntStream.range(0, TAG_BUCKET_NUM_LIMIT).boxed()
        .collect(Collectors.toMap(i -> "key" + i, i -> "value" + i));

    Response response = bucketEndpoint.put(bucketName, toInputStream(tagsConfiguration(tags.size())));

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(tags, clientStub.getObjectStore().getS3Bucket(bucketName).getBucketTagging());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "<Tag><Key>team</Key><Value>a</Value></Tag><Tag><Key>team</Key><Value>b</Value></Tag>",
      "<Tag><Key>aws:team</Key><Value>a</Value></Tag>",
      "<Tag><Key></Key><Value>a</Value></Tag>",
      "<Tag><Key>team</Key></Tag>"
  })
  public void testCreateBucketWithInvalidTags(String tags) throws Exception {
    String body = "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
        + "<Tags>" + tags + "</Tags></CreateBucketConfiguration>";

    assertErrorResponse(INVALID_TAG, () -> bucketEndpoint.put(bucketName, toInputStream(body)));

    assertErrorResponse(NO_SUCH_BUCKET, () -> bucketEndpoint.head(bucketName));
  }

  @Test
  public void testCreateBucketWithTooManyTags() throws Exception {
    String body = tagsConfiguration(TAG_BUCKET_NUM_LIMIT + 1);

    assertErrorResponse(INVALID_TAG, () -> bucketEndpoint.put(bucketName, toInputStream(body)));

    assertErrorResponse(NO_SUCH_BUCKET, () -> bucketEndpoint.head(bucketName));
  }

  @Test
  public void testCreateBucketWithUnknownTypeAndInvalidTags() throws Exception {
    String body = "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
        + "<Bucket><Type>Unknown</Type></Bucket>"
        + "<Tags><Tag><Key>aws:team</Key><Value>a</Value></Tag></Tags></CreateBucketConfiguration>";

    assertErrorResponse(MALFORMED_XML, () -> bucketEndpoint.put(bucketName, toInputStream(body)));

    assertErrorResponse(NO_SUCH_BUCKET, () -> bucketEndpoint.head(bucketName));
  }

  @Test
  public void testCreateBucketWithTagsFailsWhenNotSupported() throws Exception {
    ObjectStoreStub oldOmStore = new ObjectStoreStub() {
      @Override
      public OzoneVolume getS3Volume() throws IOException {
        OzoneVolume volume = Mockito.spy(super.getS3Volume());
        Mockito.doAnswer(invocation -> {
          BucketArgs args = invocation.getArgument(1);
          if (!args.getTags().isEmpty()) {
            throw new OMException("OzoneManager does not support S3 bucket tagging API",
                ResultCodes.NOT_SUPPORTED_OPERATION);
          }
          return invocation.callRealMethod();
        }).when(volume).createBucket(Mockito.anyString(), Mockito.any(BucketArgs.class));
        return volume;
      }
    };
    BucketEndpoint endpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(new OzoneClientStub(oldOmStore))
        .build();

    assertErrorResponse(NOT_IMPLEMENTED, () -> endpoint.put(bucketName, toInputStream(TAGGED_BUCKET_CONFIGURATION)));

    assertErrorResponse(NO_SUCH_BUCKET, () -> endpoint.head(bucketName));
  }

  @Test
  public void testCreateBucketRejectsUnreadableBody() throws Exception {
    InputStream failingStream = new InputStream() {
      @Override
      public int read() throws IOException {
        throw new IOException("stream failure");
      }
    };

    assertErrorResponse(INVALID_REQUEST, () -> bucketEndpoint.put(bucketName, failingStream));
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
    int limit = BucketCrudHandler.MAX_CREATE_BUCKET_BODY_SIZE;
    ByteArrayInputStream oversized = new ByteArrayInputStream(new byte[limit + 2]);

    assertErrorResponse(PAYLOAD_TOO_LARGE, () -> bucketEndpoint.put(bucketName, oversized));

    assertEquals(1, oversized.available(), "body should be read only up to the limit");
    assertErrorResponse(NO_SUCH_BUCKET, () -> bucketEndpoint.head(bucketName));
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

  private static String tagsConfiguration(int tagCount) {
    return IntStream.range(0, tagCount)
        .mapToObj(i -> "<Tag><Key>key" + i + "</Key><Value>value" + i + "</Value></Tag>")
        .collect(Collectors.joining("", "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
            + "<Tags>", "</Tags></CreateBucketConfiguration>"));
  }

  private static InputStream toInputStream(String body) {
    return new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8));
  }

  private BucketEndpoint newBucketEndpointWithRequestOwner(String requestOwner) {
    return newBucketEndpointWithRequestOwner(requestOwner, requestOwner);
  }

  private BucketEndpoint newBucketEndpointWithRequestOwner(String accessId, String userPrincipal) {
    final SignatureInfo signatureInfo = mock(SignatureInfo.class);
    when(signatureInfo.isSignPayload()).thenReturn(true);
    when(signatureInfo.getAwsAccessId()).thenReturn(accessId);
    when(signatureInfo.getStringToSign()).thenReturn("");
    when(signatureInfo.getSignature()).thenReturn("");

    final ClientProtocol objectStoreClientProxy = clientStub.getObjectStore().getClientProxy();
    final ClientProtocol clientProtocol = clientStub.getProxy();
    doAnswer(invocation -> {
      final S3Auth auth = invocation.getArgument(0);
      clientProtocol.setThreadLocalS3Auth(
          new S3Auth(auth.getStringTosSign(), auth.getSignature(), auth.getAccessID(), userPrincipal));
      return null;
    }).when(objectStoreClientProxy).setThreadLocalS3Auth(any(S3Auth.class));

    return EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setSignatureInfo(signatureInfo)
        .build();
  }
}
