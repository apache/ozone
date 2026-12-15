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
import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonMap;
import static org.apache.hadoop.ozone.OzoneConsts.ETAG;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.ACCESS_DENIED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BAD_DIGEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_DIGEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PRECOND_FAILED;
import static org.apache.hadoop.ozone.s3.util.S3Consts.NULL_VERSION_ID;
import static org.apache.hadoop.ozone.s3.util.S3Utils.parseETag;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.Sets;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.ws.rs.core.HttpHeaders;
import javax.xml.bind.JAXBException;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.s3.endpoint.MultiDeleteRequest.DeleteObject;
import org.apache.hadoop.ozone.s3.endpoint.MultiDeleteResponse.DeletedObject;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.metrics.S3GatewayMetrics;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Test object multi delete.
 */
public class TestObjectMultiDelete {

  @Test
  public void delete() throws IOException, OS3Exception, JAXBException {
    //GIVEN
    OzoneClient client = new OzoneClientStub();
    OzoneBucket bucket = initTestData(client);

    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("key1"));
    mdr.getObjects().add(new DeleteObject("key2"));
    mdr.getObjects().add(new DeleteObject("key4"));

    //WHEN
    MultiDeleteResponse response = rest.multiDelete("b1", "", mdr);

    //THEN
    Set<String> keysAtTheEnd = Sets.newHashSet(bucket.listKeys("")).stream()
        .map(OzoneKey::getName)
        .collect(Collectors.toSet());

    Set<String> expectedResult = new HashSet<>();
    expectedResult.add("key3");

    //THEN
    assertEquals(expectedResult, keysAtTheEnd);
    assertEquals(3, response.getDeletedObjects().size());
    assertEquals(0, response.getErrors().size());
  }

  @Test
  public void deleteQuiet() throws IOException, OS3Exception, JAXBException {
    //GIVEN
    OzoneClient client = new OzoneClientStub();
    OzoneBucket bucket = initTestData(client);

    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.setQuiet(true);
    mdr.getObjects().add(new DeleteObject("key1"));
    mdr.getObjects().add(new DeleteObject("key2"));
    mdr.getObjects().add(new DeleteObject("key4"));

    //WHEN
    MultiDeleteResponse response = rest.multiDelete("b1", "", mdr);

    //THEN
    Set<String> keysAtTheEnd = Sets.newHashSet(bucket.listKeys("")).stream()
        .map(OzoneKey::getName)
        .collect(Collectors.toSet());

    //THEN
    assertEquals(singleton("key3"), keysAtTheEnd);
    assertEquals(0, response.getDeletedObjects().size());
    assertEquals(0, response.getErrors().size());
  }

  @Test
  public void multiDeleteRejectsMoreThanMaxKeysPerRequest() throws Exception {
    OzoneClient client = new OzoneClientStub();
    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    MultiDeleteRequest mdr = new MultiDeleteRequest();
    for (int i = 0; i < S3Consts.S3_DELETE_OBJECTS_MAX_KEYS + 1; i++) {
      mdr.getObjects().add(new DeleteObject("key-" + i));
    }

    assertErrorResponse(MALFORMED_XML, () -> rest.multiDelete("b1", "", mdr));
  }

  @Test
  public void multiDeleteAllowsMaxKeysPerRequest() throws Exception {
    OzoneClient client = new OzoneClientStub();
    OzoneBucket bucket = initTestData(client);
    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.setQuiet(true);
    for (int i = 0; i < S3Consts.S3_DELETE_OBJECTS_MAX_KEYS; i++) {
      mdr.getObjects().add(new DeleteObject("missing-" + i));
    }

    MultiDeleteResponse response = rest.multiDelete("b1", "", mdr);
    assertEquals(0, response.getDeletedObjects().size());
    assertEquals(0, response.getErrors().size());

    assertEquals(3, Sets.newHashSet(bucket.listKeys("")).size());
  }

  @Test
  public void conditionalDeleteMatchingEtag() throws Exception {
    OzoneClient client = new OzoneClientStub();
    OzoneBucket bucket = initConditionalDeleteTestData(client);

    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("key1", "\"match-1\""));
    mdr.getObjects().add(new DeleteObject("key2", "match-2"));

    MultiDeleteResponse response = rest.multiDelete("b1", "", mdr);

    assertEquals(2, response.getDeletedObjects().size());
    assertEquals(0, response.getErrors().size());
    assertEquals(singleton("key3"), listKeyNames(bucket));
  }

  @Test
  public void conditionalDeleteMismatchedEtag() throws Exception {
    OzoneClient client = new OzoneClientStub();
    initConditionalDeleteTestData(client);

    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("key1", "\"wrong-match\""));

    MultiDeleteResponse response = rest.multiDelete("b1", "", mdr);

    assertEquals(0, response.getDeletedObjects().size());
    assertEquals(1, response.getErrors().size());
    assertEquals(PRECOND_FAILED.getCode(), response.getErrors().get(0).getCode());
    assertEquals("key1", response.getErrors().get(0).getKey());
  }

  @Test
  public void conditionalDeleteMissingKeyFails() throws Exception {
    OzoneClient client = new OzoneClientStub();
    initConditionalDeleteTestData(client);

    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("missing-key", "\"match-1\""));

    MultiDeleteResponse response = rest.multiDelete("b1", "", mdr);

    assertEquals(0, response.getDeletedObjects().size());
    assertEquals(1, response.getErrors().size());
    assertEquals(PRECOND_FAILED.getCode(), response.getErrors().get(0).getCode());
  }

  @Test
  public void conditionalDeleteWildcardEtag() throws Exception {
    OzoneClient client = new OzoneClientStub();
    OzoneBucket bucket = initConditionalDeleteTestData(client);

    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("key1", "*"));
    mdr.getObjects().add(new DeleteObject("missing-key", "*"));

    MultiDeleteResponse response = rest.multiDelete("b1", "", mdr);

    assertEquals(1, response.getDeletedObjects().size());
    assertEquals("key1", response.getDeletedObjects().get(0).getKey());
    assertEquals(1, response.getErrors().size());
    assertEquals("missing-key", response.getErrors().get(0).getKey());
    assertEquals(PRECOND_FAILED.getCode(), response.getErrors().get(0).getCode());
    assertTrue(listKeyNames(bucket).contains("key2"));
    assertTrue(listKeyNames(bucket).contains("key3"));
  }

  @Test
  public void conditionalDeleteMixedWithUnconditional() throws Exception {
    OzoneClient client = new OzoneClientStub();
    OzoneBucket bucket = initConditionalDeleteTestData(client);

    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("key1", "\"match-1\""));
    mdr.getObjects().add(new DeleteObject("key2"));
    mdr.getObjects().add(new DeleteObject("missing-unconditional"));

    MultiDeleteResponse response = rest.multiDelete("b1", "", mdr);

    assertEquals(3, response.getDeletedObjects().size());
    assertEquals(0, response.getErrors().size());
    assertEquals(singleton("key3"), listKeyNames(bucket));
  }

  @Test
  public void multiDeleteAuditsOnlyFailedKeys() throws Exception {
    OzoneBucket bucket = mock(OzoneBucket.class);
    Map<String, ErrorInfo> undeletedKeys = new HashMap<>();
    undeletedKeys.put("key2", new ErrorInfo("ACCESS_DENIED", "ACL check failed"));
    undeletedKeys.put("key3", new ErrorInfo(ResultCodes.KEY_NOT_FOUND.name(), "Key does not exist"));
    when(bucket.deleteKeys(any(), anyBoolean(), anyBoolean())).thenReturn(undeletedKeys);

    Map<String, String> auditParams = new HashMap<>();
    MultiDeleteResponse response =
        newEndpointFor(bucket, auditParams).multiDelete("b1", "", threeKeyRequest());

    assertEquals(asList("key1", "key3"), response.getDeletedObjects().stream()
        .map(DeletedObject::getKey)
        .collect(Collectors.toList()));
    assertEquals(1, response.getErrors().size());
    assertEquals("key2", response.getErrors().get(0).getKey());
    assertEquals("[key2]", auditParams.get("failedDeletes"));
  }

  @Test
  public void multiDeleteReportsNonEmptyDirectoryAsDeleted() throws Exception {
    OzoneBucket bucket = mock(OzoneBucket.class);
    when(bucket.deleteKeys(any(), anyBoolean(), anyBoolean())).thenReturn(singletonMap("key2",
        new ErrorInfo(ResultCodes.DIRECTORY_NOT_EMPTY.name(), "Directory is not empty")));

    MultiDeleteResponse response = newEndpointFor(bucket, new HashMap<>()).multiDelete("b1", "", threeKeyRequest());

    // S3 has no directories: the key of a non-empty FSO directory names no object, so deleting it is a no-op
    verify(bucket).deleteKeys(asList("key1", "key2", "key3"), true, false);
    assertThat(response.getErrors()).isEmpty();
    assertThat(response.getDeletedObjects()).extracting(DeletedObject::getKey)
        .containsExactly("key1", "key2", "key3");
  }

  @Test
  public void multiDeleteWithOlderOmDeletesFsoKeysOneByOne() throws Exception {
    OzoneBucket bucket = mock(OzoneBucket.class);
    when(bucket.getBucketLayout()).thenReturn(BucketLayout.FILE_SYSTEM_OPTIMIZED);
    doThrow(new OMException("Directory is not empty", ResultCodes.DIRECTORY_NOT_EMPTY)).when(bucket).deleteKey("key2");
    doThrow(new OMException("Permission denied", ResultCodes.PERMISSION_DENIED)).when(bucket).deleteKey("key3");

    MultiDeleteResponse response = newEndpointFor(bucket, new HashMap<>(), OzoneManagerVersion.CONDITIONAL_DELETE)
        .multiDelete("b1", "", threeKeyRequest());

    // DeleteKeys of such an OzoneManager would delete a non-empty directory with everything under it.
    verify(bucket).deleteKey("key1");
    assertThat(response.getDeletedObjects()).extracting(DeletedObject::getKey).containsExactly("key1", "key2");
    assertThat(response.getErrors())
        .extracting(MultiDeleteResponse.Error::getKey, MultiDeleteResponse.Error::getCode)
        .containsExactly(tuple("key3", ResultCodes.PERMISSION_DENIED.name()));
  }

  @Test
  public void multiDeleteWithOlderOmSendsOneRequestForObsBucket() throws Exception {
    OzoneBucket bucket = mock(OzoneBucket.class);
    when(bucket.getBucketLayout()).thenReturn(BucketLayout.OBJECT_STORE);
    when(bucket.deleteKeys(any(), anyBoolean())).thenReturn(new HashMap<>());

    newEndpointFor(bucket, new HashMap<>(), OzoneManagerVersion.CONDITIONAL_DELETE)
        .multiDelete("b1", "", threeKeyRequest());

    // Only FSO buckets have directories.
    verify(bucket).deleteKeys(asList("key1", "key2", "key3"), true);
  }

  @Test
  public void multiDeleteAuditsAllKeysWhenDeleteFails() throws Exception {
    OzoneBucket bucket = mock(OzoneBucket.class);
    when(bucket.deleteKeys(any(), anyBoolean(), anyBoolean()))
        .thenThrow(new IOException("Ozone Manager is unavailable"));

    Map<String, String> auditParams = new HashMap<>();
    MultiDeleteResponse response =
        newEndpointFor(bucket, auditParams).multiDelete("b1", "", threeKeyRequest());

    assertEquals(0, response.getDeletedObjects().size());
    assertEquals(1, response.getErrors().size());
    assertEquals("ALL", response.getErrors().get(0).getKey());
    assertEquals("InternalError", response.getErrors().get(0).getCode());
    assertEquals("[key1, key2, key3]", auditParams.get("failedDeletes"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void conditionalDeleteAuditsOnlyFailedKeys(boolean quiet) throws Exception {
    ClientProtocol clientProtocol = mock(ClientProtocol.class);
    failDeleteKey(clientProtocol, "key2", new OMException("Key does not have an ETag", ResultCodes.ETAG_NOT_AVAILABLE));
    failDeleteKey(clientProtocol, "key3", new OMException("Key not found", ResultCodes.KEY_NOT_FOUND));
    failDeleteKey(clientProtocol, "key4", new OMException("ACL check failed", ResultCodes.PERMISSION_DENIED));
    failDeleteKey(clientProtocol, "key5", new OMException("Directory is not empty", ResultCodes.DIRECTORY_NOT_EMPTY));
    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.setQuiet(quiet);
    mdr.getObjects().add(new DeleteObject("key1", "\"etag1\""));
    mdr.getObjects().add(new DeleteObject("key2", "\"etag2\""));
    mdr.getObjects().add(new DeleteObject("key3"));
    mdr.getObjects().add(new DeleteObject("key4"));
    mdr.getObjects().add(new DeleteObject("key5"));

    Map<String, String> auditParams = new HashMap<>();
    MultiDeleteResponse response =
        newEndpointFor(mock(OzoneBucket.class), clientProtocol, auditParams).multiDelete("b1", "", mdr);

    // without an ETag, a missing key and a non-empty directory count as deleted
    assertThat(response.getDeletedObjects()).extracting(DeletedObject::getKey)
        .containsExactlyElementsOf(quiet ? emptyList() : asList("key1", "key3", "key5"));
    assertThat(response.getErrors())
        .extracting(MultiDeleteResponse.Error::getKey, MultiDeleteResponse.Error::getCode)
        .containsExactly(tuple("key2", PRECOND_FAILED.getCode()), tuple("key4", ACCESS_DENIED.getCode()));
    assertEquals("[key2, key4]", auditParams.get("failedDeletes"));
  }

  @Test
  public void conditionalDeleteAuditsOnlyUnprocessedKeysWhenDeleteFails() throws Exception {
    ClientProtocol clientProtocol = mock(ClientProtocol.class);
    failDeleteKey(clientProtocol, "key2", new OMException("ETag mismatch", ResultCodes.ETAG_MISMATCH));
    failDeleteKey(clientProtocol, "key3", new IOException("Ozone Manager is unavailable"));
    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("key1", "\"etag1\""));
    mdr.getObjects().add(new DeleteObject("key2", "\"etag2\""));
    mdr.getObjects().add(new DeleteObject("key3"));
    mdr.getObjects().add(new DeleteObject("key4"));

    Map<String, String> auditParams = new HashMap<>();
    MultiDeleteResponse response =
        newEndpointFor(mock(OzoneBucket.class), clientProtocol, auditParams).multiDelete("b1", "", mdr);

    assertThat(response.getDeletedObjects()).extracting(DeletedObject::getKey).containsExactly("key1");
    assertThat(response.getErrors())
        .extracting(MultiDeleteResponse.Error::getKey, MultiDeleteResponse.Error::getCode)
        .containsExactly(tuple("key2", PRECOND_FAILED.getCode()), tuple("ALL", "InternalError"));
    // key1 was deleted and key2 already failed on its own; key4 was never tried
    assertEquals("[key2, key3, key4]", auditParams.get("failedDeletes"));
    verify(clientProtocol, never()).deleteKey(any(), anyString(), eq("key4"), anyBoolean(), any());
  }

  @Test
  public void multiDeleteWithVersionIdIsNotImplemented() throws Exception {
    final OzoneClient client = new OzoneClientStub();
    final OzoneBucket bucket = initTestData(client);
    final BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(client)
        .build();

    final DeleteObject versioned = new DeleteObject("key2");
    versioned.setVersionId("nonexistent");
    final MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("key1"));
    mdr.getObjects().add(versioned);

    assertErrorResponse(NOT_IMPLEMENTED, () -> rest.multiDelete("b1", "", mdr));

    // the whole request is rejected, including the keys without VersionId
    final Set<String> keysAtTheEnd = Sets.newHashSet(bucket.listKeys("")).stream()
        .map(OzoneKey::getName)
        .collect(Collectors.toSet());
    assertEquals(Sets.newHashSet("key1", "key2", "key3"), keysAtTheEnd);
  }

  @ParameterizedTest
  @ValueSource(strings = {"<ETag></ETag>", "<ETag/>", "<ETag> </ETag>"})
  public void multiDeleteWithBlankETagIsRejected(String blankETag) throws Exception {
    OzoneClient client = new OzoneClientStub();
    OzoneBucket bucket = initTestData(client);
    BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder().setClient(client).build();
    MultiDeleteRequest request = unmarshall(
        ("<Delete><Object><Key>key1</Key></Object><Object><Key>key2</Key>" + blankETag + "</Object></Delete>")
            .getBytes(UTF_8));

    assertErrorResponse(INVALID_REQUEST, () -> rest.multiDelete("b1", "", request));

    // the whole request is rejected, including the key without ETag
    assertThat(bucket.listKeys("")).toIterable().extracting(OzoneKey::getName)
        .containsExactly("key1", "key2", "key3");
  }

  @Test
  public void multiDeleteWithNullVersionIdDeletesCurrentObject() throws Exception {
    final OzoneClient client = new OzoneClientStub();
    final OzoneBucket bucket = initTestData(client);
    final BucketEndpoint rest = EndpointBuilder.newBucketEndpointBuilder().setClient(client).build();

    final DeleteObject nullVersion = new DeleteObject("key2");
    nullVersion.setVersionId(NULL_VERSION_ID);
    final MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("key1"));
    mdr.getObjects().add(nullVersion);

    final MultiDeleteResponse response = rest.multiDelete("b1", "", mdr);

    assertThat(response.getErrors()).isEmpty();
    // VersionId is only returned for the keys it was requested for
    assertThat(response.getDeletedObjects())
        .extracting(DeletedObject::getKey, DeletedObject::getVersionId)
        .containsExactly(tuple("key1", null), tuple("key2", NULL_VERSION_ID));
    assertThat(bucket.listKeys("")).toIterable().extracting(OzoneKey::getName).containsExactly("key3");
  }

  @Test
  public void multiDeleteReturnsVersionIdOfFailedKey() throws Exception {
    OzoneBucket bucket = mock(OzoneBucket.class);
    when(bucket.deleteKeys(any(), anyBoolean(), anyBoolean()))
        .thenReturn(singletonMap("key1", new ErrorInfo("ACCESS_DENIED", "ACL check failed")));
    final DeleteObject nullVersion = new DeleteObject("key1");
    nullVersion.setVersionId(NULL_VERSION_ID);
    final MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(nullVersion);

    final MultiDeleteResponse response = newEndpointFor(bucket, new HashMap<>()).multiDelete("b1", "", mdr);

    assertThat(response.getDeletedObjects()).isEmpty();
    assertThat(response.getErrors())
        .extracting(MultiDeleteResponse.Error::getKey, MultiDeleteResponse.Error::getVersionId)
        .containsExactly(tuple("key1", NULL_VERSION_ID));
  }

  @Test
  public void multiDeleteWithMatchingContentMD5DeletesKey() throws Exception {
    OzoneClient client = new OzoneClientStub();
    OzoneBucket bucket = initTestData(client);
    byte[] body = deleteKey1Body();
    MultiDeleteRequest request = unmarshall(body);

    MultiDeleteResponse response = endpoint(client, contentMd5(body)).multiDelete("b1", "", request);

    assertThat(response.getErrors()).isEmpty();
    assertThat(response.getDeletedObjects()).extracting(DeletedObject::getKey).containsExactly("key1");
    assertThat(bucket.listKeys("")).toIterable().extracting(OzoneKey::getName).containsExactly("key2", "key3");
  }

  @ParameterizedTest
  @MethodSource("wrongContentMD5Provider")
  public void multiDeleteWithWrongContentMD5LeavesKey(String contentMD5, S3ErrorTable error) throws Exception {
    OzoneClient client = new OzoneClientStub();
    OzoneBucket bucket = initTestData(client);
    MultiDeleteRequest request = unmarshall(deleteKey1Body());

    assertErrorResponse(error, () -> endpoint(client, contentMD5).multiDelete("b1", "", request));
    assertThat(bucket.listKeys("")).toIterable().extracting(OzoneKey::getName)
        .containsExactly("key1", "key2", "key3");
  }

  public static Stream<Arguments> wrongContentMD5Provider() throws NoSuchAlgorithmException {
    byte[] wrongMd5 = MessageDigest.getInstance("MD5").digest("wrong".getBytes(UTF_8));
    return Stream.of(
        Arguments.arguments(Base64.getEncoder().encodeToString(wrongMd5), BAD_DIGEST),
        Arguments.arguments("invalid-base64", INVALID_DIGEST));
  }

  private static byte[] deleteKey1Body() {
    return "<Delete><Object><Key>key1</Key></Object></Delete>".getBytes(UTF_8);
  }

  private static String contentMd5(byte[] body) throws NoSuchAlgorithmException {
    return Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(body));
  }

  private static MultiDeleteRequest unmarshall(byte[] body) {
    return new MultiDeleteRequestUnmarshaller()
        .readFrom(null, null, null, null, null, new ByteArrayInputStream(body));
  }

  private static BucketEndpoint endpoint(OzoneClient client, String contentMD5) {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(S3Consts.CHECKSUM_HEADER)).thenReturn(contentMD5);
    return EndpointBuilder.newBucketEndpointBuilder().setClient(client).setHeaders(headers).build();
  }

  private MultiDeleteRequest threeKeyRequest() {
    MultiDeleteRequest mdr = new MultiDeleteRequest();
    mdr.getObjects().add(new DeleteObject("key1"));
    mdr.getObjects().add(new DeleteObject("key2"));
    mdr.getObjects().add(new DeleteObject("key3"));
    return mdr;
  }

  private static void failDeleteKey(ClientProtocol clientProtocol, String key, IOException ex) throws IOException {
    doThrow(ex).when(clientProtocol).deleteKey(any(), anyString(), eq(key), anyBoolean(), any());
  }

  private BucketEndpoint newEndpointFor(OzoneBucket bucket, Map<String, String> auditParams) throws IOException {
    return newEndpointFor(bucket, auditParams, OzoneManagerVersion.SOFTWARE_VERSION);
  }

  private BucketEndpoint newEndpointFor(OzoneBucket bucket, Map<String, String> auditParams,
      OzoneManagerVersion omVersion) throws IOException {
    ClientProtocol clientProtocol = mock(ClientProtocol.class);
    when(clientProtocol.getOmVersion()).thenReturn(omVersion);
    return newEndpointFor(bucket, clientProtocol, auditParams);
  }

  private BucketEndpoint newEndpointFor(OzoneBucket bucket, ClientProtocol clientProtocol,
      Map<String, String> auditParams) throws IOException {
    OzoneConfiguration conf = new OzoneConfiguration();
    S3GatewayMetrics.create(conf);

    OzoneClient client = mock(OzoneClient.class);
    ObjectStore objectStore = mock(ObjectStore.class);
    when(client.getObjectStore()).thenReturn(objectStore);
    when(client.getConfiguration()).thenReturn(conf);
    when(client.getProxy()).thenReturn(clientProtocol);
    when(objectStore.getClientProxy()).thenReturn(clientProtocol);
    when(clientProtocol.getBucketDetails(isNull(), anyString())).thenReturn(bucket);

    return EndpointBuilder.newBucketEndpointBuilder()
        .setBase(new BucketEndpoint() {
          @Override
          protected Map<String, String> getAuditParameters() {
            return auditParams;
          }
        })
        .setClient(client)
        .build();
  }

  private OzoneBucket initTestData(OzoneClient client) throws IOException {
    client.getObjectStore().createS3Bucket("b1");

    OzoneBucket bucket =
        client.getObjectStore().getS3Bucket("b1");

    bucket.createKey("key1", 0).close();
    bucket.createKey("key2", 0).close();
    bucket.createKey("key3", 0).close();
    return bucket;
  }

  private OzoneBucket initConditionalDeleteTestData(OzoneClient client) throws IOException {
    client.getObjectStore().createS3Bucket("b1");

    OzoneBucket bucket = client.getObjectStore().getS3Bucket("b1");
    createKeyWithETag(bucket, "key1", "\"match-1\"");
    createKeyWithETag(bucket, "key2", "match-2");
    createKeyWithETag(bucket, "key3", "match-3");
    return bucket;
  }

  private static void createKeyWithETag(OzoneBucket bucket, String keyName, String eTag) throws IOException {
    Map<String, String> metadata = new HashMap<>();
    metadata.put(ETAG, parseETag(eTag));
    try (OzoneOutputStream out = bucket.createKey(keyName, 1,
        bucket.getReplicationConfig(), metadata, emptyMap())) {
      out.write('x');
    }
  }

  private static Set<String> listKeyNames(OzoneBucket bucket) throws IOException {
    return Sets.newHashSet(bucket.listKeys("")).stream()
        .map(OzoneKey::getName)
        .collect(Collectors.toSet());
  }
}
