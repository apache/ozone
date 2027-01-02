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

package org.apache.hadoop.ozone.om;

import static org.apache.hadoop.ozone.om.helpers.BucketLayout.FILE_SYSTEM_OPTIMIZED;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType.LIST;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType.READ;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType.BUCKET;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType.KEY;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType.VOLUME;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.StoreType.OZONE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.tracing.InMemorySpanCollectorForTesting;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ipc_.Server;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketInfoWithS3Context;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.KeyInfoWithVolumeContext;
import org.apache.hadoop.ozone.om.helpers.LifecycleExpirationInfo;
import org.apache.hadoop.ozone.om.helpers.ListKeysResult;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.om.helpers.OmLCRule;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatusLight;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.apache.hadoop.ozone.om.helpers.VolumeBucket;
import org.apache.hadoop.ozone.om.protocolPB.grpc.GrpcClientConstants;
import org.apache.hadoop.ozone.om.service.KeyLifecycleServiceConfig;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.security.STSTokenIdentifier;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.ozone.security.acl.OzoneObjInfo;
import org.apache.hadoop.ozone.security.acl.RequestContext;
import org.apache.hadoop.ozone.util.ConcurrentMutableRate;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ozone.test.HddsWhiteboxTestUtils;
import org.apache.ratis.thirdparty.io.grpc.Context;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.slf4j.Logger;

/**
 * Test ozone metadata reader.
 */
public class TestOMMetadataReader {

  private static final String ACCESS_KEY_ID = "ASIA7O1AJD8VV4KCEAX5";
  private static final String VOLUME_NAME = "s3v";
  private static final String TENANT_VOLUME_NAME = "tenantvol";
  private static final String BUCKET_NAME = "bucket123";
  private static final String KEY_PREFIX = "prefix";
  private static final long MAX_KEYS = 100L;

  @AfterEach
  public void clearOmThreadLocals() {
    OzoneManager.setStsTokenIdentifier(null);
    OzoneManager.setS3Auth(null);
  }

  @Test
  @SuppressWarnings("CheckReturnValue")
  public void testGetClientAddress() throws Exception {
    try (MockedStatic<Server> ipcServerStaticMock = mockStatic(Server.class)) {
      // given
      String expectedClientAddressInCaseOfHadoopRpcCall =
          "hadoop.ipc.client.com";
      ipcServerStaticMock.when(Server::getRemoteAddress)
          .thenReturn(null, null, expectedClientAddressInCaseOfHadoopRpcCall);

      String expectedClientAddressInCaseOfGrpcCall = "172.45.23.4";
      // when (GRPC call with defined client address)
      String clientAddress = Context.current()
          .withValue(GrpcClientConstants.CLIENT_IP_ADDRESS_CTX_KEY,
              expectedClientAddressInCaseOfGrpcCall)
          .call(OmMetadataReader::getClientAddress);
      // then
      assertEquals(expectedClientAddressInCaseOfGrpcCall, clientAddress);

      // and when (GRPC call without client address)
      clientAddress = OmMetadataReader.getClientAddress();
      // then
      assertEquals("", clientAddress);

      // and when (Hadoop RPC client call)
      clientAddress = OmMetadataReader.getClientAddress();
      // then
      assertEquals(expectedClientAddressInCaseOfHadoopRpcCall, clientAddress);
    }
  }

  @Test
  public void testCheckAclsAttachesSessionPolicyFromThreadLocal() throws Exception {
    final String sessionPolicy = "session-policy-from-thread-local";
    setupStsTokenIdentifier();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer);

    final RequestContext.Builder contextWithoutSessionPolicyBuilder = createTestRequestContextBuilder();
    final OzoneObj obj = createTestOzoneObj();

    assertTrue(omMetadataReader.checkAcls(obj, contextWithoutSessionPolicyBuilder, true));

    verifySessionPolicyPassedToAuthorizer(accessAuthorizer, obj, sessionPolicy);
  }

  @Test
  public void testNoSessionPolicyWhenThreadLocalIsNull() throws Exception {
    // No STS token identifier in thread local
    OzoneManager.setStsTokenIdentifier(null);

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer);

    final RequestContext.Builder contextWithoutSessionPolicyBuilder = createTestRequestContextBuilder();
    final OzoneObj obj = createTestOzoneObj();

    assertTrue(omMetadataReader.checkAcls(obj, contextWithoutSessionPolicyBuilder, true));

    verifySessionPolicyPassedToAuthorizer(accessAuthorizer, obj, null);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testCheckAclsAttachesS3ActionFromThreadLocal(boolean isS3StsEnabled) throws Exception {
    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("GetObject")
        .build());

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(
        accessAuthorizer, mock(KeyManager.class), isS3StsEnabled);

    final RequestContext.Builder contextWithoutS3ActionBuilder = createTestRequestContextBuilder();
    final OzoneObj obj = createTestOzoneObj();

    assertTrue(omMetadataReader.checkAcls(obj, contextWithoutS3ActionBuilder, true));

    verifyS3ActionPassedToAuthorizer(accessAuthorizer, obj, "GetObject");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testCheckAclsAlsoChecksGetObjectForGetObjectAttributes(boolean isS3StsEnabled) throws Exception {
    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("GetObjectAttributes")
        .build());

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(
        accessAuthorizer, mock(KeyManager.class), isS3StsEnabled);
    final OzoneObj obj = createTestOzoneObj();

    assertTrue(omMetadataReader.checkAcls(obj, createTestRequestContextBuilder(), true));

    final ArgumentCaptor<RequestContext> captor = ArgumentCaptor.forClass(RequestContext.class);
    verify(accessAuthorizer, times(2)).checkAccess(eq(obj), captor.capture());
    assertEquals("GetObjectAttributes", captor.getAllValues().get(0).getS3Action());
    assertEquals("GetObject", captor.getAllValues().get(1).getS3Action());
  }

  @Test
  public void testCheckAclsDeniedWhenDependentGetObjectActionDenied() throws Exception {
    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("GetObjectAttributes")
        .build());

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OzoneObj obj = createTestOzoneObj();
    when(accessAuthorizer.checkAccess(eq(obj), any(RequestContext.class))).thenAnswer(
        invocation -> !"GetObject".equals(invocation.<RequestContext>getArgument(1).getS3Action()));
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer);

    final OMException ex = assertThrows(
        OMException.class, () -> omMetadataReader.checkAcls(obj, createTestRequestContextBuilder(), true));

    assertEquals(ResultCodes.PERMISSION_DENIED, ex.getResult());
    verify(accessAuthorizer, times(2)).checkAccess(eq(obj), any(RequestContext.class));
  }

  @Test
  public void testCheckAclsSkipsDependentActionWhenGetObjectAttributesDenied() throws Exception {
    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("GetObjectAttributes")
        .build());

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OzoneObj obj = createTestOzoneObj();
    when(accessAuthorizer.checkAccess(eq(obj), any(RequestContext.class))).thenReturn(false);
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer);

    assertFalse(omMetadataReader.checkAcls(obj, createTestRequestContextBuilder(), false));

    verify(accessAuthorizer).checkAccess(eq(obj), any(RequestContext.class));
  }

  @Test
  public void testCheckAclsDoesNotAttachSessionPolicyWhenStsFeatureDisabled() throws Exception {
    setupStsTokenIdentifier();

    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("PutObject")
        .build());

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, mock(KeyManager.class), false);
    final OzoneObj obj = createTestOzoneObj();

    assertTrue(omMetadataReader.checkAcls(obj, createTestRequestContextBuilder(), true));

    final ArgumentCaptor<RequestContext> captor = ArgumentCaptor.forClass(RequestContext.class);
    verify(accessAuthorizer).checkAccess(eq(obj), captor.capture());
    assertNull(captor.getValue().getSessionPolicy());
    assertEquals("PutObject", captor.getValue().getS3Action());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testCheckAclsSkipsDependentActionForNativeAuthorizer(boolean isS3StsEnabled) throws Exception {
    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("GetObjectAttributes")
        .build());

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    when(accessAuthorizer.isNative()).thenReturn(true);
    final OmMetadataReader omMetadataReader = createMetadataReader(
        accessAuthorizer, mock(KeyManager.class), isS3StsEnabled);
    final OzoneObj obj = createTestOzoneObj();

    assertTrue(omMetadataReader.checkAcls(obj, createTestRequestContextBuilder(), true));

    verifyS3ActionPassedToAuthorizer(accessAuthorizer, obj, "GetObjectAttributes");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testCheckAclsLeavesS3ActionUnsetWhenS3ActionEmpty(boolean isS3StsEnabled) throws Exception {
    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("")
        .build());

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(
        accessAuthorizer, mock(KeyManager.class), isS3StsEnabled);
    final OzoneObj obj = createTestOzoneObj();

    assertTrue(omMetadataReader.checkAcls(obj, createTestRequestContextBuilder(), true));

    verifyS3ActionPassedToAuthorizer(accessAuthorizer, obj, null);
  }

  @Test
  public void testCheckAclsLeavesS3ActionUnsetWhenS3AuthThreadLocalNull() throws Exception {
    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer);

    final RequestContext.Builder contextWithoutS3ActionBuilder = createTestRequestContextBuilder();
    final OzoneObj obj = createTestOzoneObj();

    assertTrue(omMetadataReader.checkAcls(obj, contextWithoutS3ActionBuilder, true));

    verifyS3ActionPassedToAuthorizer(accessAuthorizer, obj, null);
  }

  @Test
  public void testCheckAclsAttachesSessionPolicyAndS3ActionFromThreadLocals() throws Exception {
    setupStsTokenIdentifier();

    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("PutObject")
        .build());

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer);

    final RequestContext.Builder baseContextBuilder = createTestRequestContextBuilder();
    final OzoneObj obj = createTestOzoneObj();

    assertTrue(omMetadataReader.checkAcls(obj, baseContextBuilder, true));

    verifySessionPolicyAndS3ActionPassedToAuthorizer(accessAuthorizer, obj);
  }

  @Test
  public void testListStatusUsesReadAclForStsS3Request() throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = createOmKeyArgs();

    final List<OzoneFileStatus> statuses = omMetadataReader.listStatus(args, false, "", MAX_KEYS, false);
    assertTrue(statuses.isEmpty());

    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);

    // For STS S3 requests, listStatus() performs these checks:
    // 1. Volume READ and bucket LIST
    // 2. Volume READ and key READ (for the requested key path)
    assertContainsVolumeReadCheck(checks);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, KEY_PREFIX);
  }

  @Test
  public void testListStatusIgnoresListPrefixForPagingAndFiltering() throws Exception {
    setupStsS3Request();

    final String listPrefix = "user/foo";
    final String startKey = "user/a";
    final List<OzoneFileStatus> expectedStatuses = List.of(
        createStatus("user/foo/file", false),
        createStatus("user/bar/file", false));
    final KeyManager keyManager = mock(KeyManager.class);
    when(keyManager.listStatus(any(OmKeyArgs.class), eq(false), anyString(), eq(MAX_KEYS), any(), eq(false)))
        .thenReturn(expectedStatuses);
    final OmMetadataReader omMetadataReader = createMetadataReader(
        createMockIAccessAuthorizerReturningTrue(), keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("")
        .setListPrefix(listPrefix)
        .build();

    // Exercise the reader directly; the ListStatus RPC does not forward listPrefix.
    final List<OzoneFileStatus> statuses = omMetadataReader.listStatus(args, false, startKey, MAX_KEYS, false);

    assertEquals(expectedStatuses, statuses);
    verify(keyManager).listStatus(any(OmKeyArgs.class), eq(false), eq(startKey), eq(MAX_KEYS), any(), eq(false));
  }

  @Test
  public void testListStatusUsesReadAclForNonStsRequest() throws Exception {
    setupNonStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = createOmKeyArgs();

    final List<OzoneFileStatus> statuses = omMetadataReader.listStatus(args, false, "", MAX_KEYS, false);
    assertTrue(statuses.isEmpty());

    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 2);
    assertTrue(checks.stream().allMatch(check -> check.getContext().getAclRights() == READ));

    assertContainsVolumeReadCheck(checks);
    // We want to ensure the current behavior for non-STS requests remains the same
    assertContainsKeyReadCheckWithName(checks);
  }

  @Test
  public void testListStatusUsesListAclOnBucketRootForNonStsRequest() throws Exception {
    setupNonStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("")
        .build();

    final List<OzoneFileStatus> statuses = omMetadataReader.listStatus(args, false, "", MAX_KEYS, false);
    assertTrue(statuses.isEmpty());

    // Volume READ with each of bucket LIST and bucket READ.
    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsVolumeReadCheck(checks);
    assertContainsBucketListCheck(checks);
    assertTrue(checks.stream().anyMatch(check -> check.getObj().getResourceType() == OzoneObj.ResourceType.BUCKET
        && check.getContext().getAclRights() == READ), "Expected a BUCKET READ ACL check");
  }

  @Test
  public void testListStatusLightUsesListAclForPartialPrefixForNonStsRequest() throws Exception {
    setupNonStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, mock(KeyManager.class));

    omMetadataReader.listStatusLight(createOmKeyArgs(), false, "", MAX_KEYS, true);

    // Volume READ with each of bucket LIST and key READ on the prefix.
    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsVolumeReadCheck(checks);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks);
  }

  @Test
  public void testListStatusLightUsesListPrefixForAclWhenKeyNameEmptyAndListPrefixSet() throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("")
        .setListPrefix("userA/")
        .build();

    final List<OzoneFileStatusLight> statuses = omMetadataReader.listStatusLight(args, false, "", MAX_KEYS, false);
    assertTrue(statuses.isEmpty());

    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsVolumeReadCheck(checks);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, "userA/");
  }

  @Test
  public void testListStatusUsesWildcardForAclWhenKeyNameEmpty() throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("")
        .build();

    final List<OzoneFileStatus> statuses = omMetadataReader.listStatus(args, false, "", MAX_KEYS, false);
    assertTrue(statuses.isEmpty());

    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsVolumeReadCheck(checks);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, "*");
  }

  @Test
  public void testListStatusLightUsesListPrefixForAclWhenKeyNameIsDescendantOfListPrefix() throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("userA")
        .setListPrefix("user")
        .build();

    final List<OzoneFileStatusLight> statuses = omMetadataReader.listStatusLight(args, false, "", MAX_KEYS, false);
    assertTrue(statuses.isEmpty());

    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsVolumeReadCheck(checks);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, "user");
  }

  @ParameterizedTest
  @ValueSource(strings = {"user", "user/"})
  public void testListStatusLightUsesListPrefixForAclWhenKeyNameIsAncestorOfListPrefix(String keyName)
      throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName(keyName)
        .setListPrefix("user/foo")
        .build();

    omMetadataReader.listStatusLight(args, false, "", MAX_KEYS, false);

    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsVolumeReadCheck(checks);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, "user/foo");
  }

  @Test
  public void testListStatusLightThrowsWhenStsKeyNameNotUnderListPrefix() throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("user/")
        .setListPrefix("user-sibling/foo")
        .build();

    final OMException ex = assertThrows(
        OMException.class, () -> omMetadataReader.listStatusLight(args, false, "", MAX_KEYS, false));
    assertEquals(ResultCodes.PERMISSION_DENIED, ex.getResult());
  }

  @Test
  public void testListStatusLightConfinesResultsToStsListPrefix() throws Exception {
    setupStsS3Request();

    final String listPrefix = "user/foo/";
    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = mock(KeyManager.class);
    when(keyManager.listStatus(any(OmKeyArgs.class), eq(false), eq(listPrefix), eq(MAX_KEYS), any(),
        eq(false), eq(false)))
        .thenReturn(List.of(
            createStatus("user/foo", true),
            createStatus("user/foo/file", false),
            createStatus("user/foobar", false)));

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("user")
        .setListPrefix(listPrefix)
        .build();

    final List<OzoneFileStatusLight> statuses = omMetadataReader.listStatusLight(args, false, "", MAX_KEYS, false);

    assertEquals(2, statuses.size());
    assertTrue(statuses.get(0).isDirectory());
    // Note that user/foo below is a directory, that's why it's returned with listPrefix user/foo/
    assertEquals("user/foo", statuses.get(0).getKeyInfo().getKeyName());
    assertEquals("user/foo/file", statuses.get(1).getKeyInfo().getKeyName());
    final ArgumentCaptor<OmKeyArgs> argsCaptor = ArgumentCaptor.forClass(OmKeyArgs.class);
    verify(keyManager).listStatus(argsCaptor.capture(), eq(false), eq(listPrefix), eq(MAX_KEYS), any(),
        eq(false), eq(false));
    assertEquals("user", argsCaptor.getValue().getKeyName());

    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, listPrefix);
  }

  @Test
  public void testListStatusLightFiltersNestedPrefixForEmptyKeyName() throws Exception {
    setupStsS3Request();

    final String listPrefix = "user/foo";
    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = mock(KeyManager.class);
    when(keyManager.listStatus(any(OmKeyArgs.class), eq(false), eq(""), eq(MAX_KEYS), any(),
        eq(false), eq(false)))
        .thenReturn(List.of(
            createStatus("user/foo/file", false),
            createStatus("user/bar/file", false)));

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("")
        .setListPrefix(listPrefix)
        .build();

    final List<OzoneFileStatusLight> statuses = omMetadataReader.listStatusLight(args, false, "", MAX_KEYS, false);

    assertEquals(1, statuses.size());
    assertEquals("user/foo/file", statuses.get(0).getKeyInfo().getKeyName());
    final ArgumentCaptor<OmKeyArgs> argsCaptor = ArgumentCaptor.forClass(OmKeyArgs.class);
    verify(keyManager).listStatus(argsCaptor.capture(), eq(false), eq(""), eq(MAX_KEYS), any(),
        eq(false), eq(false));
    assertEquals("", argsCaptor.getValue().getKeyName());
  }

  @Test
  public void testListStatusLightAdvancesCursorWithinInferredFsoDirectory() throws Exception {
    setupStsS3Request();

    final String listPrefix = "user/foo";
    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("")
        .setListPrefix(listPrefix)
        .build();

    omMetadataReader.listStatusLight(args, false, "user/a", MAX_KEYS, false);

    final ArgumentCaptor<OmKeyArgs> listStatusLightArgsCaptor = ArgumentCaptor.forClass(OmKeyArgs.class);
    verify(keyManager).listStatus(listStatusLightArgsCaptor.capture(), eq(false), eq(listPrefix), eq(MAX_KEYS), any(),
        eq(false), eq(false));
    assertEquals("", listStatusLightArgsCaptor.getValue().getKeyName());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "a", "user/foo2"})
  public void testListStatusLightUsesLaterOfStartKeyAndStsListPrefix(String startKey) throws Exception {
    setupStsS3Request();

    final String listPrefix = "user/foo";
    final String expectedStartKey = startKey.isEmpty() || "a".equals(startKey) ? listPrefix : startKey;
    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListStatusKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("user")
        .setListPrefix(listPrefix)
        .build();

    omMetadataReader.listStatusLight(args, false, startKey, MAX_KEYS, false);

    verify(keyManager).listStatus(any(OmKeyArgs.class), eq(false), eq(expectedStartKey), eq(MAX_KEYS), any(),
        eq(false), eq(false));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "user"})
  public void testListStatusLightRejectsRecursiveStsListingOutsidePrefix(String keyName) throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = mock(KeyManager.class);
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName(keyName)
        .setListPrefix("user/foo")
        .build();

    final OMException ex = assertThrows(
        OMException.class, () -> omMetadataReader.listStatusLight(args, true, "", MAX_KEYS, false));

    assertEquals(ResultCodes.PERMISSION_DENIED, ex.getResult());
    verify(keyManager, never()).listStatus(any(OmKeyArgs.class), anyBoolean(), any(), anyLong(), any(),
        anyBoolean(), anyBoolean());
  }

  @Test
  public void testListStatusLightAllowsRecursiveStsListingWithinPrefix() throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = mock(KeyManager.class);
    final String keyName = "user/foo/file";
    final String startKey = "user/foo/file/child";
    when(keyManager.listStatus(any(OmKeyArgs.class), eq(true), eq(startKey), eq(MAX_KEYS), any(),
        eq(false), eq(false)))
        .thenReturn(List.of(createStatus(startKey, false)));
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName(keyName)
        .setListPrefix("user/foo")
        .build();

    final List<OzoneFileStatusLight> statuses =
        omMetadataReader.listStatusLight(args, true, startKey, MAX_KEYS, false);

    assertEquals(1, statuses.size());
    assertEquals(startKey, statuses.get(0).getKeyInfo().getKeyName());
    final ArgumentCaptor<OmKeyArgs> argsCaptor = ArgumentCaptor.forClass(OmKeyArgs.class);
    verify(keyManager).listStatus(argsCaptor.capture(), eq(true), eq(startKey), eq(MAX_KEYS), any(),
        eq(false), eq(false));
    assertEquals(keyName, argsCaptor.getValue().getKeyName());
    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, "user/foo");
  }

  @Test
  public void testListStatusLightAllowsRecursiveListingForDirectoryPrefixWithTrailingSlash() throws Exception {
    setupStsS3Request();

    final String keyName = "user/foo";
    final String listPrefix = "user/foo/";
    final String startKey = "";
    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = mock(KeyManager.class);
    when(
        keyManager.listStatus(
            any(OmKeyArgs.class), eq(true), eq(startKey), eq(MAX_KEYS), any(), eq(false), eq(false)))
        .thenReturn(
            List.of(
                createStatus(keyName, true),
                createStatus(keyName, false),
                createStatus(keyName + "/child", false),
                createStatus("user/foobar", false)));
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName(keyName)
        .setListPrefix(listPrefix)
        .build();

    final List<OzoneFileStatusLight> statuses = omMetadataReader.listStatusLight(
        args, true, startKey, MAX_KEYS, false);

    assertEquals(2, statuses.size());
    assertTrue(statuses.get(0).isDirectory());
    assertEquals(keyName, statuses.get(0).getKeyInfo().getKeyName());
    assertEquals(keyName + "/child", statuses.get(1).getKeyInfo().getKeyName());
    verify(keyManager).listStatus(
        any(OmKeyArgs.class), eq(true), eq(startKey), eq(MAX_KEYS), any(), eq(false), eq(false));
    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, listPrefix);
  }

  @Test
  public void testListStatusLightRequiresBucketListForStsRequest() throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = mock(IAccessAuthorizer.class);
    when(accessAuthorizer.checkAccess(any(OzoneObj.class), any(RequestContext.class)))
        .thenAnswer(invocation -> invocation.getArgument(1, RequestContext.class).getAclRights() != LIST);
    final KeyManager keyManager = mock(KeyManager.class);
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("user")
        .setListPrefix("user/foo")
        .build();

    final OMException ex = assertThrows(
        OMException.class, () -> omMetadataReader.listStatusLight(args, false, "", MAX_KEYS, false));

    assertEquals(ResultCodes.PERMISSION_DENIED, ex.getResult());
    verify(keyManager, never()).listStatus(any(OmKeyArgs.class), anyBoolean(), any(), anyLong(), any(),
        anyBoolean(), anyBoolean());
  }

  @Test
  public void testGetFileStatusUsesReadAclForStsS3Request() throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createGetFileStatusKeyManagerReturningStatus();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = createOmKeyArgs();

    omMetadataReader.getFileStatus(args);

    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 2);
    assertContainsVolumeReadCheck(checks);
    assertContainsKeyReadCheckWithName(checks, KEY_PREFIX);
  }

  @Test
  public void testGetFileStatusUsesReadAclForNonStsS3Request() throws Exception {
    setupNonStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createGetFileStatusKeyManagerReturningStatus();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);
    final OmKeyArgs args = createOmKeyArgs();

    omMetadataReader.getFileStatus(args);

    final List<AclCheck> checks = captureAclChecks(accessAuthorizer, 2);
    assertContainsVolumeReadCheck(checks);
    assertContainsKeyReadCheckWithName(checks);
  }

  @Test
  public void testListKeysUsesPrefixCheckForStsS3Request() throws Exception {
    setupStsS3Request();

    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final KeyManager keyManager = createListKeysKeyManagerReturningEmpty();

    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer, keyManager);

    // Case 1: List with prefix "userA/"
    omMetadataReader.listKeys(VOLUME_NAME, BUCKET_NAME, "", "userA/", (int) MAX_KEYS);

    List<AclCheck> checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, "userA/");

    // Reset to make case 2 assertions independent of case 1 captures.
    reset(accessAuthorizer);
    reenableAllowAllAccessChecks(accessAuthorizer);

    // Case 2: List with empty prefix (should check "*")
    omMetadataReader.listKeys(VOLUME_NAME, BUCKET_NAME, "", "", (int) MAX_KEYS);

    checks = captureAclChecks(accessAuthorizer, 4);
    assertContainsBucketListCheck(checks);
    assertContainsKeyReadCheckWithName(checks, "*");
  }

  private OmMetadataReader createMetadataReader(IAccessAuthorizer accessAuthorizer) throws IOException {
    return createMetadataReader(accessAuthorizer, mock(KeyManager.class));
  }

  private OmMetadataReader createMetadataReader(IAccessAuthorizer accessAuthorizer, KeyManager keyManager)
      throws IOException {
    return createMetadataReader(accessAuthorizer, keyManager, true);
  }

  private OmMetadataReader createMetadataReader(IAccessAuthorizer accessAuthorizer, KeyManager keyManager,
      boolean isS3StsEnabled) throws IOException {
    final OzoneManager ozoneManager = mock(OzoneManager.class);
    when(ozoneManager.getBucketManager()).thenReturn(mock(BucketManager.class));
    when(ozoneManager.getVolumeManager()).thenReturn(mock(VolumeManager.class));
    when(ozoneManager.getConfiguration()).thenReturn(new OzoneConfiguration());
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.isS3STSEnabled()).thenReturn(isS3StsEnabled);
    final OMPerformanceMetrics perfMetrics = mock(OMPerformanceMetrics.class);
    // OmMetadataReader uses these MutableRate metrics via MetricUtil.captureLatencyNs(...).
    when(perfMetrics.getListKeysResolveBucketLatencyNs()).thenReturn(mock(ConcurrentMutableRate.class));
    when(perfMetrics.getListKeysAclCheckLatencyNs()).thenReturn(mock(ConcurrentMutableRate.class));
    when(ozoneManager.getPerfMetrics()).thenReturn(perfMetrics);
    when(ozoneManager.getVolumeOwner(any(), any(), any())).thenReturn("volume-owner");
    when(ozoneManager.getBucketOwner(any(), any(), any(), any())).thenReturn("bucket-owner");
    when(ozoneManager.getOmRpcServerAddr()).thenReturn(new InetSocketAddress("127.0.0.1", 9874));
    when(ozoneManager.resolveBucketLink(any(VolumeBucket.class)))
        .thenReturn(
            new ResolvedBucket(
                VOLUME_NAME, BUCKET_NAME, VOLUME_NAME, BUCKET_NAME, "bucket-owner", FILE_SYSTEM_OPTIMIZED));
    when(ozoneManager.resolveBucketLink(any(OmKeyArgs.class)))
        .thenReturn(
            new ResolvedBucket(
                VOLUME_NAME, BUCKET_NAME, VOLUME_NAME, BUCKET_NAME, "bucket-owner", FILE_SYSTEM_OPTIMIZED));

    return new OmMetadataReader(
        keyManager, mock(PrefixManager.class), ozoneManager, mock(Logger.class), mock(AuditLogger.class),
        mock(OmMetadataReaderMetrics.class), accessAuthorizer);
  }

  /**
   * Creates and sets a mock STSTokenIdentifier with a session policy in the thread-local.
   */
  private void setupStsTokenIdentifier() {
    final STSTokenIdentifier stsTokenIdentifier = mock(STSTokenIdentifier.class);
    when(stsTokenIdentifier.getSessionPolicy()).thenReturn("session-policy-from-thread-local");
    OzoneManager.setStsTokenIdentifier(stsTokenIdentifier);
  }

  /**
   * Creates a mock IAccessAuthorizer that returns the specified result for checkAccess.
   * @return the mocked IAccessAuthorizer
   */
  private IAccessAuthorizer createMockIAccessAuthorizerReturningTrue() throws OMException {
    final IAccessAuthorizer accessAuthorizer = mock(IAccessAuthorizer.class);
    when(accessAuthorizer.checkAccess(any(OzoneObj.class), any(RequestContext.class)))
        .thenReturn(true);
    return accessAuthorizer;
  }

  /**
   * Creates a test RequestContext.Builder.
   *
   * @return the constructed RequestContext.Builder
   */
  private RequestContext.Builder createTestRequestContextBuilder() {
    return RequestContext.newBuilder()
        .setClientUgi(UserGroupInformation.createRemoteUser("testUser"))
        .setIp(InetAddress.getLoopbackAddress())
        .setHost("localhost")
        .setAclType(IAccessAuthorizer.ACLIdentityType.USER)
        .setAclRights(READ)
        .setOwnerName("owner");
  }

  /**
   * Creates a test OzoneObj representing a key.
   * @return the constructed OzoneObj
   */
  private OzoneObj createTestOzoneObj() {
    return OzoneObjInfo.Builder.newBuilder()
        .setResType(KEY)
        .setStoreType(OzoneObj.StoreType.OZONE)
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName("key")
        .build();
  }

  private void setupStsS3Request() {
    OzoneManager.setStsTokenIdentifier(mock(STSTokenIdentifier.class));
    OzoneManager.setS3Auth(S3Authentication.newBuilder().setAccessId(TestOMMetadataReader.ACCESS_KEY_ID).build());
  }

  private void setupNonStsS3Request() {
    OzoneManager.setStsTokenIdentifier(null);
    OzoneManager.setS3Auth(null);
  }

  private OmKeyArgs createOmKeyArgs() {
    return new OmKeyArgs.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName(TestOMMetadataReader.KEY_PREFIX)
        .build();
  }

  private KeyManager createListStatusKeyManagerReturningEmpty() throws IOException {
    final KeyManager keyManager = mock(KeyManager.class);
    when(keyManager.listStatus(any(OmKeyArgs.class), eq(false), any(), eq(MAX_KEYS), any(), eq(false)))
        .thenReturn(Collections.emptyList());
    when(keyManager.listStatus(any(OmKeyArgs.class), eq(false), any(), eq(MAX_KEYS), any(), eq(false), eq(false)))
        .thenReturn(Collections.emptyList());
    return keyManager;
  }

  private OzoneFileStatus createStatus(String keyName, boolean isDirectory) {
    final OmKeyInfo keyInfo = new OmKeyInfo.Builder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(BUCKET_NAME)
        .setKeyName(keyName)
        .build();
    return new OzoneFileStatus(keyInfo, 0, isDirectory);
  }

  private KeyManager createGetFileStatusKeyManagerReturningStatus() throws IOException {
    final KeyManager keyManager = mock(KeyManager.class);
    when(keyManager.getFileStatus(any(OmKeyArgs.class), any()))
        .thenReturn(mock(OzoneFileStatus.class));
    return keyManager;
  }

  private KeyManager createListKeysKeyManagerReturningEmpty() throws IOException {
    final KeyManager keyManager = mock(KeyManager.class);
    when(keyManager.listKeys(any(), any(), any(), any(), eq(100)))
        .thenReturn(new ListKeysResult(Collections.emptyList(), false));
    return keyManager;
  }

  private void reenableAllowAllAccessChecks(IAccessAuthorizer accessAuthorizer) throws OMException {
    when(accessAuthorizer.checkAccess(any(OzoneObj.class), any(RequestContext.class)))
        .thenReturn(true);
  }

  /**
   * Verifies that the accessAuthorizer received a call to checkAccess with the expected session policy.
   * @param accessAuthorizer the mock authorizer to verify
   * @param expectedObj the expected OzoneObj
   * @param expectedSessionPolicy the expected session policy (could be null)
   */
  private void verifySessionPolicyPassedToAuthorizer(IAccessAuthorizer accessAuthorizer, OzoneObj expectedObj,
      String expectedSessionPolicy) throws OMException {
    final ArgumentCaptor<RequestContext> captor = ArgumentCaptor.forClass(RequestContext.class);
    verify(accessAuthorizer).checkAccess(eq(expectedObj), captor.capture());
    assertEquals(expectedSessionPolicy, captor.getValue().getSessionPolicy());
  }

  /**
   * Verifies that the accessAuthorizer received a call to checkAccess with the expected s3 action.
   * @param accessAuthorizer the mock authorizer to verify
   * @param expectedObj the expected OzoneObj
   * @param expectedS3Action the expected s3 action (could be null)
   */
  private void verifyS3ActionPassedToAuthorizer(IAccessAuthorizer accessAuthorizer, OzoneObj expectedObj,
      String expectedS3Action) throws OMException {
    final ArgumentCaptor<RequestContext> captor = ArgumentCaptor.forClass(RequestContext.class);
    verify(accessAuthorizer).checkAccess(eq(expectedObj), captor.capture());
    assertEquals(expectedS3Action, captor.getValue().getS3Action());
  }

  private void verifySessionPolicyAndS3ActionPassedToAuthorizer(IAccessAuthorizer accessAuthorizer,
      OzoneObj expectedObj) throws OMException {
    final ArgumentCaptor<RequestContext> captor = ArgumentCaptor.forClass(RequestContext.class);
    verify(accessAuthorizer).checkAccess(eq(expectedObj), captor.capture());
    assertEquals("session-policy-from-thread-local", captor.getValue().getSessionPolicy());
    assertEquals("PutObject", captor.getValue().getS3Action());
  }

  private List<AclCheck> captureAclChecks(IAccessAuthorizer accessAuthorizer, int expectedCheckCount)
      throws OMException {
    final ArgumentCaptor<OzoneObj> objCaptor = ArgumentCaptor.forClass(OzoneObj.class);
    final ArgumentCaptor<RequestContext> ctxCaptor = ArgumentCaptor.forClass(RequestContext.class);
    verify(accessAuthorizer, times(expectedCheckCount)).checkAccess(objCaptor.capture(), ctxCaptor.capture());
    return toAclChecks(objCaptor.getAllValues(), ctxCaptor.getAllValues());
  }

  private List<AclCheck> toAclChecks(List<OzoneObj> objs, List<RequestContext> contexts) {
    assertEquals(objs.size(), contexts.size(), "Captured ACL objects and contexts should align");
    final List<AclCheck> checks = new ArrayList<>();
    for (int i = 0; i < objs.size(); i++) {
      checks.add(new AclCheck(objs.get(i), contexts.get(i)));
    }
    return checks;
  }

  private void assertContainsVolumeReadCheck(List<AclCheck> checks) {
    assertTrue(checks.stream().anyMatch(this::isVolumeReadCheck), "Expected a VOLUME READ ACL check");
  }

  private boolean isVolumeReadCheck(AclCheck check) {
    return check.getObj().getResourceType() == VOLUME && check.getContext().getAclRights() == READ;
  }

  private void assertContainsBucketListCheck(List<AclCheck> checks) {
    assertTrue(
        checks.stream().anyMatch(
            check -> check.getObj().getResourceType() == OzoneObj.ResourceType.BUCKET &&
                check.getContext().getAclRights() == LIST),
        "Expected a BUCKET LIST ACL check");
  }

  private void assertContainsKeyReadCheckWithName(List<AclCheck> checks, String keyName) {
    assertTrue(
        checks.stream().anyMatch(
            check -> check.getObj().getResourceType() == KEY && check.getContext().getAclRights() == READ &&
                keyName.equals(check.getObj().getKeyName())),
        "Expected a KEY READ ACL check for key '" + keyName + "'");
  }

  private void assertContainsKeyReadCheckWithName(List<AclCheck> checks) {
    assertTrue(
        checks.stream().anyMatch(
            check -> check.getObj().getResourceType() == KEY && check.getContext().getAclRights() == READ &&
                TestOMMetadataReader.KEY_PREFIX.equals(check.getObj().getKeyName())),
        "Expected a KEY READ ACL check for key '" + TestOMMetadataReader.KEY_PREFIX + "'");
  }

  private static final class AclCheck {
    private final OzoneObj obj;
    private final RequestContext context;

    private AclCheck(OzoneObj obj, RequestContext context) {
      this.obj = obj;
      this.context = context;
    }

    private OzoneObj getObj() {
      return obj;
    }

    private RequestContext getContext() {
      return context;
    }
  }

  @Test
  public void getFileStatusRejectsObjectStoreLayout() throws Exception {
    OzoneManager ozoneManager = mock(OzoneManager.class);
    KeyManager keyManager = mock(KeyManager.class);
    when(ozoneManager.getAclsEnabled()).thenReturn(false);
    when(ozoneManager.getBucketManager()).thenReturn(mock(BucketManager.class));
    when(ozoneManager.getVolumeManager()).thenReturn(mock(VolumeManager.class));
    when(ozoneManager.getPerfMetrics()).thenReturn(mock(OMPerformanceMetrics.class));
    when(ozoneManager.resolveBucketLink(any(OmKeyArgs.class)))
        .thenReturn(new ResolvedBucket("vol", "obs-bucket", "vol", "obs-bucket",
            "owner", BucketLayout.OBJECT_STORE));

    OmMetadataReader reader = new OmMetadataReader(keyManager,
        mock(PrefixManager.class), ozoneManager, mock(org.slf4j.Logger.class),
        mock(AuditLogger.class), mock(OmMetadataReaderMetrics.class), null);

    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName("vol")
        .setBucketName("obs-bucket")
        .setKeyName("key1")
        .build();

    OMException exception = assertThrows(OMException.class,
        () -> reader.getFileStatus(keyArgs));
    assertEquals(ResultCodes.NOT_SUPPORTED_OPERATION, exception.getResult());
    assertTrue(exception.getMessage().contains("obs-bucket"));
    assertTrue(exception.getMessage().contains("OBJECT_STORE"));
    verify(keyManager, never()).getFileStatus(any(), anyString());
  }

  @Test
  public void getFileStatusAllowsLegacyLayout() throws Exception {
    OzoneManager ozoneManager = mock(OzoneManager.class);
    KeyManager keyManager = mock(KeyManager.class);
    when(ozoneManager.getAclsEnabled()).thenReturn(false);
    when(ozoneManager.getBucketManager()).thenReturn(mock(BucketManager.class));
    when(ozoneManager.getVolumeManager()).thenReturn(mock(VolumeManager.class));
    when(ozoneManager.getPerfMetrics()).thenReturn(mock(OMPerformanceMetrics.class));
    when(ozoneManager.resolveBucketLink(any(OmKeyArgs.class)))
        .thenReturn(new ResolvedBucket("vol", "legacy-bucket", "vol",
            "legacy-bucket", "owner", BucketLayout.LEGACY));
    OzoneFileStatus expectedStatus = new OzoneFileStatus();
    when(keyManager.getFileStatus(any(OmKeyArgs.class), anyString()))
        .thenReturn(expectedStatus);

    OmMetadataReader reader = new OmMetadataReader(keyManager,
        mock(PrefixManager.class), ozoneManager, mock(org.slf4j.Logger.class),
        mock(AuditLogger.class), mock(OmMetadataReaderMetrics.class), null);

    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName("vol")
        .setBucketName("legacy-bucket")
        .setKeyName("key1")
        .build();

    OzoneFileStatus status = reader.getFileStatus(keyArgs);
    assertEquals(expectedStatus, status);
    verify(keyManager).getFileStatus(any(OmKeyArgs.class), anyString());
  }

  @Test
  public void lookupFileRejectsObjectStoreLayout() throws Exception {
    OzoneManager ozoneManager = mock(OzoneManager.class);
    KeyManager keyManager = mock(KeyManager.class);
    when(ozoneManager.getAclsEnabled()).thenReturn(false);
    when(ozoneManager.getBucketManager()).thenReturn(mock(BucketManager.class));
    when(ozoneManager.getVolumeManager()).thenReturn(mock(VolumeManager.class));
    when(ozoneManager.getPerfMetrics()).thenReturn(mock(OMPerformanceMetrics.class));
    when(ozoneManager.resolveBucketLink(any(OmKeyArgs.class)))
        .thenReturn(new ResolvedBucket("vol", "obs-bucket", "vol", "obs-bucket",
            "owner", BucketLayout.OBJECT_STORE));

    OmMetadataReader reader = new OmMetadataReader(keyManager,
        mock(PrefixManager.class), ozoneManager, mock(org.slf4j.Logger.class),
        mock(AuditLogger.class), mock(OmMetadataReaderMetrics.class), null);

    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName("vol")
        .setBucketName("obs-bucket")
        .setKeyName("key1")
        .build();

    OMException exception = assertThrows(OMException.class,
        () -> reader.lookupFile(keyArgs));
    assertEquals(ResultCodes.NOT_SUPPORTED_OPERATION, exception.getResult());
    assertTrue(exception.getMessage().contains("obs-bucket"));
    assertTrue(exception.getMessage().contains("OBJECT_STORE"));
    verify(keyManager, never()).lookupFile(any(), anyString());
  }

  @Test
  public void lookupFileAllowsLegacyLayout() throws Exception {
    OzoneManager ozoneManager = mock(OzoneManager.class);
    KeyManager keyManager = mock(KeyManager.class);
    when(ozoneManager.getAclsEnabled()).thenReturn(false);
    when(ozoneManager.getBucketManager()).thenReturn(mock(BucketManager.class));
    when(ozoneManager.getVolumeManager()).thenReturn(mock(VolumeManager.class));
    when(ozoneManager.getPerfMetrics()).thenReturn(mock(OMPerformanceMetrics.class));
    when(ozoneManager.resolveBucketLink(any(OmKeyArgs.class)))
        .thenReturn(new ResolvedBucket("vol", "legacy-bucket", "vol",
            "legacy-bucket", "owner", BucketLayout.LEGACY));
    OmKeyInfo expectedKeyInfo = mock(OmKeyInfo.class);
    when(keyManager.lookupFile(any(OmKeyArgs.class), anyString()))
        .thenReturn(expectedKeyInfo);

    OmMetadataReader reader = new OmMetadataReader(keyManager,
        mock(PrefixManager.class), ozoneManager, mock(org.slf4j.Logger.class),
        mock(AuditLogger.class), mock(OmMetadataReaderMetrics.class), null);

    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName("vol")
        .setBucketName("legacy-bucket")
        .setKeyName("key1")
        .build();

    assertEquals(expectedKeyInfo, reader.lookupFile(keyArgs));
    verify(keyManager).lookupFile(any(OmKeyArgs.class), anyString());
  }

  private static OmMetadataReader newListStatusReader(KeyManager keyManager, String bucketName,
      BucketLayout layout) throws IOException {
    OzoneManager ozoneManager = mock(OzoneManager.class);
    when(ozoneManager.getAclsEnabled()).thenReturn(false);
    when(ozoneManager.getConfiguration()).thenReturn(new OzoneConfiguration());
    when(ozoneManager.getBucketManager()).thenReturn(mock(BucketManager.class));
    when(ozoneManager.getVolumeManager()).thenReturn(mock(VolumeManager.class));
    when(ozoneManager.getPerfMetrics()).thenReturn(mock(OMPerformanceMetrics.class));
    when(ozoneManager.resolveBucketLink(any(OmKeyArgs.class)))
        .thenReturn(new ResolvedBucket("vol", bucketName, "vol", bucketName, "owner", layout));
    return new OmMetadataReader(keyManager, mock(PrefixManager.class), ozoneManager, mock(org.slf4j.Logger.class),
        mock(AuditLogger.class), mock(OmMetadataReaderMetrics.class), null);
  }

  private static OmKeyArgs listStatusArgs(String bucketName, boolean requireFileSystemLayout) {
    return new OmKeyArgs.Builder()
        .setVolumeName("vol")
        .setBucketName(bucketName)
        .setKeyName("dir")
        .setRequireFileSystemLayout(requireFileSystemLayout)
        .build();
  }

  @Test
  public void listStatusRejectsObjectStoreLayout() throws Exception {
    KeyManager keyManager = mock(KeyManager.class);
    OmMetadataReader reader = newListStatusReader(keyManager, "obs-bucket", BucketLayout.OBJECT_STORE);

    OMException exception = assertThrows(OMException.class,
        () -> reader.listStatus(listStatusArgs("obs-bucket", true), false, "", 100, false));
    assertEquals(ResultCodes.NOT_SUPPORTED_OPERATION, exception.getResult());
    assertTrue(exception.getMessage().contains("obs-bucket"));
    assertTrue(exception.getMessage().contains("OBJECT_STORE"));

    exception = assertThrows(OMException.class,
        () -> reader.listStatusLight(listStatusArgs("obs-bucket", true), false, "", 100, false));
    assertEquals(ResultCodes.NOT_SUPPORTED_OPERATION, exception.getResult());

    verify(keyManager, never()).listStatus(any(), anyBoolean(), any(), anyLong(), any(), anyBoolean());
    verify(keyManager, never()).listStatus(any(), anyBoolean(), any(), anyLong(), any(), anyBoolean(),
        anyBoolean());
  }

  @Test
  public void listStatusAllowsLegacyLayout() throws Exception {
    KeyManager keyManager = mock(KeyManager.class);
    OmMetadataReader reader = newListStatusReader(keyManager, "legacy-bucket", BucketLayout.LEGACY);

    assertTrue(reader.listStatus(listStatusArgs("legacy-bucket", true), false, "", 100, false).isEmpty());
    assertTrue(reader.listStatusLight(listStatusArgs("legacy-bucket", true), false, "", 100, false).isEmpty());

    verify(keyManager).listStatus(any(OmKeyArgs.class), eq(false), eq(""), anyLong(), any(), eq(false));
    verify(keyManager).listStatus(any(OmKeyArgs.class), eq(false), eq(""), anyLong(), any(), eq(false), eq(false));
  }

  @Test
  public void listStatusServesObjectStoreLayoutWhenNotRequested() throws Exception {
    // Object store callers, such as S3 shallow key listing and OM trash, list
    // OBJECT_STORE buckets without asking for a file system layout.
    KeyManager keyManager = mock(KeyManager.class);
    OmMetadataReader reader = newListStatusReader(keyManager, "obs-bucket", BucketLayout.OBJECT_STORE);

    assertTrue(reader.listStatus(listStatusArgs("obs-bucket", false), false, "", 100, false).isEmpty());
    assertTrue(reader.listStatusLight(listStatusArgs("obs-bucket", false), false, "", 100, false).isEmpty());

    verify(keyManager).listStatus(any(OmKeyArgs.class), eq(false), eq(""), anyLong(), any(), eq(false));
    verify(keyManager).listStatus(any(OmKeyArgs.class), eq(false), eq(""), anyLong(), any(), eq(false), eq(false));
  }

  private static OmMetadataReader newGetKeyInfoReader(KeyManager keyManager, String bucketName,
      BucketLayout layout) throws IOException {
    return newGetKeyInfoReader(keyManager, bucketName, layout, true);
  }

  private static OmMetadataReader newGetKeyInfoReader(KeyManager keyManager, String bucketName,
      BucketLayout layout, boolean lifecycleServiceEnabled) throws IOException {
    OzoneManager ozoneManager = mock(OzoneManager.class);
    KeyLifecycleServiceConfig lifecycleServiceConfig = mock(KeyLifecycleServiceConfig.class);
    when(lifecycleServiceConfig.isEnabled()).thenReturn(lifecycleServiceEnabled);
    when(ozoneManager.getKeyLifecycleServiceConfig()).thenReturn(lifecycleServiceConfig);
    when(ozoneManager.getAclsEnabled()).thenReturn(false);
    when(ozoneManager.getConfiguration()).thenReturn(new OzoneConfiguration());
    when(ozoneManager.getBucketManager()).thenReturn(mock(BucketManager.class));
    when(ozoneManager.getVolumeManager()).thenReturn(mock(VolumeManager.class));
    OMPerformanceMetrics perfMetrics = mock(OMPerformanceMetrics.class);
    when(perfMetrics.getGetKeyInfoResolveBucketLatencyNs()).thenReturn(mock(ConcurrentMutableRate.class));
    when(ozoneManager.getPerfMetrics()).thenReturn(perfMetrics);
    when(ozoneManager.resolveBucketLink(any(OmKeyArgs.class)))
        .thenReturn(new ResolvedBucket("vol", bucketName, "vol", bucketName, "owner", layout));
    when(ozoneManager.getS3VolumeContext(true)).thenReturn(new S3VolumeContext(
        OmVolumeArgs.newBuilder().setVolume("vol").setAdminName("admin").setOwnerName("owner").build(), "user"));
    when(keyManager.getKeyInfo(any(OmKeyArgs.class), any(ResolvedBucket.class), any()))
        .thenReturn(mock(OmKeyInfo.class));
    OMMetadataManager metadataManager = mock(OMMetadataManager.class);
    when(metadataManager.getLifecycleConfigurationTable()).thenReturn(mock(Table.class));
    when(keyManager.getMetadataManager()).thenReturn(metadataManager);
    when(ozoneManager.getMetadataManager()).thenReturn(metadataManager);
    return new OmMetadataReader(keyManager, mock(PrefixManager.class), ozoneManager, mock(org.slf4j.Logger.class),
        mock(AuditLogger.class), mock(OmMetadataReaderMetrics.class), null);
  }

  private static OmKeyArgs getKeyInfoArgs(String bucketName, boolean requireFileSystemLayout) {
    return new OmKeyArgs.Builder()
        .setVolumeName("vol")
        .setBucketName(bucketName)
        .setKeyName("file")
        .setRequireFileSystemLayout(requireFileSystemLayout)
        .build();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void getKeyInfoRejectsObjectStoreLayout(boolean assumeS3Context) throws Exception {
    KeyManager keyManager = mock(KeyManager.class);
    OmMetadataReader reader = newGetKeyInfoReader(keyManager, "obs-bucket", BucketLayout.OBJECT_STORE);

    OMException exception = assertThrows(OMException.class,
        () -> reader.getKeyInfo(getKeyInfoArgs("obs-bucket", true), assumeS3Context));
    assertEquals(ResultCodes.NOT_SUPPORTED_OPERATION, exception.getResult());
    assertTrue(exception.getMessage().contains("obs-bucket"));
    assertTrue(exception.getMessage().contains("OBJECT_STORE"));

    verify(keyManager, never()).getKeyInfo(any(), any(), any());
  }

  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"FILE_SYSTEM_OPTIMIZED", "LEGACY"})
  public void getKeyInfoAllowsFileSystemLayouts(BucketLayout layout) throws Exception {
    KeyManager keyManager = mock(KeyManager.class);
    OmMetadataReader reader = newGetKeyInfoReader(keyManager, "fs-bucket", layout);

    assertNotNull(reader.getKeyInfo(getKeyInfoArgs("fs-bucket", true), false).getKeyInfo());

    verify(keyManager).getKeyInfo(any(OmKeyArgs.class), any(ResolvedBucket.class), any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void getKeyInfoServesObjectStoreLayoutWhenNotRequested(boolean assumeS3Context) throws Exception {
    // Object store callers, such as S3 GetObject / HeadObject and readKey, read
    // OBJECT_STORE buckets without asking for a file system layout.
    KeyManager keyManager = mock(KeyManager.class);
    OmMetadataReader reader = newGetKeyInfoReader(keyManager, "obs-bucket", BucketLayout.OBJECT_STORE);

    assertNotNull(reader.getKeyInfo(getKeyInfoArgs("obs-bucket", false), assumeS3Context).getKeyInfo());

    verify(keyManager).getKeyInfo(any(OmKeyArgs.class), any(ResolvedBucket.class), any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void getKeyInfoReturnsLifecycleExpirationForS3Context(boolean lifecycleServiceEnabled) throws Exception {
    KeyManager keyManager = mock(KeyManager.class);
    OmMetadataReader reader =
        newGetKeyInfoReader(keyManager, "obs-bucket", BucketLayout.OBJECT_STORE, lifecycleServiceEnabled);
    when(keyManager.getKeyInfo(any(OmKeyArgs.class), any(ResolvedBucket.class), any()))
        .thenReturn(new OmKeyInfo.Builder()
            .setVolumeName("vol")
            .setBucketName("obs-bucket")
            .setKeyName("file")
            .setModificationTime(Instant.parse("2026-11-25T10:30:00Z").toEpochMilli())
            .build());
    OMMetadataManager metadataManager = keyManager.getMetadataManager();
    when(metadataManager.getBucketKey("vol", "obs-bucket")).thenReturn("/vol/obs-bucket");
    Table<String, OmLifecycleConfiguration> table = metadataManager.getLifecycleConfigurationTable();
    when(table.get("/vol/obs-bucket")).thenReturn(new OmLifecycleConfiguration.Builder()
        .setVolume("vol")
        .setBucket("obs-bucket")
        .setBucketLayout(BucketLayout.OBJECT_STORE)
        .addRule(new OmLCRule.Builder().setId("rule1").setPrefix("").setEnabled(true)
            .addAction(new OmLCExpiration.Builder().setDays(1).build()).build())
        .build());

    Optional<LifecycleExpirationInfo> result =
        reader.getKeyInfo(getKeyInfoArgs("obs-bucket", false), true).getLifecycleExpiration();
    // No expiration is returned while the lifecycle service is disabled, since it would not expire the key.
    assertEquals(lifecycleServiceEnabled, result.isPresent());
    if (!lifecycleServiceEnabled) {
      return;
    }
    LifecycleExpirationInfo expiration = result.get();
    assertEquals("rule1", expiration.getRuleId());
    assertEquals(Instant.parse("2026-11-27T00:00:00Z"), expiration.getExpiryTime());

    // Not returned for non-S3 requests, nor for keys read from a snapshot.
    assertFalse(reader.getKeyInfo(getKeyInfoArgs("obs-bucket", false), false).getLifecycleExpiration().isPresent());
    when(keyManager.getMetadataManager()).thenReturn(mock(OMMetadataManager.class));
    assertFalse(reader.getKeyInfo(getKeyInfoArgs("obs-bucket", false), true).getLifecycleExpiration().isPresent());
  }

  @Test
  public void getKeyInfoOmitsLifecycleExpirationWhenLookupFails() throws Exception {
    KeyManager keyManager = mock(KeyManager.class);
    OmMetadataReader reader = newGetKeyInfoReader(keyManager, "obs-bucket", BucketLayout.OBJECT_STORE);
    OMMetadataManager metadataManager = keyManager.getMetadataManager();
    when(metadataManager.getBucketKey("vol", "obs-bucket")).thenReturn("/vol/obs-bucket");
    Table<String, OmLifecycleConfiguration> table = metadataManager.getLifecycleConfigurationTable();
    when(table.get("/vol/obs-bucket")).thenThrow(new RocksDatabaseException("lookup failed"));

    // A failed lifecycle configuration lookup must not fail the read.
    KeyInfoWithVolumeContext result = reader.getKeyInfo(getKeyInfoArgs("obs-bucket", false), true);
    assertNotNull(result.getKeyInfo());
    assertFalse(result.getLifecycleExpiration().isPresent());
  }

  @Test
  public void getBucketInfoResolvesS3VolumeWhenAssumeS3Context() throws Exception {
    BucketManager bucketManager = mock(BucketManager.class);
    OmMetadataReader reader = mock(OmMetadataReader.class);
    OMMetrics metrics = mock(OMMetrics.class);
    OzoneManager ozoneManager = newBucketInfoOzoneManager(bucketManager, reader, metrics);
    OmBucketInfo bucket = bucketInfo(TENANT_VOLUME_NAME);
    when(bucketManager.getBucketInfo(TENANT_VOLUME_NAME, BUCKET_NAME)).thenReturn(bucket);

    BucketInfoWithS3Context result = ozoneManager.getBucketInfo(VOLUME_NAME, BUCKET_NAME, true);

    assertSame(bucket, result.getBucketInfo());
    assertEquals(Optional.of("user"), result.getUserPrincipal());
    verify(ozoneManager).getS3VolumeContext(true);
    verify(reader).checkAcls(BUCKET, OZONE, READ, TENANT_VOLUME_NAME, BUCKET_NAME, null);
    verify(metrics).incNumBucketInfos();
  }

  @Test
  public void getBucketInfoUsesRequestedVolumeWithoutAssumeS3Context() throws Exception {
    BucketManager bucketManager = mock(BucketManager.class);
    OmMetadataReader reader = mock(OmMetadataReader.class);
    OzoneManager ozoneManager = newBucketInfoOzoneManager(bucketManager, reader, mock(OMMetrics.class));
    OmBucketInfo bucket = bucketInfo(VOLUME_NAME);
    when(bucketManager.getBucketInfo(VOLUME_NAME, BUCKET_NAME)).thenReturn(bucket);

    BucketInfoWithS3Context result = ozoneManager.getBucketInfo(VOLUME_NAME, BUCKET_NAME, false);

    assertSame(bucket, result.getBucketInfo());
    assertFalse(result.getUserPrincipal().isPresent());
    verify(ozoneManager, never()).getS3VolumeContext(anyBoolean());
    verify(reader).checkAcls(BUCKET, OZONE, READ, VOLUME_NAME, BUCKET_NAME, null);
  }

  @Test
  public void testCheckAclsIsTracedWithSpanPerAuthorizerPhase() throws Exception {
    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("GetObjectAttributes")
        .build());
    final IAccessAuthorizer accessAuthorizer = createMockIAccessAuthorizerReturningTrue();
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer);

    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("om")) {
      TracingUtil.executeInNewSpan("request",
          () -> omMetadataReader.checkAcls(createTestOzoneObj(), createTestRequestContextBuilder(), true));

      // The GetObjectAttributes check and its dependent GetObject check get a span each.
      verify(accessAuthorizer, times(2)).checkAccess(any(OzoneObj.class), any(RequestContext.class));
      collector.assertParent("OmMetadataReader.checkAccess", "request");
      collector.assertParent("OmMetadataReader.checkDependentS3Actions", "request");
      collector.assertNotError("OmMetadataReader.checkAccess");
      collector.assertNotError("OmMetadataReader.checkDependentS3Actions");
    }
  }

  @Test
  public void testCheckAclsRecordsAuthorizerFailureOnItsSpan() throws Exception {
    final IAccessAuthorizer accessAuthorizer = mock(IAccessAuthorizer.class);
    when(accessAuthorizer.checkAccess(any(OzoneObj.class), any(RequestContext.class)))
        .thenThrow(new OMException("authorizer down", ResultCodes.INTERNAL_ERROR));
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer);

    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("om")) {
      assertThrows(OMException.class, () -> TracingUtil.executeInNewSpan("request",
          () -> omMetadataReader.checkAcls(createTestOzoneObj(), createTestRequestContextBuilder(), true)));

      collector.assertError("OmMetadataReader.checkAccess", "authorizer down");
      collector.assertExceptionRecorded("OmMetadataReader.checkAccess", OMException.class);
      collector.assertNoSpan("OmMetadataReader.checkDependentS3Actions");
    }
  }

  @Test
  public void testCheckAclsRecordsDependentS3ActionFailureOnItsSpan() throws Exception {
    OzoneManager.setS3Auth(S3Authentication.newBuilder()
        .setAccessId(ACCESS_KEY_ID)
        .setS3Action("GetObjectAttributes")
        .build());
    final IAccessAuthorizer accessAuthorizer = mock(IAccessAuthorizer.class);
    when(accessAuthorizer.checkAccess(any(OzoneObj.class), any(RequestContext.class)))
        .thenReturn(true)
        .thenThrow(new OMException("authorizer down", ResultCodes.INTERNAL_ERROR));
    final OmMetadataReader omMetadataReader = createMetadataReader(accessAuthorizer);

    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("om")) {
      assertThrows(OMException.class, () -> TracingUtil.executeInNewSpan("request",
          () -> omMetadataReader.checkAcls(createTestOzoneObj(), createTestRequestContextBuilder(), true)));

      collector.assertNotError("OmMetadataReader.checkAccess");
      collector.assertError("OmMetadataReader.checkDependentS3Actions", "authorizer down");
      collector.assertExceptionRecorded("OmMetadataReader.checkDependentS3Actions", OMException.class);
    }
  }

  private static OzoneManager newBucketInfoOzoneManager(BucketManager bucketManager, OmMetadataReader reader,
      OMMetrics metrics) throws IOException {
    OzoneManager ozoneManager = mock(OzoneManager.class);
    when(ozoneManager.getBucketInfo(anyString(), anyString(), anyBoolean())).thenCallRealMethod();
    HddsWhiteboxTestUtils.setInternalState(ozoneManager, "bucketManager", bucketManager);
    HddsWhiteboxTestUtils.setInternalState(ozoneManager, "omMetadataReader", reader);
    HddsWhiteboxTestUtils.setInternalState(ozoneManager, "metrics", metrics);
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    when(ozoneManager.getS3VolumeContext(true)).thenReturn(new S3VolumeContext(OmVolumeArgs.newBuilder()
        .setVolume(TENANT_VOLUME_NAME).setAdminName("admin").setOwnerName("owner").build(), "user"));
    AuditMessage auditMessage = mock(AuditMessage.class);
    when(auditMessage.getOp()).thenReturn("READ_BUCKET");
    when(ozoneManager.buildAuditMessageForSuccess(any(), anyMap())).thenReturn(auditMessage);
    return ozoneManager;
  }

  private static OmBucketInfo bucketInfo(String volumeName) {
    return OmBucketInfo.newBuilder().setVolumeName(volumeName).setBucketName(BUCKET_NAME).setOwner("owner").build();
  }
}
