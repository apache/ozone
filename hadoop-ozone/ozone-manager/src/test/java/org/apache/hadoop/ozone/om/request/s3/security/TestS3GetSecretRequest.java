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

package org.apache.hadoop.ozone.om.request.s3.security;

import static org.apache.hadoop.hdds.security.exception.OzoneSecurityException.ResultCodes.S3_SECRET_NOT_FOUND;
import static org.apache.hadoop.security.authentication.util.KerberosName.DEFAULT_MECHANISM;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.framework;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.security.exception.OzoneSecurityException;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ipc_.RPC;
import org.apache.hadoop.ipc_.Server;
import org.apache.hadoop.ipc_.Server.Call;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMMetrics;
import org.apache.hadoop.ozone.om.OMMultiTenantManager;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.S3Batcher;
import org.apache.hadoop.ozone.om.S3InMemoryCache;
import org.apache.hadoop.ozone.om.S3SecretCache;
import org.apache.hadoop.ozone.om.S3SecretFunction;
import org.apache.hadoop.ozone.om.S3SecretLockedManager;
import org.apache.hadoop.ozone.om.S3SecretManager;
import org.apache.hadoop.ozone.om.S3SecretManagerImpl;
import org.apache.hadoop.ozone.om.S3SecretStore;
import org.apache.hadoop.ozone.om.TenantOp;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.OmDBAccessIdInfo;
import org.apache.hadoop.ozone.om.helpers.S3SecretValue;
import org.apache.hadoop.ozone.om.multitenant.AuthorizerLockImpl;
import org.apache.hadoop.ozone.om.multitenant.Tenant;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerDoubleBuffer;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.s3.tenant.OMTenantAssignUserAccessIdRequest;
import org.apache.hadoop.ozone.om.request.s3.tenant.OMTenantCreateRequest;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.s3.security.S3GetSecretResponse;
import org.apache.hadoop.ozone.om.response.s3.security.S3RevokeSecretResponse;
import org.apache.hadoop.ozone.om.response.s3.tenant.OMTenantAssignUserAccessIdResponse;
import org.apache.hadoop.ozone.om.response.s3.tenant.OMTenantCreateResponse;
import org.apache.hadoop.ozone.om.s3.S3SecretCacheProvider;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateTenantRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetS3SecretRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetS3SecretResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Secret;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.TenantAssignUserAccessIdRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.security.S3SecurityUtil;
import org.apache.hadoop.ozone.security.STSSecurityUtil;
import org.apache.hadoop.ozone.security.STSTokenIdentifier;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.util.KerberosName;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.server.protocol.TermIndex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

/**
 * Test S3GetSecretRequest.
 */
public class TestS3GetSecretRequest {

  @TempDir
  private Path folder;

  private OzoneManager ozoneManager;
  private OMMetrics omMetrics;
  private OmMetadataManagerImpl omMetadataManager;

  // Multi-tenant related vars
  private static final String USER_ALICE = "alice@EXAMPLE.COM";
  private static final String TENANT_ID = "finance";
  private static final String USER_BOB_SHORT = "bob";
  private static final String ACCESS_ID_BOB =
      OMMultiTenantManager.getDefaultAccessId(TENANT_ID, USER_BOB_SHORT);
  private static final String USER_CAROL = "carol@EXAMPLE.COM";

  private UserGroupInformation ugiAlice;
  private UserGroupInformation ugiCarol;

  private OMMultiTenantManager omMultiTenantManager;

  @BeforeEach
  public void setUp() throws Exception {
    KerberosName.setRuleMechanism(DEFAULT_MECHANISM);
    KerberosName.setRules(
        "RULE:[2:$1@$0](.*@EXAMPLE.COM)s/@.*//\n" +
        "RULE:[1:$1@$0](.*@EXAMPLE.COM)s/@.*//\n" +
        "DEFAULT");
    ugiAlice = UserGroupInformation.createRemoteUser(USER_ALICE);
    assertEquals("alice", ugiAlice.getShortUserName());

    ugiCarol = UserGroupInformation.createRemoteUser(USER_CAROL);
    assertEquals("carol", ugiCarol.getShortUserName());

    ozoneManager = mock(OzoneManager.class);

    Call call = spy(new Call(1, 1, null, null,
        RPC.RpcKind.RPC_BUILTIN, new byte[] {1, 2, 3}));
    // Run as alice, so that Server.getRemoteUser() won't return null.
    when(call.getRemoteUser()).thenReturn(ugiAlice);
    Server.getCurCall().set(call);

    OzoneConfiguration conf = new OzoneConfiguration();
    omMetrics = OMMetrics.create(conf);
    conf.set(OMConfigKeys.OZONE_OM_DB_DIRS,
        folder.toAbsolutePath().toString());
    // No need to conf.set(OzoneConfigKeys.OZONE_ADMINISTRATORS, ...) here
    //  as we did the trick earlier with mockito.
    omMetadataManager = new OmMetadataManagerImpl(conf,
        ozoneManager);
    when(ozoneManager.getMetrics()).thenReturn(omMetrics);
    when(ozoneManager.getMetadataManager()).thenReturn(omMetadataManager);
    S3SecretLockedManager secretManager = new S3SecretLockedManager(
            new S3SecretManagerImpl(
                    omMetadataManager,
                    S3SecretCacheProvider.IN_MEMORY.get(conf)
            ),
            omMetadataManager.getLock()
    );
    when(ozoneManager.getS3SecretManager()).thenReturn(secretManager);

    AuditLogger auditLogger = mock(AuditLogger.class);
    when(ozoneManager.getAuditLogger()).thenReturn(auditLogger);
    doNothing().when(auditLogger).logWrite(any(AuditMessage.class));

    // Multi-tenant related initializations
    omMultiTenantManager = mock(OMMultiTenantManager.class);
    Tenant tenant = mock(Tenant.class);
    when(ozoneManager.getMultiTenantManager()).thenReturn(omMultiTenantManager);

    when(tenant.getTenantAccessPolicies()).thenReturn(new ArrayList<>());
    when(omMultiTenantManager.getAuthorizerLock())
        .thenReturn(new AuthorizerLockImpl());
    TenantOp authorizerOp = mock(TenantOp.class);
    TenantOp cacheOp = mock(TenantOp.class);
    when(omMultiTenantManager.getAuthorizerOp()).thenReturn(authorizerOp);
    when(omMultiTenantManager.getCacheOp()).thenReturn(cacheOp);

    when(omMultiTenantManager.getTenantForAccessID(USER_CAROL))
        .thenReturn(Optional.empty());
    when(omMultiTenantManager.getTenantForAccessID(USER_ALICE))
        .thenReturn(Optional.empty());
    when(omMultiTenantManager.getTenantForAccessID(ACCESS_ID_BOB))
        .thenReturn(Optional.of(ACCESS_ID_BOB));
  }

  @AfterEach
  public void tearDown() throws Exception {
    if (omMetadataManager != null) {
      omMetadataManager.close();
    }
    omMetrics.unRegister();
    framework().clearInlineMocks();
    Server.getCurCall().remove();
  }

  private OMRequest createTenantRequest(String tenantNameStr) {

    return OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(Type.CreateTenant)
        .setCreateTenantRequest(
            CreateTenantRequest.newBuilder()
                .setTenantId(tenantNameStr)
                .setVolumeName(tenantNameStr)
                .build()
        ).build();
  }

  private OMRequest assignUserToTenantRequest(
      String tenantNameStr, String userPrincipalStr, String accessIdStr) {

    return OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(Type.TenantAssignUserAccessId)
        .setTenantAssignUserAccessIdRequest(
            TenantAssignUserAccessIdRequest.newBuilder()
                .setTenantId(tenantNameStr)
                .setUserPrincipal(userPrincipalStr)
                .setAccessId(accessIdStr)
                .build()
        ).build();
  }

  private OMRequest s3GetSecretRequest(String userPrincipalStr) {

    return OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(Type.GetS3Secret)
        .setGetS3SecretRequest(
            GetS3SecretRequest.newBuilder()
                .setKerberosID(userPrincipalStr)
                .setCreateIfNotExist(true)
                .build()
        ).build();
  }

  @Test
  public void testFlushOfRevokeKeepsRecreatedSecretInCacheWithoutBatcher() throws IOException {
    S3SecretManager manager = useSecretManagerWithoutBatcher(new AtomicBoolean());
    manager.storeSecret(USER_ALICE, S3SecretValue.of(USER_ALICE, "old", 1));
    manager.clearS3Cache(Collections.singletonList(1L));

    OMRequest revoke = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    OMClientResponse revoked = new S3RevokeSecretRequest(revoke).validateAndUpdateCache(ozoneManager, 2);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, revoked.getOMResponse().getStatus());
    S3GetSecretRequest recreate = new S3GetSecretRequest(
        new S3GetSecretRequest(s3GetSecretRequest(USER_ALICE)).preExecute(ozoneManager));
    OMClientResponse recreated = recreate.validateAndUpdateCache(ozoneManager, 3);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, recreated.getOMResponse().getStatus());

    // The double buffer flushes the revoke after the re-create has been applied.
    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      revoked.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    manager.clearS3Cache(Collections.singletonList(2L));

    S3SecretValue cached = manager.cache().get(USER_ALICE);
    assertNotNull(cached);
    assertFalse(cached.isDeleted());
    assertEquals(3, cached.getTransactionLogIndex());
    S3SecretValue stored = omMetadataManager.getSecret(USER_ALICE);
    assertNotNull(stored);
    assertEquals(recreated.getOMResponse().getGetS3SecretResponse().getS3Secret().getAwsSecret(),
        stored.getAwsSecret());
  }

  @Test
  public void testFlushOfRevokeRemovesSecretAfterFailedRecreateWithoutBatcher() throws IOException {
    AtomicBoolean failStore = new AtomicBoolean();
    S3SecretManager manager = useSecretManagerWithoutBatcher(failStore);
    manager.storeSecret(USER_ALICE, S3SecretValue.of(USER_ALICE, "old", 1));
    manager.clearS3Cache(Collections.singletonList(1L));

    OMRequest revoke = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    OMClientResponse revoked = new S3RevokeSecretRequest(revoke).validateAndUpdateCache(ozoneManager, 2);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, revoked.getOMResponse().getStatus());
    // The re-create fails to write the store, so it must not leave a cache entry that hides the revoke.
    failStore.set(true);
    S3GetSecretRequest recreate = new S3GetSecretRequest(
        new S3GetSecretRequest(s3GetSecretRequest(USER_ALICE)).preExecute(ozoneManager));
    OMClientResponse recreated = recreate.validateAndUpdateCache(ozoneManager, 3);
    assertNotEquals(OzoneManagerProtocolProtos.Status.OK, recreated.getOMResponse().getStatus());

    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      revoked.checkAndUpdateDB(omMetadataManager, batch);
      recreated.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    manager.clearS3Cache(Arrays.asList(2L, 3L));

    assertNull(omMetadataManager.getSecret(USER_ALICE));
    assertNull(manager.getSecret(USER_ALICE));
  }

  @Test
  public void testFlushOfSetBeforeRevokeKeepsRevokeWithoutBatcher() throws IOException {
    S3SecretManager manager = useSecretManagerWithoutBatcher(new AtomicBoolean());
    manager.storeSecret(USER_ALICE, S3SecretValue.of(USER_ALICE, "old", 1));
    manager.clearS3Cache(Collections.singletonList(1L));

    // A set secret is applied at 2, then a revoke at 3, before either is flushed.
    S3SecretValue set = S3SecretValue.of(USER_ALICE, "new", 2);
    manager.updateCache(USER_ALICE, set);
    OMRequest revoke = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    OMClientResponse revoked = new S3RevokeSecretRequest(revoke).validateAndUpdateCache(ozoneManager, 3);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, revoked.getOMResponse().getStatus());

    // Flushing the set writes the store, since the revoke is not stored yet, but keeps the revoke in the cache.
    manager.storeSecret(USER_ALICE, set);
    assertNull(manager.getSecret(USER_ALICE));
    assertEquals("new", omMetadataManager.getSecret(USER_ALICE).getAwsSecret());
    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      revoked.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    manager.clearS3Cache(Arrays.asList(2L, 3L));

    assertNull(omMetadataManager.getSecret(USER_ALICE));
    assertNull(manager.getSecret(USER_ALICE));
  }

  @Test
  public void testFlushOfSetBeforeRevokeKeepsRecreatedSecretWithoutBatcher() throws IOException {
    S3SecretManager manager = useSecretManagerWithoutBatcher(new AtomicBoolean());
    manager.storeSecret(USER_ALICE, S3SecretValue.of(USER_ALICE, "old", 1));
    manager.clearS3Cache(Collections.singletonList(1L));

    // A set secret is applied at 2, a revoke at 3 and a re-create at 4, before the set and the revoke are flushed.
    S3SecretValue set = S3SecretValue.of(USER_ALICE, "new", 2);
    manager.updateCache(USER_ALICE, set);
    OMRequest revoke = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    OMClientResponse revoked = new S3RevokeSecretRequest(revoke).validateAndUpdateCache(ozoneManager, 3);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, revoked.getOMResponse().getStatus());
    S3GetSecretRequest recreate = new S3GetSecretRequest(
        new S3GetSecretRequest(s3GetSecretRequest(USER_ALICE)).preExecute(ozoneManager));
    OMClientResponse recreated = recreate.validateAndUpdateCache(ozoneManager, 4);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, recreated.getOMResponse().getStatus());
    String recreatedSecret = recreated.getOMResponse().getGetS3SecretResponse().getS3Secret().getAwsSecret();

    // Flushing the set must not overwrite the re-created secret in the store.
    manager.storeSecret(USER_ALICE, set);
    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      revoked.checkAndUpdateDB(omMetadataManager, batch);
      recreated.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    manager.clearS3Cache(Arrays.asList(2L, 3L, 4L));

    assertEquals(recreatedSecret, omMetadataManager.getSecret(USER_ALICE).getAwsSecret());
    assertEquals(recreatedSecret, manager.getSecret(USER_ALICE).getAwsSecret());
  }

  @Test
  public void testFlushOfRevokeKeepsRecreatedSecretChangedBeforeFlushWithoutBatcher() throws IOException {
    S3SecretManager manager = useSecretManagerWithoutBatcher(new AtomicBoolean());
    manager.storeSecret(USER_ALICE, S3SecretValue.of(USER_ALICE, "old", 1));
    manager.clearS3Cache(Collections.singletonList(1L));

    // A revoke is applied at 2, a re-create at 3 and a set secret at 4, before any of them is flushed.
    OMRequest revoke = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    OMClientResponse revoked = new S3RevokeSecretRequest(revoke).validateAndUpdateCache(ozoneManager, 2);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, revoked.getOMResponse().getStatus());
    S3GetSecretRequest recreate = new S3GetSecretRequest(
        new S3GetSecretRequest(s3GetSecretRequest(USER_ALICE)).preExecute(ozoneManager));
    OMClientResponse recreated = recreate.validateAndUpdateCache(ozoneManager, 3);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, recreated.getOMResponse().getStatus());
    String recreatedSecret = recreated.getOMResponse().getGetS3SecretResponse().getS3Secret().getAwsSecret();
    manager.updateCache(USER_ALICE, S3SecretValue.of(USER_ALICE, "new", 4));

    // Flushing the revoke must not remove the re-created secret, though the set replaced it in the cache.
    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      revoked.checkAndUpdateDB(omMetadataManager, batch);
      recreated.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    manager.clearS3Cache(Arrays.asList(2L, 3L));
    assertEquals(recreatedSecret, omMetadataManager.getSecret(USER_ALICE).getAwsSecret());

    // After a restart before the set is flushed, the replayed set finds the access ID.
    manager = useSecretManagerWithoutBatcher(new AtomicBoolean());
    assertTrue(manager.hasS3Secret(USER_ALICE));
  }

  @Test
  public void testFlushOfSetBeforeLaterSetKeepsSecretAcrossRestartWithoutBatcher() throws IOException {
    S3SecretManager manager = useSecretManagerWithoutBatcher(new AtomicBoolean());

    // An access ID is assigned at 2 and its secret is set at 3, before either is flushed.
    S3SecretValue assigned = S3SecretValue.of(USER_ALICE, "assigned", 2);
    manager.updateCache(USER_ALICE, assigned);
    manager.updateCache(USER_ALICE, S3SecretValue.of(USER_ALICE, "new", 3));

    // Flushing the assign writes the store, since the set is not stored yet, but keeps the set in the cache.
    manager.storeSecret(USER_ALICE, assigned);
    manager.clearS3Cache(Collections.singletonList(2L));
    assertEquals("new", manager.getSecret(USER_ALICE).getAwsSecret());
    assertEquals("assigned", omMetadataManager.getSecret(USER_ALICE).getAwsSecret());

    // After a restart before the set is flushed, the replayed set finds the access ID.
    manager = useSecretManagerWithoutBatcher(new AtomicBoolean());
    assertTrue(manager.hasS3Secret(USER_ALICE));
  }

  /** Uses a secret manager whose store has no batcher, like an external store, backed by the OM DB. */
  private S3SecretManager useSecretManagerWithoutBatcher(AtomicBoolean failStore) throws IOException {
    S3SecretStore store = new S3SecretStore() {
      @Override
      public void storeSecret(String kerberosId, S3SecretValue secret) throws IOException {
        if (failStore.get()) {
          throw new IOException("Test Exception: Failed to store secret");
        }
        omMetadataManager.storeSecret(kerberosId, secret);
      }

      @Override
      public S3SecretValue getSecret(String kerberosID) throws IOException {
        return omMetadataManager.getSecret(kerberosID);
      }

      @Override
      public void revokeSecret(String kerberosId) throws IOException {
        omMetadataManager.revokeSecret(kerberosId);
      }

      @Override
      public S3Batcher batcher() {
        return null;
      }
    };
    S3SecretManager manager = new S3SecretLockedManager(
        new S3SecretManagerImpl(store, S3SecretCacheProvider.IN_MEMORY.get(new OzoneConfiguration())),
        omMetadataManager.getLock());
    when(ozoneManager.getS3SecretManager()).thenReturn(manager);
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    return manager;
  }

  @Test
  public void testRecreateSecretAfterEarlierTransactionCleanup() throws IOException {
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    S3GetSecretRequest create = new S3GetSecretRequest(
        new S3GetSecretRequest(s3GetSecretRequest(USER_ALICE)).preExecute(ozoneManager));
    applyAndFlush(create, 1);

    OMRequest revoke = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    OMClientResponse revoked = new S3RevokeSecretRequest(revoke).validateAndUpdateCache(ozoneManager, 2);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, revoked.getOMResponse().getStatus());
    S3SecretCache cache = ozoneManager.getS3SecretManager().cache();
    assertTrue(cache.get(USER_ALICE).isDeleted());
    assertEquals(2, cache.get(USER_ALICE).getTransactionLogIndex());

    ozoneManager.getS3SecretManager().clearS3Cache(Collections.singletonList(1L));
    assertTrue(cache.get(USER_ALICE).isDeleted());
    S3GetSecretRequest recreate = new S3GetSecretRequest(
        new S3GetSecretRequest(s3GetSecretRequest(USER_ALICE)).preExecute(ozoneManager));
    OMClientResponse response = recreate.validateAndUpdateCache(ozoneManager, 3);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
  }

  @Test
  public void testInvalidateUncachedSecretUntilRevokeIsFlushed() {
    S3SecretManager manager = ozoneManager.getS3SecretManager();
    manager.invalidateCacheEntry(USER_ALICE, 2);
    assertTrue(manager.cache().get(USER_ALICE).isDeleted());
    manager.clearS3Cache(Collections.singletonList(1L));
    assertNotNull(manager.cache().get(USER_ALICE));
    manager.clearS3Cache(Collections.singletonList(2L));
    assertNull(manager.cache().get(USER_ALICE));
  }

  @Test
  public void testCleanupKeepsConcurrentUpdate() throws Exception {
    S3SecretCache cache = new S3InMemoryCache();
    S3SecretValue oldValue = spy(S3SecretValue.of(USER_ALICE, "old", 1));
    S3SecretValue newValue = S3SecretValue.of(USER_ALICE, "new", 2);
    cache.put(USER_ALICE, oldValue);
    FutureTask<Void> update = new FutureTask<>(() -> {
      cache.put(USER_ALICE, newValue);
      return null;
    });
    Thread updateThread = new Thread(update);
    Thread cleanupThread = Thread.currentThread();
    try {
      doAnswer(invocation -> {
        updateThread.start();
        GenericTestUtils.waitFor(() -> {
          ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(updateThread.getId());
          return update.isDone() || info != null && info.getLockOwnerId() == cleanupThread.getId();
        }, 10, 5000);
        return invocation.callRealMethod();
      }).when(oldValue).getTransactionLogIndex();

      cache.clearCache(Collections.singletonList(1L));
      update.get(5, TimeUnit.SECONDS);
      assertEquals(newValue, cache.get(USER_ALICE));
    } finally {
      updateThread.interrupt();
      updateThread.join(5000);
    }
  }

  @Test
  public void testRevokeCacheCleanupAfterDoubleBufferFlush() throws Exception {
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    S3SecretManager manager = ozoneManager.getS3SecretManager();
    manager.storeSecret(USER_ALICE, S3SecretValue.of(USER_ALICE, "old", 1));
    OMRequest revoke = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    OMClientResponse response = new S3RevokeSecretRequest(revoke).validateAndUpdateCache(ozoneManager, 2);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertTrue(manager.cache().get(USER_ALICE).isDeleted());

    OzoneManagerDoubleBuffer buffer = OzoneManagerDoubleBuffer.newBuilder()
        .setOmMetadataManager(omMetadataManager)
        .setS3SecretManager(manager)
        .setMaxUnFlushedTransactionCount(10)
        .build().start();
    try {
      buffer.add(response, TermIndex.valueOf(1, 2));
      GenericTestUtils.waitFor(() -> manager.cache().get(USER_ALICE) == null, 10, 10000);
      assertNull(omMetadataManager.getSecret(USER_ALICE));
    } finally {
      buffer.stop();
    }
  }

  @Test
  public void testS3CacheRecordsTransactionIndex() throws IOException {
    // Create secrets for "alice" and "carol".
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    when(ozoneManager.isS3Admin(ugiCarol)).thenReturn(true);

    String userPrincipalIdAlice = USER_ALICE;
    String userPrincipalIdBob = USER_CAROL;

    // Request the creation of secrets for "alice" and "bob".
    processSuccessSecretRequest(userPrincipalIdAlice, 1, true);
    processSuccessSecretRequest(userPrincipalIdBob, 2, true);

    // Verify that the transaction index is added to the cache for "alice".
    S3SecretCache cache = ozoneManager.getS3SecretManager().cache();
    assertNotNull(cache.get(userPrincipalIdAlice));
    assertEquals(1, cache.get(userPrincipalIdAlice).getTransactionLogIndex());

    // Verify that the transaction index is added to the cache for "bob".
    assertNotNull(cache.get(userPrincipalIdBob));
    assertEquals(2, cache.get(userPrincipalIdBob).getTransactionLogIndex());
  }

  @Test
  public void testFetchSecretForRevokedUser() throws IOException {
    // Create a secret for "alice".
    // This effectively makes alice an S3 admin.
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);

    String userPrincipalId = USER_ALICE;

    // Request the creation of a secret.
    S3Secret originalS3Secret =
        processSuccessSecretRequest(userPrincipalId, 1, true);

    // Revoke the secret.
    String kerberosID = originalS3Secret.getKerberosID();
    OzoneManagerProtocolProtos.RevokeS3SecretRequest revokeS3SecretRequest =
        OzoneManagerProtocolProtos.RevokeS3SecretRequest.newBuilder()
            .setKerberosID(kerberosID)
            .build();
    OMRequest revokeRequest = OMRequest.newBuilder()
        .setRevokeS3SecretRequest(revokeS3SecretRequest)
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(Type.RevokeS3Secret)
        .build();
    OMClientRequest omRevokeRequest = new S3RevokeSecretRequest(revokeRequest);

    // Pre-execute the revoke request.
    omRevokeRequest.preExecute(ozoneManager);

    // Validate and update cache to revoke the secret.
    OMClientResponse omRevokeResponse = omRevokeRequest.validateAndUpdateCache(
        ozoneManager, 2);

    // Verify that the revoke operation was successful.
    S3RevokeSecretResponse s3RevokeSecretResponse =
        assertInstanceOf(S3RevokeSecretResponse.class, omRevokeResponse);
    assertEquals(OzoneManagerProtocolProtos.Status.OK.getNumber(),
        s3RevokeSecretResponse.getOMResponse().getStatus().getNumber());

    // Fetch the revoked secret and verify its value is null.
    S3GetSecretRequest s3GetSecretRequest = new S3GetSecretRequest(
        new S3GetSecretRequest(s3GetSecretRequest(userPrincipalId)).preExecute(
            ozoneManager)
    );
    S3SecretValue s3SecretValue = omMetadataManager.getSecret(kerberosID);
    assertNull(s3SecretValue);

    // Verify that the secret for revoked user will be set to a new one upon
    // calling getSecret request.
    OMClientResponse omClientResponse =
        s3GetSecretRequest.validateAndUpdateCache(ozoneManager, 3);

    assertInstanceOf(S3GetSecretResponse.class, omClientResponse);
    S3GetSecretResponse s3GetSecretResponse =
        (S3GetSecretResponse) omClientResponse;

    // Compare the old secret value and new secret value after revoking;
    // they should not be the same.
    assertNotEquals(originalS3Secret,
        s3GetSecretResponse.getS3SecretValue().getAwsSecret());
  }

  @Test
  public void testRecreatedSecretDoesNotRestoreRevokedStsToken() throws Exception {
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    when(ozoneManager.isSecurityEnabled()).thenReturn(true);
    processSuccessSecretRequest(USER_ALICE, 1, true);

    final STSTokenIdentifier token = mock(STSTokenIdentifier.class);
    when(token.getOriginalAccessKeyId()).thenReturn(USER_ALICE);
    when(token.getCreationTime()).thenReturn(Instant.EPOCH);
    final OMRequest revokeRequest = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        applyAndFlush(new S3RevokeSecretRequest(revokeRequest), 2).getOMResponse().getStatus());
    processSuccessSecretRequest(USER_ALICE, 3, true);
    assertTrue(ozoneManager.getS3SecretManager().hasS3Secret(USER_ALICE));

    final OMRequest request = OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(Type.CreateVolume)
        .setS3Authentication(OzoneManagerProtocolProtos.S3Authentication.newBuilder()
            .setAccessId("temporary-access-id")
            .setStringToSign("string-to-sign")
            .setSignature("signature")
            .setSessionToken("session-token"))
        .build();
    // Isolate revocation from token decryption and expiry validation.
    try (MockedStatic<STSSecurityUtil> securityUtil = mockStatic(STSSecurityUtil.class)) {
      securityUtil.when(() -> STSSecurityUtil.constructValidateAndDecryptSTSToken(
          any(), any(), any(Clock.class))).thenReturn(token);
      final OMException exception = assertThrows(OMException.class,
          () -> S3SecurityUtil.validateS3Credential(request, ozoneManager));
      assertEquals(ResultCodes.REVOKED_TOKEN, exception.getResult());
    }
  }

  @Test
  public void testRevokeSecretRecordsStsRevocationCutoff() throws IOException {
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    processSuccessSecretRequest(USER_ALICE, 1, true);

    final OMRequest revokeRequest = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    final long cutoff = revokeRequest.getRevokeSTSTokenRequest().getRevocationTimeMillis();
    assertThat(cutoff).isPositive();
    final OMClientResponse response = applyAndFlush(new S3RevokeSecretRequest(revokeRequest), 2);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());

    final Table<String, Long> revokedStsTokenTable = omMetadataManager.getS3RevokedStsTokenTable();
    assertEquals(cutoff, revokedStsTokenTable.getSkipCache(USER_ALICE));

    // The cutoff does not depend on the secret: a new secret for the same access id leaves it in place.
    processSuccessSecretRequest(USER_ALICE, 3, true);
    assertEquals(cutoff, revokedStsTokenTable.get(USER_ALICE));
  }

  @Test
  public void testRevokeSecretKeepsLaterStsRevocationCutoff() throws IOException {
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    processSuccessSecretRequest(USER_ALICE, 1, true);

    final OMRequest revokeRequest = new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)).preExecute(ozoneManager);
    final long laterCutoff = revokeRequest.getRevokeSTSTokenRequest().getRevocationTimeMillis() + 60_000;
    final Table<String, Long> revokedStsTokenTable = omMetadataManager.getS3RevokedStsTokenTable();
    revokedStsTokenTable.addCacheEntry(new CacheKey<>(USER_ALICE), CacheValue.get(1, laterCutoff));

    applyAndFlush(new S3RevokeSecretRequest(revokeRequest), 2);
    assertEquals(laterCutoff, revokedStsTokenTable.get(USER_ALICE));
    assertEquals(laterCutoff, revokedStsTokenTable.getSkipCache(USER_ALICE));
  }

  @Test
  public void testRevokeSecretWithoutAttachedCutoffRecordsNone() throws IOException {
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    processSuccessSecretRequest(USER_ALICE, 1, true);

    // A log entry that did not go through preExecute carries no cutoff and is applied as before.
    final OMClientResponse response = applyAndFlush(new S3RevokeSecretRequest(revokeSecretRequest(USER_ALICE)), 2);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());
    assertThat(ozoneManager.getS3SecretManager().hasS3Secret(USER_ALICE)).isFalse();

    final Table<String, Long> revokedStsTokenTable = omMetadataManager.getS3RevokedStsTokenTable();
    assertNull(revokedStsTokenTable.get(USER_ALICE));
    assertNull(revokedStsTokenTable.getSkipCache(USER_ALICE));
  }

  @Test
  public void testRevokeMissingSecretRecordsNoStsRevocationCutoff() throws IOException {
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);

    final OMRequest revokeRequest = new S3RevokeSecretRequest(revokeSecretRequest(USER_CAROL)).preExecute(ozoneManager);
    final OMClientResponse response = applyAndFlush(new S3RevokeSecretRequest(revokeRequest), 1);
    assertEquals(OzoneManagerProtocolProtos.Status.S3_SECRET_NOT_FOUND, response.getOMResponse().getStatus());

    final Table<String, Long> revokedStsTokenTable = omMetadataManager.getS3RevokedStsTokenTable();
    assertNull(revokedStsTokenTable.get(USER_CAROL));
    assertNull(revokedStsTokenTable.getSkipCache(USER_CAROL));
  }

  @Test
  public void testGetSecretStringOfRevokedSecret() throws IOException {
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    S3Secret secret = processSuccessSecretRequest(USER_ALICE, 1, true);
    S3SecretManager secretManager = ozoneManager.getS3SecretManager();
    assertEquals(secret.getAwsSecret(), secretManager.getSecretString(USER_ALICE));
    // Keep the persisted secret until the revoke is flushed.
    omMetadataManager.storeSecret(USER_ALICE, S3SecretValue.of(USER_ALICE, secret.getAwsSecret()));

    OMRequest revokeRequest = OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(Type.RevokeS3Secret)
        .setRevokeS3SecretRequest(OzoneManagerProtocolProtos.RevokeS3SecretRequest.newBuilder()
            .setKerberosID(USER_ALICE))
        .build();
    OMClientRequest request = new S3RevokeSecretRequest(revokeRequest);
    request = new S3RevokeSecretRequest(request.preExecute(ozoneManager));
    OMClientResponse response = request.validateAndUpdateCache(ozoneManager, 2);
    assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getOMResponse().getStatus());

    assertTrue(secretManager.cache().get(USER_ALICE).isDeleted());
    assertNotNull(omMetadataManager.getSecret(USER_ALICE));
    assertNull(secretManager.getSecret(USER_ALICE));
    OzoneSecurityException exception = assertThrows(OzoneSecurityException.class,
        () -> secretManager.getSecretString(USER_ALICE));
    assertEquals(S3_SECRET_NOT_FOUND, exception.getResult());
  }

  @Test
  public void testGetSecretOfAnotherUserAsAdmin() throws IOException {

    // This effectively makes alice an S3 admin.
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);

    processSuccessSecretRequest(USER_CAROL, 1, true);
  }

  @Test
  public void testFailSecretManagerOnGetSecret() throws IOException {

    // This effectively makes alice an S3 admin.
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);

    S3SecretManager failingS3Secret = mock(S3SecretManager.class);
    doThrow(new IOException("Test Exception: Failed to store secret"))
        .when(failingS3Secret).storeSecret(any(), any());
    when(failingS3Secret.doUnderLock(any(), any()))
        .thenAnswer(invocationOnMock -> {
          S3SecretFunction<Boolean> action =
              invocationOnMock.getArgument(1, S3SecretFunction.class);

          return action.accept(failingS3Secret);
        });

    when(ozoneManager.getS3SecretManager()).thenReturn(failingS3Secret);

    assertThrows(Exception.class, () ->
        processSuccessSecretRequest(USER_ALICE, 1, true)
    );
  }

  @Test
  public void testGetOwnSecretAsNonAdmin() throws IOException {

    // This effectively makes alice a regular user.
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(false);

    // 2. Get secret of "alice" first time.
    S3Secret s3Secret1 = processSuccessSecretRequest(
        USER_ALICE, 1, true);

    assertNotNull(s3Secret1);

    // 2. Get secret of "alice" (as herself) again.
    s3Secret1 = processSuccessSecretRequest(
        USER_ALICE, 2, false);

    // no secret is returned as secret already exists in the DB
    assertNull(s3Secret1);
  }

  @Test
  public void testGetSecretOfAnotherUserAsNonAdmin() throws IOException {

    // This effectively makes alice a regular user.
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(false);

    // Get secret of "carol@EXAMPLE.COM" (as another regular user).
    // Run preExecute, expect USER_MISMATCH
    processFailedSecretRequest(USER_CAROL);
  }

  @Test
  public void testSecretRequestsWithoutRpcUser() throws IOException {
    // Create the secret first so that the set request passes its existence check.
    processSuccessSecretRequest(USER_ALICE, 1, true);
    when(ozoneManager.isSecurityEnabled()).thenReturn(true);
    Server.getCurCall().remove();

    assertPreExecuteDenied(new S3GetSecretRequest(s3GetSecretRequest(USER_ALICE)));
    assertPreExecuteDenied(new OMSetSecretRequest(OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(Type.SetS3Secret)
        .setSetS3SecretRequest(OzoneManagerProtocolProtos.SetS3SecretRequest.newBuilder()
            .setAccessId(USER_ALICE)
            .setSecretKey("secretKey12345")
            .build())
        .build()));
    assertPreExecuteDenied(new S3RevokeSecretRequest(OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(Type.RevokeS3Secret)
        .setRevokeS3SecretRequest(OzoneManagerProtocolProtos.RevokeS3SecretRequest.newBuilder()
            .setKerberosID(USER_ALICE)
            .build())
        .build()));
  }

  private void assertPreExecuteDenied(OMClientRequest request) {
    OMException e = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
    assertEquals(ResultCodes.PERMISSION_DENIED, e.getResult());
  }

  @Test
  public void testGetSecretOfAnotherUserAsS3Admin() throws IOException {
    // This effectively makes alice an S3 admin.
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);

    processSuccessSecretRequest(USER_CAROL, 1, true);
  }

  @Test
  public void testGetSecretOfAnotherUserAsOzoneAdmin() throws IOException {
    // This effectively makes alice an admin but not S3 admin.
    when(ozoneManager.isAdmin(ugiAlice)).thenReturn(true);
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(false);

    processSuccessSecretRequest(USER_ALICE, 1, true);
    processFailedSecretRequest(USER_CAROL);
    processSuccessSecretRequest(USER_ALICE, 2, false);
  }

  @Test
  public void testGetOwnSecretTwice() throws IOException {

    // This effectively makes alice an S3 Admin.
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    String userPrincipalId = USER_ALICE;

    S3GetSecretRequest s3GetSecretRequest =
        new S3GetSecretRequest(
            new S3GetSecretRequest(
                s3GetSecretRequest(userPrincipalId)
            ).preExecute(ozoneManager)
        );
    // Run validateAndUpdateCache for the first time
    OMClientResponse omClientResponse1 =
        s3GetSecretRequest.validateAndUpdateCache(ozoneManager, 1);
    // Check response type and cast
    assertInstanceOf(S3GetSecretResponse.class, omClientResponse1);
    final S3GetSecretResponse s3GetSecretResponse1 =
        (S3GetSecretResponse) omClientResponse1;
    // Secret is returned the first time
    final S3SecretValue s3SecretValue1 =
        s3GetSecretResponse1.getS3SecretValue();
    assertEquals(userPrincipalId, s3SecretValue1.getKerberosID());
    final String awsSecret1 = s3SecretValue1.getAwsSecret();
    assertNotNull(awsSecret1);

    final GetS3SecretResponse getS3SecretResponse1 =
        s3GetSecretResponse1.getOMResponse().getGetS3SecretResponse();
    // The secret inside should be the same.
    final S3Secret s3Secret2 = getS3SecretResponse1.getS3Secret();
    assertEquals(userPrincipalId, s3Secret2.getKerberosID());

    // Run validateAndUpdateCache for the second time
    OMClientResponse omClientResponse2 =
        s3GetSecretRequest.validateAndUpdateCache(ozoneManager, 2);
    // Check response type and cast
    assertInstanceOf(S3GetSecretResponse.class, omClientResponse2);
    final S3GetSecretResponse s3GetSecretResponse2 =
        (S3GetSecretResponse) omClientResponse2;
    // no secret is returned as it is the second time
    assertNull(s3GetSecretResponse2.getS3SecretValue());
  }

  @Test
  public void testGetSecretWithTenant() throws IOException {

    // This effectively makes alice an S3 admin.
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);
    // Make alice a non-delegated admin
    when(omMultiTenantManager.isTenantAdmin(ugiAlice, TENANT_ID, false))
        .thenReturn(true);

    OMVersionManager versionManager = OMVersionManagerTestUtils.mockFinalizedOmVersionManager();
    when(ozoneManager.getVersionManager()).thenReturn(versionManager);

    // 1. CreateTenantRequest: Create tenant "finance".
    long txLogIndex = 1;
    // Run preExecute
    OMTenantCreateRequest omTenantCreateRequest =
        new OMTenantCreateRequest(
            new OMTenantCreateRequest(
                createTenantRequest(TENANT_ID)
            ).preExecute(ozoneManager)
        );
    // Run validateAndUpdateCache
    OMClientResponse omClientResponse =
        omTenantCreateRequest.validateAndUpdateCache(ozoneManager, txLogIndex);
    // Check response type and cast
    assertInstanceOf(OMTenantCreateResponse.class, omClientResponse);
    final OMTenantCreateResponse omTenantCreateResponse =
        (OMTenantCreateResponse) omClientResponse;
    // Check response
    assertTrue(omTenantCreateResponse.getOMResponse().getSuccess());
    assertEquals(TENANT_ID,
        omTenantCreateResponse.getOmDBTenantState().getTenantId());


    // 2. AssignUserToTenantRequest: Assign "bob@EXAMPLE.COM" to "finance".
    ++txLogIndex;

    // Additional mock setup needed to pass accessId check
    when(ozoneManager.getMultiTenantManager()).thenReturn(omMultiTenantManager);

    // Run preExecute
    OMTenantAssignUserAccessIdRequest omTenantAssignUserAccessIdRequest =
        new OMTenantAssignUserAccessIdRequest(
            new OMTenantAssignUserAccessIdRequest(
                assignUserToTenantRequest(TENANT_ID,
                    USER_BOB_SHORT, ACCESS_ID_BOB)
            ).preExecute(ozoneManager)
        );

    when(omMultiTenantManager.getTenantVolumeName(TENANT_ID))
        .thenReturn(TENANT_ID);
    // Run validateAndUpdateCache
    omClientResponse =
        omTenantAssignUserAccessIdRequest.validateAndUpdateCache(ozoneManager, txLogIndex);

    // Check response type and cast
    assertInstanceOf(OMTenantAssignUserAccessIdResponse.class, omClientResponse);
    final OMTenantAssignUserAccessIdResponse
        omTenantAssignUserAccessIdResponse =
        (OMTenantAssignUserAccessIdResponse) omClientResponse;

    // Check response - successful as secret is created for the first time
    assertTrue(omTenantAssignUserAccessIdResponse.getOMResponse()
        .getSuccess());
    assertTrue(omTenantAssignUserAccessIdResponse.getOMResponse()
        .hasTenantAssignUserAccessIdResponse());
    final OmDBAccessIdInfo omDBAccessIdInfo =
        omTenantAssignUserAccessIdResponse.getOmDBAccessIdInfo();
    assertNotNull(omDBAccessIdInfo);
    final S3SecretValue originalS3Secret =
        omTenantAssignUserAccessIdResponse.getS3Secret();
    assertNotNull(originalS3Secret);


    // 3. S3GetSecretRequest: Get secret of "bob@EXAMPLE.COM" (as an admin).
    ++txLogIndex;

    // Run preExecute
    S3GetSecretRequest s3GetSecretRequest =
        new S3GetSecretRequest(
            new S3GetSecretRequest(
                s3GetSecretRequest(ACCESS_ID_BOB)
            ).preExecute(ozoneManager)
        );

    // Run validateAndUpdateCache
    omClientResponse =
        s3GetSecretRequest.validateAndUpdateCache(ozoneManager, txLogIndex);

    // Check response type and cast
    assertInstanceOf(S3GetSecretResponse.class, omClientResponse);
    final S3GetSecretResponse s3GetSecretResponse =
        (S3GetSecretResponse) omClientResponse;

    // Check response
    assertTrue(s3GetSecretResponse.getOMResponse().getSuccess());
    /*
       getS3SecretValue() should be null in this case because
       the entry is already inserted to DB in the previous request.
       The entry will get overwritten if it isn't null.
       See {@link S3GetSecretResponse#addToDBBatch}.
     */
    assertNull(s3GetSecretResponse.getS3SecretValue());
  }

  private S3Secret processSuccessSecretRequest(
      String userPrincipalId,
      int txLogIndex,
      boolean shouldHaveResponse) throws IOException {
    S3GetSecretRequest s3GetSecretRequest =
        new S3GetSecretRequest(
            new S3GetSecretRequest(
                s3GetSecretRequest(userPrincipalId)
            ).preExecute(ozoneManager)
        );

    // Run validateAndUpdateCache
    OMClientResponse omClientResponse =
        s3GetSecretRequest.validateAndUpdateCache(ozoneManager, txLogIndex);

    // Check response type and cast
    assertInstanceOf(S3GetSecretResponse.class, omClientResponse);
    final S3GetSecretResponse s3GetSecretResponse =
        (S3GetSecretResponse) omClientResponse;

    // Check response
    if (shouldHaveResponse) {
      // Check response
      final S3SecretValue s3SecretValue =
          s3GetSecretResponse.getS3SecretValue();
      assertEquals(userPrincipalId, s3SecretValue.getKerberosID());
      final String awsSecret1 = s3SecretValue.getAwsSecret();
      assertNotNull(awsSecret1);

      final GetS3SecretResponse getS3SecretResponse =
          s3GetSecretResponse.getOMResponse().getGetS3SecretResponse();
      // The secret inside should be the same.
      final S3Secret s3Secret = getS3SecretResponse.getS3Secret();
      assertEquals(userPrincipalId, s3Secret.getKerberosID());
      return s3Secret;
    } else {
      assertNull(s3GetSecretResponse.getS3SecretValue());
    }
    return null;

  }

  private static OMRequest revokeSecretRequest(String accessId) {
    return OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(Type.RevokeS3Secret)
        .setRevokeS3SecretRequest(OzoneManagerProtocolProtos.RevokeS3SecretRequest.newBuilder().setKerberosID(accessId))
        .build();
  }

  /** Applies the request and commits its response to the DB, as the double buffer does. */
  private OMClientResponse applyAndFlush(OMClientRequest request, long index) throws IOException {
    final OMClientResponse response = request.validateAndUpdateCache(ozoneManager, index);
    try (BatchOperation batch = omMetadataManager.getStore().initBatchOperation()) {
      response.checkAndUpdateDB(omMetadataManager, batch);
      omMetadataManager.getStore().commitBatchOperation(batch);
    }
    return response;
  }

  private void processFailedSecretRequest(String userPrincipalId)
      throws IOException {
    try {
      new S3GetSecretRequest(
          s3GetSecretRequest(userPrincipalId)
      ).preExecute(ozoneManager);
    } catch (OMException omEx) {
      assertEquals(ResultCodes.USER_MISMATCH, omEx.getResult());
      return;
    }

    fail("Should have thrown OMException because alice should not " +
        "have the permission to get bob's secret in this test case!");
  }
}
