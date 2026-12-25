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

package org.apache.hadoop.ozone.om.ratis;

import static org.apache.hadoop.ozone.OzoneConsts.TRANSACTION_INFO_KEY;
import static org.apache.hadoop.security.authentication.util.KerberosName.DEFAULT_MECHANISM;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OMMetrics;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.S3SecretCache;
import org.apache.hadoop.ozone.om.S3SecretLockedManager;
import org.apache.hadoop.ozone.om.S3SecretManagerImpl;
import org.apache.hadoop.ozone.om.request.s3.security.S3GetSecretRequest;
import org.apache.hadoop.ozone.om.response.DummyOMClientResponse;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.bucket.OMBucketCreateResponse;
import org.apache.hadoop.ozone.om.response.key.OMKeyCreateResponse;
import org.apache.hadoop.ozone.om.response.snapshot.OMSnapshotCreateResponse;
import org.apache.hadoop.ozone.om.response.snapshot.OMSnapshotPurgeResponse;
import org.apache.hadoop.ozone.om.s3.S3SecretCacheProvider;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.storage.proto.OzoneManagerStorageProtos.PersistedRetryCacheEntry;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.util.KerberosName;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.ClientInvocationId;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.ExitUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * This class tests snapshot aware OzoneManagerDoubleBuffer flushing logic.
 */
class TestOzoneManagerDoubleBuffer {

  private OzoneManagerDoubleBuffer doubleBuffer;
  private OzoneManager ozoneManager;
  private S3SecretLockedManager secretManager;
  private final OMResponse omKeyResponse = mock(OMResponse.class);
  private final OMResponse omBucketResponse = mock(OMResponse.class);
  private final OMResponse omSnapshotResponse1 = mock(OMResponse.class);
  private final OMResponse omSnapshotResponse2 = mock(OMResponse.class);
  private final OMResponse omSnapshotPurgeResponseProto1 = mock(OMResponse.class);
  private final OMResponse omSnapshotPurgeResponseProto2 = mock(OMResponse.class);
  private static OMClientResponse omKeyCreateResponse =
      mock(OMKeyCreateResponse.class);
  private static OMClientResponse omBucketCreateResponse =
      mock(OMBucketCreateResponse.class);
  private static OMClientResponse omSnapshotCreateResponse1 =
      mock(OMSnapshotCreateResponse.class);
  private static OMClientResponse omSnapshotCreateResponse2 =
      mock(OMSnapshotCreateResponse.class);
  private static OMClientResponse omSnapshotPurgeResponse1 = mock(OMSnapshotPurgeResponse.class);
  private static OMClientResponse omSnapshotPurgeResponse2 = mock(OMSnapshotPurgeResponse.class);

  @TempDir
  private File tempDir;
  private OzoneManagerDoubleBuffer.FlushNotifier flushNotifier;
  private OzoneManagerDoubleBuffer.FlushNotifier spyFlushNotifier;
  private AtomicReference<TermIndex> lastAppliedIndex;

  @BeforeEach
  public void setup() throws IOException {
    OzoneConfiguration ozoneConfiguration = new OzoneConfiguration();
    OMMetrics omMetrics = OMMetrics.create(ozoneConfiguration);
    ozoneConfiguration.set(OMConfigKeys.OZONE_OM_DB_DIRS,
        tempDir.getAbsolutePath());

    ozoneManager = mock(OzoneManager.class);
    when(ozoneManager.getMetrics()).thenReturn(omMetrics);

    final OmMetadataManagerImpl omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration, ozoneManager);
    when(ozoneManager.getMetadataManager()).thenReturn(omMetadataManager);
    when(ozoneManager.getMaxUserVolumeCount()).thenReturn(10L);
    AuditLogger auditLogger = mock(AuditLogger.class);
    when(ozoneManager.getAuditLogger()).thenReturn(auditLogger);

    secretManager = new S3SecretLockedManager(
        new S3SecretManagerImpl(
            omMetadataManager,
            S3SecretCacheProvider.IN_MEMORY.get(ozoneConfiguration)
        ),
        omMetadataManager.getLock()
    );
    when(ozoneManager.getS3SecretManager()).thenReturn(secretManager);
    when(ozoneManager.getAuditLogger()).thenReturn(auditLogger);
    doNothing().when(auditLogger).logWrite(any(AuditMessage.class));
    doNothing().when(auditLogger).logWrite(any(AuditMessage.class));

    flushNotifier = new OzoneManagerDoubleBuffer.FlushNotifier();
    spyFlushNotifier = spy(flushNotifier);
    lastAppliedIndex = new AtomicReference<>();
    doubleBuffer = OzoneManagerDoubleBuffer.newBuilder()
        .setOmMetadataManager(omMetadataManager)
        .setS3SecretManager(secretManager)
        .setUpdateLastAppliedIndex(lastAppliedIndex::set)
        .setMaxUnFlushedTransactionCount(1000)
        .setFlushNotifier(spyFlushNotifier)
        .build()
        .start();

    doNothing().when(omKeyCreateResponse).checkAndUpdateDB(any(), any());
    doNothing().when(omBucketCreateResponse).checkAndUpdateDB(any(), any());
    doNothing().when(omSnapshotCreateResponse1).checkAndUpdateDB(any(), any());
    doNothing().when(omSnapshotCreateResponse2).checkAndUpdateDB(any(), any());
    doNothing().when(omSnapshotPurgeResponse1).checkAndUpdateDB(any(), any());
    doNothing().when(omSnapshotPurgeResponse2).checkAndUpdateDB(any(), any());

    when(omKeyResponse.getTraceID()).thenReturn("keyTraceId");
    when(omBucketResponse.getTraceID()).thenReturn("bucketTraceId");
    when(omSnapshotResponse1.getTraceID()).thenReturn("snapshotTraceId-1");
    when(omSnapshotResponse2.getTraceID()).thenReturn("snapshotTraceId-2");
    when(omSnapshotPurgeResponseProto1.getTraceID()).thenReturn("snapshotPurgeTraceId-1");
    when(omSnapshotPurgeResponseProto2.getTraceID()).thenReturn("snapshotPurgeTraceId-2");

    when(omKeyResponse.getCmdType()).thenReturn(OzoneManagerProtocolProtos.Type.CreateKey);
    when(omBucketResponse.getCmdType()).thenReturn(OzoneManagerProtocolProtos.Type.CreateBucket);
    when(omSnapshotPurgeResponseProto1.getCmdType()).thenReturn(OzoneManagerProtocolProtos.Type.SnapshotPurge);
    when(omSnapshotPurgeResponseProto2.getCmdType()).thenReturn(OzoneManagerProtocolProtos.Type.SnapshotPurge);
    when(omSnapshotResponse1.getCmdType()).thenReturn(OzoneManagerProtocolProtos.Type.SnapshotPurge);
    when(omSnapshotResponse2.getCmdType()).thenReturn(OzoneManagerProtocolProtos.Type.SnapshotPurge);

    when(omKeyCreateResponse.getOMResponse()).thenReturn(omKeyResponse);
    when(omBucketCreateResponse.getOMResponse()).thenReturn(omBucketResponse);
    when(omSnapshotCreateResponse1.getOMResponse())
        .thenReturn(omSnapshotResponse1);
    when(omSnapshotCreateResponse2.getOMResponse())
        .thenReturn(omSnapshotResponse2);
    when(omSnapshotPurgeResponse1.getOMResponse())
        .thenReturn(omSnapshotPurgeResponseProto1);
    when(omSnapshotPurgeResponse2.getOMResponse())
        .thenReturn(omSnapshotPurgeResponseProto2);
  }

  @AfterEach
  public void stop() {
    if (doubleBuffer != null) {
      doubleBuffer.stop();
    }
  }

  private static Stream<Arguments> doubleBufferFlushCases() {
    return Stream.of(
        Arguments.of(Arrays.asList(omKeyCreateResponse,
                omBucketCreateResponse),
            1L, 2L, 1L, 2L, 2L, 2.0F),
        Arguments.of(Arrays.asList(omSnapshotCreateResponse1,
                omSnapshotCreateResponse2),
            2L, 2L, 2L, 2L, 1L, 1.0F),
        Arguments.of(Arrays.asList(omKeyCreateResponse,
                omBucketCreateResponse,
                omSnapshotCreateResponse1,
                omSnapshotCreateResponse2),
            3L, 4L, 3L, 4L, 2L, 1.333F),
        Arguments.of(Arrays.asList(omKeyCreateResponse,
                omSnapshotCreateResponse1,
                omBucketCreateResponse,
                omSnapshotCreateResponse2),
            4L, 4L, 4L, 4L, 1L, 1.0F),
        Arguments.of(Arrays.asList(omKeyCreateResponse,
                omSnapshotCreateResponse1,
                omSnapshotCreateResponse2,
                omBucketCreateResponse),
            4L, 4L, 4L, 4L, 1L, 1.0F),
        Arguments.of(Arrays.asList(omSnapshotPurgeResponse1,
                omSnapshotPurgeResponse2),
            2L, 2L, 2L, 2L, 1L, 1.0F),
        Arguments.of(Arrays.asList(omKeyCreateResponse,
                omBucketCreateResponse,
                omSnapshotPurgeResponse1,
                omSnapshotPurgeResponse2),
            3L, 4L, 3L, 4L, 2L, 1.333F),
        Arguments.of(Arrays.asList(omKeyCreateResponse,
                omSnapshotPurgeResponse1,
                omBucketCreateResponse,
                omSnapshotPurgeResponse2),
            4L, 4L, 4L, 4L, 1L, 1.0F),
        Arguments.of(Arrays.asList(omKeyCreateResponse,
                omSnapshotPurgeResponse1,
                omSnapshotPurgeResponse2,
                omBucketCreateResponse),
            4L, 4L, 4L, 4L, 1L, 1.0F),
        Arguments.of(Arrays.asList(omKeyCreateResponse,
                omBucketCreateResponse,
                omSnapshotPurgeResponse1,
                omSnapshotCreateResponse1,
                omSnapshotPurgeResponse2,
                omBucketCreateResponse,
                omSnapshotCreateResponse2),
            6L, 7L, 6L, 7L, 2L, 1.167F)

        );
  }

  /**
   * Tests OzoneManagerDoubleBuffer's snapshot aware splitting and flushing
   * logic.
   *
   * @param expectedFlushCounts, Total flush count per OzoneManagerDoubleBuffer.
   * @param expectedFlushedTransactionCount, Total transaction count per
   *                                         OzoneManagerDoubleBuffer.
   * @param expectedFlushCountsInMetric, Total flush count in the metrics for this double buffer.
   * @param expectedFlushedTransactionCountInMetric, Overall transaction count.
   * @param expectedMaxNumberOfTransactionsFlushedInMetric, Overall max
   *                                                        transaction count
   *                                                        per flush.
   * @param expectedAvgFlushTransactionsInMetric, Overall avg transaction count
   *                                              per flush.
   */
  @ParameterizedTest
  @MethodSource("doubleBufferFlushCases")
  public void testOzoneManagerDoubleBuffer(
      List<OMClientResponse> omClientResponses,
      long expectedFlushCounts,
      long expectedFlushedTransactionCount,
      long expectedFlushCountsInMetric,
      long expectedFlushedTransactionCountInMetric,
      long expectedMaxNumberOfTransactionsFlushedInMetric,
      float expectedAvgFlushTransactionsInMetric
  ) {

    // Stop the daemon till to eliminate the race condition.
    doubleBuffer.stopDaemon();

    for (int i = 0; i < omClientResponses.size(); i++) {
      doubleBuffer.add(omClientResponses.get(i), TransactionInfo.getTermIndex(i));
    }

    // Flush the current buffer.
    doubleBuffer.flushCurrentBuffer();

    assertEquals(expectedFlushCounts, doubleBuffer.getFlushIterationsForTesting());
    assertEquals(expectedFlushedTransactionCount, doubleBuffer.getFlushedTransactionCountForTesting());

    final OzoneManagerDoubleBufferMetrics bufferMetrics = doubleBuffer.getMetrics();

    assertEquals(expectedFlushCountsInMetric,
        bufferMetrics.getTotalNumOfFlushOperations());
    assertEquals(expectedFlushedTransactionCountInMetric,
        bufferMetrics.getTotalNumOfFlushedTransactions());
    assertEquals(expectedMaxNumberOfTransactionsFlushedInMetric,
        bufferMetrics.getMaxNumberOfTransactionsFlushedInOneIteration());
    assertEquals(expectedAvgFlushTransactionsInMetric,
        bufferMetrics.getAvgFlushTransactionsInOneIteration(), 0.001);

    // reset max
    bufferMetrics.setMaxNumberOfTransactionsFlushedInOneIteration(0);
  }

  @Test
  public void testIOExceptionTerminatesWithoutCommittingOrAdvancing() throws Exception {
    doubleBuffer.stopDaemon();
    ExitUtils.clear();
    ExitUtils.disableSystemExit();

    OmMetadataManagerImpl metadataManager =
        (OmMetadataManagerImpl) ozoneManager.getMetadataManager();
    String key = UUID.randomUUID().toString();
    OMClientResponse failingResponse = mock(OMClientResponse.class);
    OMResponse omResponse = OMResponse.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.CreateSnapshot)
        .setStatus(OzoneManagerProtocolProtos.Status.OK)
        .setSuccess(true)
        .build();
    when(failingResponse.getOMResponse()).thenReturn(omResponse);
    doAnswer(invocation -> {
      BatchOperation batchOperation = invocation.getArgument(1);
      metadataManager.getMetaTable().putWithBatch(batchOperation, key, "value");
      throw new RocksDatabaseException("Injected checkpoint failure");
    }).when(failingResponse).checkAndUpdateDB(any(), any());

    doubleBuffer.add(failingResponse, TransactionInfo.getTermIndex(1));
    try {
      assertThrows(ExitUtils.ExitException.class,
          doubleBuffer::flushCurrentBuffer);
      // The first termination is the production path. With System.exit
      // disabled, its ExitException reaches the outer catch and terminates again.
      assertEquals(1, ExitUtils.getFirstExitException().getStatus());
      assertNull(metadataManager.getMetaTable().get(key));
      assertNull(metadataManager.getTransactionInfoTable().get(TRANSACTION_INFO_KEY));
      assertNull(lastAppliedIndex.get());
      assertEquals(0, doubleBuffer.getFlushedTransactionCountForTesting());
    } finally {
      ExitUtils.clear();
    }
  }

  @Test
  public void testRetryCacheTable() throws Exception {
    final OMMetadataManager omMetadataManager = ozoneManager.getMetadataManager();
    final OzoneManagerDoubleBuffer buffer = OzoneManagerDoubleBuffer.newBuilder()
        .setOmMetadataManager(omMetadataManager)
        .setS3SecretManager(secretManager)
        .setMaxUnFlushedTransactionCount(1000)
        .setRetryCachePersistedCount(2)
        .build()
        .start();
    final ClientId clientId = ClientId.randomId();
    try {
      for (long index = 1; index <= 8; index++) {
        final TermIndex termIndex = TransactionInfo.getTermIndex(index);
        // transaction 5 stands for one that no client call is known for
        if (index != 5) {
          buffer.getRetryCacheTableWriter().setInvocation(termIndex, ClientInvocationId.valueOf(clientId, index));
        }
        // transaction 7 carries a secret in its reply, and transaction 8 comes from one of OM's own services
        final OzoneManagerProtocolProtos.Type type = index == 7 ? OzoneManagerProtocolProtos.Type.GetS3Secret
            : index == 8 ? OzoneManagerProtocolProtos.Type.PurgeKeys : OzoneManagerProtocolProtos.Type.RenameKey;
        buffer.add(new DummyOMClientResponse(newResponse(index, type)), termIndex);
        buffer.awaitFlush();
      }
    } finally {
      buffer.stop();
    }

    // one to two times the configured count are kept: flushing 8 drops everything below 6
    final Table<Long, PersistedRetryCacheEntry> table = omMetadataManager.getRetryCacheTable();
    assertNull(table.get(4L));
    assertNull(table.get(5L));
    assertNull(table.get(7L));
    assertNull(table.get(8L));
    final PersistedRetryCacheEntry entry = table.get(6L);
    assertEquals(6, entry.getCallId());
    assertEquals(clientId.toByteString().asReadOnlyByteBuffer(), entry.getClientId().asReadOnlyByteBuffer());
    assertEquals(newResponse(6, OzoneManagerProtocolProtos.Type.RenameKey), OMResponse.parseFrom(entry.getResponse()));
  }

  private static OMResponse newResponse(long index, OzoneManagerProtocolProtos.Type type) {
    return OMResponse.newBuilder()
        .setCmdType(type)
        .setStatus(OzoneManagerProtocolProtos.Status.OK)
        .setTraceID("trace-" + index)
        .build();
  }

  @Test
  public void testAwaitFlush() throws Exception {
    List<OMClientResponse> omClientResponses =
        Arrays.asList(omKeyCreateResponse,
        omBucketCreateResponse);
    int initialSize = omClientResponses.size();
    AtomicInteger notifyCounter = new AtomicInteger();
    ExecutorService executorService = Executors.newCachedThreadPool();
    int transactionIndex = 0;

    // Stop the daemon to eliminate race conditions.
    doubleBuffer.stopDaemon();

    // Confirm clear.
    assertEquals(0, doubleBuffer.getCurrentBufferSize());
    assertEquals(0, doubleBuffer.getReadyBufferSize());

    // Override notifier to do some assert checks.
    doAnswer(i -> {
      notifyCounter.incrementAndGet();
      assertEquals(0, doubleBuffer.getCurrentBufferSize());
      assertEquals(0, doubleBuffer.getReadyBufferSize());
      return flushNotifier.notifyFlush();
    }).when(spyFlushNotifier).notifyFlush();
    doAnswer(i -> flushNotifier.await()).when(spyFlushNotifier).await();

    // Init double buffer.
    for (OMClientResponse omClientResponse : omClientResponses) {
      doubleBuffer.add(omClientResponse, TransactionInfo.getTermIndex(transactionIndex++));
    }
    assertEquals(initialSize,
        doubleBuffer.getCurrentBufferSize());

    // Start double buffer and wait for flush.
    final Future<?> await = doubleBuffer.awaitFlushAsync();
    Future<Boolean> flusher = flushTransactions(executorService);
    await.get();

    // Make sure notify was called at least twice.
    assertThat(notifyCounter.get()).isGreaterThanOrEqualTo(2);
    assertFalse(flusher.isDone());

    // Confirm still empty.
    assertEquals(0, doubleBuffer.getCurrentBufferSize());
    assertEquals(0, doubleBuffer.getReadyBufferSize());

    // Run again to make sure it works when double buffer is empty
    doubleBuffer.awaitFlushAsync().get();

    // Clean up.
    flusher.cancel(false);
    assertThrows(java.util.concurrent.CancellationException.class,
        flusher::get);
  }

  @Test
  public void testS3SecretCacheSizePostDoubleBufferFlush() throws IOException {
    final String userPrincipalId1 = "alice@EXAMPLE.COM";
    final String userPrincipalId2 = "messi@EXAMPLE.COM";
    final String userPrincipalId3 = "ronaldo@EXAMPLE.COM";

    // Create a secret for "alice".
    // This effectively makes alice an S3 admin.
    KerberosName.setRuleMechanism(DEFAULT_MECHANISM);
    KerberosName.setRules(
        "RULE:[2:$1@$0](.*@EXAMPLE.COM)s/@.*//\n" +
            "RULE:[1:$1@$0](.*@EXAMPLE.COM)s/@.*//\n" +
            "DEFAULT");
    final UserGroupInformation ugiAlice = UserGroupInformation.createRemoteUser(userPrincipalId1);
    UserGroupInformation.createRemoteUser(userPrincipalId2);
    UserGroupInformation.createRemoteUser(userPrincipalId3);
    assertEquals("alice", ugiAlice.getShortUserName());
    when(ozoneManager.isS3Admin(ugiAlice)).thenReturn(true);

    try {
      // Stop the double buffer thread to prevent automatic flushing every
      // second and to enable manual flushing.
      doubleBuffer.stopDaemon();

      // Create 3 secrets and store them in the cache and double buffer.
      processSuccessSecretRequest(userPrincipalId1, 1);
      processSuccessSecretRequest(userPrincipalId2, 2);
      processSuccessSecretRequest(userPrincipalId3, 3);

      S3SecretCache cache = secretManager.cache();
      // Check if all the three secrets are cached.
      assertNotNull(cache.get(userPrincipalId1));
      assertNotNull(cache.get(userPrincipalId2));
      assertNotNull(cache.get(userPrincipalId3));

      // Flush the current buffer.
      doubleBuffer.flushCurrentBuffer();

      // Check if all the three secrets are cleared from the cache.
      assertNull(cache.get(userPrincipalId3));
      assertNull(cache.get(userPrincipalId2));
      assertNull(cache.get(userPrincipalId1));
    } finally {
      // cleanup metrics
      final OzoneManagerDoubleBufferMetrics metrics = doubleBuffer.getMetrics();
      metrics.setMaxNumberOfTransactionsFlushedInOneIteration(0);
      metrics.setAvgFlushTransactionsInOneIteration(0);
      metrics.incrTotalSizeOfFlushedTransactions(
          -metrics.getTotalNumOfFlushedTransactions());
      metrics.incrTotalNumOfFlushOperations(
          -metrics.getTotalNumOfFlushOperations());
    }
  }

  private void processSuccessSecretRequest(String userPrincipalId, int txLogIndex) throws IOException {
    S3GetSecretRequest s3GetSecretRequest =
        new S3GetSecretRequest(
            new S3GetSecretRequest(
                s3GetSecretRequest(userPrincipalId)
            ).preExecute(ozoneManager)
        );

    // Run validateAndUpdateCache
    OMClientResponse omClientResponse =
        s3GetSecretRequest.validateAndUpdateCache(ozoneManager, txLogIndex);
    doubleBuffer.add(omClientResponse, TransactionInfo.getTermIndex(txLogIndex));
  }

  private OzoneManagerProtocolProtos.OMRequest s3GetSecretRequest(
      String userPrincipalId) {

    return OzoneManagerProtocolProtos.OMRequest.newBuilder()
        .setClientId(UUID.randomUUID().toString())
        .setCmdType(OzoneManagerProtocolProtos.Type.GetS3Secret)
        .setGetS3SecretRequest(
            OzoneManagerProtocolProtos.GetS3SecretRequest.newBuilder()
                .setKerberosID(userPrincipalId)
                .setCreateIfNotExist(true)
                .build()
        ).build();
  }

  private Future<Boolean> flushTransactions(ExecutorService executorService) {
    return executorService.submit(() -> {
      doubleBuffer.resume();
      try {
        doubleBuffer.flushTransactions();
      } catch (Exception e) {
        return false;
      }
      return true;
    });
  }

  @Test
  public void testFlushNotifier()
      throws InterruptedException, ExecutionException {

    OzoneManagerDoubleBuffer.FlushNotifier fn =
        new OzoneManagerDoubleBuffer.FlushNotifier();

    // Confirm nothing waiting yet.
    assertEquals(0, fn.notifyFlush());
    List<Future<Boolean>> tasks = new ArrayList<>();

    // Simulate 3 waiting.
    for (int i = 0; i < 3; i++) {
      tasks.add(waitFN(fn));
    }

    // Confirm not done.
    for (Future<Boolean> task : tasks) {
      assertFalse(task.isDone());
    }
    assertEquals(3, fn.notifyFlush());

    // Add a fourth.
    tasks.add(waitFN(fn));
    assertEquals(4, fn.notifyFlush());

    // Confirm the initial ones are done,
    //  (it takes 2 calls to notify to release the waiting threads.)
    for (int i = 0; i < 3; i++) {
      assertTrue(tasks.get(i).get());
    }
    assertFalse(tasks.get(3).isDone());

    // Now finish the fourth.
    assertEquals(1, fn.notifyFlush());
    assertTrue(tasks.get(3).get());
    assertEquals(0, fn.notifyFlush());

  }

  private static Future<Boolean> waitFN(OzoneManagerDoubleBuffer.FlushNotifier fn) {
    return fn.await().thenApply(n -> true);
  }
}
