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

package org.apache.hadoop.hdds.scm.ha;

import static org.apache.hadoop.hdds.HDDSVersion.SOFTWARE_VERSION;
import static org.apache.hadoop.hdds.upgrade.HDDSLayoutFeature.HBASE_SUPPORT;
import static org.apache.hadoop.hdds.upgrade.HDDSLayoutFeature.STORAGE_SPACE_DISTRIBUTION;
import static org.apache.hadoop.hdds.upgrade.HDDSLayoutFeature.WITNESSED_CONTAINER_DB_PROTO_VALUE;
import static org.apache.hadoop.ozone.OzoneConsts.APPARENT_VERSION_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.SCMRatisProtocol.RequestType;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.block.BlockManager;
import org.apache.hadoop.hdds.scm.block.DeletedBlockLogImpl;
import org.apache.hadoop.hdds.scm.container.placement.metrics.SCMMetrics;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.exceptions.SCMException.ResultCodes;
import org.apache.hadoop.hdds.scm.ha.invoker.FinalizationStateManagerInvoker;
import org.apache.hadoop.hdds.scm.ha.invoker.ScmInvoker;
import org.apache.hadoop.hdds.scm.node.NodeDecommissionManager;
import org.apache.hadoop.hdds.scm.safemode.SCMSafeModeManager;
import org.apache.hadoop.hdds.scm.server.SCMDatanodeProtocolServer;
import org.apache.hadoop.hdds.scm.server.SCMStorageConfig;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.hdds.scm.server.upgrade.FinalizationStateManager;
import org.apache.hadoop.hdds.scm.server.upgrade.ScmVersionManager;
import org.apache.hadoop.hdds.scm.upgrade.FinalizationStateManagerTestImpl;
import org.apache.hadoop.hdds.tracing.InMemorySpanCollectorForTesting;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.upgrade.UpgradeException;
import org.apache.hadoop.util.concurrent.ExecutorHelper;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.DivisionInfo;
import org.apache.ratis.server.RaftConfiguration;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.util.ExitUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.InOrder;

/**
 * Tests SCMStateMachine events and deferred datanode-server startup.
 */
public class TestSCMStateMachine {
  private static final Duration RETRY_INTERVAL = Duration.ofMillis(100);

  private final AtomicBoolean commitIndexAvailable = new AtomicBoolean();
  private final AtomicBoolean scmStopped = new AtomicBoolean();
  private final AtomicLong lastAppliedIndex = new AtomicLong(5L);
  private final AtomicLong leaderCommitIndex = new AtomicLong(5L);
  private final AtomicLong retryClock = new AtomicLong(1000L);
  private final RaftPeerId followerId = RaftPeerId.valueOf("follower");
  private final RaftPeerId leaderId = RaftPeerId.valueOf("leader");

  private volatile List<RaftPeer> currentPeers = Collections.singletonList(
      RaftPeer.newBuilder().setId(followerId).build());

  private StorageContainerManager mockScm;
  private SCMMetrics metrics;
  private SCMDatanodeProtocolServer datanodeProtocolServer;
  private SCMSafeModeManager safeModeManager;
  private SCMStateMachine stateMachine;

  @BeforeEach
  void setUp() {
    mockScm = mock(StorageContainerManager.class);
    metrics = SCMMetrics.create("scm1");
    SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
    datanodeProtocolServer = mock(SCMDatanodeProtocolServer.class);
    safeModeManager = mock(SCMSafeModeManager.class);

    SCMContext scmContext = mock(SCMContext.class);
    SCMHAManager haManager = mock(SCMHAManager.class);
    SCMRatisServer ratisServer = mock(SCMRatisServer.class);
    RaftServer.Division division = mock(RaftServer.Division.class);
    DivisionInfo divisionInfo = mock(DivisionInfo.class);
    RaftConfiguration raftConf = mock(RaftConfiguration.class);

    when(mockScm.getMetrics()).thenReturn(metrics);
    when(mockScm.getScmId()).thenReturn(followerId.toString());
    when(division.getRaftConf()).thenReturn(raftConf);
    when(raftConf.getCurrentPeers()).thenAnswer(invocation -> currentPeers);
    when(mockScm.isStopped()).thenAnswer(invocation -> scmStopped.get());
    when(mockScm.getScmContext()).thenReturn(scmContext);
    when(mockScm.getScmHAManager()).thenReturn(haManager);
    when(mockScm.getDatanodeProtocolServer()).thenReturn(datanodeProtocolServer);
    when(mockScm.getScmSafeModeManager()).thenReturn(safeModeManager);
    when(haManager.getRatisServer()).thenReturn(ratisServer);
    when(ratisServer.getDivision()).thenReturn(division);
    when(division.getInfo()).thenReturn(divisionInfo);
    when(divisionInfo.getLeaderId()).thenReturn(leaderId);
    when(divisionInfo.getLastAppliedIndex()).thenAnswer(invocation -> lastAppliedIndex.get());
    when(division.getCommitInfos()).thenAnswer(invocation -> commitIndexAvailable.get()
        ? Collections.singletonList(RaftProtos.CommitInfoProto.newBuilder()
            .setServer(RaftProtos.RaftPeerProto.newBuilder().setId(leaderId.toByteString()))
            .setCommitIndex(leaderCommitIndex.get())
            .build())
        : Collections.emptyList());
    when(buffer.getLatestTrxInfo()).thenReturn(
        TransactionInfo.valueOf(TermIndex.valueOf(0, 0)));

    stateMachine = new SCMStateMachine(mockScm, buffer, RETRY_INTERVAL, retryClock::get);
  }

  @AfterEach
  void tearDown() {
    stateMachine.stopDNServerStartRetry();
    metrics.unRegister();
  }

  @Test
  void testRatisEventsRecording() {
    stateMachine.notifyConfigurationChanged(1, 1, RaftProtos.RaftConfigurationProto.getDefaultInstance());
    assertTrue(metrics.getRatisEvents().contains("Configuration changed at term index"));
  }

  @Test
  void testNotifyServerShutdownTerminatesScm() {
    stateMachine.notifyServerShutdown(RaftProtos.RoleInfoProto.getDefaultInstance(), true);

    verify(mockScm, timeout(5000)).shutDown(anyString());
  }

  @Test
  void testNotifyServerShutdownExitsCleanlyWhenScmIsDecommissioned() throws Exception {
    ExitUtils.disableSystemExit();
    ExitUtils.clear();
    try {
      currentPeers = Collections.singletonList(RaftPeer.newBuilder().setId(leaderId).build());
      stateMachine.notifyServerShutdown(RaftProtos.RoleInfoProto.getDefaultInstance(), true);

      // close() runs asynchronously and records the exit only after scm.stop()
      GenericTestUtils.waitFor(ExitUtils::isTerminated, 10, 5000);
      verify(mockScm, timeout(5000)).stop();
      verify(mockScm, never()).shutDown(anyString());
      assertThat(ExitUtils.getFirstExitException().getStatus()).isZero();
    } finally {
      ExitUtils.clear();
    }
  }

  @Test
  void testNotifyServerShutdownIgnoredWhenScmStopped() {
    scmStopped.set(true);
    stateMachine.notifyServerShutdown(RaftProtos.RoleInfoProto.getDefaultInstance(), true);

    verify(mockScm, after(500).never()).shutDown(anyString());
  }

  @Test
  void testRetryStartsDNServerWhenLeaderCommitIndexBecomesAvailable() throws Exception {
    LogCapturer executorLogs = LogCapturer.captureLogs(ExecutorHelper.class);
    try {
      stateMachine.notifyLeaderChanged(memberId(), leaderId);
      verify(datanodeProtocolServer, never()).start();

      commitIndexAvailable.set(true);

      verify(datanodeProtocolServer, timeout(2000)).start();
      verify(safeModeManager, timeout(2000)).refreshAndValidate();
      assertThat(stateMachine.getIsStateMachineReady()).isTrue();
      assertThat(stateMachine.isDNServerStartRetryStopped()).isTrue();
      GenericTestUtils.waitFor(stateMachine::isDNServerStartRetryTerminated, 10, 2000);
      assertThat(executorLogs.getOutput()).doesNotContain("CancellationException");
    } finally {
      executorLogs.stopCapturing();
    }
  }

  @Test
  void testRetryWaitsUntilFollowerCatchesUp() {
    commitIndexAvailable.set(true);
    lastAppliedIndex.set(4L);

    stateMachine.notifyLeaderChanged(memberId(), leaderId);

    verify(datanodeProtocolServer, after(RETRY_INTERVAL.toMillis() * 3).never()).start();
    lastAppliedIndex.set(5L);
    verify(datanodeProtocolServer, timeout(2000)).start();
    verify(safeModeManager, timeout(2000)).refreshAndValidate();
  }

  @Test
  void testRetryUsesCapturedCommitIndexWhenLeaderAdvances() {
    commitIndexAvailable.set(true);
    lastAppliedIndex.set(4L);
    stateMachine.notifyLeaderChanged(memberId(), leaderId);

    leaderCommitIndex.set(100L);
    lastAppliedIndex.set(5L);

    verify(datanodeProtocolServer, timeout(2000).times(1)).start();
    verify(safeModeManager, timeout(2000).times(1)).refreshAndValidate();
    assertThat(stateMachine.getIsStateMachineReady()).isTrue();
  }

  @Test
  void testPendingRetryWarningsAreThrottledAndStopWhenReady() throws Exception {
    commitIndexAvailable.set(true);
    lastAppliedIndex.set(4L);
    LogCapturer logs = LogCapturer.captureLogs(SCMStateMachine.class);
    try {
      stateMachine.notifyLeaderChanged(memberId(), leaderId);
      retryClock.set(30999L);
      verify(datanodeProtocolServer, after(RETRY_INTERVAL.toMillis() * 2).never()).start();
      assertThat(logs.getOutput()).doesNotContain("still waiting for follower catch-up");

      retryClock.set(31000L);
      GenericTestUtils.waitFor(() -> logs.getOutput().contains("elapsed=30000ms"), 10, 2000);
      assertThat(logs.getOutput()).containsPattern(
          "attempts=[1-9][0-9]*, elapsed=30000ms, lastAppliedIndex=4, leaderCommitIndexOnStart=5");

      retryClock.set(330999L);
      verify(datanodeProtocolServer, after(RETRY_INTERVAL.toMillis() * 2).never()).start();
      assertThat(logs.getOutput()).containsOnlyOnce("still waiting for follower catch-up");

      retryClock.set(331000L);
      GenericTestUtils.waitFor(() -> logs.getOutput().contains("elapsed=330000ms"), 10, 2000);
      assertThat(logs.getOutput()).containsOnlyOnce("elapsed=330000ms");

      lastAppliedIndex.set(5L);
      verify(datanodeProtocolServer, timeout(2000)).start();
      GenericTestUtils.waitFor(stateMachine::isDNServerStartRetryTerminated, 10, 2000);
      logs.clearOutput();
      retryClock.set(1000000L);
      stateMachine.notifyLeaderChanged(memberId(), leaderId);
      assertThat(logs.getOutput()).doesNotContain("still waiting for follower catch-up");
    } finally {
      logs.stopCapturing();
    }
  }

  @Test
  void testPendingRetryWarningIncludesUnavailableLeaderCommitIndex() throws Exception {
    LogCapturer logs = LogCapturer.captureLogs(SCMStateMachine.class);
    try {
      stateMachine.notifyLeaderChanged(memberId(), leaderId);
      retryClock.set(31000L);

      GenericTestUtils.waitFor(() -> logs.getOutput().contains("elapsed=30000ms"), 10, 2000);
      assertThat(logs.getOutput()).contains("lastAppliedIndex=5, leaderCommitIndexOnStart=-1");
      verify(datanodeProtocolServer, never()).start();

      scmStopped.set(true);
      stateMachine.stopDNServerStartRetry();
      logs.clearOutput();
      retryClock.set(1000000L);
      assertThat(stateMachine.isDNServerStartRetryTerminated()).isTrue();
      assertThat(logs.getOutput()).doesNotContain("still waiting for follower catch-up");
    } finally {
      logs.stopCapturing();
    }
  }

  @Test
  void testBootstrapStateMachineSkipsSCMCallbacksAndRetryStop() throws Exception {
    try (SCMStateMachine bootstrap = new SCMStateMachine()) {
      bootstrap.notifyLeaderChanged(memberId(), leaderId);
      bootstrap.notifyLeaderChanged(memberId(), followerId);
      bootstrap.notifyTermIndexUpdated(1, 1);
      bootstrap.notifyLeaderReady();
      bootstrap.notifyNotLeader(Collections.emptyList());
      bootstrap.stopDNServerStartRetry();
      bootstrap.stopDNServerStartRetry();

      assertThat(bootstrap.getIsStateMachineReady()).isFalse();
      assertThat(bootstrap.getLatestSnapshot()).isNull();
    }
  }

  @Test
  void testBootstrapStateMachineTerminatesOnApplyTransaction() throws Exception {
    ExitUtils.disableSystemExit();
    try (SCMStateMachine bootstrap = new SCMStateMachine()) {
      assertThrows(ExitUtils.ExitException.class,
          () -> bootstrap.applyTransaction(newTransaction(RequestType.CONTAINER, 1)));
    } finally {
      ExitUtils.clear();
    }
  }

  @Test
  void testAlreadyCaughtUpStartsDNServerExactlyOnce() throws Exception {
    commitIndexAvailable.set(true);

    stateMachine.notifyLeaderChanged(memberId(), leaderId);
    stateMachine.notifyLeaderChanged(memberId(), leaderId);

    verify(datanodeProtocolServer, times(1)).start();
    verify(safeModeManager, times(1)).refreshAndValidate();
    assertThat(stateMachine.getIsStateMachineReady()).isTrue();
    GenericTestUtils.waitFor(stateMachine::isDNServerStartRetryTerminated, 10, 2000);
  }

  @Test
  void testStopPreventsPendingRetryFromStartingDNServer() {
    stateMachine.notifyLeaderChanged(memberId(), leaderId);
    scmStopped.set(true);

    stateMachine.stopDNServerStartRetry();

    assertThat(stateMachine.isDNServerStartRetryStopped()).isTrue();
    commitIndexAvailable.set(true);
    verify(datanodeProtocolServer, after(RETRY_INTERVAL.toMillis() * 2).never()).start();
  }

  @Test
  void testStopWaitsForRunningRetry() throws Exception {
    CountDownLatch startEntered = new CountDownLatch(1);
    CountDownLatch allowStart = new CountDownLatch(1);
    doAnswer(invocation -> {
      startEntered.countDown();
      assertTrue(allowStart.await(2, TimeUnit.SECONDS));
      return null;
    }).when(datanodeProtocolServer).start();
    stateMachine.notifyLeaderChanged(memberId(), leaderId);
    commitIndexAvailable.set(true);
    assertTrue(startEntered.await(2, TimeUnit.SECONDS));

    scmStopped.set(true);
    CompletableFuture<Void> stopFuture = CompletableFuture.runAsync(stateMachine::stopDNServerStartRetry);
    assertThrows(TimeoutException.class, () -> stopFuture.get(100, TimeUnit.MILLISECONDS));

    allowStart.countDown();
    stopFuture.get(2, TimeUnit.SECONDS);
    assertThat(stateMachine.isDNServerStartRetryTerminated()).isTrue();
    verify(datanodeProtocolServer, times(1)).start();
  }

  private RaftGroupMemberId memberId() {
    return RaftGroupMemberId.valueOf(followerId, RaftGroupId.randomId());
  }

  /**
   * A finalization step that throws an UpgradeException (an IOException, not an SCMException) must
   * crash SCM rather than be returned to the Ratis client. UpgradeException skips the inner
   * catch (SCMException) and hits the outer catch (Exception) -> ExitUtils.terminate.
   */
  @Test
  public void testUpgradeExceptionDuringApplyTerminates() throws Exception {
    ExitUtils.disableSystemExit();
    try {
      SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
      ScmInvoker<?> invoker = mock(ScmInvoker.class);
      when(invoker.invokeLocal(any(), any())).thenThrow(
          new UpgradeException(UpgradeException.ResultCodes.FINALIZE_UPGRADE_ACTION_FAILED));
      SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.FINALIZE, invoker);

      // terminate throws ExitException when system exit is disabled
      assertThrows(ExitUtils.ExitException.class,
          () -> applyingStateMachine.applyTransaction(newTransaction(RequestType.FINALIZE, 1)));
    } finally {
      ExitUtils.clear();
    }
  }

  /**
   * Raft log entries written by the pre-ZDU finalization must still apply after the upgrade, for example on an SCM
   * that was down while the other SCMs finalized. They finalize up to their layout version, but not beyond it.
   */
  @Test
  public void testPreZduFinalizationEntriesFinalizeUpToTheirLayoutVersion(@TempDir Path tempDir) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(ScmConfigKeys.OZONE_SCM_DB_DIRS, tempDir.toString());
    SCMStorageConfig storage = new SCMStorageConfig(conf);
    storage.setScmId("scm");
    storage.setApparentVersion(HBASE_SUPPORT.serialize());
    storage.initialize();
    ExitUtils.disableSystemExit();
    try (ScmVersionManager versionManager =
        new ScmVersionManager(storage, mock(StorageContainerManager.class), HashMap::new)) {
      SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
      @SuppressWarnings("unchecked")
      Table<String, String> finalizationStore = mock(Table.class);
      FinalizationStateManager finalizationStateManager = new FinalizationStateManagerTestImpl.Builder()
          .setFinalizationStore(finalizationStore)
          .setTransactionBuffer(buffer)
          .setVersionManager(versionManager)
          .build();
      SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.FINALIZE,
          new FinalizationStateManagerInvoker(finalizationStateManager, mock(SCMRatisServer.class)));

      long index = 0;
      for (SCMRatisRequest request : Arrays.asList(
          finalizeRequest("addFinalizingMark"),
          finalizeRequest("finalizeLayoutFeature", WITNESSED_CONTAINER_DB_PROTO_VALUE.serialize()),
          finalizeRequest("finalizeLayoutFeature", STORAGE_SPACE_DISTRIBUTION.serialize()),
          finalizeRequest("removeFinalizingMark"),
          // Test that a commit with an older layout version does not move the apparent version backwards.
          finalizeRequest("finalizeLayoutFeature", WITNESSED_CONTAINER_DB_PROTO_VALUE.serialize()))) {
        assertThat(applyingStateMachine.applyTransaction(newTransaction(request, ++index)))
            .isCompletedWithValue(Message.EMPTY);
      }
      assertThat(versionManager.getApparentVersion()).isEqualTo(STORAGE_SPACE_DISTRIBUTION);
      assertThat(versionManager.getPersistedApparentVersion()).isEqualTo(STORAGE_SPACE_DISTRIBUTION.serialize());
      InOrder order = inOrder(buffer);
      order.verify(buffer).addToBuffer(finalizationStore, APPARENT_VERSION_KEY,
          String.valueOf(WITNESSED_CONTAINER_DB_PROTO_VALUE.serialize()));
      // Every apply will call finalize upgrade and write the resulting apparent version to the DB.
      // When an older apparent version is encountered, finalize will be a no-op, but the current apparent version is
      // still added to the buffer.
      order.verify(buffer, times(2))
          .addToBuffer(finalizationStore, APPARENT_VERSION_KEY, String.valueOf(STORAGE_SPACE_DISTRIBUTION.serialize()));

      assertThat(applyingStateMachine.applyTransaction(newTransaction(finalizeRequest("finalizeUpgrade"), ++index)))
          .isCompletedWithValue(Message.EMPTY);
      assertThat(versionManager.getApparentVersion()).isEqualTo(SOFTWARE_VERSION);

      final long unknownIndex = ++index;
      assertThrows(ExitUtils.ExitException.class,
          () -> applyingStateMachine.applyTransaction(newTransaction(finalizeRequest("unknownMethod"), unknownIndex)));

      ExitUtils.clear();
      final long unknownLayoutIndex = ++index;
      SCMRatisRequest unknownLayoutRequest =
          finalizeRequest("finalizeLayoutFeature", STORAGE_SPACE_DISTRIBUTION.serialize() + 1);
      ExitUtils.ExitException unknownLayout = assertThrows(ExitUtils.ExitException.class,
          () -> applyingStateMachine.applyTransaction(newTransaction(unknownLayoutRequest, unknownLayoutIndex)));
      // Verify that the previous cases would have failed and caught a compatibility issue if the request type or
      // layout feature was not known.
      assertThat(unknownLayout).hasMessageContaining("Unknown pre-ZDU layout version 11");
    } finally {
      ExitUtils.clear();
    }
  }

  @Test
  public void testApplyTransactionFlushesAfterRecordingTransactionInfo() throws Exception {
    SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
    SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.PIPELINE, succeedingInvoker());

    CompletableFuture<Message> result = applyingStateMachine.applyTransaction(newTransaction(RequestType.PIPELINE, 7));

    assertTrue(result.isDone() && !result.isCompletedExceptionally());
    InOrder order = inOrder(buffer);
    order.verify(buffer).beginApplyingTransaction();
    order.verify(buffer).updateLatestTrxInfo(TransactionInfo.valueOf(TermIndex.valueOf(1, 7)));
    order.verify(buffer).flushIfPendingLimitReached();
    order.verify(buffer).endApplyingTransaction();
  }

  @Test
  public void testApplyTransactionContinuesTheRequestTrace() throws Exception {
    SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
    SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.PIPELINE, succeedingInvoker());

    try (InMemorySpanCollectorForTesting spans = InMemorySpanCollectorForTesting.install("scm-state-machine-test")) {
      // Encoded under a span like SCMRatisServerImpl#submitRequest does. Ratis then applies it on its own threads,
      // which is simulated here by applying outside of the span.
      TransactionContext trx = TracingUtil.buildAndRunInSpan("submit", () -> newTransaction(RequestType.PIPELINE, 7));

      applyingStateMachine.applyTransaction(trx).get();

      spans.assertParent("SCMStateMachine.applyTransaction", "submit");
      spans.assertNotError("SCMStateMachine.applyTransaction");
    }
  }

  @Test
  public void testApplyTransactionWithoutTraceCreatesNoSpan() throws Exception {
    SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
    SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.PIPELINE, succeedingInvoker());

    try (InMemorySpanCollectorForTesting spans = InMemorySpanCollectorForTesting.install("scm-state-machine-test")) {
      applyingStateMachine.applyTransaction(newTransaction(RequestType.PIPELINE, 7)).get();

      spans.assertNoSpan("SCMStateMachine.applyTransaction");
    }
  }

  @Test
  public void testRejectedTransactionIsRecordedOnTheApplySpan() throws Exception {
    SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
    ScmInvoker<?> invoker = mock(ScmInvoker.class);
    when(invoker.invokeLocal(anyString(), any()))
        .thenThrow(new SCMException("rejected", ResultCodes.FAILED_TO_FIND_CONTAINER));
    SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.PIPELINE, invoker);

    try (InMemorySpanCollectorForTesting spans = InMemorySpanCollectorForTesting.install("scm-state-machine-test")) {
      TransactionContext trx = TracingUtil.buildAndRunInSpan("submit", () -> newTransaction(RequestType.PIPELINE, 3));

      assertTrue(applyingStateMachine.applyTransaction(trx).isCompletedExceptionally());

      spans.assertError("SCMStateMachine.applyTransaction", "rejected");
      spans.assertExceptionRecorded("SCMStateMachine.applyTransaction", SCMException.class);
    }
  }

  @Test
  public void testFlushCheckedForEveryAppliedTransaction() throws Exception {
    SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
    SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.PIPELINE, succeedingInvoker());

    for (int i = 1; i <= 5; i++) {
      applyingStateMachine.applyTransaction(newTransaction(RequestType.PIPELINE, i));
    }

    verify(buffer, times(5)).flushIfPendingLimitReached();
    verify(buffer, times(5)).endApplyingTransaction();
  }

  @Test
  public void testFlushStillCheckedWhenTransactionIsLogicallyRejected() throws Exception {
    SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
    ScmInvoker<?> invoker = mock(ScmInvoker.class);
    when(invoker.invokeLocal(anyString(), any()))
        .thenThrow(new SCMException("rejected", ResultCodes.FAILED_TO_FIND_CONTAINER));
    SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.PIPELINE, invoker);

    CompletableFuture<Message> result = applyingStateMachine.applyTransaction(newTransaction(RequestType.PIPELINE, 3));

    assertTrue(result.isCompletedExceptionally());
    InOrder order = inOrder(buffer);
    order.verify(buffer).updateLatestTrxInfo(TransactionInfo.valueOf(TermIndex.valueOf(1, 3)));
    order.verify(buffer).flushIfPendingLimitReached();
    order.verify(buffer).endApplyingTransaction();
  }

  @Test
  public void testFlushFailureTerminatesAndClosesApplyingWindow() throws Exception {
    ExitUtils.disableSystemExit();
    try {
      SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
      doThrow(new IllegalStateException("injected flush failure")).when(buffer).flushIfPendingLimitReached();
      SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.PIPELINE, succeedingInvoker());

      assertThrows(ExitUtils.ExitException.class,
          () -> applyingStateMachine.applyTransaction(newTransaction(RequestType.PIPELINE, 9)));

      verify(buffer).endApplyingTransaction();
    } finally {
      ExitUtils.clear();
    }
  }

  @Test
  public void testFlushFailureIsRecordedOnTheApplySpan() throws Exception {
    ExitUtils.disableSystemExit();
    try (InMemorySpanCollectorForTesting spans = InMemorySpanCollectorForTesting.install("scm-state-machine-test")) {
      SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
      doThrow(new IllegalStateException("injected flush failure")).when(buffer).flushIfPendingLimitReached();
      SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.PIPELINE, succeedingInvoker());
      TransactionContext trx = TracingUtil.buildAndRunInSpan("submit", () -> newTransaction(RequestType.PIPELINE, 9));

      assertThrows(ExitUtils.ExitException.class, () -> applyingStateMachine.applyTransaction(trx));

      spans.assertError("SCMStateMachine.applyTransaction", "injected flush failure");
      spans.assertExceptionRecorded("SCMStateMachine.applyTransaction", IllegalStateException.class);
    } finally {
      ExitUtils.clear();
    }
  }

  @Test
  public void testUnexpectedApplyFailureIsRecordedOnTheApplySpan() throws Exception {
    ExitUtils.disableSystemExit();
    try (InMemorySpanCollectorForTesting spans = InMemorySpanCollectorForTesting.install("scm-state-machine-test")) {
      SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
      ScmInvoker<?> invoker = mock(ScmInvoker.class);
      when(invoker.invokeLocal(anyString(), any())).thenThrow(new IllegalStateException("unexpected"));
      SCMStateMachine applyingStateMachine = newStateMachine(buffer, RequestType.PIPELINE, invoker);
      TransactionContext trx = TracingUtil.buildAndRunInSpan("submit", () -> newTransaction(RequestType.PIPELINE, 4));

      assertThrows(ExitUtils.ExitException.class, () -> applyingStateMachine.applyTransaction(trx));

      spans.assertError("SCMStateMachine.applyTransaction", "unexpected");
      spans.assertExceptionRecorded("SCMStateMachine.applyTransaction", IllegalStateException.class);
    } finally {
      ExitUtils.clear();
    }
  }

  @Test
  public void testDeletedBlockSummaryReloadedOnLeaderReady() throws Exception {
    SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
    DeletedBlockLogImpl deletedBlockLog = mock(DeletedBlockLogImpl.class);
    NodeDecommissionManager decommissionManager = mock(NodeDecommissionManager.class);
    SCMContext scmContext = mock(SCMContext.class);
    SCMStateMachine leaderStateMachine =
        newLeaderStateMachine(buffer, deletedBlockLog, decommissionManager, scmContext);

    leaderStateMachine.notifyLeaderChanged(memberId(), followerId);

    verify(deletedBlockLog).onBecomeLeader();
    verify(decommissionManager).onBecomeLeader();
    verify(deletedBlockLog, never()).onLeaderReady();
    verify(buffer, never()).flush();

    leaderStateMachine.notifyLeaderReady();

    InOrder order = inOrder(buffer, deletedBlockLog, scmContext);
    order.verify(buffer).flush();
    order.verify(deletedBlockLog).onLeaderReady();
    order.verify(scmContext).setLeaderReady();
  }

  @Test
  public void testFlushFailureOnLeaderReadyTerminates() throws Exception {
    ExitUtils.disableSystemExit();
    try {
      SCMHADBTransactionBuffer buffer = mock(SCMHADBTransactionBuffer.class);
      DeletedBlockLogImpl deletedBlockLog = mock(DeletedBlockLogImpl.class);
      SCMContext scmContext = mock(SCMContext.class);
      doThrow(new RocksDatabaseException("injected flush failure")).when(buffer).flush();
      SCMStateMachine leaderStateMachine =
          newLeaderStateMachine(buffer, deletedBlockLog, mock(NodeDecommissionManager.class), scmContext);

      assertThrows(ExitUtils.ExitException.class, leaderStateMachine::notifyLeaderReady);

      verify(deletedBlockLog, never()).onLeaderReady();
      verify(scmContext, never()).setLeaderReady();
    } finally {
      ExitUtils.clear();
    }
  }

  private SCMStateMachine newLeaderStateMachine(SCMHADBTransactionBuffer buffer, DeletedBlockLogImpl deletedBlockLog,
      NodeDecommissionManager decommissionManager, SCMContext scmContext) {
    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMHAManager haManager = mock(SCMHAManager.class);
    SCMRatisServer ratisServer = mock(SCMRatisServer.class);
    RaftServer.Division division = mock(RaftServer.Division.class);
    DivisionInfo divisionInfo = mock(DivisionInfo.class);
    BlockManager blockManager = mock(BlockManager.class);
    when(scm.getMetrics()).thenReturn(mock(SCMMetrics.class));
    when(scm.getScmContext()).thenReturn(scmContext);
    when(scm.getSCMServiceManager()).thenReturn(mock(SCMServiceManager.class));
    when(scm.getScmHAManager()).thenReturn(haManager);
    when(haManager.getRatisServer()).thenReturn(ratisServer);
    when(ratisServer.getDivision()).thenReturn(division);
    when(division.getInfo()).thenReturn(divisionInfo);
    when(scm.getSequenceIdGen()).thenReturn(mock(SequenceIdGenerator.class));
    when(scm.getDatanodeProtocolServer()).thenReturn(datanodeProtocolServer);
    when(scm.getScmSafeModeManager()).thenReturn(safeModeManager);
    when(scm.getScmBlockManager()).thenReturn(blockManager);
    when(blockManager.getDeletedBlockLog()).thenReturn(deletedBlockLog);
    when(scm.getScmDecommissionManager()).thenReturn(decommissionManager);
    when(buffer.getLatestTrxInfo()).thenReturn(TransactionInfo.valueOf(TermIndex.valueOf(0, 0)));
    return new SCMStateMachine(scm, buffer);
  }

  private static TransactionContext newTransaction(RequestType type, long index) throws Exception {
    // The operation name is only used by ScmInvoker#invokeLocal to pick a method to call. The invokers
    // here are mocked and stubbed for any operation, so any non-empty name works.
    return newTransaction(SCMRatisRequest.of(type, "op", new Class<?>[0]), index);
  }

  private static SCMRatisRequest finalizeRequest(String operation, Integer... layoutVersions) {
    Class<?>[] parameterTypes = new Class<?>[layoutVersions.length];
    Arrays.fill(parameterTypes, Integer.class);
    return SCMRatisRequest.of(RequestType.FINALIZE, operation, parameterTypes, (Object[]) layoutVersions);
  }

  private static TransactionContext newTransaction(SCMRatisRequest request, long index) throws Exception {
    StateMachineLogEntryProto smLogEntry = StateMachineLogEntryProto.newBuilder()
        .setLogData(request.encode().getContent())
        .build();
    LogEntryProto logEntry = LogEntryProto.newBuilder()
        .setTerm(1)
        .setIndex(index)
        .setStateMachineLogEntry(smLogEntry)
        .build();
    TransactionContext trx = mock(TransactionContext.class);
    when(trx.getStateMachineLogEntry()).thenReturn(smLogEntry);
    when(trx.getLogEntry()).thenReturn(logEntry);
    return trx;
  }

  private static SCMStateMachine newStateMachine(SCMHADBTransactionBuffer buffer, RequestType type,
      ScmInvoker<?> invoker) {
    StorageContainerManager scm = mock(StorageContainerManager.class);
    when(scm.getMetrics()).thenReturn(mock(SCMMetrics.class));
    SCMContext context = mock(SCMContext.class);
    when(context.isLeader()).thenReturn(true);
    when(scm.getScmContext()).thenReturn(context);
    when(scm.getDatanodeProtocolServer()).thenReturn(mock(SCMDatanodeProtocolServer.class));
    when(scm.getScmSafeModeManager()).thenReturn(mock(SCMSafeModeManager.class));
    when(buffer.getLatestTrxInfo()).thenReturn(TransactionInfo.valueOf(TermIndex.valueOf(0, 0)));
    SCMStateMachine stateMachine = new SCMStateMachine(scm, buffer);
    stateMachine.registerInvoker(type, invoker);
    return stateMachine;
  }

  private static ScmInvoker<?> succeedingInvoker() throws Exception {
    ScmInvoker<?> invoker = mock(ScmInvoker.class);
    when(invoker.invokeLocal(anyString(), any())).thenReturn(Message.EMPTY);
    return invoker;
  }
}
