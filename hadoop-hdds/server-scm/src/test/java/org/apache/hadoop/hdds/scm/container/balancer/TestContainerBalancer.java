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

package org.apache.hadoop.hdds.scm.container.balancer;

import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_NODE_REPORT_INTERVAL;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState.IN_SERVICE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeState.HEALTHY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ContainerBalancerConfigurationProto;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.ContainerNotFoundException;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMServiceManager;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceStateManager;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceStateManagerImpl;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.states.NodeNotFoundException;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/**
 * Tests for {@link ContainerBalancer}.
 */
public class TestContainerBalancer {
  private static final Logger LOG =
      LoggerFactory.getLogger(TestContainerBalancer.class);

  private ContainerBalancer containerBalancer;
  private StatefulServiceStateManager serviceStateManager;
  private StorageContainerManager scm;
  private NodeManager nodeManager;
  private ContainerBalancerConfiguration balancerConfiguration;
  private Map<String, ByteString> serviceToConfigMap = new HashMap<>();
  private OzoneConfiguration conf;

  /**
   * Sets up configuration values and creates a mock cluster.
   */
  @BeforeEach
  public void setup() throws IOException, NodeNotFoundException,
      TimeoutException {
    conf = new OzoneConfiguration();
    conf.setTimeDuration(HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT,
        5, TimeUnit.SECONDS);
    conf.setTimeDuration(HDDS_NODE_REPORT_INTERVAL, 2, TimeUnit.SECONDS);
    scm = mock(StorageContainerManager.class);
    serviceStateManager = mock(StatefulServiceStateManagerImpl.class);
    balancerConfiguration =
        conf.getObject(ContainerBalancerConfiguration.class);
    balancerConfiguration.setThreshold(10);
    balancerConfiguration.setIterations(10);
    // Note: this will make container balancer task to wait for running
    // for 6 sec as default and ensure below test case have sufficient
    // time to verify, and interrupt when stop.
    balancerConfiguration.setTriggerDuEnable(true);
    conf.setFromObject(balancerConfiguration);
    GenericTestUtils.setLogLevel(ContainerBalancer.class, Level.DEBUG);

    when(scm.getScmNodeManager()).thenReturn(mock(NodeManager.class));
    nodeManager = scm.getScmNodeManager();
    List<DatanodeInfo> eligibleDatanodes = createEligibleDatanodes(10);
    when(nodeManager.getNodes(IN_SERVICE, HEALTHY)).thenReturn(eligibleDatanodes);
    when(scm.getScmContext()).thenReturn(SCMContext.emptyContext());
    when(scm.getConfiguration()).thenReturn(conf);
    when(scm.getStatefulServiceStateManager()).thenReturn(serviceStateManager);
    when(scm.getSCMServiceManager()).thenReturn(mock(SCMServiceManager.class));
    when(scm.getMoveManager()).thenReturn(mock(MoveManager.class));

    /*
    When StatefulServiceStateManager#saveConfiguration is called, save to
    in-memory serviceToConfigMap and read from same.
     */
    doAnswer(i -> {
      serviceToConfigMap.put(i.getArgument(0, String.class), i.getArgument(1,
          ByteString.class));
      return null;
    }).when(serviceStateManager).saveConfiguration(
        any(String.class),
        any(ByteString.class));
    when(serviceStateManager.readConfiguration(anyString())).thenAnswer(
        i -> serviceToConfigMap.get(i.getArgument(0, String.class)));

    containerBalancer = new ContainerBalancer(scm);
  }

  @Test
  public void testShouldRun() throws Exception {
    boolean doRun = containerBalancer.shouldRun();
    assertFalse(doRun);
    containerBalancer.saveConfiguration(balancerConfiguration, true, 0);
    doRun = containerBalancer.shouldRun();
    assertTrue(doRun);
    containerBalancer.saveConfiguration(balancerConfiguration, false, 0);
    doRun = containerBalancer.shouldRun();
    assertFalse(doRun);
  }

  @Test
  public void testStartBalancerStop() throws Exception {
    //stop should not throw an exception as it is idempotent
    assertDoesNotThrow(() -> containerBalancer.stopBalancer());
    startBalancer(balancerConfiguration);
    assertThrows(IllegalContainerBalancerStateException.class,
        () -> containerBalancer.startBalancer(balancerConfiguration),
        "Exception should be thrown when startBalancer again");

    assertThrows(IllegalContainerBalancerStateException.class,
        () -> containerBalancer.start(),
        "Exception should be thrown when start again");

    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());

    stopBalancer();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    // If the balancer is already stopped, the stop command should do nothing
    // and return successfully as stopBalancer is idempotent
    assertDoesNotThrow(() -> containerBalancer.stopBalancer());
  }

  /**
   * The task's progress save after a completed iteration must not overwrite the shouldRun=false that
   * stopBalancer persists, otherwise the next failover or restart starts the stopped balancer again.
   */
  @Test
  public void testStopBalancerNotUndoneByProgressSave() throws Exception {
    MockedSCM mockedScm = new MockedSCM(new MockCluster(20, OzoneConsts.GB));
    ContainerBalancerConfiguration config = new ContainerBalancerConfigBuilder(mockedScm.getNodeCount()).build();
    config.setIterations(10);
    config.setTriggerDuEnable(false);
    mockedScm.init(config, new OzoneConfiguration());
    StorageContainerManager mockedScmServer = mockedScm.getStorageContainerManager();

    AtomicReference<Exception> stopFailure = new AtomicReference<>();
    Thread stopper = new Thread(() -> {
      try {
        containerBalancer.stopBalancer();
      } catch (Exception e) {
        stopFailure.set(e);
      }
    });
    
    // Hold the task's first progress save until the stop has saved shouldRun=false or waits for the task.
    CountDownLatch progressSaveStarted = new CountDownLatch(1);
    AtomicBoolean stopSaved = new AtomicBoolean();
    StatefulServiceStateManager stateManager = mock(StatefulServiceStateManagerImpl.class);
    doAnswer(i -> {
      ByteString value = i.getArgument(1, ByteString.class);
      if (ContainerBalancerConfigurationProto.parseFrom(value).getNextIterationIndex() == 1) {
        progressSaveStarted.countDown();
        GenericTestUtils.waitFor(() -> stopSaved.get() || stopper.getState() == Thread.State.BLOCKED, 1, 10_000);
      }
      serviceToConfigMap.put(i.getArgument(0, String.class), value);
      if (Thread.currentThread() == stopper) {
        stopSaved.set(true);
      }
      return null;
    }).when(stateManager).saveConfiguration(anyString(), any(ByteString.class));
    when(stateManager.readConfiguration(anyString())).thenAnswer(
        i -> serviceToConfigMap.get(i.getArgument(0, String.class)));
    when(mockedScmServer.getStatefulServiceStateManager()).thenReturn(stateManager);
    containerBalancer = new ContainerBalancer(mockedScmServer);

    containerBalancer.startBalancer(config);
    assertThat(progressSaveStarted.await(60, TimeUnit.SECONDS)).isTrue();
    stopper.start();
    stopper.join(60_000);

    assertThat(stopFailure.get()).isNull();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());
    assertThat(containerBalancer.shouldRun()).as("persisted shouldRun after stopBalancer").isFalse();
  }

  @Test
  public void testStopBalancerStopsTaskWhenSaveFails() throws Exception {
    startBalancer(balancerConfiguration);
    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());
    doThrow(new IOException("injected")).when(serviceStateManager)
        .saveConfiguration(anyString(), any(ByteString.class));

    IOException e = assertThrows(IOException.class, () -> containerBalancer.stopBalancer());
    assertThat(e).hasMessage("injected");
    assertNotSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());
  }

  @Test
  public void testStartStopSCMCalls() throws Exception {
    containerBalancer.saveConfiguration(balancerConfiguration, true, 0);
    containerBalancer.start();
    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());
    containerBalancer.notifyStatusChanged();

    assertThrows(IllegalContainerBalancerStateException.class,
        () -> containerBalancer.start(),
        "Exception should be thrown when start again");

    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());

    containerBalancer.stop();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());
    containerBalancer.saveConfiguration(balancerConfiguration, false, 0);
  }

  @Test
  public void testNotifyStateChangeStopStart() throws Exception {
    containerBalancer.startBalancer(balancerConfiguration);

    scm.getScmContext().updateLeaderAndTerm(false, 1);
    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());
    containerBalancer.notifyStatusChanged();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());
    scm.getScmContext().updateLeaderAndTerm(true, 2);
    scm.getScmContext().setLeaderReady();
    containerBalancer.notifyStatusChanged();
    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());

    containerBalancer.stop();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());
  }

  /**
   * This tests that ContainerBalancer rejects certain invalid configurations
   * while starting. It should fail to start in some cases.
   */
  @Test
  public void testValidationOfConfigurations() {
    conf = new OzoneConfiguration();

    conf.setTimeDuration(
        "hdds.container.balancer.move.replication.timeout", 60,
        TimeUnit.MINUTES);

    conf.setTimeDuration("hdds.container.balancer.move.timeout", 59,
        TimeUnit.MINUTES);

    balancerConfiguration =
        conf.getObject(ContainerBalancerConfiguration.class);
    assertThrowsExactly(
        InvalidContainerBalancerConfigurationException.class,
        () -> containerBalancer.startBalancer(balancerConfiguration),
        "hdds.container.balancer.move.replication.timeout should " +
            "be less than hdds.container.balancer.move.timeout.");
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    conf.setTimeDuration("hdds.container.balancer.move.timeout", 60,
        TimeUnit.MINUTES);
    conf.setTimeDuration(
        "hdds.container.balancer.move.replication.timeout", 50,
        TimeUnit.MINUTES);

    balancerConfiguration =
        conf.getObject(ContainerBalancerConfiguration.class);
    InvalidContainerBalancerConfigurationException ex =
        assertThrowsExactly(
            InvalidContainerBalancerConfigurationException.class,
            () -> containerBalancer.startBalancer(balancerConfiguration),
            "(hdds.container.balancer.move.timeout - hdds.container.balancer.move.replication.timeout " +
                "- hdds.scm.replication.event.timeout.datanode.offset) should be greater than or equal to 9 minutes.");
    assertTrue(ex.getMessage().contains("should be greater than or equal to 540000ms or 9 minutes"),
        "Exception message should contain 'should be greater than or equal to 540000ms or 9 minutes'");
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());
  }

  /**
   * Tests that ContainerBalancerTask starts with a delay of
   * "hdds.scm.wait.time.after.safemode.exit" when ContainerBalancer receives
   * status change notification in
   * {@link ContainerBalancer#notifyStatusChanged()}.
   */
  @Test
  public void testDelayedStartOnSCMStatusChange()
      throws IllegalContainerBalancerStateException, IOException,
      InvalidContainerBalancerConfigurationException, TimeoutException,
      InterruptedException {
    long delayDuration = conf.getTimeDuration(
        HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT, 10, TimeUnit.SECONDS);
    balancerConfiguration =
        conf.getObject(ContainerBalancerConfiguration.class);

    // Start the ContainerBalancer service.
    containerBalancer.startBalancer(balancerConfiguration);
    GenericTestUtils.waitFor(() -> containerBalancer.isBalancerRunning(), 1,
        20);
    assertTrue(containerBalancer.isBalancerRunning());

    // Balancer should stop the current balancing thread when it receives a
    // status change notification
    scm.getScmContext().updateLeaderAndTerm(false, 1);
    containerBalancer.notifyStatusChanged();
    assertFalse(containerBalancer.isBalancerRunning());

    LogCapturer logCapturer = LogCapturer.captureLogs(ContainerBalancerTask.class);
    String expectedLog = "ContainerBalancer will sleep for " + delayDuration +
        " seconds before starting balancing.";
    /*
     Send a status change notification again and check whether balancer
     starts balancing. We're actually just checking for the expected log
     line here.
     */
    scm.getScmContext().updateLeaderAndTerm(true, 2);
    scm.getScmContext().setLeaderReady();
    containerBalancer.notifyStatusChanged();
    assertTrue(containerBalancer.isBalancerRunning());
    Thread balancingThread = containerBalancer.getCurrentBalancingThread();
    GenericTestUtils.waitFor(
        () -> balancingThread.getState() == Thread.State.TIMED_WAITING, 2, 20);
    assertThat(logCapturer.getOutput()).contains(expectedLog);
    stopBalancer();
    assertThat(logCapturer.getOutput()).contains("Container Balancer was interrupted during the delayed start.");
    assertThat(logCapturer.getOutput()).doesNotContain("Container Balancer is stopped abnormally");

    ContainerBalancerStatusInfo statusInfo = containerBalancer.getBalancerStatusInfo();
    assertNotNull(statusInfo);
    assertEquals(ContainerBalancerStopReason.USER_REQUESTED.name(), statusInfo.getStopReason());
    assertEquals(ContainerBalancerStopReason.USER_REQUESTED.getMessage(), statusInfo.getStopMessage());
  }

  @Test
  public void testGetBalancerStatusInfo() throws Exception {
    startBalancer(balancerConfiguration);
    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());

    // Assert the configuration fields that were explicitly set
    ContainerBalancerStatusInfo status = containerBalancer.getBalancerStatusInfo();
    assertEquals(balancerConfiguration.getThreshold(),
        Double.parseDouble(status.getConfiguration().getUtilizationThreshold()));
    assertEquals(balancerConfiguration.getIterations(), status.getConfiguration().getIterations());
    assertEquals(balancerConfiguration.getTriggerDuEnable(), status.getConfiguration().getTriggerDuBeforeMoveEnable());

    stopBalancer();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());
  }

  @Test
  public void testStartBalancerWithInvalidNodes() throws Exception {
    String validHost = "1.2.3.4";
    String invalidHost = "invalid-host-name";

    when(nodeManager.getNodesByAddress(invalidHost)).thenReturn(Collections.emptyList());
    when(nodeManager.getNodesByAddress(validHost)).thenReturn(Collections.singletonList(mock(DatanodeDetails.class)));

    // Test invalid includeNodes
    balancerConfiguration.setIncludeNodes(invalidHost);
    InvalidContainerBalancerConfigurationException ex =
        assertThrows(InvalidContainerBalancerConfigurationException.class,
            () -> containerBalancer.startBalancer(balancerConfiguration));
    assertThat(ex.getMessage()).contains(invalidHost);
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    // Test invalid excludeNodes
    balancerConfiguration.setIncludeNodes("");
    balancerConfiguration.setExcludeNodes(invalidHost);
    ex = assertThrows(InvalidContainerBalancerConfigurationException.class,
        () -> containerBalancer.startBalancer(balancerConfiguration));
    assertThat(ex.getMessage()).contains(invalidHost);
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    // Test a valid case
    balancerConfiguration.setExcludeNodes("");
    balancerConfiguration.setIncludeNodes("");
    assertDoesNotThrow(() -> startBalancer(balancerConfiguration));
    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());

    stopBalancer();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());
  }

  @Test
  public void testGetBalancerStatusInfoAfterUserStop() throws Exception {
    balancerConfiguration.setIterations(10);
    balancerConfiguration.setTriggerDuEnable(true);
    conf.setFromObject(balancerConfiguration);

    startBalancer(balancerConfiguration);
    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());

    stopBalancer();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    ContainerBalancerStatusInfo statusInfo = containerBalancer.getBalancerStatusInfo();
    assertNotNull(statusInfo);
    assertEquals(ContainerBalancerStopReason.USER_REQUESTED.name(),
        statusInfo.getStopReason());
    assertEquals(ContainerBalancerStopReason.USER_REQUESTED.getMessage(),
        statusInfo.getStopMessage());
    assertNotNull(statusInfo.getStoppedAt());
    assertFalse(statusInfo.getConfiguration().getShouldRun());
    assertFalse(containerBalancer.isBalancerRunning());
  }

  @Test
  public void testGetBalancerStatusInfoAfterScmStop() throws Exception {
    balancerConfiguration.setIterations(10);
    balancerConfiguration.setTriggerDuEnable(true);
    conf.setFromObject(balancerConfiguration);

    startBalancer(balancerConfiguration);
    containerBalancer.stop();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    ContainerBalancerStatusInfo statusInfo = containerBalancer.getBalancerStatusInfo();
    assertNotNull(statusInfo);
    assertEquals(ContainerBalancerStopReason.SCM_STATE_CHANGE.name(),
        statusInfo.getStopReason());
    assertEquals(ContainerBalancerStopReason.SCM_STATE_CHANGE.getMessage(),
        statusInfo.getStopMessage());
    assertNotNull(statusInfo.getStoppedAt());
  }

  /**
   * Tests new startup validation for conflicting include/exclude lists.
   */
  @Test
  public void testRejectConflictingIncludeExcludeLists() throws Exception {
    when(nodeManager.getNodesByAddress("dn0"))
        .thenReturn(Collections.singletonList(mock(DatanodeDetails.class)));
    when(nodeManager.getNodesByAddress("dn1"))
        .thenReturn(Collections.singletonList(mock(DatanodeDetails.class)));
    balancerConfiguration.setIncludeNodes("dn0,dn1");
    balancerConfiguration.setExcludeNodes("dn0,dn1");

    InvalidContainerBalancerConfigurationException ex =
        assertThrows(InvalidContainerBalancerConfigurationException.class,
            () -> containerBalancer.startBalancer(balancerConfiguration));
    assertThat(ex.getMessage()).contains(
        "include-datanodes is a subset of exclude-datanodes");
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    balancerConfiguration.setIncludeNodes("");
    balancerConfiguration.setExcludeNodes("");
    balancerConfiguration.setIncludeContainers("1, 2");
    balancerConfiguration.setExcludeContainers("1,2,3");
    ex = assertThrows(InvalidContainerBalancerConfigurationException.class,
        () -> containerBalancer.startBalancer(balancerConfiguration));
    assertThat(ex.getMessage()).contains(
        "include-containers is a subset of exclude-containers");
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());
  }

  /**
   * Tests new startup validation for include-containers, datanode pool, and
   * size limits.
   */
  @Test
  public void testRejectInvalidStartupConfiguration() throws Exception {
    ContainerManager containerManager = mock(ContainerManager.class);
    when(scm.getContainerManager()).thenReturn(containerManager);
    when(containerManager.getContainer(any(ContainerID.class)))
        .thenThrow(new ContainerNotFoundException(ContainerID.valueOf(1)));

    balancerConfiguration.setIncludeContainers("1");
    InvalidContainerBalancerConfigurationException ex =
        assertThrows(InvalidContainerBalancerConfigurationException.class,
            () -> containerBalancer.startBalancer(balancerConfiguration));
    assertThat(ex.getMessage()).contains("do not exist in SCM");
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    balancerConfiguration.setIncludeContainers("");
    List<DatanodeInfo> fiveDatanodes = createEligibleDatanodes(5);
    when(nodeManager.getNodes(IN_SERVICE, HEALTHY)).thenReturn(fiveDatanodes);
    balancerConfiguration.setMaxDatanodesPercentageToInvolvePerIteration(20);
    ex = assertThrows(InvalidContainerBalancerConfigurationException.class,
        () -> containerBalancer.startBalancer(balancerConfiguration));
    assertThat(ex.getMessage()).contains("at least 2 are required for a source and target datanode pair.");
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    balancerConfiguration.setMaxSizeToMovePerIteration(100 * OzoneConsts.GB);
    balancerConfiguration.setMaxSizeEnteringTarget(200 * OzoneConsts.GB);
    ex = assertThrows(InvalidContainerBalancerConfigurationException.class,
        () -> containerBalancer.startBalancer(balancerConfiguration));
    assertThat(ex.getMessage()).contains(
        "hdds.container.balancer.size.entering.target.max should be less than or "
            + "equal to hdds.container.balancer.size.moved.max.per.iteration");
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    balancerConfiguration.setMaxSizeEnteringTarget(100 * OzoneConsts.GB);
    balancerConfiguration.setMaxSizeLeavingSource(200 * OzoneConsts.GB);
    ex = assertThrows(InvalidContainerBalancerConfigurationException.class,
        () -> containerBalancer.startBalancer(balancerConfiguration));
    assertThat(ex.getMessage()).contains(
        "hdds.container.balancer.size.leaving.source.max should be less than or "
            + "equal to hdds.container.balancer.size.moved.max.per.iteration");
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());
  }

  /**
   * Container Balancer runs iterations continuously with only a short wait in
   * between, so the default balancing interval is 3 minutes.
   */
  @Test
  public void testDefaultBalancingIntervalIsThreeMinutes() {
    ContainerBalancerConfiguration defaultConfig =
        new OzoneConfiguration().getObject(ContainerBalancerConfiguration.class);
    assertEquals(3, defaultConfig.getBalancingInterval().toMinutes());
  }

  /**
   * The freshness bound for the balancing interval is the node report interval
   * and not the hourly du refresh period. The
   * default 3m interval is above a typical 1m node report interval.
   */
  @Test
  public void testBalancingIntervalNodeReportFreshnessBoundary() {
    long nodeReportIntervalMs = TimeUnit.MINUTES.toMillis(1);
    // Below the node report interval -> too short.
    assertTrue(ContainerBalancer.isBalancingIntervalBelowNodeReportInterval(
        TimeUnit.SECONDS.toMillis(30), nodeReportIntervalMs));
    // The default 3m interval is above the node report interval -> acceptable.
    assertFalse(ContainerBalancer.isBalancingIntervalBelowNodeReportInterval(
        TimeUnit.MINUTES.toMillis(3), nodeReportIntervalMs));
  }

  /**
   * Verifies that a start request rejected during validation does not update startedAt of last run.
   * Prevents startedAt from advancing past stoppedAt, which previously caused a negative duration and CLI status crash.
   */
  @Test
  public void testRejectedStartDoesNotModifyStartedAt() throws Exception {
    // The test first starts and immediately stops the balancer normally. This creates a realistic "previous state"
    // in system memory and later trigger a bad request and verify that startedAt remains identical to startedAtBefore,
    // rather than being wrongly overwritten with "now", which would make startedAt come after stoppedAt which resulted
    // in a negative balancing duration.
    startBalancer(balancerConfiguration);
    assertSame(ContainerBalancerTask.Status.RUNNING, containerBalancer.getBalancerStatus());
    stopBalancer();
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    ContainerBalancerStatusInfo before = containerBalancer.getBalancerStatusInfo();
    assertNotNull(before);
    OffsetDateTime startedAtBefore = before.getStartedAt();
    OffsetDateTime stoppedAt = before.getStoppedAt();
    assertNotNull(startedAtBefore);
    assertNotNull(stoppedAt);

    // Pause so that system time advances before the second start attempt so a timestamp overwrite becomes measurable.
    Thread.sleep(20);

    // A start that is rejected during validation. Here we used an invalid config, this is just one of many rejection
    // paths (safe mode, non-leader SCM, already running, etc.).

    balancerConfiguration.setMoveReplicationTimeout(TimeUnit.MINUTES.toMillis(60));
    balancerConfiguration.setMoveTimeout(TimeUnit.MINUTES.toMillis(59));
    assertThrows(InvalidContainerBalancerConfigurationException.class,
        () -> containerBalancer.startBalancer(balancerConfiguration));

    // The rejected start must leave the balancer STOPPED.
    assertSame(ContainerBalancerTask.Status.STOPPED, containerBalancer.getBalancerStatus());

    ContainerBalancerStatusInfo after = containerBalancer.getBalancerStatusInfo();
    assertNotNull(after);

    // startedAt must still equal the previous run's start time, a rejected start must not reset it.
    assertEquals(startedAtBefore, after.getStartedAt(),
        "Rejected start reset startedAt to 'now' (set before validation), replacing the previous run's start time");

    // startedAt must never be after stoppedAt. Violating this is
    // what produced the negative duration and the status --verbose crash.
    assertFalse(after.getStartedAt().isAfter(stoppedAt),
        "startedAt ended up after stoppedAt -> negative balancing duration that crashes 'status --verbose'");
  }

  private static List<DatanodeInfo> createEligibleDatanodes(int count) {
    List<DatanodeInfo> datanodes = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      DatanodeInfo datanode = mock(DatanodeInfo.class);
      when(datanode.getHostName()).thenReturn("dn" + i);
      when(datanode.getIpAddress()).thenReturn("10.0.0." + i);
      datanodes.add(datanode);
    }
    return datanodes;
  }

  private void startBalancer(ContainerBalancerConfiguration config)
      throws IllegalContainerBalancerStateException, IOException,
      InvalidContainerBalancerConfigurationException, TimeoutException {
    containerBalancer.startBalancer(config);
  }

  private void stopBalancer() {
    try {
      if (containerBalancer.isBalancerRunning()) {
        containerBalancer.stopBalancer();
      }
    } catch (IOException | IllegalContainerBalancerStateException e) {
      LOG.warn("Failed to stop balancer", e);
    }
  }
}
