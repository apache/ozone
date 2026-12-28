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

package org.apache.hadoop.hdds.scm.server;

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.CLOSED;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_READONLY_ADMINISTRATORS;
import static org.apache.hadoop.ozone.upgrade.UpgradeFinalization.Status.ALREADY_FINALIZED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.PrivilegedExceptionAction;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import org.apache.hadoop.hdds.HDDSVersion;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.ReconfigurationHandler;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DecommissionScmRequestProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DecommissionScmResponseProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManagerImpl;
import org.apache.hadoop.hdds.scm.container.ContainerNotFoundException;
import org.apache.hadoop.hdds.scm.container.SimplifiedContainerHealthStateForReporting;
import org.apache.hadoop.hdds.scm.container.export.ContainerExportManager;
import org.apache.hadoop.hdds.scm.container.export.ExportJob;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.NonRetriableException;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMHAManager;
import org.apache.hadoop.hdds.scm.ha.SCMHAManagerStub;
import org.apache.hadoop.hdds.scm.ha.SCMNodeDetails;
import org.apache.hadoop.hdds.scm.ha.SCMRatisServer;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.scm.pipeline.PipelineManager;
import org.apache.hadoop.hdds.scm.protocol.StorageContainerLocationProtocolServerSideTranslatorPB;
import org.apache.hadoop.hdds.scm.safemode.SCMSafeModeManager;
import org.apache.hadoop.hdds.scm.server.upgrade.FinalizationManager;
import org.apache.hadoop.hdds.scm.server.upgrade.ScmVersionManager;
import org.apache.hadoop.hdds.utils.ProtocolMessageMetrics;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.container.common.SCMTestUtils;
import org.apache.hadoop.ozone.upgrade.UpgradeFinalization.StatusAndMessages;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.Token;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit tests to validate the SCMClientProtocolServer
 * servicing commands from the scm client.
 */
public class TestSCMClientProtocolServer {
  private static SCMClientProtocolServer server;
  private static StorageContainerManager scm;
  private static StorageContainerLocationProtocolServerSideTranslatorPB service;
  private static SCMSafeModeManager mockSafeModeManager;
  
  @BeforeAll
  static void setUp(@TempDir File testDir) throws Exception {
    OzoneConfiguration config = SCMTestUtils.getConf(testDir);

    mockSafeModeManager = mock(SCMSafeModeManager.class);

    SCMConfigurator configurator = new SCMConfigurator();
    configurator.setSCMHAManager(SCMHAManagerStub.getInstance(true));
    configurator.setScmContext(SCMContext.emptyContext());
    configurator.setScmSafeModeManager(mockSafeModeManager);
    config.set(OZONE_READONLY_ADMINISTRATORS, "testUser");
    scm = HddsTestUtils.getScm(config, configurator);
    scm.start();

    server = scm.getClientProtocolServer();
    service = new StorageContainerLocationProtocolServerSideTranslatorPB(server,
        scm, mock(ProtocolMessageMetrics.class));
  }

  @BeforeEach
  void setUp() {
    when(mockSafeModeManager.getInSafeMode()).thenReturn(false);
  }

  @Test
  void testGetDatanodeUsageInfoForUnknownUuid() {
    String uuid = DatanodeID.randomID().toString();

    assertThatThrownBy(() -> server.getDatanodeUsageInfo("", uuid, ClientVersion.CURRENT))
        .isInstanceOf(NonRetriableException.class)
        .hasMessage("Datanode " + uuid + " not found");
  }

  @Test
  void testGetDatanodeUsageInfoWithoutAddressOrUuid() {
    assertThatThrownBy(() -> server.getDatanodeUsageInfo("", "", ClientVersion.CURRENT))
        .isInstanceOf(NonRetriableException.class)
        .hasMessage("Could not get datanode with the specified parameters.");
  }

  @AfterAll
  public static void tearDown() throws Exception {
    if (scm != null) {
      scm.stop();
      scm.join();
    }
  }

  /**
   * Tests decommissioning of scm.
   */
  @Test
  public void testScmDecommissionRemoveScmErrors() throws Exception {
    String scmId = scm.getScmId();
    String err = "Cannot remove current leader.";

    DecommissionScmRequestProto request =
        DecommissionScmRequestProto.newBuilder()
            .setScmId(scmId)
            .build();

    DecommissionScmResponseProto resp =
        service.decommissionScm(request);

    // should have optional error message set in response
    assertTrue(resp.hasErrorMsg());
    assertEquals(err, resp.getErrorMsg());
  }

  @Test
  public void testReadOnlyAdmins() throws IOException {
    UserGroupInformation testUser = UserGroupInformation.
        createUserForTesting("testUser", new String[] {"testGroup"});

    try {
      // read operator
      server.getScm().checkAdminAccess(testUser, true);
      // write operator
      assertThrows(AccessControlException.class,
          () -> server.getScm().checkAdminAccess(testUser, false));
    } finally {
      UserGroupInformation.reset();
    }
  }

  @Test
  public void testGetContainerTokenRequiresFullAdmin() throws Exception {
    ContainerID containerID = ContainerID.valueOf(1L);
    UserGroupInformation readOnlyAdmin =
        UserGroupInformation.createUserForTesting("testUser", new String[] {"testGroup"});

    try {
      // the SCM starter user is a full admin
      assertThat(server.getContainerToken(containerID)).isNotNull();
      assertThatThrownBy(() -> readOnlyAdmin.doAs(
          (PrivilegedExceptionAction<Token<?>>) () -> server.getContainerToken(containerID)))
          .isInstanceOf(AccessControlException.class)
          .hasMessageContaining("SCM superuser privilege is required");
    } finally {
      UserGroupInformation.reset();
    }
  }

  /**
   * Tests listContainer of scm.
   */
  @Test
  public void testScmListContainer() throws Exception {
    SCMClientProtocolServer scmServer =
        new SCMClientProtocolServer(new OzoneConfiguration(),
            mockStorageContainerManager(), mock(ReconfigurationHandler.class));
    try {
      assertEquals(10, scmServer.listContainer(1, 10,
          null, HddsProtos.ReplicationType.RATIS, null).getContainerInfoList().size());
      // Test call from a legacy client, which uses a different method of listContainer
      assertEquals(10, scmServer.listContainer(1, 10, null,
          HddsProtos.ReplicationFactor.THREE).getContainerInfoList().size());
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testGetExistingContainersInBatchWithoutPipelines() throws Exception {
    StorageContainerManager mockScm = mockStorageContainerManager();
    PipelineManager pipelineManager = mock(PipelineManager.class);
    when(mockScm.getPipelineManager()).thenReturn(pipelineManager);
    ContainerInfo info = newContainerInfoForTest();
    info.setSuppressed(true);
    when(mockScm.getContainerManager().getContainer(ContainerID.valueOf(1))).thenReturn(info);
    when(mockScm.getContainerManager().getContainer(ContainerID.valueOf(2)))
        .thenThrow(new ContainerNotFoundException(ContainerID.valueOf(2)));
    SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockScm, mock(ReconfigurationHandler.class));
    try {
      assertEquals(Collections.singletonList(info), scmServer.getExistingContainersInBatch(Arrays.asList(2L, 1L)));
      verify(mockScm).checkAdminAccess(any(), eq(true));
      assertTrue(scmServer.getExistingContainersInBatch(Collections.emptyList()).isEmpty());
      verifyNoInteractions(pipelineManager);
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testGetExistingContainersInBatchChecksAdminAccess() throws Exception {
    StorageContainerManager mockScm = mockStorageContainerManager();
    SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockScm, mock(ReconfigurationHandler.class));
    doThrow(new AccessControlException("Access denied")).when(mockScm).checkAdminAccess(any(), eq(true));
    try {
      assertThrows(AccessControlException.class,
          () -> scmServer.getExistingContainersInBatch(Arrays.asList(1L, 2L)));
      verify(mockScm.getContainerManager(), never()).getContainer(any());
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testSubmitContainerIdExportChecksWriteAccessAndDelegates() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final ExportJob job = mock(ExportJob.class);
    when(job.getId()).thenReturn(ExportJob.Id.of("job-1"));
    when(exportManager.submitJob(any(), any(), any(), anyLong(), anyInt(), anyInt(), any())).thenReturn(job);
    final StorageContainerManager mockScm = scmWithExportManager(exportManager);
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockScm, mock(ReconfigurationHandler.class));
    try {
      assertEquals("job-1", scmServer.submitContainerIdExport(
          ContainerID.valueOf(5), LifeCycleState.OPEN, SimplifiedContainerHealthStateForReporting.MISSING,
          10, 20, 30, "req-1"));
      // Submitting starts a job, so it needs write access (readOnly=false).
      verify(mockScm).checkAdminAccess(any(), eq(false));
      verify(exportManager).submitJob(
          ContainerID.valueOf(5), LifeCycleState.OPEN, SimplifiedContainerHealthStateForReporting.MISSING, 
          10, 20, 30, "req-1");
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testSubmitContainerIdExportDeniedDoesNotStartAJob() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final StorageContainerManager mockScm = scmWithExportManager(exportManager);
    doThrow(new AccessControlException("Access denied")).when(mockScm).checkAdminAccess(any(), eq(false));
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockScm, mock(ReconfigurationHandler.class));
    try {
      assertThrows(AccessControlException.class, () -> scmServer.submitContainerIdExport(
          null, LifeCycleState.OPEN, null, 0, 0, 0, null));
      verifyNoInteractions(exportManager);
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testSubmitContainerIdExportRejectsBadSizingWithoutRetry() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    when(exportManager.submitJob(any(), any(), any(), anyLong(), anyInt(), anyInt(), any()))
        .thenThrow(new IllegalArgumentException("batchSize must be between 0 and 1000000: -1"));
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        scmWithExportManager(exportManager), mock(ReconfigurationHandler.class));
    try {
      assertThatThrownBy(() -> scmServer.submitContainerIdExport(null, LifeCycleState.OPEN, null, 0, -1, 0, null))
          .isInstanceOf(NonRetriableException.class)
          .hasMessageContaining("batchSize");
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testSubmitContainerIdExportRaisesRetryableNotLeaderWhenLeadershipIsLost() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    when(exportManager.submitJob(any(), any(), any(), anyLong(), anyInt(), anyInt(), any()))
        .thenThrow(new SCMException("not leader", SCMException.ResultCodes.SCM_NOT_LEADER));
    final StorageContainerManager mockScm = scmWithExportManager(exportManager);
    final NotLeaderException notLeader = new NotLeaderException(
        RaftGroupMemberId.valueOf(RaftPeerId.valueOf("peer"), RaftGroupId.randomId()), null, new ArrayList<>());
    final SCMHAManager haManager = mock(SCMHAManager.class);
    final SCMRatisServer ratisServer = mock(SCMRatisServer.class);
    when(mockScm.getScmHAManager()).thenReturn(haManager);
    when(haManager.getRatisServer()).thenReturn(ratisServer);
    when(ratisServer.triggerNotLeaderException()).thenReturn(notLeader);
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockScm, mock(ReconfigurationHandler.class));
    try {
      // A plain SCMException is never retried by the client; the Ratis error makes it fail over and resubmit.
      assertThatThrownBy(() -> scmServer.submitContainerIdExport(null, LifeCycleState.OPEN, null, 0, 0, 0, "req"))
          .isSameAs(notLeader);
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testGetContainerIdExportStatusNamesTheScmThatHoldsTheArchive() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    when(exportManager.getContainerExportStatus("job-1")).thenReturn(
        GetContainerIdExportStatusResponseProto.newBuilder().setJobId("job-1")
            .setState(GetContainerIdExportStatusResponseProto.ExecutionState.SUCCEEDED)
            .setTarPath("/data/exports/job-1.tar.gz").build());
    final StorageContainerManager mockScm = scmWithExportManager(exportManager);
    when(mockScm.getSCMNodeId()).thenReturn("scm1");
    when(mockScm.getHostname()).thenReturn("scm1.example.com");
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockScm, mock(ReconfigurationHandler.class));
    try {
      final GetContainerIdExportStatusResponseProto status = scmServer.getContainerIdExportStatus("job-1");
      assertEquals("scm1", status.getScmNodeId());
      assertEquals("scm1.example.com", status.getScmHostname());
      assertEquals("/data/exports/job-1.tar.gz", status.getTarPath());
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testGetContainerIdExportStatusChecksReadAccessAndDelegates() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final GetContainerIdExportStatusResponseProto expected = GetContainerIdExportStatusResponseProto.newBuilder()
        .setJobId("job-1").setState(GetContainerIdExportStatusResponseProto.ExecutionState.RUNNING).build();
    when(exportManager.getContainerExportStatus("job-1")).thenReturn(expected);
    final StorageContainerManager mockScm = scmWithExportManager(exportManager);
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockScm, mock(ReconfigurationHandler.class));
    try {
      assertEquals(expected, scmServer.getContainerIdExportStatus("job-1"));
      // Reading a status only needs read access (readOnly=true).
      verify(mockScm).checkAdminAccess(any(), eq(true));
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testGetContainerIdExportStatusDeniedDoesNotReadJobs() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final StorageContainerManager mockScm = scmWithExportManager(exportManager);
    doThrow(new AccessControlException("Access denied")).when(mockScm).checkAdminAccess(any(), eq(true));
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockScm, mock(ReconfigurationHandler.class));
    try {
      assertThrows(AccessControlException.class, () -> scmServer.getContainerIdExportStatus("job-1"));
      verifyNoInteractions(exportManager);
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testGetContainerIdExportStatusOfUnknownJobIsNotRetried() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        scmWithExportManager(exportManager), mock(ReconfigurationHandler.class));
    try {
      assertThatThrownBy(() -> scmServer.getContainerIdExportStatus("no-such-job"))
          .isInstanceOf(NonRetriableException.class)
          .hasMessageContaining("no-such-job")
          .hasMessageContaining("leader");
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testCancelContainerIdExportNeedsWriteAccessAndNamesTheScm() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final GetContainerIdExportStatusResponseProto cancelled = GetContainerIdExportStatusResponseProto.newBuilder()
        .setJobId("job-1").setState(GetContainerIdExportStatusResponseProto.ExecutionState.CANCELLED).build();
    when(exportManager.cancelContainerExport("job-1")).thenReturn(cancelled);
    final StorageContainerManager mockScm = scmWithExportManager(exportManager);
    when(mockScm.getSCMNodeId()).thenReturn("scm1");
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockScm, mock(ReconfigurationHandler.class));
    try {
      final GetContainerIdExportStatusResponseProto status = scmServer.cancelContainerIdExport("job-1");
      assertEquals(cancelled.toBuilder().setScmNodeId("scm1").build(), status);
      verify(mockScm).checkAdminAccess(any(), eq(false));
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testCancelContainerIdExportOfUnknownJobIsNotRetried() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        scmWithExportManager(exportManager), mock(ReconfigurationHandler.class));
    try {
      assertThatThrownBy(() -> scmServer.cancelContainerIdExport("no-such-job"))
          .isInstanceOf(NonRetriableException.class)
          .hasMessageContaining("no-such-job");
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testCancelContainerIdExportRequiresAJobId() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        scmWithExportManager(exportManager), mock(ReconfigurationHandler.class));
    try {
      for (String jobId : new String[] {null, ""}) {
        assertThatThrownBy(() -> scmServer.cancelContainerIdExport(jobId))
            .isInstanceOf(NonRetriableException.class)
            .hasMessageContaining("job ID is required");
      }
      verifyNoInteractions(exportManager);
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testGetContainerIdExportStatusWithoutJobIdReturnsTheRunningJob() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final GetContainerIdExportStatusResponseProto running = GetContainerIdExportStatusResponseProto.newBuilder()
        .setJobId("job-7").setState(GetContainerIdExportStatusResponseProto.ExecutionState.RUNNING).build();
    when(exportManager.getRunningContainerExportStatus()).thenReturn(running);
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        scmWithExportManager(exportManager), mock(ReconfigurationHandler.class));
    try {
      assertEquals("job-7", scmServer.getContainerIdExportStatus("").getJobId());
      assertEquals("job-7", scmServer.getContainerIdExportStatus(null).getJobId());
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testGetContainerIdExportStatusWithoutJobIdSaysNothingIsRunning() throws Exception {
    final ContainerExportManager exportManager = mock(ContainerExportManager.class);
    final SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        scmWithExportManager(exportManager), mock(ReconfigurationHandler.class));
    try {
      assertThatThrownBy(() -> scmServer.getContainerIdExportStatus(""))
          .isInstanceOf(NonRetriableException.class)
          .hasMessageContaining("No container ID export is running");
    } finally {
      scmServer.stop();
    }
  }

  @Test
  public void testScmGetContainerCount() throws IOException {
    SCMClientProtocolServer scmServer =
        new SCMClientProtocolServer(new OzoneConfiguration(),
            mockStorageContainerManager(), mock(ReconfigurationHandler.class));
    try {
      assertEquals(10, scmServer.getContainerCount(CLOSED));
    } finally {
      scmServer.stop();
    }
  }
  
  @Test
  public void testListContainerPaginationHasNoDuplicates() throws Exception {
    Instant base = Instant.parse("2026-01-01T00:00:00Z");
    List<ContainerInfo> infos = new ArrayList<>();
    infos.add(newContainerWithLastUsedTime(100, base));
    infos.add(newContainerWithLastUsedTime(5, base.plusMillis(1)));
    infos.add(newContainerWithLastUsedTime(10, base.plusMillis(2)));

    SCMClientProtocolServer scmServer = new SCMClientProtocolServer(new OzoneConfiguration(),
        mockStorageContainerManager(infos), mock(ReconfigurationHandler.class));
    try {
      List<Long> ids = new ArrayList<>();
      long start = 0;
      int batchSize = 2;
      while (true) {
        List<ContainerInfo> page =
            scmServer.listContainer(start, batchSize, null, null, null).getContainerInfoList();
        if (page.isEmpty()) {
          break;
        }
        for (ContainerInfo c : page) {
          ids.add(c.getContainerID());
        }
        start = page.get(page.size() - 1).getContainerID() + 1;
      }
      List<Long> expectedIds = Arrays.asList(5L, 10L, 100L);
      assertEquals(ids.size(), new HashSet<>(ids).size());
      assertEquals(expectedIds, ids);
    } finally {
      scmServer.stop();
    }
  }

  private StorageContainerManager mockStorageContainerManager() {
    List<ContainerInfo> infos = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      infos.add(newContainerInfoForTest());
    }
    return mockStorageContainerManager(infos);
  }

  private StorageContainerManager mockStorageContainerManager(List<ContainerInfo> infos) {
    ContainerManagerImpl containerManager = mock(ContainerManagerImpl.class);
    when(containerManager.getContainers()).thenReturn(infos);
    when(containerManager.getContainerStateCount(any(LifeCycleState.class))).thenReturn(infos.size());
    StorageContainerManager storageContainerManager = mock(StorageContainerManager.class);
    when(storageContainerManager.getContainerManager()).thenReturn(containerManager);

    SCMNodeDetails scmNodeDetails = mock(SCMNodeDetails.class);
    when(scmNodeDetails.getClientProtocolServerAddress()).thenReturn(new InetSocketAddress("localhost", 0));
    when(scmNodeDetails.getClientProtocolServerAddressKey()).thenReturn("test");
    when(storageContainerManager.getScmNodeDetails()).thenReturn(scmNodeDetails);
    return storageContainerManager;
  }

  @Test
  public void testLegacyFinalizeScmUpgradeAlreadyFinalized() throws Exception {
    FinalizationManager mockFinalizationManager = mock(FinalizationManager.class);
    SCMClientProtocolServer testServer = serverWithMockFinalization(false, mockFinalizationManager);
    try {
      StatusAndMessages result = testServer.finalizeScmUpgrade("testClientID");
      assertEquals(ALREADY_FINALIZED, result.status());
      assertTrue(result.msgs().isEmpty());
      verify(mockFinalizationManager, never()).finalizeUpgrade();
    } finally {
      testServer.stop();
    }
  }

  @Test
  public void testLegacyFinalizeScmUpgradeFinalizationRequired() throws Exception {
    FinalizationManager mockFinalizationManager = mock(FinalizationManager.class);
    SCMClientProtocolServer testServer = serverWithMockFinalization(true, mockFinalizationManager);
    try {
      StatusAndMessages result = testServer.finalizeScmUpgrade("testClientID");
      assertEquals(ALREADY_FINALIZED, result.status());
      assertTrue(result.msgs().isEmpty());
      verify(mockFinalizationManager, never()).finalizeUpgrade();
    } finally {
      testServer.stop();
    }
  }

  private SCMClientProtocolServer serverWithMockFinalization(
      boolean needsFinalization, FinalizationManager finalizationManager) throws IOException {
    ScmVersionManager mockVersionManager = mock(ScmVersionManager.class);
    when(mockVersionManager.needsFinalization()).thenReturn(needsFinalization);

    StorageContainerManager mockScm = mockStorageContainerManager();
    when(mockScm.getVersionManager()).thenReturn(mockVersionManager);
    when(mockScm.getFinalizationManager()).thenReturn(finalizationManager);

    return new SCMClientProtocolServer(
        new OzoneConfiguration(), mockScm, mock(ReconfigurationHandler.class));
  }

  @Test
  public void testGetPeerUpgradeStatusReturnsLocalVersion() throws IOException {
    assertEquals(HDDSVersion.SOFTWARE_VERSION, server.getPeerUpgradeStatus());
  }

  private StorageContainerManager scmWithExportManager(ContainerExportManager exportManager) {
    final StorageContainerManager mockScm = mockStorageContainerManager();
    when(mockScm.getContainerExportManager()).thenReturn(exportManager);
    return mockScm;
  }

  private ContainerInfo newContainerWithLastUsedTime(long containerId,
      Instant fixedLastUsedInstant) {
    return new ContainerInfo.Builder()
        .setContainerID(containerId)
        .setClock(Clock.fixed(fixedLastUsedInstant, ZoneOffset.UTC))
        .setPipelineID(PipelineID.randomId())
        .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE))
        .build();
  }

  private ContainerInfo newContainerInfoForTest() {
    return new ContainerInfo.Builder()
        .setContainerID(1)
        .setPipelineID(PipelineID.randomId())
        .setReplicationConfig(
            RatisReplicationConfig
                .getInstance(HddsProtos.ReplicationFactor.THREE))
        .build();
  }
}
