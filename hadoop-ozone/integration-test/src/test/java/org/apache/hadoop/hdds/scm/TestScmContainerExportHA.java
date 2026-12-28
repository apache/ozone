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

package org.apache.hadoop.hdds.scm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto.ExecutionState;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.export.ContainerExportManager;
import org.apache.hadoop.hdds.scm.ha.SCMNodeInfo;
import org.apache.hadoop.hdds.scm.protocolPB.StorageContainerLocationProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.ozone.MiniOzoneHAClusterImpl;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.HACluster;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Container ID export jobs live in the memory of the SCM leader that runs them. These tests check what a client sees
 * when leadership moves to another SCM. It has its own cluster because it changes the leader, which the tests that
 * share a cluster do not expect.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class TestScmContainerExportHA extends HACluster {

  @Override
  protected MiniOzoneHAClusterImpl createCluster() throws Exception {
    return newClusterBuilder()
        .build();
  }

  @BeforeAll
  void beforeAll() throws Exception {
    startCluster();
  }

  @AfterAll
  void afterAll() {
    shutdownCluster();
  }

  @Test
  void testAJobIsOnlyKnownToTheLeaderThatRanIt() throws Exception {
    try (StorageContainerLocationProtocolClientSideTranslatorPB client =
          getCluster().getStorageContainerLocationClient()) {
      final StorageContainerManager oldLeader = getCluster().getScmLeader(true);
      final String jobId = client.submitContainerIdExport(null, LifeCycleState.CLOSED, null, 0, 0, 0, null);
      final GetContainerIdExportStatusResponseProto finished = waitUntilDone(client, jobId);
      assertEquals(ExecutionState.SUCCEEDED, finished.getState(), finished.getErrorMessage());
      assertEquals(oldLeader.getSCMNodeId(), finished.getScmNodeId());
      assertEquals(oldLeader.getHostname(), finished.getScmHostname());

      final StorageContainerManager newLeader = getCluster().getStorageContainerManagersList().stream()
          .filter(scm -> !scm.getScmId().equals(oldLeader.getScmId()))
          .findFirst().orElseThrow(() -> new AssertionError("The cluster has no follower SCM"));
      client.transferLeadership(newLeader.getScmId());
      GenericTestUtils.waitFor(newLeader::checkLeader, 500, 60_000);

      // The new leader never saw the job, so asking for its status fails at once instead of being retried.
      final IOException statusError = assertThrows(IOException.class, () -> client.getContainerIdExportStatus(jobId));
      assertThat(statusError.getMessage()).contains("Container ID export job not found: " + jobId);

      // A new export runs on the new leader, and its status names that SCM.
      final String newJobId = client.submitContainerIdExport(null, LifeCycleState.CLOSED, null, 0, 0, 0, null);
      final GetContainerIdExportStatusResponseProto newJob = waitUntilDone(client, newJobId);
      assertEquals(ExecutionState.SUCCEEDED, newJob.getState(), newJob.getErrorMessage());
      assertEquals(newLeader.getSCMNodeId(), newJob.getScmNodeId());
      assertEquals(newLeader.getHostname(), newJob.getScmHostname());
    }
  }

  /**
   * The old leader is held in the middle of an export while a client polls it, then loses leadership. The poll
   * moves to the new leader, which does not know the job, and the job on the old leader fails instead of finishing.
   */
  @Test
  void testLeaderChangesWhileAnExportRunsAndIsPolled() throws Exception {
    try (StorageContainerLocationProtocolClientSideTranslatorPB client =
             getCluster().getStorageContainerLocationClient()) {
      final StorageContainerManager oldLeader = getCluster().getScmLeader(true);
      final StorageContainerManager newLeader = getCluster().getStorageContainerManagersList().stream()
          .filter(scm -> !scm.getScmId().equals(oldLeader.getScmId()))
          .findFirst().orElseThrow(() -> new AssertionError("The cluster has no follower SCM"));

      // The old leader's export waits in its first listing, then gets one container ID so that it has more to do.
      final ContainerExportManager exportManager = oldLeader.getContainerExportManager();
      final ContainerManager realContainerManager = oldLeader.getContainerManager();
      final ContainerManager heldContainerManager = spy(realContainerManager);
      final CountDownLatch listing = new CountDownLatch(1);
      final CountDownLatch release = new CountDownLatch(1);
      final AtomicInteger listings = new AtomicInteger();
      doAnswer(invocation -> {
        if (listings.getAndIncrement() > 0) {
          return Collections.emptyList();
        }
        listing.countDown();
        release.await();
        final ContainerInfo info = mock(ContainerInfo.class);
        when(info.containerID()).thenReturn(ContainerID.valueOf(1));
        return Collections.singletonList(info);
      }).when(heldContainerManager).getContainers(any(ContainerID.class), anyInt(), any(LifeCycleState.class));
      FieldUtils.writeField(exportManager, "containerManager", heldContainerManager, true);
      try {
        final String jobId = client.submitContainerIdExport(null, LifeCycleState.CLOSED, null, 0, 0, 0, null);
        assertTrue(listing.await(30, TimeUnit.SECONDS));
        assertEquals(ExecutionState.RUNNING, client.getContainerIdExportStatus(jobId).getState());

        client.transferLeadership(newLeader.getScmId());
        GenericTestUtils.waitFor(newLeader::checkLeader, 500, 60_000);

        // The same client keeps polling: it moves to the new leader, which has never heard of the job.
        final IOException statusError = assertThrows(IOException.class,
            () -> client.getContainerIdExportStatus(jobId));
        assertThat(statusError.getMessage()).contains("Container ID export job not found: " + jobId);

        // The old leader finds out when its export asks for more, and fails the job without leaving a TAR.
        release.countDown();
        GenericTestUtils.waitFor(() -> exportManager.getContainerExportStatus(jobId).getState()
            != ExecutionState.RUNNING, 200, 60_000);
        final GetContainerIdExportStatusResponseProto failed = exportManager.getContainerExportStatus(jobId);
        assertEquals(ExecutionState.FAILED, failed.getState());
        assertThat(failed.getErrorMessage()).contains("SCM lost leadership during");
        assertFalse(failed.hasTarPath());

        // The new leader exports normally.
        final String newJobId = client.submitContainerIdExport(null, LifeCycleState.CLOSED, null, 0, 0, 0, null);
        assertEquals(ExecutionState.SUCCEEDED, waitUntilDone(client, newJobId).getState());
      } finally {
        release.countDown();
        FieldUtils.writeField(exportManager, "containerManager", realContainerManager, true);
      }
    }
  }

  /** A new status command connects to the first SCM in the configuration, which need not be the leader. */
  @Test
  void testStatusFromAClientThatStartsAtAFollowerReachesTheLeader() throws Exception {
    final String firstNodeId = SCMNodeInfo.buildNodeInfo(getCluster().getConf()).get(0).getNodeId();
    final StorageContainerManager leader = getCluster().getStorageContainerManagersList().stream()
        .filter(scm -> !firstNodeId.equals(scm.getSCMNodeId()))
        .findFirst().orElseThrow(() -> new AssertionError("The cluster has only one SCM"));
    try (StorageContainerLocationProtocolClientSideTranslatorPB submitter =
             getCluster().getStorageContainerLocationClient()) {
      if (!leader.checkLeader()) {
        submitter.transferLeadership(leader.getScmId());
        GenericTestUtils.waitFor(leader::checkLeader, 500, 60_000);
      }
      final String jobId = submitter.submitContainerIdExport(null, LifeCycleState.CLOSED, null, 0, 0, 0, null);
      assertEquals(ExecutionState.SUCCEEDED, waitUntilDone(submitter, jobId).getState());

      try (StorageContainerLocationProtocolClientSideTranslatorPB later =
               getCluster().getStorageContainerLocationClient()) {
        final GetContainerIdExportStatusResponseProto status = later.getContainerIdExportStatus(jobId);
        assertEquals(ExecutionState.SUCCEEDED, status.getState());
        assertEquals(leader.getSCMNodeId(), status.getScmNodeId());
      }
    }
  }

  private static GetContainerIdExportStatusResponseProto waitUntilDone(
      StorageContainerLocationProtocolClientSideTranslatorPB client, String jobId) throws Exception {
    final AtomicReference<GetContainerIdExportStatusResponseProto> last = new AtomicReference<>();
    GenericTestUtils.waitFor(() -> {
      try {
        last.set(client.getContainerIdExportStatus(jobId));
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
      return last.get().getState() != ExecutionState.RUNNING;
    }, 200, 60_000);
    return last.get();
  }
}
