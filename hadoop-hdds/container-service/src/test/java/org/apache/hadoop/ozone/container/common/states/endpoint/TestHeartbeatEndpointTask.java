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

package org.apache.hadoop.ozone.container.common.states.endpoint;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_HEARTBEAT_REPORT_MAX_LIMIT;
import static org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto.Type.reconcileContainerCommand;
import static org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto.Type.reconstructECContainersCommand;
import static org.apache.hadoop.ozone.container.common.states.endpoint.HeartbeatEndpointTask.HDDS_IPC_MAXIMUM_DATA_LENGTH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.UnsafeByteOperations;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.hdds.HDDSVersion;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.CommandQueueReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.CommandStatus;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.CommandStatusReportsProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerAction;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReportsProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.IncrementalContainerReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.NodeReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMHeartbeatRequestProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMHeartbeatResponseProto;
import org.apache.hadoop.hdds.scm.net.HostAndPort;
import org.apache.hadoop.hdds.upgrade.HDDSLayoutFeature;
import org.apache.hadoop.hdfs.util.EnumCounters;
import org.apache.hadoop.ozone.container.common.ContainerTestUtils;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeStateMachine;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeStateMachine.DatanodeStates;
import org.apache.hadoop.ozone.container.common.statemachine.EndpointStateMachine;
import org.apache.hadoop.ozone.container.common.statemachine.EndpointStateMachine.EndPointStates;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext.CommandStatusReportSelection;
import org.apache.hadoop.ozone.container.upgrade.DatanodeVersionManager;
import org.apache.hadoop.ozone.protocol.commands.ReconcileContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.ReconstructECContainersCommand;
import org.apache.hadoop.ozone.protocolPB.StorageContainerDatanodeProtocolClientSideTranslatorPB;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/**
 * This class tests the functionality of HeartbeatEndpointTask.
 */
public class TestHeartbeatEndpointTask {

  private static final HostAndPort TEST_SCM_ENDPOINT = new HostAndPort("test-scm-1", 9861);

  @Test
  public void handlesReconstructContainerCommand() throws Exception {
    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);

    List<DatanodeDetails> targetDns = new ArrayList<>();
    targetDns.add(MockDatanodeDetails.randomDatanodeDetails());
    targetDns.add(MockDatanodeDetails.randomDatanodeDetails());
    ReconstructECContainersCommand cmd = new ReconstructECContainersCommand(
        1, emptyList(), targetDns,
        UnsafeByteOperations.unsafeWrap(new byte[]{2, 5}),
        new ECReplicationConfig(3, 2));

    when(scm.sendHeartbeat(any()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .addCommands(SCMCommandProto.newBuilder()
                    .setCommandType(reconstructECContainersCommand)
                    .setReconstructECContainersCommandProto(cmd.getProto())
                    .build())
                .build());

    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine =
        mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    // WHEN
    HeartbeatEndpointTask task = getHeartbeatEndpointTask(conf, context, scm);
    task.call();

    // THEN
    assertEquals(1, context.getCommandQueueSummary()
        .get(reconstructECContainersCommand));
  }

  @Test
  public void testHandlesReconcileContainerCommand() throws Exception {
    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);

    Set<DatanodeDetails> peerDNs = new HashSet<>();
    peerDNs.add(MockDatanodeDetails.randomDatanodeDetails());
    peerDNs.add(MockDatanodeDetails.randomDatanodeDetails());
    ReconcileContainerCommand cmd = new ReconcileContainerCommand(1, peerDNs);

    when(scm.sendHeartbeat(any()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .addCommands(SCMCommandProto.newBuilder()
                    .setCommandType(reconcileContainerCommand)
                    .setReconcileContainerCommandProto(cmd.getProto())
                    .build())
                .build());

    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    // WHEN
    HeartbeatEndpointTask task = getHeartbeatEndpointTask(conf, context, scm);
    task.call();

    // THEN
    assertEquals(1, context.getCommandQueueSummary()
        .get(reconcileContainerCommand));
  }

  @Test
  public void testheartbeatWithoutReports() throws Exception {
    final long termInSCM = 42;
    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(
            StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .setTerm(termInSCM)
                .build());

    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));
    context.setTermOfLeaderSCM(1);
    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    endpointTask.call();
    SCMHeartbeatRequestProto heartbeat = argument.getValue();
    assertTrue(heartbeat.hasDatanodeDetails());
    assertFalse(heartbeat.hasNodeReport());
    assertFalse(heartbeat.hasContainerReport());
    assertEquals(0, heartbeat.getCommandStatusReportsCount());
    assertFalse(heartbeat.hasContainerActions());
    OptionalLong termInDatanode = context.getTermOfLeaderSCM();
    assertTrue(termInDatanode.isPresent());
    assertEquals(termInSCM, termInDatanode.getAsLong());
  }

  @Test
  public void testheartbeatWithNodeReports() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));
    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(
            StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    context.refreshFullReport(NodeReportProto.getDefaultInstance());
    endpointTask.call();
    SCMHeartbeatRequestProto heartbeat = argument.getValue();
    assertTrue(heartbeat.hasDatanodeDetails());
    assertTrue(heartbeat.hasNodeReport());
    assertFalse(heartbeat.hasContainerReport());
    assertEquals(0, heartbeat.getCommandStatusReportsCount());
    assertFalse(heartbeat.hasContainerActions());
  }

  @Test
  public void testheartbeatWithContainerReports() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(
            StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    context.refreshFullReport(ContainerReportsProto.getDefaultInstance());
    endpointTask.call();
    SCMHeartbeatRequestProto heartbeat = argument.getValue();
    assertTrue(heartbeat.hasDatanodeDetails());
    assertFalse(heartbeat.hasNodeReport());
    assertTrue(heartbeat.hasContainerReport());
    assertEquals(0, heartbeat.getCommandStatusReportsCount());
    assertFalse(heartbeat.hasContainerActions());
  }

  @Test
  public void testheartbeatWithCommandStatusReports() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(
            StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    context.addIncrementalReport(
        CommandStatusReportsProto.getDefaultInstance());
    endpointTask.call();
    SCMHeartbeatRequestProto heartbeat = argument.getValue();
    assertTrue(heartbeat.hasDatanodeDetails());
    assertFalse(heartbeat.hasNodeReport());
    assertFalse(heartbeat.hasContainerReport());
    assertNotEquals(0, heartbeat.getCommandStatusReportsCount());
    assertFalse(heartbeat.hasContainerActions());
  }

  @Test
  public void testheartbeatWithContainerActions() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(
            StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    context.addContainerAction(getContainerAction());
    endpointTask.call();
    SCMHeartbeatRequestProto heartbeat = argument.getValue();
    assertTrue(heartbeat.hasDatanodeDetails());
    assertFalse(heartbeat.hasNodeReport());
    assertFalse(heartbeat.hasContainerReport());
    assertEquals(0, heartbeat.getCommandStatusReportsCount());
    assertTrue(heartbeat.hasContainerActions());
    // SCM processed the heartbeat, so the actions are not sent again
    assertEquals(emptyList(), context.getPendingContainerAction(TEST_SCM_ENDPOINT, 10));
  }

  /** The container actions of a heartbeat that fails are sent again, like the CLOSE action for a full container. */
  @Test
  public void testContainerActionsPutBackOnHeartbeatFailure() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    StateContext context = newContextWithContainerAction(conf);
    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor.forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenThrow(new IOException("SCM is not reachable"))
        .thenAnswer(invocation -> heartbeatResponse(invocation.getArgument(0)));
    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(conf, context, scm);

    endpointTask.call();
    endpointTask.call();

    assertContainerActionSentTwice(argument.getAllValues());
    assertEquals(emptyList(), context.getPendingContainerAction(TEST_SCM_ENDPOINT, 10));
  }

  /** SCM does not process the heartbeat of a datanode it asks to re-register, so its container actions are resent. */
  @Test
  public void testContainerActionsPutBackOnReregisterCommand() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    StateContext context = newContextWithContainerAction(conf);
    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor.forClass(SCMHeartbeatRequestProto.class);
    final SCMCommandProto reregister = SCMCommandProto.newBuilder()
        .setCommandType(SCMCommandProto.Type.reregisterCommand).build();
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation -> heartbeatResponse(invocation.getArgument(0), reregister))
        .thenAnswer(invocation -> heartbeatResponse(invocation.getArgument(0)));
    EndpointStateMachine endpointStateMachine = mock(EndpointStateMachine.class);
    when(endpointStateMachine.getEndPoint()).thenReturn(scm);
    when(endpointStateMachine.getAddress()).thenReturn(TEST_SCM_ENDPOINT);
    when(endpointStateMachine.getState()).thenReturn(EndPointStates.HEARTBEAT);
    HeartbeatEndpointTask endpointTask = HeartbeatEndpointTask.newBuilder()
        .setConfig(conf)
        .setContext(context)
        .setEndpointStateMachine(endpointStateMachine)
        .build();

    endpointTask.call();
    verify(endpointStateMachine).setState(EndPointStates.GETVERSION);
    endpointTask.call();

    assertContainerActionSentTwice(argument.getAllValues());
    assertEquals(emptyList(), context.getPendingContainerAction(TEST_SCM_ENDPOINT, 10));
  }

  private StateContext newContextWithContainerAction(OzoneConfiguration conf) {
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING, datanodeStateMachine, "");
    context.addEndpoint(TEST_SCM_ENDPOINT);
    context.addContainerAction(getContainerAction());
    return context;
  }

  private static SCMHeartbeatResponseProto heartbeatResponse(SCMHeartbeatRequestProto request,
      SCMCommandProto... commands) {
    return SCMHeartbeatResponseProto.newBuilder()
        .setDatanodeUUID(request.getDatanodeDetails().getUuid())
        .addAllCommands(Arrays.asList(commands))
        .build();
  }

  private void assertContainerActionSentTwice(List<SCMHeartbeatRequestProto> heartbeats) {
    assertEquals(2, heartbeats.size());
    for (SCMHeartbeatRequestProto heartbeat : heartbeats) {
      assertEquals(singletonList(getContainerAction()), heartbeat.getContainerActions().getContainerActionsList());
    }
  }

  @Test
  public void testheartbeatWithAllReports() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine =
        mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    // Return a Map of command counts when the heartbeat logic requests it
    final EnumCounters<SCMCommandProto.Type> commands = new EnumCounters<>(SCMCommandProto.Type.class);
    int count = 1;
    for (SCMCommandProto.Type cmd : SCMCommandProto.Type.values()) {
      commands.set(cmd, count++);
    }
    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(commands);

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(
            StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    context.refreshFullReport(NodeReportProto.getDefaultInstance());
    context.refreshFullReport(ContainerReportsProto.getDefaultInstance());
    context.addIncrementalReport(
        CommandStatusReportsProto.getDefaultInstance());
    context.addContainerAction(getContainerAction());
    endpointTask.call();
    SCMHeartbeatRequestProto heartbeat = argument.getValue();
    assertTrue(heartbeat.hasDatanodeDetails());
    assertTrue(heartbeat.hasNodeReport());
    assertTrue(heartbeat.hasContainerReport());
    assertNotEquals(0, heartbeat.getCommandStatusReportsCount());
    assertTrue(heartbeat.hasContainerActions());
    assertTrue(heartbeat.hasCommandQueueReport());
    CommandQueueReportProto queueCount = heartbeat.getCommandQueueReport();
    int commandCount = 0;
    for (SCMCommandProto.Type type : SCMCommandProto.Type.values()) {
      if (commands.get(type) > 0) {
        commandCount++;
      }
    }
    assertEquals(queueCount.getCommandCount(), commandCount);
    assertEquals(queueCount.getCountCount(), commandCount);
    for (int i = 0; i < commandCount; i++) {
      assertEquals(commands.get(queueCount.getCommand(i)),
          queueCount.getCount(i));
    }
  }

  @Test
  public void testHeartbeatCapsReports() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt(HDDS_HEARTBEAT_REPORT_MAX_LIMIT, 2);
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto) invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    // Queue more ICRs than the per-heartbeat limit.
    for (int i = 0; i < 5; i++) {
      context.addIncrementalReport(
          IncrementalContainerReportProto.getDefaultInstance());
    }

    endpointTask.call();

    // Only the capped number of ICRs is sent in this heartbeat.
    SCMHeartbeatRequestProto heartbeat = argument.getValue();
    assertEquals(2, heartbeat.getIncrementalContainerReportCount());
    // The remainder stays queued for the next regular heartbeat.
    assertEquals(3, context.getIncrementalReportQueueSize().get(TEST_SCM_ENDPOINT));
    verify(datanodeStateMachine, never()).setNextHB(anyLong());

    // Subsequent regular heartbeats drain the rest.
    endpointTask.call();
    endpointTask.call();
    assertEquals(1, argument.getValue().getIncrementalContainerReportCount());
    assertEquals(0, context.getIncrementalReportQueueSize().get(TEST_SCM_ENDPOINT));
    verify(datanodeStateMachine, never()).setNextHB(anyLong());
  }

  @Test
  public void testCommandStatusReportsReserveCountCapacity() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt(HDDS_HEARTBEAT_REPORT_MAX_LIMIT, 20);
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING, datanodeStateMachine, "");
    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor.forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(((SCMHeartbeatRequestProto) invocation.getArgument(0))
                    .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    for (int i = 0; i < 20; i++) {
      context.addIncrementalReport(
          IncrementalContainerReportProto.getDefaultInstance());
    }
    for (int i = 0; i < 3; i++) {
      context.addIncrementalReport(newCommandStatusReport(i, 128));
    }

    endpointTask.call();

    assertEquals(18, argument.getValue().getIncrementalContainerReportCount());
    assertEquals(2, argument.getValue().getCommandStatusReportsCount());
    assertEquals(3,
        context.getIncrementalReportQueueSize().get(TEST_SCM_ENDPOINT));
  }

  @Test
  public void testCommandStatusLargerThanSafeHeartbeatIsDeferred()
      throws Exception {
    CommandStatusReportsProto report = newCommandStatusReport(1, 4096);
    long reportBytes = commandStatusReportWireSize(report);
    OzoneConfiguration conf = new OzoneConfiguration();
    int ipcMaximumDataLength =
        (int) Math.floor((reportBytes - 1) / 0.9D);
    conf.setInt(HDDS_IPC_MAXIMUM_DATA_LENGTH, ipcMaximumDataLength);
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING, datanodeStateMachine, "");

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor.forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(((SCMHeartbeatRequestProto) invocation.getArgument(0))
                    .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    context.addIncrementalReport(report);

    endpointTask.call();

    assertEquals(0, argument.getValue().getCommandStatusReportsCount());
    assertEquals(1,
        context.getIncrementalReportQueueSize().get(TEST_SCM_ENDPOINT));
  }

  @Test
  public void testExistingHeartbeatContentReducesCommandStatusBudget() throws Exception {
    IncrementalContainerReportProto icr =
        IncrementalContainerReportProto.newBuilder()
            .addReport(ContainerReplicaProto.newBuilder()
                .setContainerID(1)
                .setState(ContainerReplicaProto.State.CLOSED)
                .setOriginNodeId(String.join("", Collections.nCopies(1024, "x")))
                .build())
            .build();
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    OzoneConfiguration baselineConf = new OzoneConfiguration();
    StateContext baselineContext = new StateContext(baselineConf,
        DatanodeStates.RUNNING, datanodeStateMachine, "");
    StorageContainerDatanodeProtocolClientSideTranslatorPB baselineScm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> baselineArgument =
        ArgumentCaptor.forClass(SCMHeartbeatRequestProto.class);
    when(baselineScm.sendHeartbeat(baselineArgument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto) invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());
    HeartbeatEndpointTask baselineTask = getHeartbeatEndpointTask(
        baselineConf, baselineContext, baselineScm);
    baselineContext.addEndpoint(TEST_SCM_ENDPOINT);
    baselineContext.addIncrementalReport(icr);
    baselineTask.call();
    long nonCommandHeartbeatBytes =
        baselineArgument.getValue().getSerializedSize();

    CommandStatusReportsProto first = newCommandStatusReport(1, 128);
    CommandStatusReportsProto second = newCommandStatusReport(2, 128);
    long reportBytes = commandStatusReportWireSize(first);
    long targetSafeSize = nonCommandHeartbeatBytes + reportBytes;
    int ipcMaximumDataLength =
        (int) Math.ceil(targetSafeSize / 0.9D);
    long safeHeartbeatSize =
        (long) Math.floor(ipcMaximumDataLength * 0.9D);
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt(HDDS_IPC_MAXIMUM_DATA_LENGTH, ipcMaximumDataLength);
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");
    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument =
        ArgumentCaptor.forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto) invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());
    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    context.addIncrementalReport(icr);
    context.addIncrementalReport(first);
    context.addIncrementalReport(second);

    endpointTask.call();

    assertEquals(1, argument.getValue().getCommandStatusReportsCount());
    assertTrue(argument.getValue().getSerializedSize() <= safeHeartbeatSize);
    assertEquals(1,
        context.getIncrementalReportQueueSize().get(TEST_SCM_ENDPOINT));
  }

  @Test
  public void testFailedHeartbeatRestoresCommandStatusReports() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    CommandStatusReportsProto first = newCommandStatusReport(1, 128);
    CommandStatusReportsProto second = newCommandStatusReport(2, 128);
    long reportBytes = commandStatusReportWireSize(first);
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");
    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    when(scm.sendHeartbeat(any())).thenThrow(new IOException("failure"));

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    context.addIncrementalReport(first);
    context.addIncrementalReport(second);

    endpointTask.call();

    CommandStatusReportSelection selection = context.getCommandStatusReports(
        TEST_SCM_ENDPOINT, 10, reportBytes * 2, Long.MAX_VALUE);
    assertEquals(Arrays.asList(first, second), selection.getReports());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1})
  public void testHeartbeatClampsNonPositiveReportLimit(int configuredLimit)
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt(HDDS_HEARTBEAT_REPORT_MAX_LIMIT, configuredLimit);
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto) invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);
    context.addEndpoint(TEST_SCM_ENDPOINT);
    for (int i = 0; i < 3; i++) {
      context.addIncrementalReport(
          IncrementalContainerReportProto.getDefaultInstance());
    }

    // A non-positive configured limit is clamped to 1, so the heartbeat makes
    // progress (one ICR) rather than sending nothing (0) or throwing (-1).
    endpointTask.call();
    assertEquals(1, argument.getValue().getIncrementalContainerReportCount());
    assertEquals(2, context.getIncrementalReportQueueSize().get(TEST_SCM_ENDPOINT));
  }

  @Test
  public void testDatanodeCurrentVersionPassThrough() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    // Set the expected versions to return.
    DatanodeVersionManager versionManager = datanodeStateMachine.getVersionManager();
    when(versionManager.getVersionForClient())
        .thenReturn(HDDSVersion.DEFAULT_VERSION)
        .thenReturn(HDDSVersion.ZDU)
        .thenReturn(HDDSVersion.SOFTWARE_VERSION);

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);

    // Assert the expected versions were returned.
    endpointTask.call();
    assertEquals(HDDSVersion.DEFAULT_VERSION.serialize(),
        argument.getValue().getDatanodeDetails().getCurrentVersion());
    endpointTask.call();
    assertEquals(HDDSVersion.ZDU.serialize(),
        argument.getValue().getDatanodeDetails().getCurrentVersion());
    endpointTask.call();
    assertEquals(HDDSVersion.SOFTWARE_VERSION.serialize(),
        argument.getValue().getDatanodeDetails().getCurrentVersion());
  }

  @Test
  public void testDatanodeApparentVersionPassThrough() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    DatanodeStateMachine datanodeStateMachine = mockDatanodeStateMachine();
    StateContext context = new StateContext(conf, DatanodeStates.RUNNING,
        datanodeStateMachine, "");

    // Set the expected versions to return.
    DatanodeVersionManager versionManager = datanodeStateMachine.getVersionManager();
    when(versionManager.getApparentVersion())
        .thenReturn(HDDSLayoutFeature.INITIAL_VERSION)
        .thenReturn(HDDSVersion.ZDU)
        .thenReturn(HDDSVersion.SOFTWARE_VERSION);

    when(datanodeStateMachine.getQueuedCommandCount())
        .thenReturn(new EnumCounters<>(SCMCommandProto.Type.class));

    StorageContainerDatanodeProtocolClientSideTranslatorPB scm =
        mock(StorageContainerDatanodeProtocolClientSideTranslatorPB.class);
    ArgumentCaptor<SCMHeartbeatRequestProto> argument = ArgumentCaptor
        .forClass(SCMHeartbeatRequestProto.class);
    when(scm.sendHeartbeat(argument.capture()))
        .thenAnswer(invocation ->
            SCMHeartbeatResponseProto.newBuilder()
                .setDatanodeUUID(
                    ((SCMHeartbeatRequestProto)invocation.getArgument(0))
                        .getDatanodeDetails().getUuid())
                .build());

    HeartbeatEndpointTask endpointTask = getHeartbeatEndpointTask(
        conf, context, scm);

    // Assert the expected versions were returned.
    endpointTask.call();
    assertEquals(HDDSLayoutFeature.INITIAL_VERSION.serialize(),
        argument.getValue().getDatanodeVersion().getApparentVersion());
    endpointTask.call();
    assertEquals(HDDSVersion.ZDU.serialize(),
        argument.getValue().getDatanodeVersion().getApparentVersion());
    endpointTask.call();
    assertEquals(HDDSVersion.SOFTWARE_VERSION.serialize(),
        argument.getValue().getDatanodeVersion().getApparentVersion());
  }

  /**
   * Creates HeartbeatEndpointTask with the given conf, context and
   * StorageContainerManager client side proxy.
   *
   * @param conf Configuration
   * @param context StateContext
   * @param proxy StorageContainerDatanodeProtocolClientSideTranslatorPB
   *
   * @return HeartbeatEndpointTask
   */
  private HeartbeatEndpointTask getHeartbeatEndpointTask(
      ConfigurationSource conf,
      StateContext context,
      StorageContainerDatanodeProtocolClientSideTranslatorPB proxy) {
    EndpointStateMachine endpointStateMachine = mock(EndpointStateMachine.class);
    when(endpointStateMachine.getEndPoint()).thenReturn(proxy);
    when(endpointStateMachine.getAddress())
        .thenReturn(TEST_SCM_ENDPOINT);
    return HeartbeatEndpointTask.newBuilder()
        .setConfig(conf)
        .setContext(context)
        .setEndpointStateMachine(endpointStateMachine)
        .build();
  }

  private DatanodeStateMachine mockDatanodeStateMachine() {
    DatanodeDetails datanodeDetails = DatanodeDetails.newBuilder()
        .setUuid(UUID.randomUUID())
        .setHostName("localhost")
        .setIpAddress("127.0.0.1")
        .build();
    DatanodeStateMachine mockDSM = mock(DatanodeStateMachine.class);
    when(mockDSM.getDatanodeDetails()).thenReturn(datanodeDetails);
    DatanodeVersionManager versionManager = ContainerTestUtils.mockDnVersionManager();
    when(mockDSM.getVersionManager()).thenReturn(versionManager);
    return mockDSM;
  }

  private ContainerAction getContainerAction() {
    ContainerAction.Builder builder = ContainerAction.newBuilder();
    builder.setContainerID(1L)
        .setAction(ContainerAction.Action.CLOSE)
        .setReason(ContainerAction.Reason.CONTAINER_FULL);
    return builder.build();
  }

  private static CommandStatusReportsProto newCommandStatusReport(
      long commandId, int messageSize) {
    return CommandStatusReportsProto.newBuilder()
        .addCmdStatus(CommandStatus.newBuilder()
            .setCmdId(commandId)
            .setStatus(CommandStatus.Status.EXECUTED)
            .setType(SCMCommandProto.Type.deleteBlocksCommand)
            .setMsg(String.join("", Collections.nCopies(messageSize, "x")))
            .build())
        .build();
  }

  private static long commandStatusReportWireSize(
      CommandStatusReportsProto report) {
    return CodedOutputStream.computeMessageSize(
        SCMHeartbeatRequestProto.COMMANDSTATUSREPORTS_FIELD_NUMBER, report);
  }
}
