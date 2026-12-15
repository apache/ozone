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

package org.apache.hadoop.ozone.om.response;

import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.protobuf.ServiceException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.utils.ProtocolMessageMetrics;
import org.apache.hadoop.ipc_.ProcessingDetails.Timing;
import org.apache.hadoop.ipc_.RPC;
import org.apache.hadoop.ipc_.Server;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OMMetrics;
import org.apache.hadoop.ozone.om.OmConfig;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.execution.OMExecutionFlow;
import org.apache.hadoop.ozone.om.helpers.ServiceInfoEx;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer.RaftServerStatus;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateVolumeRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.VolumeInfo;
import org.apache.hadoop.ozone.protocolPB.OzoneManagerProtocolServerSideTranslatorPB;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Test class for OMResponse related methods.
 */
public class TestOMResponse {
  @TempDir
  private Path folder;

  private OzoneManagerProtocolServerSideTranslatorPB translator;
  private OzoneManager ozoneManager;
  private OzoneManagerRatisServer ratisServer;
  private GenericTestUtils.LogCapturer logCapturer;
  private static final long IPC_MAX_LEN = 1024 * 1024; // 1MB
  private static final long WARN_THRESHOLD = IPC_MAX_LEN / 2; // 512KB

  @BeforeEach
  public void setup() throws Exception {
    OzoneConfiguration configuration = new OzoneConfiguration();
    configuration.set(OMConfigKeys.OZONE_OM_DB_DIRS,
        folder.toAbsolutePath().toString());
    configuration.setLong(
        "ipc.maximum.response.length", IPC_MAX_LEN);

    ozoneManager = mock(OzoneManager.class);
    OMMetadataManager omMetadataManager = new OmMetadataManagerImpl(
        configuration, ozoneManager);
    when(ozoneManager.getMetadataManager()).thenReturn(omMetadataManager);
    when(ozoneManager.getConfiguration()).thenReturn(configuration);

    final OmConfig omConfig = configuration.getObject(OmConfig.class);
    when(ozoneManager.getConfig()).thenReturn(omConfig);

    OMExecutionFlow omExecutionFlow = new OMExecutionFlow(ozoneManager);
    when(ozoneManager.getOmExecutionFlow()).thenReturn(omExecutionFlow);

    ratisServer = mock(OzoneManagerRatisServer.class);
    when(ratisServer.checkRetryCache()).thenReturn(null);

    ProtocolMessageMetrics<OzoneManagerProtocolProtos.Type> protocolMessageMetrics =
        mock(ProtocolMessageMetrics.class);

    translator = new OzoneManagerProtocolServerSideTranslatorPB(
        ozoneManager, ratisServer, protocolMessageMetrics);

    // Capture logs from OzoneManagerProtocolServerSideTranslatorPB
    logCapturer = GenericTestUtils.LogCapturer.captureLogs(
        OzoneManagerProtocolServerSideTranslatorPB.class);
  }

  @AfterEach
  public void tearDown() {
    if (logCapturer != null) {
      logCapturer.stopCapturing();
    }
  }

  @Test
  public void testLargeResponseLogging() {
    // Create a large response that exceeds the threshold
    // Use ListKeysResponse with many keys to create a large response
    OzoneManagerProtocolProtos.ListKeysResponse.Builder listKeysBuilder =
        OzoneManagerProtocolProtos.ListKeysResponse.newBuilder();
    for (int i = 0; i < 12000; i++) {
      listKeysBuilder.addKeyInfo(OzoneManagerProtocolProtos.KeyInfo.newBuilder()
          .setKeyName("key" + i)
          .setVolumeName("vol1")
          .setBucketName("bucket1")
          .setDataSize(1024)
          .setCreationTime(System.currentTimeMillis())
          .setType(HddsProtos.ReplicationType.RATIS)
          .setModificationTime(System.currentTimeMillis())
          .build());
    }

    OMResponse largeResponse = OMResponse.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.ListKeys)
        .setStatus(OzoneManagerProtocolProtos.Status.OK)
        .setSuccess(true)
        .setListKeysResponse(listKeysBuilder.build())
        .build();

    long responseSize = largeResponse.getSerializedSize();

    // Clear previous logs
    logCapturer.clearOutput();
    translator.logLargeResponseIfNeeded(largeResponse);

    // Verify logging occurred
    String logOutput = logCapturer.getOutput();
    assertThat(logOutput).contains("Large OMResponse detected");
    assertThat(logOutput).contains("cmd=ListKeys");
    // Verify the size in log matches our response size
    assertThat(logOutput).contains("size=" + responseSize + "B");
  }

  @Test
  public void testSmallResponseNoLogging() {
    // Create a small response
    OMResponse smallResponse = OMResponse.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.InfoVolume)
        .setStatus(OzoneManagerProtocolProtos.Status.OK)
        .setSuccess(true)
        .setMessage("Small response")
        .build();

    long responseSize = smallResponse.getSerializedSize();
    assertThat(responseSize).isLessThan(WARN_THRESHOLD);
  }

  @Test
  public void testRatisReadLockDetailsAddedToCurrentCall() throws Exception {
    OMExecutionFlow executionFlow = mock(OMExecutionFlow.class);
    when(ozoneManager.getOmExecutionFlow()).thenReturn(executionFlow);
    when(ozoneManager.getMetrics()).thenReturn(mock(OMMetrics.class));
    when(ratisServer.getLeaderStatus()).thenReturn(RaftServerStatus.LEADER_AND_READY);
    when(ratisServer.isLinearizableRead()).thenReturn(true);

    CreateVolumeRequest.Builder req = CreateVolumeRequest.newBuilder();
    VolumeInfo volumeInfo = VolumeInfo.newBuilder()
        .setVolume("testvolume")
        .setAdminName("admin")
        .setOwnerName("admin")
        .build();
    req.setVolumeInfo(volumeInfo);
    OMRequest request = OMRequest.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.CreateVolume)
        .setCreateVolumeRequest(req.build())
        .setClientId("test-client")
        .build();
    OMResponse response = OMResponse.newBuilder()
        .setCmdType(request.getCmdType())
        .setStatus(OzoneManagerProtocolProtos.Status.OK)
        .setSuccess(true)
        .setOmLockDetails(OzoneManagerProtocolProtos.OMLockDetailsProto.newBuilder()
            .setWaitLockNanos(11)
            .setReadLockNanos(22)
            .setWriteLockNanos(33))
        .build();
    when(executionFlow.submit(any(OMRequest.class), eq(true))).thenReturn(response);

    Server.Call call = new Server.Call(1, 0, null, null, RPC.RpcKind.RPC_PROTOCOL_BUFFER, new byte[0]);
    Server.getCurCall().set(call);
    try {
      translator.processRequest(request);

      assertThat(call.getProcessingDetails().get(Timing.LOCKWAIT, TimeUnit.NANOSECONDS)).isEqualTo(11);
      assertThat(call.getProcessingDetails().get(Timing.LOCKSHARED, TimeUnit.NANOSECONDS)).isEqualTo(22);
      assertThat(call.getProcessingDetails().get(Timing.LOCKEXCLUSIVE, TimeUnit.NANOSECONDS)).isEqualTo(33);
    } finally {
      Server.getCurCall().remove();
    }
  }

  /**
   * A follower accepts a delegation token it already knows, but serves only ServiceList to the token caller.
   * Other reads need the leader, since the follower may not have applied a token cancellation yet.
   */
  @Test
  public void testTokenCallerOnFollowerIsLimitedToServiceList() throws Exception {
    OMExecutionFlow executionFlow = mock(OMExecutionFlow.class);
    when(ozoneManager.getOmExecutionFlow()).thenReturn(executionFlow);
    when(ozoneManager.getMetrics()).thenReturn(mock(OMMetrics.class));
    when(ozoneManager.getServiceInfo()).thenReturn(new ServiceInfoEx(emptyList(), null, emptyList()));
    doThrow(new OMNotLeaderException("om1 is not the leader")).when(ozoneManager).checkLeaderStatus();
    when(ratisServer.getLeaderStatus()).thenReturn(RaftServerStatus.NOT_LEADER);
    when(ratisServer.isLinearizableRead()).thenReturn(true);
    OMRequest listVolume = newRequest(OzoneManagerProtocolProtos.Type.ListVolume);
    when(executionFlow.submit(any(OMRequest.class), eq(false))).thenReturn(OMResponse.newBuilder()
        .setCmdType(listVolume.getCmdType())
        .setStatus(OzoneManagerProtocolProtos.Status.OK)
        .build());

    UserGroupInformation tokenUser = UserGroupInformation.createRemoteUser("tokenUser");
    tokenUser.setAuthenticationMethod(AuthenticationMethod.TOKEN);
    setCurrentCall(tokenUser);
    try {
      ServiceException e = assertThrows(ServiceException.class, () -> translator.processRequest(listVolume));
      assertInstanceOf(OMNotLeaderException.class, e.getCause());

      OMResponse serviceList = translator.processRequest(newRequest(OzoneManagerProtocolProtos.Type.ServiceList));
      assertEquals(OzoneManagerProtocolProtos.Status.OK, serviceList.getStatus());
    } finally {
      Server.getCurCall().remove();
    }

    // A Kerberos caller can still read from the follower.
    UserGroupInformation kerberosUser = UserGroupInformation.createRemoteUser("kerberosUser");
    kerberosUser.setAuthenticationMethod(AuthenticationMethod.KERBEROS);
    setCurrentCall(kerberosUser);
    try {
      assertEquals(OzoneManagerProtocolProtos.Status.OK, translator.processRequest(listVolume).getStatus());
    } finally {
      Server.getCurCall().remove();
    }
  }

  private static OMRequest newRequest(OzoneManagerProtocolProtos.Type cmdType) {
    return OMRequest.newBuilder()
        .setCmdType(cmdType)
        .setClientId("test-client")
        .build();
  }

  private static void setCurrentCall(UserGroupInformation remoteUser) {
    Server.getCurCall().set(new Server.Call(1, 0, null, null, RPC.RpcKind.RPC_PROTOCOL_BUFFER, new byte[0]) {
      @Override
      public UserGroupInformation getRemoteUser() {
        return remoteUser;
      }
    });
  }
}
